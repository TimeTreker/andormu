#include "andormu/edge/deployment.hpp"
#include "andormu/edge/validator.hpp"
#include "dag_yaml.hpp"

#include <cerrno>
#include <climits>
#include <csignal>
#include <limits>
#include <sys/prctl.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>

namespace andormu::edge {
namespace {
using namespace std::chrono;
using namespace yaml_detail;
constexpr auto lead = 50ms;

struct Slice {
    std::string name;
    Dag dag;
    Graph graph;
    Plan plan;
};

std::optional<Diagnostic> placement(const Dag& dag,const ProcessLayout& layout) {
    if (layout.revision!=dag.graph.revision)
        return Diagnostic{Error::InvalidGraph,{},"process revision mismatch"};
    std::set<std::string> lanes,names;
    for (const auto& t : dag.graph.tasks) {
        auto it = layout.processes.find(t.lane);
        if (it==layout.processes.end() || it->second.empty())
            return Diagnostic{Error::InvalidProgram,t.path,"unassigned lane "+t.lane};
        lanes.insert(t.lane);
        names.insert(it->second);
    }
    if (lanes.size()!=layout.processes.size() || names.empty() || names.size()>16)
        return Diagnostic{Error::InvalidProgram,{},"unknown lane or process count outside 1..16"};
    return {};
}

Result<std::vector<Slice>> partition(const Dag& dag,const ProcessLayout& layout,Time horizon) {
    auto all = expand(dag.graph,{0,horizon});
    if (auto* d = std::get_if<Diagnostic>(&all)) return *d;
    auto full = compile(std::get<Graph>(all));
    if (auto* d = std::get_if<Diagnostic>(&full)) return *d;
    std::map<std::string,Dag> parts;
    std::map<std::string,std::string> owners;
    for (const auto& t : dag.graph.tasks) owners.emplace(t.path,layout.processes.at(t.lane));
    for (const auto& t : dag.graph.tasks) {
        const auto& process = owners.at(t.path);
        for (const auto& input : t.inputs)
            if (owners.at(input.edge.producer)!=process)
                return Diagnostic{Error::InvalidProgram,t.path,"cross-process input needs shared transport"};
        auto& part = parts[process];
        part.window_us = dag.window_us;
        part.graph.revision = dag.graph.revision;
        part.graph.tasks.push_back(t);
        part.operators.emplace(t.path,dag.operators.at(t.path));
    }
    if (parts.size()>1 && dag.graph.cpu.admission)
        return Diagnostic{Error::InvalidProgram,{},"global CPU admission cannot be divided"};
    std::vector<Slice> slices;
    for (auto& [key,part] : parts) {
        auto& cpu = part.graph.cpu;
        cpu = dag.graph.cpu;
        for (const auto& [lane,owner] : layout.processes)
            if (owner!=key) cpu.workers.erase(lane);
        auto expanded = expand(part.graph,{0,horizon});
        if (auto* d = std::get_if<Diagnostic>(&expanded)) return *d;
        auto& graph = std::get<Graph>(expanded);
        auto compiled = compile(graph);
        if (auto* d = std::get_if<Diagnostic>(&compiled)) return *d;
        auto& plan = std::get<Plan>(compiled);
        if (auto d = validate(graph,plan)) return *d;
        slices.push_back({key,std::move(part),std::move(graph),std::move(plan)});
    }
    return slices;
}

class Children {
    std::vector<pid_t> pids;

    static bool reap(pid_t pid,steady_clock::time_point deadline) {
        int status = 0;
        for (;;) {
            const auto rc = waitpid(pid,&status,WNOHANG);
            if (rc==pid) return WIFEXITED(status) && WEXITSTATUS(status)==0;
            if (rc<0 && errno!=EINTR) return false;
            if (steady_clock::now()>=deadline) break;
            std::this_thread::sleep_for(1ms);
        }
        // Only an unreaped child of this launch can own this PID.
        kill(pid,SIGKILL);
        while (waitpid(pid,&status,0)<0 && errno==EINTR) {}
        return false;
    }
public:
    explicit Children(std::size_t n) { pids.reserve(n); }
    void add(pid_t pid) { pids.push_back(pid); }
    bool finish(milliseconds grace) {
        const auto deadline = steady_clock::now()+grace;
        bool clean = true;
        for (auto pid : pids) clean = reap(pid,deadline) && clean;
        pids.clear();
        return clean;
    }
    ~Children() { finish(0ms); }
};

int worker(ipc::Channel channel,pid_t parent,RunId run,Owner owner,Slice& slice,
           const OperatorRegistry& registry,milliseconds timeout) {
    if (prctl(PR_SET_PDEATHSIG,SIGKILL)<0 || getppid()!=parent) return 1;
    auto d = registry.execute(slice.dag,[&](const auto& bind) -> std::optional<Diagnostic> {
        CpuProgram program;
        for (const auto& task : slice.graph.tasks) {
            program.cpu_lanes.insert(task.lane);
            program.callbacks.emplace(task.id,bind(task));
        }
        auto report = serve_cpu(std::move(channel),parent,run,owner,std::move(slice.graph),
                                std::move(slice.plan),std::move(program),timeout);
        if (report.status!=ipc::Status::Ok || !report.execution ||
            !std::holds_alternative<CpuReport>(*report.execution))
            return Diagnostic{Error::WorkerUnavailable,slice.name,"supervision failed"};
        return {};
    });
    return d ? 1 : 0;
}
}  // namespace

Result<ProcessLayout> load_processes(const Dag& dag,std::istream& in) {
    try {
        auto doc = document(in,"Processes");
        ProcessLayout layout{name(doc["name"])+"@"+name(doc["revision"]),{}};
        fields(doc["spec"],{"processes"});
        auto groups = doc["spec"]["processes"];
        fields(groups);
        for (const auto& entry : groups) {
            auto key = name(entry.first);
            if (!entry.second.IsSequence() || !entry.second.size())
                return Diagnostic{Error::InvalidProgram,key,"empty process"};
            for (const auto& lane : entry.second)
                if (!layout.processes.emplace(name(lane),key).second)
                    return Diagnostic{Error::DuplicateId,key,"lane already assigned"};
        }
        if (auto d = placement(dag,layout)) return *d;
        return layout;
    } catch (const std::exception& e) {
        return Diagnostic{Error::InvalidProgram,{},e.what()};
    }
}

Result<DeploymentReport> deploy(const Dag& dag,const OperatorRegistry& registry,
                                const ProcessLayout& layout,RunId run,Time windows,milliseconds timeout) {
    if (!run.valid() || windows<1 || dag.window_us<=0 ||
        windows>std::numeric_limits<Time>::max()/dag.window_us ||
        timeout<=lead || timeout.count()>INT_MAX)
        return Diagnostic{Error::InvalidProgram,{},"deployment arguments"};
    if (auto d = placement(dag,layout)) return *d;
    if (auto d = registry.check(dag)) return *d;
    auto prepared = partition(dag,layout,windows*dag.window_us);
    if (auto* d = std::get_if<Diagnostic>(&prepared)) return *d;
    auto& slices = std::get<std::vector<Slice>>(prepared);
    const auto parent = getpid();
    try {
        DeploymentReport result;
        Children children(slices.size());
        std::vector<CpuDomain> domains;
        for (auto& slice : slices) {
            auto [a,b] = ipc::Channel::pair();
            Owner owner{domains.size()+1,run.session};
            const auto pid = fork();
            if (pid<0) return Diagnostic{Error::WorkerUnavailable,slice.name,"fork failed"};
            if (!pid) {
                a.close();
                domains.clear();
                try { _exit(worker(std::move(b),parent,run,owner,slice,registry,timeout)); }
                catch (...) { _exit(1); }
            }
            children.add(pid);
            result.names.emplace(owner.domain,slice.name);
            result.children.emplace(owner.domain,pid);
            domains.push_back({owner,pid,std::move(a),std::move(slice.graph),std::move(slice.plan)});
        }
        result.runtime = RuntimeMaster(run).run(std::move(domains),timeout,lead);
        result.clean_exit = children.finish(timeout);
        return result;
    } catch (const std::exception& e) {
        return Diagnostic{Error::WorkerUnavailable,{},e.what()};
    }
}
}  // namespace andormu::edge
