#include "andormu/edge/deployment.hpp"
#include "andormu/edge/validator.hpp"
#include "dag_yaml.hpp"
#include "exchange.hpp"

#include <cerrno>
#include <climits>
#include <csignal>
#include <limits>
#include <sys/mman.h>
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
    std::set<std::string> lanes;
    Graph graph;
    Plan plan;
    std::map<std::string,std::size_t> trace_index{};
};

// Each child writes its own slice after Stop. The parent only reads after
// waitpid, so tracing adds neither per-dispatch I/O nor concurrent reads.
class PhaseBuffer {
    DispatchPhase* cells = nullptr;
    std::size_t bytes;
public:
    explicit PhaseBuffer(std::size_t count) : bytes(count*sizeof(DispatchPhase)) {
        if (!count) return;
        void* data = mmap(nullptr,bytes,PROT_READ|PROT_WRITE,MAP_SHARED|MAP_ANONYMOUS,-1,0);
        if (data==MAP_FAILED) throw std::runtime_error("trace mapping unavailable");
        cells = new (data) DispatchPhase[count]{};
    }
    PhaseBuffer(const PhaseBuffer&) = delete;
    PhaseBuffer& operator=(const PhaseBuffer&) = delete;
    ~PhaseBuffer() { if (cells) munmap(cells,bytes); }
    DispatchPhase* data() { return cells; }
};

std::optional<Diagnostic> placement(const Dag& dag,const ProcessLayout& layout) {
    if (layout.revision!=dag.graph.revision)
        return Diagnostic{Error::InvalidGraph,{},"process revision mismatch"};
    if (layout.slots>100000 || layout.slot_bytes>1048576 || bool(layout.slots)!=bool(layout.slot_bytes) ||
        layout.slots*(layout.slot_bytes+128)>64*1024*1024)
        return Diagnostic{Error::Capacity,{},"invalid pool or over 64 MiB"};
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

Result<std::vector<Slice>> partition(const Dag& dag,const ProcessLayout& layout,Time horizon,
                                     detail::Routes& routes) {
    auto all = expand(dag.graph,{0,horizon});
    if (auto* d = std::get_if<Diagnostic>(&all)) return *d;
    auto full = compile(std::get<Graph>(all));
    if (auto* d = std::get_if<Diagnostic>(&full)) return *d;
    const auto& original = std::get<Plan>(full);
    if (auto d = validate(std::get<Graph>(all),original)) return *d;
    std::map<std::string,Graph> parts;
    std::map<std::string,const Slot*> slots;
    detail::Outputs nominal;
    for (const auto& slot : original.slots()) {
        const auto& t = slot.task;
        slots.emplace(t.id,&slot);
        auto snapshot = detail::freeze(slot,nominal);
        if (auto* d = std::get_if<Diagnostic>(&snapshot)) return *d;
        nominal.emplace(t.id,PriorOutput{t.output_type,slot.finish,std::get<Snapshot>(snapshot).origin});
        const auto& process = layout.processes.at(t.lane);
        auto& part = parts[process];
        part.revision = dag.graph.revision;
        part.tasks.push_back(t);
        for (const auto& input : t.inputs) {
            const auto& writer = layout.processes.at(slots.at(input.producer)->task.lane);
            if (writer==process) continue;
            const auto& expected = nominal.at(input.producer);
            part.boundary.revision = part.revision;
            part.boundary.remote.emplace(input.producer,expected);
            auto& route = routes.try_emplace(input.producer,detail::Route{writer,{},expected}).first->second;
            route.readers.insert(process);
            if (routes.size()>layout.slots)
                return Diagnostic{Error::Capacity,t.id,"insufficient shared pool slots"};
        }
    }
    if (parts.size()>1 && dag.graph.cpu.admission)
        return Diagnostic{Error::InvalidProgram,{},"global CPU admission cannot be divided"};
    std::vector<Slice> slices;
    for (auto& [key,graph] : parts) {
        std::set<std::string> lanes;
        graph.cpu = dag.graph.cpu;
        for (const auto& [lane,owner] : layout.processes) {
            if (owner!=key) graph.cpu.workers.erase(lane);
            else lanes.insert(lane);
        }
        if (lanes.size()>CpuProgram{}.max_workers)
            return Diagnostic{Error::Capacity,key,"worker capacity"};
        auto compiled = compile(graph);
        if (auto* d = std::get_if<Diagnostic>(&compiled)) return *d;
        auto& plan = std::get<Plan>(compiled);
        if (auto d = validate(graph,plan)) return *d;
        for (const auto& s : plan.slots()) {
            const auto& target = *slots.at(s.task.id);
            if (s.start!=target.start || s.finish!=target.finish || s.sequence!=target.sequence ||
                s.end_to_end_deadline!=target.end_to_end_deadline)
                return Diagnostic{Error::PlanMismatch,s.task.id,"slice differs from global reservation"};
        }
        slices.push_back({key,std::move(lanes),std::move(graph),std::move(plan)});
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
           const OperatorRegistry& registry,milliseconds timeout,const Dag& dag,
           detail::Exchange* exchange,DispatchPhase* trace) {
    if (prctl(PR_SET_PDEATHSIG,SIGKILL)<0 || getppid()!=parent) return 1;
    if (exchange) exchange->restrict_to(slice.name);
    auto d = registry.execute(dag,[&](const auto& bind) -> std::optional<Diagnostic> {
        CpuProgram program;
        program.exchange = exchange;
        for (const auto& task : slice.graph.tasks) {
            program.cpu_lanes.insert(task.lane);
            auto fn = bind(task);
            if (!fn) return Diagnostic{Error::InvalidProgram,task.id,"empty callback"};
            for (const auto& b : task.inputs) if (slice.graph.boundary.remote.count(b.producer)) {
                fn = exchange->wrap(std::move(fn));
                break;
            }
            program.callbacks.emplace(task.id,std::move(fn));
        }
        auto report = serve_cpu(std::move(channel),parent,run,owner,std::move(slice.graph),
                                std::move(slice.plan),std::move(program),timeout);
        if (report.status!=ipc::Status::Ok || !report.execution ||
            !std::holds_alternative<CpuReport>(*report.execution))
            return Diagnostic{Error::WorkerUnavailable,slice.name,"supervision failed"};
        if (trace) {
            for (const auto& record : std::get<CpuReport>(*report.execution).records)
                trace[slice.trace_index.at(record.task)] =
                    {record.decision,record.retired,record.dispatched,{}};
        }
        return {};
    },slice.lanes);
    return d ? 1 : 0;
}
}  // namespace

Result<ProcessLayout> load_processes(const Dag& dag,std::istream& in) {
    try {
        auto doc = document(in,"Processes");
        ProcessLayout layout{name(doc["name"])+"@"+name(doc["revision"]),{}};
        fields(doc["spec"],{"processes","pool"});
        if (auto pool = doc["spec"]["pool"]) {
            fields(pool,{"slots","slot_bytes"});
            layout.slots = static_cast<std::size_t>(number(pool,"slots",1));
            layout.slot_bytes = static_cast<std::size_t>(number(pool,"slot_bytes",1));
        }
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
                                const ProcessLayout& layout,RunId run,Time windows,milliseconds timeout,
                                const PayloadCodec& codec,DispatchTrace* trace) {
    if (trace) trace->clear();
    if (!run.valid() || windows<1 || dag.window_us<=0 ||
        windows>std::numeric_limits<Time>::max()/dag.window_us ||
        timeout<=lead || timeout.count()>INT_MAX)
        return Diagnostic{Error::InvalidProgram,{},"deployment arguments"};
    if (auto d = placement(dag,layout)) return *d;
    if (auto d = registry.check(dag)) return *d;
    detail::Routes routes;
    auto prepared = partition(dag,layout,windows*dag.window_us,routes);
    if (auto* d = std::get_if<Diagnostic>(&prepared)) return *d;
    auto& slices = std::get<std::vector<Slice>>(prepared);
    const auto parent = getpid();
    try {
        std::unique_ptr<detail::Exchange> exchange;
        if (!routes.empty()) {
            if (!codec.encode || !codec.decode)
                return Diagnostic{Error::InvalidProgram,{},"missing shared payload codec"};
            exchange = std::make_unique<detail::Exchange>(routes,layout,codec,run);
        }
        DeploymentReport result;
        std::vector<std::string> ids;
        if (trace) for (auto& slice : slices) {
            for (const auto& slot : slice.plan.slots()) {
                slice.trace_index.emplace(slot.task.id,ids.size());
                ids.push_back(slot.task.id);
            }
        }
        PhaseBuffer phases(ids.size());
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
                try { _exit(worker(std::move(b),parent,run,owner,slice,registry,timeout,dag,
                                   exchange.get(),phases.data())); }
                catch (...) { _exit(1); }
            }
            children.add(pid);
            result.names.emplace(owner.domain,slice.name);
            result.children.emplace(owner.domain,pid);
            domains.push_back({owner,pid,std::move(a),std::move(slice.graph),std::move(slice.plan),
                               exchange.get()});
        }
        if (exchange) exchange->restrict_to({});
        result.runtime = RuntimeMaster(run).run(std::move(domains),timeout,lead);
        result.clean_exit = children.finish(timeout);
        if (trace && result.clean_exit && result.runtime.status==ipc::Status::Ok) {
            for (std::size_t i=0; i<ids.size(); ++i) {
                auto& phase = phases.data()[i];
                if (routes.count(ids[i])) phase.published = exchange->published(ids[i]);
                trace->emplace(ids[i],phase);
            }
        }
        return result;
    } catch (const std::exception& e) {
        return Diagnostic{Error::WorkerUnavailable,{},e.what()};
    }
}
}  // namespace andormu::edge
