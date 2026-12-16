#include "andormu/edge/trial.hpp"
#include "dag_yaml.hpp"
#include <limits>
#include <set>
#include <stdexcept>

namespace andormu::edge {
namespace {
using namespace yaml_detail;
constexpr std::size_t mib = 1024*1024;

std::size_t bounded(const YAML::Node& item, const char* key, std::size_t limit) {
    if (!item[key]) return 0;
    const auto n = static_cast<std::uint64_t>(number(item,key,1));
    if (n>limit) throw std::invalid_argument(std::string(key)+" exceeds trial limit");
    return static_cast<std::size_t>(n);
}
}  // namespace

Result<TrialProfile> load_trial(const Dag& dag, const Graph& graph, std::istream& profile) {
    using namespace yaml_detail;
    TrialProfile trial;
    std::string path;
    try {
        const auto doc = document(profile,"Qualification");
        if (name(doc["name"])+"@"+name(doc["revision"])!=dag.graph.revision ||
            graph.revision!=dag.graph.revision)
            throw std::invalid_argument("trial name or revision mismatch");
        const auto spec = doc["spec"];
        fields(spec,{"workloads","faults","gpu_lanes"});
        if (const auto loads = spec["workloads"]) {
            fields(loads);
            std::size_t host = 64*mib, device = 64*mib;
            for (const auto& item : loads) {
                path = name(item.first);
                if (!dag.operators.count(path)) throw std::invalid_argument("unknown workload node");
                const auto& w = item.second;
                fields(w,{"cpu_iterations","memory_bytes","gpu_bytes","gpu_passes"});
                TrialLoad load{bounded(w,"cpu_iterations",5000000),bounded(w,"memory_bytes",16*mib),
                               bounded(w,"gpu_bytes",16*mib),bounded(w,"gpu_passes",64)};
                if (bool(load.gpu_bytes)!=bool(load.gpu_passes) || load.gpu_bytes%4)
                    throw std::invalid_argument("GPU work requires aligned bytes and passes");
                if (load.memory_bytes>host || load.gpu_bytes>device)
                    throw std::invalid_argument("aggregate trial memory limit");
                host-=load.memory_bytes;
                device-=load.gpu_bytes;
                trial.loads.emplace(path,load);
            }
        }
        const auto devices = spec["gpu_lanes"];
        if (devices) {
            fields(devices);
            for (const auto& item : devices) {
                path = name(item.first);
                fields(item.second,{"device"});
                const auto device = number(item.second,"device");
                if (device>std::numeric_limits<int>::max())
                    throw std::invalid_argument("invalid CUDA ordinal");
                trial.gpu_lanes.emplace(path,static_cast<int>(device));
            }
        }
        std::set<std::string> managed;
        for (const auto& t : dag.graph.tasks) {
            const auto load = trial.loads.find(t.path);
            if (load!=trial.loads.end() && load->second.gpu_bytes) {
                managed.insert(t.lane);
                if (!devices) trial.gpu_lanes.emplace(t.lane,0);
                if (!trial.gpu_lanes.count(t.lane))
                    throw std::invalid_argument("missing GPU lane: "+t.lane);
            }
        }
        if (managed.size()!=trial.gpu_lanes.size()) throw std::invalid_argument("unused GPU lane");
        for (const auto& t : dag.graph.tasks)
            if (managed.count(t.lane) && (!trial.loads.count(t.path) || !trial.loads.at(t.path).gpu_bytes))
                throw std::invalid_argument("partially managed GPU lane: "+t.lane);
        if (const auto faults = spec["faults"]) {
            if (!faults.IsSequence() || !faults.size())
                throw std::invalid_argument("expected nonempty fault list");
            std::set<std::string> sources;
            for (const auto& task : graph.tasks)
                if (task.source) sources.insert(task.id);
            for (const auto& f : faults) {
                fields(f,{"source","tick","action","delay_us"});
                path = name(f["source"]);
                const auto tick = number(f,"tick");
                auto add = [&](Time index, TrialFault fault) {
                    const auto id = path+"/"+std::to_string(index);
                    if (!sources.count(id) || !trial.faults.emplace(id,fault).second)
                        throw std::invalid_argument("absent or conflicting source occurrence: "+id);
                };
                const auto action = name(f["action"]);
                if (action=="delay") {
                    auto delay = number(f,"delay_us",1);
                    if (delay>1000000) throw std::invalid_argument("delay exceeds one second");
                    add(tick,{TrialAction::Delay,delay});
                } else if (f["delay_us"]) {
                    throw std::invalid_argument("delay_us requires delay");
                } else if (action=="drop") {
                    add(tick,{TrialAction::Drop});
                } else if (action=="reorder" && tick<std::numeric_limits<Time>::max()) {
                    add(tick,{TrialAction::Hold});
                    add(tick+1,{TrialAction::Deliver});
                } else throw std::invalid_argument("unknown or invalid action");
            }
        }
        return trial;
    } catch (const YAML::Exception& ex) {
        return Diagnostic{Error::InvalidInjection,path,ex.what()};
    } catch (const std::invalid_argument& ex) {
        return Diagnostic{Error::InvalidInjection,path,ex.what()};
    }
}
}  // namespace andormu::edge
