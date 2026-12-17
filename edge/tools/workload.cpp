#include "workload.hpp"
#include <ostream>
#include <thread>
#include <utility>

using namespace andormu::edge;

namespace trial {
// Each configured node belongs to one serial lane. The owning worker is the
// only writer and diagnostics are read only after LocalScheduler has joined.
bool Load::execute(const CpuCall& call,GpuWork* gpu) {
    auto x = digest;
    for (std::size_t i=0; i<spec.cpu_iterations; ++i) {
        x ^= x<<13;
        x ^= x>>17;
        x ^= x<<5;
    }
    for (auto& byte : memory) {
        byte = static_cast<std::uint8_t>(byte+x);
        x += byte;
    }
    digest = x;
    // Change even a GPU-only node's expected readback after each invocation.
    if (spec.gpu_bytes && (!gpu || !gpu->execute(call,x+static_cast<std::uint32_t>(runs+gpu_errors)+1U))) {
        ++gpu_errors;
        return false;
    }
    ++runs;
    return true;
}

std::optional<Diagnostic> Work::prepare(const TrialProfile& profile,const Graph& graph,
        const Plan& plan,RunId run,Owner owner,Watch watch) {
    for (const auto& [node,spec] : profile.loads) {
        auto& load = loads[node];
        load.spec = spec;
        load.memory.resize(spec.memory_bytes,1);
    }
    if (!profile.gpu_lanes.empty()) {
#ifdef EDGE_TRIAL_CUDA
        auto result = make_gpu_work(profile,graph,plan,run,owner,std::move(watch));
        if (auto* d = std::get_if<Diagnostic>(&result)) return *d;
        gpu = std::get<std::unique_ptr<GpuWork>>(std::move(result));
#else
        (void)graph; (void)plan; (void)run; (void)owner; (void)watch;
        return Diagnostic{Error::InvalidProgram,{},"GPU work requires ANDORMU_EDGE_CUDA"};
#endif
    }
    for (const auto& [id,fault] : profile.faults) {
        auto& e = events[id];
        e.fault = fault;
        if (fault.action==TrialAction::Deliver) {
            const auto slash = id.rfind('/')+1;
            e.earlier = id.substr(0,slash)+std::to_string(std::stoll(id.substr(slash))-1);
        }
    }
    return {};
}

CpuCallback Work::bind(const std::string& node, const std::string& id, CpuCallback op) {
    auto* load = loads.count(node) ? &loads.at(node) : nullptr;
    auto* event = events.count(id) ? &events.at(id) : nullptr;
    if (!load && !event) return op;
    auto* prior = event && !event->earlier.empty() ? &events.at(event->earlier) : nullptr;
    return [load,event,prior,op=std::move(op),device=gpu.get()](const CpuCall& call) -> std::any {
        if (load && !load->execute(call,device)) return {};
        if (!event) return op(call);
        switch (event->fault.action) {
        case TrialAction::Drop:
            event->applied = true;
            return {};
        case TrialAction::Delay:
            std::this_thread::sleep_for(std::chrono::microseconds(event->fault.delay_us));
            event->applied = true;
            return op(call);
        case TrialAction::Hold:
            event->held = op(call);
            event->applied = event->held.has_value();
            return {};
        case TrialAction::Deliver: {
            // Receive the new sample first, then offer the withheld one to
            // the same exact-ID input. Never relabel the old sample.
            std::any accepted;
            auto receive = [&](const std::string& producer, std::any value) {
                if (producer!=call.slot.task.id) return false;
                accepted = std::move(value);
                return true;
            };
            receive(call.slot.task.id,op(call));
            if (prior->held.has_value())
                event->applied = !receive(event->earlier,std::move(prior->held));
            return accepted;
        }
        }
        return {};
    };
}

void Work::write_event(std::ostream& out, const std::string& id) const {
    if (gpu) gpu->write(out,id);
    auto it = events.find(id);
    if (it==events.end()) return;
    const auto& e = it->second;
    const char* action = "";
    switch (e.fault.action) {
    case TrialAction::Drop: action = "drop"; break;
    case TrialAction::Delay: action = "delay"; break;
    case TrialAction::Hold: action = "hold"; break;
    case TrialAction::Deliver: action = "reject_old"; break;
    }
    out << ",\"fault\":{\"action\":\"" << action << "\",\"applied\":"
        << (e.applied ? "true" : "false") << ",\"delay_us\":" << e.fault.delay_us;
    if (!e.earlier.empty()) out << ",\"earlier\":\"" << e.earlier << '"';
    out << '}';
}

void Work::write_loads(std::ostream& out) const {
    out << ",\"workloads\":{";
    const char* sep = "";
    for (const auto& [node,w] : loads) {
        out << sep << '"' << node << "\":{\"cpu_iterations\":" << w.spec.cpu_iterations
            << ",\"memory_bytes\":" << w.spec.memory_bytes << ",\"gpu_bytes\":" << w.spec.gpu_bytes
            << ",\"gpu_passes\":" << w.spec.gpu_passes << ",\"runs\":" << w.runs
            << ",\"gpu_errors\":" << w.gpu_errors << ",\"digest\":" << w.digest << '}';
        sep = ",";
    }
    out << '}';
}
}  // namespace trial
