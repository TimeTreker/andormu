#include "workload.hpp"
#include <ostream>
#include <thread>

using namespace andormu::edge;

namespace trial {
// Each configured node belongs to one serial lane. The owning worker is the
// only writer and diagnostics are read only after LocalScheduler has joined.
bool Load::execute() {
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
    if (gpu && !gpu(x+static_cast<std::uint32_t>(runs)+1U)) {
        ++gpu_errors;
        return false;
    }
    ++runs;
    return true;
}

std::optional<Diagnostic> Work::prepare(const TrialProfile& profile) {
    for (const auto& [node,spec] : profile.loads) {
        auto& load = loads[node];
        load.spec = spec;
        load.memory.resize(spec.memory_bytes,1);
        if (spec.gpu_bytes) {
#ifdef EDGE_TRIAL_CUDA
            load.gpu = make_gpu_work(spec);
            if (!load.gpu) return Diagnostic{Error::WorkerUnavailable,node,"CUDA setup or warmup failed"};
#else
            return Diagnostic{Error::InvalidProgram,node,"GPU work requires ANDORMU_EDGE_CUDA"};
#endif
        }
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

CpuCallback Work::bind(const std::string& node, const std::string& id, const CpuCallback& op) {
    auto* load = loads.count(node) ? &loads.at(node) : nullptr;
    auto* event = events.count(id) ? &events.at(id) : nullptr;
    if (!load && !event) return CpuCallback(std::cref(op));
    auto* prior = event && !event->earlier.empty() ? &events.at(event->earlier) : nullptr;
    return [load,event,prior,&op](const CpuCall& call) -> std::any {
        if (load && !load->execute()) return {};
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
