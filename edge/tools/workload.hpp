#pragma once

#include "andormu/edge/cpu.hpp"
#include "andormu/edge/trial.hpp"

namespace trial {
using GpuWork = std::function<bool(std::uint32_t)>;

struct Load {
    andormu::edge::TrialLoad spec;
    std::vector<std::uint8_t> memory;
    GpuWork gpu;
    std::uint32_t digest = 1;
    std::size_t runs = 0, gpu_errors = 0;

    bool execute();
};

struct Event {
    andormu::edge::TrialFault fault;
    bool applied = false;
    std::any held;
    std::string earlier;
};

struct Work {
    std::map<std::string,Load> loads;
    std::map<std::string,Event> events;

    std::optional<andormu::edge::Diagnostic> prepare(const andormu::edge::TrialProfile& profile);
    andormu::edge::CpuCallback bind(const std::string& node, const std::string& id,
                                    const andormu::edge::CpuCallback& op);
    void write_event(std::ostream& out, const std::string& id) const;
    void write_loads(std::ostream& out) const;
};

#ifdef EDGE_TRIAL_CUDA
GpuWork make_gpu_work(const andormu::edge::TrialLoad& spec);
#endif
}  // namespace trial
