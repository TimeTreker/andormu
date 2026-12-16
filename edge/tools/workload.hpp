#pragma once

#include "andormu/edge/cpu.hpp"
#include "andormu/edge/trial.hpp"
#include "andormu/edge/permit.hpp"

namespace trial {
struct GpuWork {
    virtual ~GpuWork() = default;
    virtual bool execute(const andormu::edge::CpuCall&,std::uint32_t seed) = 0;
    virtual bool close() = 0;
    virtual void write(std::ostream&,const std::string&) const = 0;
};

struct Load {
    andormu::edge::TrialLoad spec;
    std::vector<std::uint8_t> memory;
    std::uint32_t digest = 1;
    std::size_t runs = 0, gpu_errors = 0;

    bool execute(const andormu::edge::CpuCall&,GpuWork*);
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
    std::unique_ptr<GpuWork> gpu;

    std::optional<andormu::edge::Diagnostic> prepare(const andormu::edge::TrialProfile& profile,
        const andormu::edge::Graph&,const andormu::edge::Plan&,andormu::edge::RunId,
        andormu::edge::Owner,andormu::edge::Watch watch={});
    andormu::edge::CpuCallback bind(const std::string& node, const std::string& id,
                                    const andormu::edge::CpuCallback& op);
    void write_event(std::ostream& out, const std::string& id) const;
    void write_loads(std::ostream& out) const;
};

#ifdef EDGE_TRIAL_CUDA
andormu::edge::Result<std::unique_ptr<GpuWork>> make_gpu_work(
    const andormu::edge::TrialProfile&,const andormu::edge::Graph&,const andormu::edge::Plan&,
    andormu::edge::RunId,andormu::edge::Owner,andormu::edge::Watch);
#endif
}  // namespace trial
