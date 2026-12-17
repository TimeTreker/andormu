#pragma once

#include "cpu.hpp"
#include "periodic.hpp"

namespace andormu::edge {

struct RollingOptions {
    Time window_us = 0;
    Time windows = 0;  // zero runs until stop
    std::size_t max_history = 100000;
    std::size_t max_workers = 16;
    std::size_t max_tasks = 100000;
};

struct RollingReport {
    Time windows = 0;
    std::uint64_t tasks = 0, completed = 0, missed_slots = 0, overruns = 0;
    std::size_t peak_history = 0;
    bool degraded = false, timing_stopped = false, requested_stop = false;
    bool timing_pass() const { return tasks && tasks==completed && !overruns; }
};

struct RollingHooks {
    // Runs on the planner, possibly during the preceding window. Binding
    // must not execute the operator or access its mutable runtime state.
    std::function<CpuCallback(const Task&)> bind;
    // Called after all lane receipts have drained. References expire on
    // return. False indicates a failed sink. Slow observers consume time.
    std::function<bool(const Plan&,const CpuReport&)> retired{};
    std::function<bool()> stop{};  // graceful, at a window boundary
    std::function<void(const TimingEvent&)> timing{};
};

// One steady-clock epoch, one active and at most one pending plan.
// Fixed lane placement. Each reservation must fit its release window.
Result<RollingReport> run_rolling(const TemplateGraph&,RollingOptions,RollingHooks);
}  // namespace andormu::edge
