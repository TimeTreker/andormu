#pragma once

#include "compiler.hpp"
#include "inputs.hpp"

namespace andormu::edge {
struct Injection {
    std::string task;
    std::optional<Time> duration;  // nullopt cancels before submission at the slot.
};

enum class Phase { Started, Completed, Expired, Cancelled, Rejected };

struct Record {
    Time at;
    std::string task;
    Phase phase;
    std::size_t released;  // Lane prefix after this event.
    bool overrun;
    std::optional<Snapshot> snapshot;
    std::optional<Diagnostic> issue;
};

using Trace = std::vector<Record>;

// Invalid scenarios return a Diagnostic. Misses during valid runs stay in the trace.
Result<Trace> simulate(const Plan& plan, const std::vector<Injection>& injections = {});
}  // namespace andormu::edge
