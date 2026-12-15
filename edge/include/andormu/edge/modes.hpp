#pragma once

#include "graph.hpp"

namespace andormu::edge {
// All times are durations in us from the fault. Missing continuity evidence
// contributes zero. Missing recovery bounds leave the response time unknown.
struct Continuity {
    Time grants = 0, clock = 0, inputs = 0, state = 0, device = 0, valid_output = 0;
};
struct RecoveryBounds {
    std::optional<Time> detect, isolate, drain, reconcile, activate, first_output, margin;
};
struct CapacityLimit {
    std::uint64_t limit = 0, initial = 0; // initial occupancy retained throughout the window
    bool retained = false; // e.g. acknowledgements unavailable on a broken uplink
};
struct Demand {
    std::string resource;
    std::uint64_t units = 0;
    Time start = 0;
    std::optional<Time> released_at{}; // proven free before starts at this offset
};
struct TransitionBudget {
    Time horizon = 0, allowed_gap = 0, response_deadline = 0;
    Continuity coverage;
    RecoveryBounds recovery;
    std::map<std::string,CapacityLimit> resources;
    std::vector<Demand> demands;
};
struct Shortfall {
    std::string resource;
    Time at;
};
struct TransitionReport {
    Time covered = 0;
    std::optional<Time> takeover, gap;
    std::map<std::string,std::uint64_t> peak;
    std::optional<Shortfall> exhausted;
    bool fits = false; // necessary budget checks only, never a grant
};

// Offline admission for one finite, jointly budgeted fault scenario.
Result<TransitionReport> assess_transition(const TransitionBudget& budget);
}  // namespace andormu::edge
