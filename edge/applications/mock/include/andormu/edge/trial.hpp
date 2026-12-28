#pragma once

#include "andormu/edge/dag.hpp"

namespace andormu::edge {
struct TrialLoad {
    std::size_t cpu_iterations = 0;
    std::size_t memory_bytes = 0;
    std::size_t gpu_bytes = 0;
    std::size_t gpu_passes = 0;
};

enum class TrialAction { Drop, Delay, Hold, Deliver };
struct TrialFault {
    TrialAction action;
    Time delay_us = 0;
};

struct TrialProfile {
    std::map<std::string,TrialLoad> loads;   // node -> fixed work per invocation
    std::map<std::string,TrialFault> faults; // exact source occurrence -> action
    std::map<std::string,int> gpu_lanes{};   // complete serial lane -> visible CUDA ordinal
};

// Reordering one sample occupies both its slot and the next on the same lane.
Result<TrialProfile> load_trial(const Dag& dag, const Graph& graph, std::istream& profile);
}  // namespace andormu::edge
