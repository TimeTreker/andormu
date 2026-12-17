#pragma once

#include "graph.hpp"
#include <cstddef>

namespace andormu::edge {
struct PeriodicInput {
    Binding edge;  // Producer path. Cutoff and visibility are relative to its release.
    Time lag = 0;  // Whole producer ticks before the selected tick.
};

struct SourceClock {
    std::uint64_t epoch;
    std::uint64_t calibration;
};

struct PeriodicTask {
    std::string path;
    std::string lane;
    Time period;
    Time phase;
    Time budget;
    Time relative_deadline;
    std::string output_type;
    std::optional<SourceClock> source;
    std::vector<PeriodicInput> inputs;
    std::optional<Time> max_skew{};
    Time first_tick = 0;
    std::optional<Time> end_tick{};  // Exclusive.
    std::uint32_t lane_rank = 0;    // Lower first for equal releases.
    TimeoutPolicy timeout{};
    std::optional<Time> end_to_end_us{};
    Time min_execution_us = 1;
};

struct TemplateGraph {
    std::string revision;
    std::vector<PeriodicTask> tasks;
    CpuSchedule cpu{};
};

struct Window {
    Time begin;
    Time end;
    std::size_t max_instances = 100000;
    std::size_t max_bindings = 1000000;
};

// Expand occurrences released in [begin,end). No implicit history or latest-arrival reads.
Result<Graph> expand(const TemplateGraph& graph, Window window, const BoundaryState& state = {});
}  // namespace andormu::edge
