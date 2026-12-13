#pragma once

#include "graph.hpp"

namespace andormu::edge {
struct Arrival {
    std::string port;
    std::string producer;
    Time registered = 0;
    Stamp stamp;
};

struct Snapshot {
    Stamp origin;  // Oldest source in the exact input paths.
    std::vector<Arrival> inputs;  // Canonical port order.
};

// Pure validation. The runtime owns the single freeze point per occurrence.
Result<Snapshot> resolve(const Task& task, Time at, std::vector<Arrival> arrivals);
}  // namespace andormu::edge
