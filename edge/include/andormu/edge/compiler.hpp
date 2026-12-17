#pragma once

#include "graph.hpp"
#include <cstddef>
#include <utility>

namespace andormu::edge {
struct Slot {
    Task task;
    Time start;
    Time finish;
    Time latest_start;
    std::size_t sequence;
    std::optional<Time> end_to_end_deadline{};

    // Exclusive. Subtract first so a slot ending at Time::max is safe.
    Time cpu_start_limit() const { return finish-(task.min_execution_us-1); }
    Time completion_limit() const {
        return end_to_end_deadline && *end_to_end_deadline<task.deadline ?
               *end_to_end_deadline : task.deadline;
    }
    std::optional<Error> expiry(Time at) const {
        if (at>task.deadline) return Error::Deadline;
        if (end_to_end_deadline && at>*end_to_end_deadline) return Error::EndToEnd;
        if (at>finish && task.timeout[TimingLimit::Budget]!=TimeoutAction::Warn) return Error::Budget;
        return {};
    }
};

class Plan {
public:
    const std::string& revision() const noexcept { return revision_; }
    const BoundaryState& boundary() const noexcept { return boundary_; }
    const CpuSchedule& cpu() const noexcept { return cpu_; }
    const std::vector<Slot>& slots() const noexcept { return slots_; }

private:
    friend Result<Plan> compile(Graph graph);
    Plan(std::string revision, BoundaryState boundary)
        : boundary_(std::move(boundary)), revision_(std::move(revision)) {}
    BoundaryState boundary_;
    CpuSchedule cpu_;
    std::string revision_;
    std::vector<Slot> slots_;
};

// Tests only the supplied mapping and order. No feasibility claim for other orders.
Result<Plan> compile(Graph graph);
}  // namespace andormu::edge
