#pragma once

#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <variant>
#include <vector>

namespace andormu::edge {
using Time = std::int64_t;  // Integer microseconds from session start.

struct Stamp {
    Time sampled = 0;
    std::uint64_t clock_epoch = 0;
    std::uint64_t calibration = 0;
};

struct Timing {
    Time cutoff = 0;   // Exclusive, at receiver registration.
    Time visible = 0;  // Inclusive, at consumer.
    Time guard = 0;    // Positive planning margin.
};

struct Binding {
    std::string port;
    std::string producer;
    std::string type;
    Time transfer = 0;
    std::optional<Timing> timing;
    std::optional<Time> max_age;
};

// A fully expanded occurrence. All references are scoped to one graph/run.
struct Task {
    std::string id;
    std::string lane;
    std::uint32_t order = 0;
    Time release = 0;
    Time budget = 0;
    Time deadline = 0;
    std::string output_type;
    std::optional<Stamp> source;
    std::vector<Binding> inputs;
    std::optional<Time> max_skew;
};

// Imported outputs have already completed. They do not consume a new slot.
struct PriorOutput {
    std::string type;
    Time finish = 0;
    Stamp stamp;
};

struct BoundaryState {
    Time at = 0;
    std::map<std::string, PriorOutput> outputs{};
    std::map<std::string, Time> available{};  // Earliest usable time by lane.
    std::string revision{};  // Required for any carry-in.

    bool applies_to(const std::string& graph_revision) const {
        if (!revision.empty()) return revision == graph_revision;
        return at == 0 && outputs.empty() && available.empty();
    }
};

struct Graph {
    std::string revision;
    std::vector<Task> tasks;
    BoundaryState boundary{};
};

enum class Error {
    InvalidGraph, DuplicateId, DuplicateOrder, InvalidPort, UnknownProducer,
    TypeMismatch, Cycle, InvalidTime, Overflow, Deadline, Cutoff, NotVisible,
    MissingInput, Age, Skew, ClockEpoch, Calibration, InvalidInjection,
    Blocked, Invariant, Capacity, InvalidBoundary, PlanMismatch, ResourceConflict,
    InvalidSlack, InvalidProgram, WorkerUnavailable, CallbackFailed, MissedSlot
};

struct Diagnostic {
    Error code;
    std::string task;
    std::string detail;
};

template<class T> using Result = std::variant<T, Diagnostic>;
}  // namespace andormu::edge
