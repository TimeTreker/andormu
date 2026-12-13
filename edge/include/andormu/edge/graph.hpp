#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <variant>
#include <vector>

namespace andormu::edge {
using Time = std::int64_t;  // Integer microseconds from session start.

struct Stamp {
    Time sampled;
    std::uint64_t clock_epoch;
    std::uint64_t calibration;
};

struct Timing {
    Time cutoff;   // Exclusive, at receiver registration.
    Time visible;  // Inclusive, at consumer.
    Time guard;    // Positive planning margin.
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
    std::uint32_t order;
    Time release;
    Time budget;
    Time deadline;
    std::string output_type;
    std::optional<Stamp> source;
    std::vector<Binding> inputs;
    std::optional<Time> max_skew;
};

struct Graph {
    std::string revision;
    std::vector<Task> tasks;
};

enum class Error {
    InvalidGraph, DuplicateId, DuplicateOrder, InvalidPort, UnknownProducer,
    TypeMismatch, Cycle, InvalidTime, Overflow, Deadline, Cutoff, NotVisible,
    MissingInput, Age, Skew, ClockEpoch, Calibration, InvalidInjection,
    Blocked, Invariant
};

struct Diagnostic {
    Error code;
    std::string task;
    std::string detail;
};

template<class T> using Result = std::variant<T, Diagnostic>;
}  // namespace andormu::edge
