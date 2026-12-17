#pragma once

#include "scheduling.hpp"

#include <array>
#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <variant>
#include <vector>

namespace andormu::edge {
using Time = std::int64_t;  // Integer microseconds from session start.

enum class TimingLimit : std::uint8_t { Start, Budget, Deadline, Cutoff, Visibility, Age, Skew, EndToEnd };
enum class TimeoutAction : std::uint8_t { Warn, Drop, Degrade, Stop };
inline constexpr std::array timing_names{"missed_slot","budget","deadline","cutoff","visibility","age","skew","end_to_end"};
inline constexpr std::array action_names{"warn","drop","degrade","stop"};

struct TimeoutPolicy {
    std::array<TimeoutAction,timing_names.size()> actions{
        TimeoutAction::Drop,TimeoutAction::Warn,TimeoutAction::Drop,TimeoutAction::Drop,
        TimeoutAction::Drop,TimeoutAction::Drop,TimeoutAction::Drop,TimeoutAction::Drop};
    bool skip_on_degrade = false;

    TimeoutAction operator[](TimingLimit limit) const { return actions.at(static_cast<std::size_t>(limit)); }
    TimeoutAction& operator[](TimingLimit limit) { return actions.at(static_cast<std::size_t>(limit)); }
    bool valid() const {
        for (std::size_t i=0; i<actions.size(); ++i)
            if (actions[i]>TimeoutAction::Stop ||
                (actions[i]==TimeoutAction::Warn && static_cast<TimingLimit>(i)!=TimingLimit::Budget))
                return false;
        return true;
    }
    bool operator==(const TimeoutPolicy& p) const {
        return actions==p.actions && skip_on_degrade==p.skip_on_degrade;
    }
};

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
    TimeoutPolicy timeout{};
    std::optional<Time> end_to_end_us{};  // Oldest transitive sample to completion.
    Time min_execution_us = 1; // Required remaining slot time at CPU callback entry.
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
    // Planned current-window outputs from another CPU domain. A live
    // publication must be observed separately before each first use.
    std::map<std::string, PriorOutput> remote{};

    bool applies_to(const std::string& graph_revision) const {
        if (!revision.empty()) return revision == graph_revision;
        return at == 0 && outputs.empty() && available.empty() && remote.empty();
    }
};

struct Graph {
    std::string revision;
    std::vector<Task> tasks;
    BoundaryState boundary{};
    CpuSchedule cpu{};
};

enum class Error {
    InvalidGraph, DuplicateId, DuplicateOrder, InvalidPort, UnknownProducer,
    TypeMismatch, Cycle, InvalidTime, Overflow, Deadline, Cutoff, NotVisible,
    MissingInput, Age, Skew, ClockEpoch, Calibration, InvalidInjection,
    Blocked, Invariant, Capacity, InvalidBoundary, PlanMismatch, ResourceConflict,
    InvalidSlack, InvalidProgram, WorkerUnavailable, CallbackFailed, MissedSlot, Budget, EndToEnd
};

struct Diagnostic {
    Error code;
    std::string task;
    std::string detail;
};

template<class T> using Result = std::variant<T, Diagnostic>;
}  // namespace andormu::edge
