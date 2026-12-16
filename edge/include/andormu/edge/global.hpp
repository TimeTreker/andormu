#pragma once

#include "permit.hpp"
#include "timeline.hpp"
#include <functional>
#include <memory>
#include <mutex>

namespace andormu::edge {
namespace detail { class GpuLog; }
// Supply an explicit lease per occurrence on each managed lane.
struct Lease {
    Owner owner;
    Time expires; // exclusive
};
struct Grant {
    RunId run;
    std::uint64_t digest;
    Owner owner;
    std::string task, lane;
    std::size_t generation; // unique in this run, plan and lane, predecessor = generation-1
    Time earliest, latest, expires, tail;
    bool operator==(const Grant& g) const;
};
enum class Stage { Granted, Submitting, Submitted, Completed, Cancelled, Unknown, Drained };
struct Reservation {
    Grant grant;
    Stage stage = Stage::Granted;
    std::optional<Time> consumed{}, completed{};
};
enum class Decision { Started, Early, Blocked, Expired, Closed, Stale, Isolated };
struct LaneState {
    std::size_t released;
    bool isolated;
    bool standby = false;
};
struct LaneReport {
    LaneState state;
    std::vector<Reservation> reservations; // in generation order, from one locked cut
};

// One non-copyable authority per deployment. Only the controlled Exec may
// report submission or completion. All transitions serialize with cancellation.
class GlobalScheduler {
public:
    using Clock = std::function<Time()>; // monotonic session us, synchronous, no reentry
    static Result<std::unique_ptr<GlobalScheduler>> create(
        RunId run, const Graph& graph, Plan plan, const std::map<std::string,Lease>& leases,
        Clock clock,StartMode start=StartMode::Active,Permit permit={});

    const Plan& plan() const { return plan_; }
    std::optional<Reservation> lookup(const std::string& task) const;
    std::optional<LaneState> lane(const std::string& name) const;
    // A journaled lane accepts handoff and completion only through its
    // bound GpuExec. Cancellation and isolation remain available here.
    Decision consume(const Grant& grant);
    bool cancel(const Grant& grant);
    bool cancelled(const Grant& grant) const;
    bool submitted(const Grant& grant);
    bool complete(const Grant& grant);
    bool unknown(const Grant& grant);
    bool isolate(const std::string& lane);
    // Permanently close admission and cancel all unused grants in one transition.
    bool seal(const std::string& lane);
    std::optional<LaneReport> inventory(const std::string& lane) const;

private:
    friend class GpuRecovery;
    friend class GpuExec;
    friend class StateStore;
    friend class ModeManager;
    friend class RetiredLane;
    bool retire_unknown(const Grant& grant); // verified terminal drain, no successful output
    struct Lane {
        explicit Lane(std::size_t count) : timeline(count) {}
        Timeline timeline;
        bool isolated = false;
        bool standby = false;
        bool transitioning = false;
        std::uint64_t last_transition = 0;
        std::shared_ptr<detail::GpuLog> journal;
    };
    GlobalScheduler(Plan plan,Clock clock) : plan_(std::move(plan)),clock_(std::move(clock)) {}
    Reservation* match(const Grant& grant);
    Decision consume_bound(const Grant& grant,const detail::GpuLog* journal);
    bool submitted_bound(const Grant& grant,const detail::GpuLog* journal);
    bool complete_bound(const Grant& grant,const detail::GpuLog* journal);
    bool bound(const std::string& lane,const detail::GpuLog* journal) const;
    bool still_current(const Grant& grant);
    PermitState refresh_locked() const;
    std::optional<Time> sample();

    Plan plan_;
    Clock clock_;
    mutable std::mutex mutex_;
    Permit permit_;
    // Any observer can be first to detect expiry. Apply the whole cut
    // once under the same lock used to consume grants and commit results.
    mutable bool revoked_ = false;
    mutable std::map<std::string,Reservation> reservations_;
    mutable std::map<std::string,Lane> lanes_;
    Time last_ = 0;
};
}  // namespace andormu::edge
