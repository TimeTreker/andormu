#pragma once

#include "modes.hpp"
#include "state.hpp"

namespace andormu::edge {
class RetiredLane;
enum class Migration { Inherit, Reset };
struct ModeChange {
    std::uint64_t id;
    Time decide_before, boundary; // exclusive decision deadline, common logical tick
    Owner publisher;
    std::map<std::string,Migration> rules;
    TransitionBudget budget;
};
struct TransitionKey {
    std::uint64_t id, digest;
    RunId source, target;
    Time decide_before, boundary;
    bool operator==(const TransitionKey& k) const {
        return source==k.source && target==k.target &&
            std::tie(id,digest,decide_before,boundary)==std::tie(k.id,k.digest,k.decide_before,k.boundary);
    }
};
enum class Endpoint { Submission, Publication };
enum class Verdict { Commit, Abort };
struct Ruling {
    TransitionKey key;
    Verdict verdict;
};
using Arbiter = std::function<std::optional<Ruling>(const TransitionKey&)>;
enum class ModePhase { Prepared, Draining, Installing, Deciding, Committed, Active, Aborted, Isolated };

// One transition on the owning Exec thread. Both stores, their Execs and
// resources outlive this object. A lost decision never permits a local retry.
class ModeManager {
public:
    static Result<std::unique_ptr<ModeManager>> prepare(StateStore& source,StateStore& target,
                                                        ModeChange change,Arbiter arbiter);
    ModeManager(const ModeManager&) = delete;
    ModeManager& operator=(const ModeManager&) = delete;
    const TransitionKey& key() const { return key_; }
    ModePhase phase() const { return phase_; }
    std::optional<Verdict> decision() const { return decision_; }
    bool abort(); // before asking for a decision
    bool drain();
    bool reconcile();
    bool installed(const TransitionKey& key,Endpoint role,Owner owner);
    ModePhase decide();
    ModePhase activate();
private:
    friend class RetiredLane;
    static Result<std::unique_ptr<ModeManager>> prepare_impl(StateStore* live,const RetiredLane* retired,
        StateStore& target,ModeChange change,Arbiter arbiter);
    ModeManager(StateStore* source,StateStore& target,ModeChange change,Arbiter arbiter);
    bool loaded() const;
    bool target_ready() const;
    bool in_time();
    ModePhase close(ModePhase phase);
    StateStore* source_; // live only in Prepared and Draining, absent on recovery
    StateStore& target_;
    ModeChange change_;
    Arbiter arbiter_;
    TransitionKey key_{};
    struct Installation { Owner owner; bool ready = false; };
    std::map<std::uint64_t,Installation> submitters_;
    bool publisher_ready_ = false;
    ModePhase phase_ = ModePhase::Prepared;
    std::optional<Verdict> decision_;
};
}  // namespace andormu::edge
