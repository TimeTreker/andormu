#include "andormu/edge/checkpoint.hpp"
#include "hash.hpp"

namespace andormu::edge {
namespace {
using Phase = ModePhase;
void add_budget(detail::Hash& h,const TransitionBudget& b) {
    const auto& c = b.coverage;
    const auto& r = b.recovery;
    for (auto t : {b.horizon,b.allowed_gap,b.response_deadline,c.grants,c.clock,c.inputs,c.state,
                   c.device,c.valid_output}) h.add(t);
    for (auto v : {r.detect,r.isolate,r.drain,r.reconcile,r.activate,r.first_output,r.margin})
        h.optional(v);
    h.add(b.resources.size());
    for (const auto& [name,limit] : b.resources) {
        h.add(name); h.add(limit.limit); h.add(limit.initial); h.add(limit.retained);
    }
    h.add(b.demands.size());
    for (const auto& d : b.demands) {
        h.add(d.resource); h.add(d.units); h.add(d.start); h.optional(d.released_at);
    }
}
}  // namespace

ModeManager::ModeManager(StateStore* source,StateStore& target,ModeChange change,Arbiter arbiter)
    : source_(source),target_(target),change_(std::move(change)),arbiter_(std::move(arbiter)) {}

Result<std::unique_ptr<ModeManager>> ModeManager::prepare(
        StateStore& source,StateStore& target,ModeChange change,Arbiter arbiter) {
    return prepare_impl(&source,nullptr,target,std::move(change),std::move(arbiter));
}

Result<std::unique_ptr<ModeManager>> ModeManager::prepare_impl(
        StateStore* live,const RetiredLane* retired,StateStore& target,ModeChange change,Arbiter arbiter) {
    auto* old = live ? &live->exec_ : nullptr;
    auto& next = target.exec_;
    const auto from = old ? old->pool_->spec().id : retired->pool_;
    const auto& lane = old ? old->lane_ : retired->lane_;
    const auto to = next.pool_->spec().id;
    if (!change.id || !arbiter || !change.publisher.valid() || change.decide_before<=0 ||
        change.decide_before>change.boundary || lane!=next.lane_ ||
        (old && &old->global_==&next.global_) || from.run.epoch>=to.run.epoch ||
        (from.allocation==to.allocation && from.generation>=to.generation))
        return Diagnostic{Error::InvalidBoundary,{},"transition identity, generation or deadline"};
    auto budget = assess_transition(change.budget);
    if (auto* error = std::get_if<Diagnostic>(&budget)) return *error;
    if (!std::get<TransitionReport>(budget).fits)
        return Diagnostic{Error::Capacity,{},"transition budget exceeded or unbounded"};

    const bool reset = retired && retired->reset_only_;
    const auto count = live ? live->partitions_.size() :
        (reset ? target.partitions_.size() : retired->values_.size());
    if (change.rules.size()!=count || count!=target.partitions_.size())
        return Diagnostic{Error::InvalidBoundary,{},"incomplete migration table"};
    detail::Hash hash;
    hash.add(lane); hash.add(change.publisher.domain); hash.add(change.publisher.boot);
    add_budget(hash,change.budget);
    hash.add(change.rules.size());
    for (const auto& [name,rule] : change.rules) {
        const bool found = live ? live->partitions_.count(name) :
            (reset ? rule==Migration::Reset : retired->values_.count(name)!=0);
        if (!found || !target.partitions_.count(name) ||
            (rule!=Migration::Inherit && rule!=Migration::Reset))
            return Diagnostic{Error::InvalidBoundary,name,"unknown migration rule or partition"};
        if (retired && rule==Migration::Inherit &&
            !(retired->values_.at(name)==target.partitions_.at(name).spec.initial))
            return Diagnostic{Error::InvalidBoundary,name,"retired state mismatch"};
        hash.add(name); hash.add(static_cast<std::uint64_t>(rule));
    }
    auto manager = std::unique_ptr<ModeManager>(
        new ModeManager(live,target,std::move(change),std::move(arbiter)));
    const auto& spec = manager->change_;
    if (!manager->loaded())
        return Diagnostic{Error::WorkerUnavailable,next.lane_,"standby backend or program unavailable"};
    std::unique_lock<std::mutex> source_lock;
    std::unique_lock target_lock(next.global_.mutex_,std::defer_lock);
    if (old) {
        source_lock = std::unique_lock(old->global_.mutex_,std::defer_lock);
        std::lock(source_lock,target_lock);
    } else {
        target_lock.lock();
        hash.add(reset ? "reset-v1" : "retired-v1"); hash.add(retired->digest_);
    }
    auto* before = old ? &old->global_.lanes_.at(lane) : nullptr;
    auto& after = next.global_.lanes_.at(next.lane_);
    const auto last = before ? before->last_transition : retired->last_transition_;
    if ((before && (before->standby || before->transitioning)) || after.transitioning ||
        spec.id<=last || !manager->target_ready())
        return Diagnostic{Error::ResourceConflict,lane,"stale, busy or invalid standby"};
    for (const auto* store : {live,&target}) {
        if (!store) continue;
        const auto& exec = store->exec_;
        const auto& pool = exec.pool_->spec();
        hash.add(pool.id.allocation); hash.add(pool.id.generation);
        hash.add(pool.slots); hash.add(pool.slot_bytes); hash.add(pool.readers_per_slot);
        hash.add(fingerprint(exec.global_.plan()));
        hash.add(exec.slots_.size());
        for (const auto& [id,reservation] : exec.global_.reservations_) {
            const auto& g = reservation.grant;
            if (g.lane!=exec.lane_) continue;
            hash.add(id); hash.add(g.owner.domain); hash.add(g.owner.boot);
            hash.add(g.earliest); hash.add(g.latest); hash.add(g.expires); hash.add(g.tail);
            if (store==&target) manager->submitters_.emplace(g.owner.domain,Installation{g.owner});
        }
        for (const auto& [name,h] : store->partitions_) {
            const auto& v = h.spec.initial;
            hash.add(name); hash.add(v.schema); hash.add(v.version); hash.add(v.next_tick);
            hash.add(v.bytes.size());
            for (const auto byte : v.bytes) hash.byte(byte);
            hash.add(h.spec.max_bytes); hash.add(h.spec.writers.size());
            for (const auto& writer : h.spec.writers) hash.add(writer);
        }
    }
    auto known = manager->submitters_.find(spec.publisher.domain);
    if (known!=manager->submitters_.end() && !(known->second.owner==spec.publisher))
        return Diagnostic{Error::InvalidProgram,{},"conflicting publisher boot"};
    auto at = next.global_.sample();
    if (!at || *at>=spec.decide_before)
        return Diagnostic{Error::InvalidTime,{},"missed decision window"};
    manager->key_ = {spec.id,hash.value,from.run,to.run,spec.decide_before,spec.boundary};
    if (before) {
        before->last_transition = spec.id;
        before->transitioning = true;
    } else {
        manager->phase_ = Phase::Installing;
    }
    after.transitioning = true;
    return manager;
}

// Backend callbacks must run outside scheduler locks. Access to the Exec
// and backend registry is serialized on the owning thread.
bool ModeManager::loaded() const {
    const auto& e = target_.exec_;
    try {
        for (const auto& [id,r] : e.global_.reservations_) {
            const auto it = e.backends_.find(r.grant.owner.domain);
            if (it==e.backends_.end() || !(it->second.first==r.grant.owner) ||
                !it->second.second->supports(id) ||
                (e.state_tasks_.count(id) && !it->second.second->supports_pool(*e.pool_))) return false;
        }
    } catch (...) {
        return false;
    }
    return true;
}
// Called with the target scheduler locked. Only the managed lane can open.
bool ModeManager::target_ready() const {
    const auto& e = target_.exec_;
    const auto& lane = e.global_.lanes_.at(e.lane_);
    if (!lane.standby || lane.isolated || e.pool_->sealed() || !e.pool_->standby() ||
        !e.entries_.empty() || e.global_.lanes_.size()!=1) return false;
    for (const auto& [id,r] : e.global_.reservations_)
        if (r.stage!=Stage::Granted || r.grant.earliest<change_.boundary) return false;
    return true;
}
bool ModeManager::in_time() {
    if (!loaded()) return false;
    auto& global = target_.exec_.global_;
    std::lock_guard lock(global.mutex_);
    auto at = global.sample();
    return at && *at<key_.decide_before && target_ready();
}
ModePhase ModeManager::close(Phase phase) {
    target_.exec_.seal();
    return phase_ = phase;
}
bool ModeManager::abort() {
    if (phase_==Phase::Aborted) return true;
    if (phase_!=Phase::Prepared && phase_!=Phase::Draining && phase_!=Phase::Installing) return false;
    if (phase_==Phase::Prepared) {
        auto& old = source_->exec_;
        std::lock_guard lock(old.global_.mutex_);
        old.global_.lanes_.at(old.lane_).transitioning = false;
    }
    decision_ = Verdict::Abort;
    close(Phase::Aborted);
    return true;
}
bool ModeManager::drain() {
    if (phase_==Phase::Draining) return true;
    if (phase_!=Phase::Prepared) return false;
    if (!in_time()) { abort(); return false; }
    phase_ = Phase::Draining;
    if (!source_->exec_.seal()) { close(Phase::Isolated); return false; }
    return true;
}
bool ModeManager::reconcile() {
    if (phase_==Phase::Installing) return true;
    if (phase_!=Phase::Draining) return false;
    if (!in_time()) { abort(); return false; }
    if (!source_->drained()) return false;
    for (const auto& [name,rule] : change_.rules) {
        if (rule==Migration::Inherit &&
            !(source_->partitions_.at(name).current()==target_.partitions_.at(name).spec.initial)) {
            close(Phase::Isolated);
            return false;
        }
    }
    phase_ = Phase::Installing;
    return true;
}
bool ModeManager::installed(const TransitionKey& key,Endpoint role,Owner owner) {
    if ((phase_!=Phase::Installing && phase_!=Phase::Committed) || key.id!=key_.id) return false;
    if (!(key==key_)) { close(Phase::Isolated); return false; }
    if (role==Endpoint::Publication && owner==change_.publisher) {
        publisher_ready_ = true;
        return true;
    }
    if (role!=Endpoint::Submission) return false;
    auto it = submitters_.find(owner.domain);
    if (it==submitters_.end() || !(it->second.owner==owner)) return false;
    it->second.ready = true;
    return true;
}
ModePhase ModeManager::decide() {
    if (phase_!=Phase::Installing) return phase_;
    if (!in_time()) { abort(); return phase_; }
    if (!publisher_ready_) return phase_;
    for (const auto& item : submitters_) if (!item.second.ready) return phase_;
    phase_ = Phase::Deciding;
    std::optional<Ruling> result;
    try {
        result = arbiter_(key_);
    } catch (...) {
        return close(Phase::Isolated);
    }
    if (!result || !(result->key==key_) ||
        (result->verdict!=Verdict::Commit && result->verdict!=Verdict::Abort))
        return close(Phase::Isolated);
    decision_ = result->verdict;
    if (*decision_==Verdict::Abort) return close(Phase::Aborted);
    if (!in_time()) return close(Phase::Isolated);
    return phase_ = Phase::Committed;
}
ModePhase ModeManager::activate() {
    if (phase_!=Phase::Committed) return phase_;
    if (!loaded()) return close(Phase::Isolated);
    auto& e = target_.exec_;
    {
        std::lock_guard lock(e.global_.mutex_);
        const auto at = e.global_.sample();
        if (at && target_ready()) {
            if (*at<key_.boundary) return phase_;
            if (*at==key_.boundary) {
                auto& lane = e.global_.lanes_.at(e.lane_);
                e.pool_->standby_ = lane.standby = lane.transitioning = false;
                return phase_ = Phase::Active;
            }
        }
    }
    return close(Phase::Isolated);
}
}  // namespace andormu::edge
