#include "andormu/edge/state.hpp"

namespace andormu::edge {
Result<std::unique_ptr<StateStore>> StateStore::create(GpuExec& exec,Partitions partitions) {
    if (!exec.pool_ || exec.pool_->sealed() || exec.state_bound_ || !exec.entries_.empty())
        return Diagnostic{Error::InvalidProgram,{},"state registration requires an unused pooled Exec"};
    auto lane = exec.global_.inventory(exec.lane_);
    if (!lane || lane->state.isolated || lane->state.standby!=exec.pool_->standby() ||
        lane->reservations.empty() ||
        !(lane->reservations.front().grant.run==exec.pool_->spec().id.run))
        return Diagnostic{Error::PlanMismatch,exec.lane_,"state lane or pool identity"};
    auto store = std::unique_ptr<StateStore>(new StateStore(exec));
    std::map<std::string,bool> tasks;
    for (auto& [name,spec] : partitions) {
        const auto& seed = spec.initial;
        const auto n = spec.writers.size();
        if (name.empty() || seed.schema.empty() || !spec.max_bytes || seed.bytes.size()>spec.max_bytes ||
            n>UINT64_MAX-seed.next_tick || n>UINT64_MAX-seed.version)
            return Diagnostic{Error::InvalidBoundary,name,"state shape or counter range"};
        std::size_t previous = 0;
        for (const auto& id : spec.writers) {
            auto slot = exec.slots_.find(id);
            if (slot==exec.slots_.end() || slot->second->sequence<=previous ||
                !tasks.emplace(id,previous==0).second)
                return Diagnostic{Error::InvalidProgram,id,"missing, unordered or repeated state writer"};
            previous = slot->second->sequence;
        }
        auto& h = store->partitions_[name];
        h.spec = std::move(spec);
        h.records.resize(n);
    }
    exec.state_tasks_.swap(tasks);
    exec.state_bound_ = true;
    return store;
}

bool StateStore::drained() const {
    const auto report = exec_.global_.inventory(exec_.lane_);
    const auto stats = exec_.pool_->stats();
    return report && report->state.isolated && !report->state.standby &&
        report->state.released==report->reservations.size() && exec_.pool_->sealed() &&
        !exec_.pool_->exported() && !stats.holders && !stats.device_uses;
}

Checkpoint StateStore::checkpoint() const {
    Checkpoint result;
    for (const auto& [name,h] : partitions_) result.emplace(name,h.current());
    return result;
}
const StateCommit* StateStore::record(const std::string& name,std::uint64_t tick) const {
    auto it = partitions_.find(name);
    if (it==partitions_.end()) return nullptr;
    const auto& h = it->second;
    const auto first = h.spec.initial.next_tick;
    if (tick<first || tick-first>=h.count) return nullptr;
    return h.records[tick-first].get();
}
Publish StateStore::commit(const std::string& name,std::uint64_t tick,std::uint64_t parent,
                           const GpuTicket& ticket,StateBytes next,std::vector<Reader> readers) {
    if (const auto* prior = record(name,tick))
        return prior->ticket==ticket && parent==prior->value.version-1 &&
               prior->value.bytes==next && prior->readers==readers ? Publish::Duplicate : Publish::Conflict;
    auto it = partitions_.find(name);
    if (it==partitions_.end()) return Publish::Invalid;
    auto& h = it->second;
    const auto& current = h.current();
    if (tick!=current.next_tick || parent!=current.version) return Publish::Conflict;
    if (h.count==h.records.size() || h.spec.writers[h.count]!=ticket.grant.task ||
        next.size()>h.spec.max_bytes) return Publish::Invalid;
    auto* entry = exec_.match(ticket);
    if (!entry || entry->receipt.status!=GpuStatus::Completed) return Publish::Invalid;
    auto staged = std::make_unique<StateCommit>(StateCommit{
        ticket,{current.schema,parent+1,tick+1,std::move(next)},std::move(readers),0});
    const auto deadline = exec_.slots_.at(ticket.grant.task)->completion_limit();
    auto successor = h.count+1<h.records.size() ?
        exec_.state_tasks_.find(h.spec.writers[h.count+1]) : exec_.state_tasks_.end();
    // Serialize with isolation. The single writer keeps staged readers
    // private through persistence and the final clock and permit checks.
    auto& global = exec_.global_;
    auto& pool = *exec_.pool_;
    const auto& output = ticket.buffers.back();
    std::lock_guard lock(global.mutex_);
    if (pool.sealed() || global.lanes_.at(exec_.lane_).isolated) return Publish::Closed;
    auto at = global.sample();
    if (!at) return Publish::Closed;
    if (*at>deadline) return Publish::Expired;
    if (!pool.publish_impl(output,staged->readers,true))
        return pool.sealed() ? Publish::Closed : Publish::Invalid;
    at = global.sample();
    if (!at || *at>deadline || pool.sealed()) {
        pool.withdraw_publication(output.ref.slot);
        if (!pool.save() || !at || pool.sealed()) return Publish::Closed;
        return Publish::Expired;
    }
    staged->published = *at;
    h.records[h.count++] = std::move(staged);
    if (successor!=exec_.state_tasks_.end()) successor->second = true;
    return Publish::Committed;
}
}  // namespace andormu::edge
