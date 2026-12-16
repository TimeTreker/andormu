#include "andormu/edge/global.hpp"
#include "andormu/edge/validator.hpp"

#include <algorithm>
#include <chrono>
#ifdef __linux__
#include <unistd.h>
#endif

namespace andormu::edge {
PermitState RunPermit::state() const {
#ifdef __linux__
    if (getpid()!=owner_) return PermitState::Revoked;
#endif
    using namespace std::chrono;
    auto deadline = window_->until.load();
    while (deadline>0) {
        const auto at = duration_cast<microseconds>(steady_clock::now().time_since_epoch()).count();
        if (at<deadline) return at<window_->from ? PermitState::Waiting : PermitState::Active;
        if (window_->until.compare_exchange_strong(deadline,-1)) return PermitState::Revoked;
    }
    return deadline==0 ? PermitState::Waiting : PermitState::Revoked;
}

bool Grant::operator==(const Grant& g) const {
    return run == g.run && owner == g.owner &&
        std::tie(digest,task,lane,generation,earliest,latest,expires,tail) ==
        std::tie(g.digest,g.task,g.lane,g.generation,g.earliest,g.latest,g.expires,g.tail);
}

Result<std::unique_ptr<GlobalScheduler>> GlobalScheduler::create(
        RunId run,const Graph& graph,Plan plan,const std::map<std::string,Lease>& leases,
        Clock clock,StartMode start,Permit permit) {
    if (!run.valid() || (permit && !(permit->run()==run)) || leases.empty() || !clock ||
        (start!=StartMode::Active && start!=StartMode::Standby))
        return Diagnostic{Error::InvalidProgram,{},"run, leases or clock"};
    if (auto error = validate(graph,plan)) return *error;
    const auto digest = fingerprint(plan);
    auto scheduler = std::unique_ptr<GlobalScheduler>(
        new GlobalScheduler(std::move(plan),std::move(clock)));
    scheduler->permit_ = std::move(permit);
    const auto& slots = scheduler->plan_.slots();
    std::map<std::string,std::size_t> counts;
    std::map<std::string,Time> next,finish_by;
    std::map<std::uint64_t,std::uint64_t> boots;

    // Keep the original freeze points. Local latest starts cannot all use
    // the same slack. A lease covers the whole tail of its last legal start.
    for (const auto& slot : slots) {
        if (leases.count(slot.task.id)) ++counts[slot.task.lane];
        for (const auto& b : slot.task.inputs) {
            const auto bound = (b.timing ? b.timing->cutoff-b.timing->guard : slot.start)
                               - b.transfer;
            auto [it,inserted] = finish_by.emplace(b.producer,bound);
            if (!inserted) it->second = std::min(it->second,bound);
        }
    }
    for (auto it=slots.rbegin(); it!=slots.rend(); ++it) {
        const auto& t = it->task;
        if (!counts.count(t.lane)) continue;
        const auto entry = leases.find(t.id);
        if (entry == leases.end())
            return Diagnostic{Error::ResourceConflict,t.id,"partially managed lane"};
        const auto& lease = entry->second;
        auto [boot,inserted] = boots.emplace(lease.owner.domain,lease.owner.boot);
        if (!lease.owner.valid() || (!inserted && boot->second != lease.owner.boot))
            return Diagnostic{Error::InvalidProgram,t.id,"invalid or inconsistent owner"};
        if (lease.expires <= it->start)
            return Diagnostic{Error::InvalidTime,t.id,"no legal submission time"};
        Time latest = it->latest_start;
        if (next.count(t.lane)) latest = std::min(latest,next.at(t.lane)-t.budget);
        if (finish_by.count(t.id)) latest = std::min(latest,finish_by.at(t.id)-t.budget);
        if (latest < it->start)
            return Diagnostic{Error::ResourceConflict,t.id,"empty grant window"};
        // latest_start <= deadline - budget, independently checked by validate.
        const Time tail = std::min(latest,lease.expires-1)+t.budget;
        Grant grant{run,digest,lease.owner,t.id,t.lane,it->sequence,it->start,latest,
                    lease.expires,tail};
        scheduler->reservations_.emplace(t.id,Reservation{std::move(grant)});
        next[t.lane] = it->start;
    }
    if (scheduler->reservations_.size() != leases.size())
        return Diagnostic{Error::InvalidProgram,{},"lease for unknown task"};
    for (const auto& [name,n] : counts)
        scheduler->lanes_.try_emplace(name,n).first->second.standby = start==StartMode::Standby;
    return scheduler;
}

PermitState GlobalScheduler::refresh_locked() const {
    if (!permit_) return PermitState::Active;
    if (revoked_) return PermitState::Revoked;
    const auto state = permit_->state();
    if (state!=PermitState::Revoked) return state;
    revoked_ = true;
    for (auto& item : lanes_) item.second.isolated = true;
    for (auto& item : reservations_) {
        auto& r = item.second;
        if (r.stage==Stage::Granted) {
            auto& lane = lanes_.at(r.grant.lane);
            if (lane.timeline.cancel(r.grant.generation)) r.stage = Stage::Cancelled;
        } else if (r.stage==Stage::Submitting || r.stage==Stage::Submitted) {
            r.stage = Stage::Unknown;
        }
    }
    return state;
}

std::optional<Reservation> GlobalScheduler::lookup(const std::string& task) const {
    std::lock_guard lock(mutex_);
    refresh_locked();
    const auto it = reservations_.find(task);
    if (it == reservations_.end()) return {};
    return it->second;
}
std::optional<LaneState> GlobalScheduler::lane(const std::string& name) const {
    std::lock_guard lock(mutex_);
    refresh_locked();
    auto it = lanes_.find(name);
    if (it == lanes_.end()) return {};
    return LaneState{it->second.timeline.released(),it->second.isolated,it->second.standby};
}
Reservation* GlobalScheduler::match(const Grant& g) {
    refresh_locked();
    auto it = reservations_.find(g.task);
    if (it == reservations_.end() || !(it->second.grant == g)) return nullptr;
    return &it->second;
}
std::optional<Time> GlobalScheduler::sample() {
    try {
        const auto at = clock_();
        if (at >= last_) return last_ = at;
    } catch (...) {
        // A failed clock cannot support any new grants.
    }
    for (auto& item : lanes_) item.second.isolated = true;
    return {};
}

Decision GlobalScheduler::consume(const Grant& g) {
    return consume_bound(g,nullptr);
}
bool GlobalScheduler::bound(const std::string& name,const detail::GpuLog* journal) const {
    std::lock_guard lock(mutex_);
    auto it = lanes_.find(name);
    return it!=lanes_.end() && it->second.journal.get()==journal;
}
bool GlobalScheduler::still_current(const Grant& g) {
    std::lock_guard lock(mutex_);
    auto* r = match(g);
    if (!r || r->stage!=Stage::Submitting || lanes_.at(g.lane).isolated) return false;
    const auto at = sample();
    return at && *at<=g.latest && *at<g.expires && refresh_locked()==PermitState::Active;
}
Decision GlobalScheduler::consume_bound(const Grant& g,const detail::GpuLog* journal) {
    std::lock_guard lock(mutex_);
    auto* r = match(g);
    if (!r) return Decision::Stale;
    if (r->stage != Stage::Granted) return Decision::Closed;
    auto& lane = lanes_.at(g.lane);
    if (lane.journal.get()!=journal) return Decision::Isolated;
    if (lane.isolated) return Decision::Isolated;
    if (lane.standby || refresh_locked()==PermitState::Waiting) return Decision::Blocked;
    if (revoked_) return Decision::Isolated;
    auto at = sample();
    if (!at) return Decision::Isolated;
    const auto permission = refresh_locked();
    if (permission==PermitState::Waiting) return Decision::Blocked;
    if (permission==PermitState::Revoked) return Decision::Isolated;
    if (*at < g.earliest) return Decision::Early;
    if (*at > g.latest || *at >= g.expires) {
        lane.timeline.cancel(g.generation);
        r->stage = Stage::Cancelled;
        return Decision::Expired;
    }
    if (!lane.timeline.start(g.generation)) return Decision::Blocked;
    r->stage = Stage::Submitting;
    r->consumed = *at;
    return Decision::Started;
}
bool GlobalScheduler::cancel(const Grant& g) {
    std::lock_guard lock(mutex_);
    auto* r = match(g);
    if (!r || r->stage != Stage::Granted ||
        !lanes_.at(g.lane).timeline.cancel(g.generation)) return false;
    r->stage = Stage::Cancelled;
    return true;
}
bool GlobalScheduler::cancelled(const Grant& g) const {
    std::lock_guard lock(mutex_);
    refresh_locked();
    auto it = reservations_.find(g.task);
    return it != reservations_.end() && it->second.grant == g &&
           it->second.stage == Stage::Cancelled;
}
bool GlobalScheduler::submitted(const Grant& g) {
    return submitted_bound(g,nullptr);
}
bool GlobalScheduler::submitted_bound(const Grant& g,const detail::GpuLog* journal) {
    std::lock_guard lock(mutex_);
    auto* r = match(g);
    if (!r || r->stage != Stage::Submitting || lanes_.at(g.lane).journal.get()!=journal) return false;
    r->stage = Stage::Submitted;
    return true;
}
bool GlobalScheduler::complete(const Grant& g) {
    return complete_bound(g,nullptr);
}
bool GlobalScheduler::complete_bound(const Grant& g,const detail::GpuLog* journal) {
    std::lock_guard lock(mutex_);
    auto* r = match(g);
    if (!r || r->stage != Stage::Submitted || lanes_.at(g.lane).journal.get()!=journal) return false;
    const auto at = sample();
    if (!at || refresh_locked()!=PermitState::Active ||
        !lanes_.at(g.lane).timeline.complete(g.generation)) return false;
    r->stage = Stage::Completed;
    r->completed = *at;
    return true;
}
bool GlobalScheduler::unknown(const Grant& g) {
    std::lock_guard lock(mutex_);
    auto* r = match(g);
    if (!r || (r->stage != Stage::Submitting && r->stage != Stage::Submitted)) return false;
    r->stage = Stage::Unknown;
    lanes_.at(g.lane).isolated = true;
    return true;
}
bool GlobalScheduler::retire_unknown(const Grant& g) {
    std::lock_guard lock(mutex_);
    auto* r = match(g);
    if (!r || r->stage != Stage::Unknown) return false;
    auto& lane = lanes_.at(g.lane);
    if (!lane.isolated || !lane.timeline.complete(g.generation)) return false;
    r->stage = Stage::Drained;
    return true;
}
bool GlobalScheduler::isolate(const std::string& name) {
    std::lock_guard lock(mutex_);
    auto it = lanes_.find(name);
    if (it == lanes_.end()) return false;
    it->second.isolated = true;
    return true;
}
bool GlobalScheduler::seal(const std::string& name) {
    std::lock_guard lock(mutex_);
    refresh_locked();
    auto it = lanes_.find(name);
    if (it == lanes_.end()) return false;
    auto& lane = it->second;
    lane.isolated = true;
    for (auto& item : reservations_) {
        auto& r = item.second;
        if (r.grant.lane != name || r.stage != Stage::Granted) continue;
        if (!lane.timeline.cancel(r.grant.generation)) return false;
        r.stage = Stage::Cancelled;
    }
    return true;
}
std::optional<LaneReport> GlobalScheduler::inventory(const std::string& name) const {
    std::lock_guard lock(mutex_);
    refresh_locked();
    auto it = lanes_.find(name);
    if (it == lanes_.end()) return {};
    LaneReport report{{it->second.timeline.released(),it->second.isolated,it->second.standby},{}};
    for (const auto& slot : plan_.slots())
        if (slot.task.lane == name)
            report.reservations.push_back(reservations_.at(slot.task.id));
    return report;
}
}  // namespace andormu::edge
