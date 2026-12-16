#include "andormu/edge/gpu.hpp"
#ifdef __linux__
#include "gpu_log.hpp"
#endif
#include <algorithm>
#include <limits>

namespace andormu::edge {
namespace {
bool same(const Snapshot& a,const Snapshot& b) {
    if (a.inputs.size() != b.inputs.size()) return false;
    for (std::size_t i=0; i<a.inputs.size(); ++i) {
        const auto& x = a.inputs[i];
        const auto& y = b.inputs[i];
        if (std::tie(x.port,x.producer,x.registered,x.stamp.sampled,x.stamp.clock_epoch,
                     x.stamp.calibration) !=
            std::tie(y.port,y.producer,y.registered,y.stamp.sampled,y.stamp.clock_epoch,
                     y.stamp.calibration)) return false;
    }
    return true;
}
}  // namespace

GpuExec::GpuExec(GlobalScheduler& global,Owner owner,std::string lane,GpuBackend& backend,
                 BufferPool* pool)
    : global_(global),lane_(std::move(lane)),pool_(pool) {
    bind_peer(owner,backend);
    for (const auto& slot : global.plan().slots())
        if (slot.task.lane == lane_) slots_.emplace(slot.task.id,&slot);
}
GpuExec::~GpuExec() {
    // Once the receipt table is gone no future query can prove completion.
    for (auto& item : entries_) {
        auto& e = item.second;
        if (e.receipt.status == GpuStatus::Accepted &&
            cancel(e.receipt.ticket) != GpuStatus::Cancelled) quarantine(e);
        if (e.receipt.status == GpuStatus::Submitted) quarantine(e);
    }
}

bool GpuExec::bind_peer(Owner peer,GpuBackend& backend) {
    return entries_.empty() && peer.valid() &&
        global_.bound(lane_,pool_ ? pool_->journal_.get() : nullptr) &&
        (!pool_ || (!pool_->sealed() && pool_->permit_==global_.permit_)) &&
        backends_.emplace(peer.domain,std::make_pair(peer,&backend)).second;
}
PermitState GpuExec::check_supervision() {
    if (revoked_) return PermitState::Revoked;
    if (pool_ && pool_->permit_!=global_.permit_) return PermitState::Revoked;
    const auto state = global_.permit_ ? global_.permit_->state() : PermitState::Active;
    if (state!=PermitState::Revoked) return state;
    revoked_ = true;
    global_.seal(lane_);
    if (pool_) pool_->seal();
    for (auto& item : entries_) {
        auto& entry = item.second;
        if (entry.receipt.status==GpuStatus::Accepted) {
            if (global_.cancelled(entry.receipt.ticket.grant)) finish(entry,GpuStatus::Cancelled);
            else quarantine(entry);
        } else if (entry.receipt.status==GpuStatus::Submitted) quarantine(entry);
    }
    return state;
}
bool GpuExec::seal() {
    if (pool_ && pool_->permit_!=global_.permit_) return false;
    check_supervision();
    if (!global_.seal(lane_)) return false;
    if (pool_) pool_->seal();
    for (auto& item : entries_) {
        auto& e = item.second;
        if (e.receipt.status == GpuStatus::Accepted &&
            cancel(e.receipt.ticket) != GpuStatus::Cancelled) return false;
    }
    return true;
}
bool GpuExec::valid_bindings(const GpuTicket& t,const Snapshot& snapshot,
                             const GpuBackend& backend) const {
    const auto inputs = snapshot.inputs.size();
    if (!t.buffers.empty()) {
        if (!pool_ || !(pool_->spec().id.run == t.grant.run) || !backend.supports_pool(*pool_) ||
            t.buffers.size() < inputs || t.buffers.size() > inputs+1) return false;
        for (std::size_t i=0; i<t.buffers.size(); ++i) {
            const auto& use = t.buffers[i];
            if (!(use.holder.owner == t.grant.owner) || !pool_->accessible(use) ||
                (use.holder.delivery != 0) != (i < inputs)) return false;
            for (std::size_t j=0; j<i; ++j) if (t.buffers[j] == use) return false;
        }
    }
    for (std::size_t i=0; i<inputs; ++i) {
        auto prior = entries_.find(snapshot.inputs[i].producer);
        if (prior == entries_.end()) continue;
        const auto& buffers = prior->second.receipt.ticket.buffers;
        const bool produced = !buffers.empty() && !buffers.back().holder.delivery;
        if (produced && t.buffers.empty()) return false;
        if (!produced && !t.buffers.empty()) return false;
        if (produced && !(buffers.back().ref == t.buffers[i].ref)) return false;
    }
    return true;
}

GpuStatus GpuExec::accept(const GpuTicket& ticket,std::vector<Arrival> inputs) {
    const auto permission = check_supervision();
    if (permission==PermitState::Waiting) return GpuStatus::Blocked;
    const auto& g = ticket.grant;
    const auto slot = slots_.find(g.task);
    const auto target = backends_.find(g.owner.domain);
    if (slot == slots_.end() || target == backends_.end() || !(target->second.first == g.owner) ||
        !ticket.attempt || !ticket.dispatch)
        return GpuStatus::Invalid;
    auto& backend = *target->second.second;
    auto frozen = resolve(slot->second->task,slot->second->start,std::move(inputs));
    auto* snapshot = std::get_if<Snapshot>(&frozen);
    const auto end = slot->second->end_to_end_deadline;
    if (snapshot && end && snapshot->origin.sampled!=*end-*slot->second->task.end_to_end_us)
        return GpuStatus::Invalid;
    auto prior = entries_.find(g.task);
    if (prior != entries_.end()) {
        const auto& e = prior->second;
        if (!(e.receipt.ticket == ticket) || !snapshot || !same(e.snapshot,*snapshot))
            return GpuStatus::Conflict;
        return e.receipt.status;
    }
    if (dispatches_.count(ticket.dispatch)) return GpuStatus::Conflict;
    if (!global_.bound(lane_,pool_ ? pool_->journal_.get() : nullptr)) return GpuStatus::Invalid;
#ifdef __linux__
    if (pool_ && pool_->journal_ && !pool_->journal_->can_accept(ticket)) return GpuStatus::Conflict;
#endif
    if (permission==PermitState::Revoked) return GpuStatus::Isolated;
    if (pool_ && pool_->sealed()) return GpuStatus::Isolated;
    const auto lane = global_.lane(lane_);
    if (!lane) return GpuStatus::Invalid;
    if ((pool_ && pool_->standby()) || lane->standby) return GpuStatus::Blocked;
    const auto state = state_tasks_.find(g.task);
    if (state!=state_tasks_.end()) {
        if (!state->second) return GpuStatus::Blocked;
        if (ticket.buffers.empty() || ticket.buffers.back().holder.delivery) return GpuStatus::Invalid;
    }
    auto r = global_.lookup(g.task);
    if (!snapshot || !r || !(r->grant == g) || r->stage != Stage::Granted ||
        !backend.supports(g.task) || !valid_bindings(ticket,*snapshot,backend) ||
        !backend.accepts(ticket,*snapshot)) return GpuStatus::Invalid;
    // For producers in this submission domain, validate the actual completion
    // and lineage as well as the planned binding. Registration cannot be backdated.
    for (std::size_t i=0; i<snapshot->inputs.size(); ++i) {
        const auto& a = snapshot->inputs[i];
        if (!slots_.count(a.producer)) continue;
        const auto producer = entries_.find(a.producer);
        if (producer == entries_.end() ||
            producer->second.receipt.status != GpuStatus::Completed) return GpuStatus::Invalid;
        const auto& origin = producer->second.snapshot.origin;
        const auto finished = *producer->second.receipt.completed;
        const auto transfer = slot->second->task.inputs[i].transfer;
        if (finished > std::numeric_limits<Time>::max()-transfer ||
            a.registered < finished+transfer || a.stamp.sampled != origin.sampled ||
            a.stamp.clock_epoch != origin.clock_epoch || a.stamp.calibration != origin.calibration)
            return GpuStatus::Invalid;
    }
    if (lane->isolated) return GpuStatus::Isolated;
    // Allocate before pinning. No reference can be returned while queued.
    Entry entry{{ticket,GpuStatus::Accepted},std::move(*snapshot),{},&backend};
    entry.pins.reserve(ticket.buffers.size());
    auto& stored = entries_.emplace(g.task,std::move(entry)).first->second;
    try {
        dispatches_.emplace(ticket.dispatch,g.task);
    } catch (...) {
        // A retry must never observe an Accepted command without its pins.
        entries_.erase(g.task);
        throw;
    }
    for (const auto& use : ticket.buffers) {
        auto pin = pool_->begin_impl(use);
        if (!pin) {
            for (const auto& held : stored.pins) pool_->end_impl(held,AccessEnd::Complete);
            dispatches_.erase(ticket.dispatch);
            entries_.erase(g.task);
            return GpuStatus::Invalid;
        }
        stored.pins.push_back(*pin);
    }
    // An output bound to a state update can only be published by its store.
    if (state!=state_tasks_.end()) pool_->slots_[ticket.buffers.back().ref.slot].linked = true;
    if (!record(stored)) return finish(stored,GpuStatus::Isolated);
    // The witness can block while the Master revokes this run. Apply the
    // decision to the entire queue before returning the stored receipt.
    check_supervision();
    return stored.receipt.status;
}

bool GpuExec::record(const Entry& entry) {
#ifdef __linux__
    if (pool_ && pool_->journal_ && !pool_->journal_->record(entry.receipt,entry.pins,*pool_)) {
        pool_->seal();
        global_.seal(lane_);
        return false;
    }
#endif
    return true;
}

GpuExec::Entry* GpuExec::match(const GpuTicket& ticket) {
    auto it = entries_.find(ticket.grant.task);
    if (it == entries_.end() || !(it->second.receipt.ticket == ticket)) return nullptr;
    return &it->second;
}
std::optional<GpuReceipt> GpuExec::receipt(const GpuTicket& ticket) const {
    auto it = entries_.find(ticket.grant.task);
    if (it == entries_.end() || !(it->second.receipt.ticket == ticket)) return {};
    return it->second.receipt;
}
GpuStatus GpuExec::quarantine(Entry& e) {
    const auto& g = e.receipt.ticket.grant;
    if (!global_.unknown(g)) global_.isolate(g.lane);
    return finish(e,GpuStatus::Unknown);
}
bool GpuExec::retire_unknown(Entry& e) {
    if ((pool_ && !pool_->sealed()) || (!pool_ && !e.pins.empty()) ||
        e.receipt.status != GpuStatus::Unknown || e.pins.size() != e.receipt.ticket.buffers.size())
        return false;
    // Check every token before retiring any. A replacement hold cannot be
    // discharged by an old drain receipt, even if the address is unchanged.
    const auto held = pool_ ? pool_->inventory() : std::vector<HeldBuffer>{};
    for (const auto& pin : e.pins) {
        if (std::none_of(held.begin(),held.end(),[&](const HeldBuffer& h) {
            return h.use == pin.use && h.lost && h.active == pin.serial;
        })) return false;
    }
    if (!global_.retire_unknown(e.receipt.ticket.grant)) return false;
    for (const auto& pin : e.pins) {
        pool_->end_impl(pin,AccessEnd::Failed);
        pool_->recover_impl(pin.use,true,true);
    }
    e.pins.clear();
    e.receipt.status = GpuStatus::Drained;
    return record(e);
}
GpuStatus GpuExec::finish(Entry& e,GpuStatus status) {
    const auto outcome = status == GpuStatus::Unknown ? AccessEnd::Unknown :
        status == GpuStatus::Completed ? AccessEnd::Complete : AccessEnd::Failed;
    for (const auto& pin : e.pins) pool_->end_impl(pin,outcome);
    e.receipt.status = status;
    if (!record(e) && status!=GpuStatus::Unknown) e.receipt.status = GpuStatus::Isolated;
    if (status != GpuStatus::Unknown) e.pins.clear();
    // Preserve the confirmed completion time and released device pins.
    // A revoked run cannot deliver a successful result, even if the
    // completion was already durable when the witness replied.
    if (check_supervision()==PermitState::Revoked && e.receipt.status==GpuStatus::Completed) {
        e.receipt.status = GpuStatus::Isolated;
        record(e);
    }
    return e.receipt.status;
}
GpuStatus GpuExec::cancel(const GpuTicket& ticket) {
    check_supervision();
    auto* e = match(ticket);
    if (!e) return GpuStatus::Invalid;
    auto& state = e->receipt.status;
    if (state == GpuStatus::Accepted &&
        (global_.cancel(ticket.grant) || global_.cancelled(ticket.grant)))
        return finish(*e,GpuStatus::Cancelled);
    return state;
}
GpuStatus GpuExec::submit(const GpuTicket& ticket) {
    check_supervision();
    auto* e = match(ticket);
    if (!e) return GpuStatus::Invalid;
    auto& r = e->receipt;
    if (r.status != GpuStatus::Accepted) return r.status;
    const auto& g = r.ticket.grant;
    if (pool_ && pool_->sealed()) {
        global_.cancel(g);
        return finish(*e,GpuStatus::Isolated);
    }
    for (const auto& pin : e->pins)
        if (!pool_->active(pin)) {
            global_.cancel(g);
            return finish(*e,GpuStatus::Isolated);
        }
    switch (global_.consume_bound(g,pool_ ? pool_->journal_.get() : nullptr)) {
    case Decision::Early: return GpuStatus::Early;
    case Decision::Blocked: return GpuStatus::Blocked;
    case Decision::Isolated:
        global_.cancel(g);
        return finish(*e,GpuStatus::Isolated);
    case Decision::Expired: return finish(*e,GpuStatus::Expired);
    case Decision::Stale: return GpuStatus::Invalid;
    case Decision::Closed:
        if (global_.cancelled(g))
            return finish(*e,GpuStatus::Cancelled);
        return GpuStatus::Conflict;
    case Decision::Started: break;
    }
    // From this point even an exception may have left work on the device.
    try {
        r.consumed = global_.lookup(g.task)->consumed;
        // An incomplete write must never reach the backend. After this
        // point recovery treats the exact command and pins as unresolved.
        if (!record(*e) || (pool_ && pool_->journal_ && !global_.still_current(g)))
            return quarantine(*e);
        if (global_.permit_ && global_.permit_->state()!=PermitState::Active) return quarantine(*e);
        if (!e->backend->enqueue(r.ticket,e->snapshot) ||
            !global_.submitted_bound(g,pool_ ? pool_->journal_.get() : nullptr))
            return quarantine(*e);
    } catch (...) {
        return quarantine(*e);
    }
    r.status = GpuStatus::Submitted;
    if (!record(*e)) return quarantine(*e);
    check_supervision();
    return r.status;
}
GpuStatus GpuExec::poll(const GpuTicket& ticket) {
    check_supervision();
    auto* e = match(ticket);
    if (!e) return GpuStatus::Invalid;
    auto& r = e->receipt;
    if (r.status != GpuStatus::Submitted) return r.status;
    const auto& g = r.ticket.grant;
    DeviceSignal signal;
    try {
        signal = e->backend->query(r.ticket);
    } catch (...) {
        return quarantine(*e);
    }
    if (signal == DeviceSignal::Pending) {
        check_supervision();
        return r.status;
    }
    if (signal != DeviceSignal::Complete && signal != DeviceSignal::FailedAndDrained)
        return quarantine(*e);
    if (!global_.complete_bound(g,pool_ ? pool_->journal_.get() : nullptr)) return quarantine(*e);
    r.completed = global_.lookup(g.task)->completed;
    const auto& t = slots_.at(g.task)->task;
    r.overrun = *r.completed-*r.consumed > t.budget;
    if (signal == DeviceSignal::FailedAndDrained) return finish(*e,GpuStatus::Failed);
    if (global_.lane(g.lane)->isolated || (pool_ && pool_->sealed()))
        return finish(*e,GpuStatus::Isolated);
    for (const auto& pin : e->pins)
        if (!pool_->active(pin)) return finish(*e,GpuStatus::Isolated);
    return finish(*e,*r.completed > slots_.at(g.task)->completion_limit() ?
                      GpuStatus::Late : GpuStatus::Completed);
}
}  // namespace andormu::edge
