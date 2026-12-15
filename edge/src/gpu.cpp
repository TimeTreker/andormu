#include "andormu/edge/gpu.hpp"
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

GpuExec::GpuExec(GlobalScheduler& global,Owner owner,std::string lane,GpuBackend& backend)
    : global_(global),owner_(owner),backend_(backend) {
    for (const auto& slot : global.plan().slots())
        if (slot.task.lane == lane) slots_.emplace(slot.task.id,&slot);
}

GpuStatus GpuExec::accept(const GpuTicket& ticket,std::vector<Arrival> inputs) {
    const auto& g = ticket.grant;
    const auto slot = slots_.find(g.task);
    if (slot == slots_.end() || !(g.owner == owner_) || !ticket.attempt || !ticket.dispatch)
        return GpuStatus::Invalid;
    auto frozen = resolve(slot->second->task,slot->second->start,std::move(inputs));
    auto* snapshot = std::get_if<Snapshot>(&frozen);
    auto prior = entries_.find(g.task);
    if (prior != entries_.end()) {
        const auto& e = prior->second;
        if (!(e.receipt.ticket == ticket) || !snapshot || !same(e.snapshot,*snapshot))
            return GpuStatus::Conflict;
        return e.receipt.status;
    }
    if (dispatches_.count(ticket.dispatch)) return GpuStatus::Conflict;
    auto r = global_.lookup(g.task);
    if (!snapshot || !r || !(r->grant == g) || r->stage != Stage::Granted ||
        !backend_.supports(g.task)) return GpuStatus::Invalid;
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
    if (global_.lane(g.lane)->isolated) return GpuStatus::Isolated;
    // Allocate the receipt before consuming the one-shot grant.
    entries_.emplace(g.task,Entry{{ticket,GpuStatus::Accepted},std::move(*snapshot)});
    dispatches_.emplace(ticket.dispatch,g.task);
    return GpuStatus::Accepted;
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
    return e.receipt.status = GpuStatus::Unknown;
}
GpuStatus GpuExec::cancel(const GpuTicket& ticket) {
    auto* e = match(ticket);
    if (!e) return GpuStatus::Invalid;
    auto& state = e->receipt.status;
    if (state == GpuStatus::Accepted && global_.cancel(ticket.grant))
        state = GpuStatus::Cancelled;
    return state;
}
GpuStatus GpuExec::submit(const GpuTicket& ticket) {
    auto* e = match(ticket);
    if (!e) return GpuStatus::Invalid;
    auto& r = e->receipt;
    if (r.status != GpuStatus::Accepted) return r.status;
    const auto& g = r.ticket.grant;
    switch (global_.consume(g)) {
    case Decision::Early: return GpuStatus::Early;
    case Decision::Blocked: return GpuStatus::Blocked;
    case Decision::Isolated: return GpuStatus::Isolated;
    case Decision::Expired: return r.status = GpuStatus::Expired;
    case Decision::Stale: return GpuStatus::Invalid;
    case Decision::Closed:
        if (global_.lookup(g.task)->stage == Stage::Cancelled)
            return r.status = GpuStatus::Cancelled;
        return GpuStatus::Conflict;
    case Decision::Started: break;
    }
    // From this point even an exception may have left work on the device.
    try {
        r.consumed = global_.lookup(g.task)->consumed;
        if (!backend_.enqueue(r.ticket,e->snapshot) || !global_.submitted(g))
            return quarantine(*e);
    } catch (...) {
        return quarantine(*e);
    }
    return r.status = GpuStatus::Submitted;
}
GpuStatus GpuExec::poll(const GpuTicket& ticket) {
    auto* e = match(ticket);
    if (!e) return GpuStatus::Invalid;
    auto& r = e->receipt;
    if (r.status != GpuStatus::Submitted) return r.status;
    const auto& g = r.ticket.grant;
    DeviceSignal signal;
    try {
        signal = backend_.query(r.ticket);
    } catch (...) {
        return quarantine(*e);
    }
    if (signal == DeviceSignal::Pending) return r.status;
    if (signal != DeviceSignal::Complete && signal != DeviceSignal::FailedAndDrained)
        return quarantine(*e);
    if (!global_.complete(g)) return quarantine(*e);
    r.completed = global_.lookup(g.task)->completed;
    const auto& t = slots_.at(g.task)->task;
    r.overrun = *r.completed-*r.consumed > t.budget;
    if (signal == DeviceSignal::FailedAndDrained) return r.status = GpuStatus::Failed;
    if (global_.lane(g.lane)->isolated) return r.status = GpuStatus::Isolated;
    return r.status = *r.completed > t.deadline ? GpuStatus::Late : GpuStatus::Completed;
}
}  // namespace andormu::edge
