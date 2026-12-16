#include "gpu_log.hpp"

#include <algorithm>
#include <set>

namespace andormu::edge {
namespace {
using detail::DurableFile;
using ipc::wire::Writer;
using Decoder = ipc::wire::Reader;
constexpr unsigned magic = 0x474a5201; // GJR v1
constexpr std::size_t pin_bytes = 81, hold_bytes = pin_bytes+1;

void scope(Writer& w,const GpuReport& report) {
    const auto& s = report.pool;
    w.put(magic,4);
    detail::put_run(w,s.id.run);
    w.put(s.id.allocation); w.put(s.id.generation);
    w.put(s.slots); w.put(s.slot_bytes); w.put(s.readers_per_slot);
    w.put(report.commands.size());
    for (const auto& cmd : report.commands) {
        const auto& g = cmd.grant;
        w.put(g.digest); w.put(g.owner.domain); w.put(g.owner.boot);
        w.string(g.lane); w.string(g.task); w.put(g.generation);
        w.time(g.earliest); w.time(g.latest); w.time(g.expires); w.time(g.tail);
    }
}

void put_pin(Writer& w,const BufferUse& use,std::uint64_t serial) {
    const auto& b = use.ref;
    w.put(b.slot); w.put(b.generation); w.put(b.bytes);
    w.put(static_cast<unsigned>(b.layout.type),1);
    w.put(b.layout.rows); w.put(b.layout.columns); w.put(b.layout.stride);
    w.put(use.holder.owner.domain); w.put(use.holder.owner.boot);
    w.put(use.holder.delivery); w.put(serial);
}

DeviceUse get_pin(Decoder& r,const PoolSpec& s) {
    const auto slot = r.get();
    BufferRef b{s.id,slot,r.get(),slot*s.slot_bytes,r.get(),
                {static_cast<Element>(r.get(1)),r.get(),r.get(),r.get()}};
    BufferUse use{b,{{r.get(),r.get()},r.get()}};
    if (!valid_buffer(s,b) || !use.holder.owner.valid()) r.valid = false;
    return {use,r.get()};
}

void encode(Writer& w,const GpuReport& report) {
    scope(w,report);
    w.put(report.revision);
    for (const auto& cmd : report.commands) {
        w.put(static_cast<unsigned>(cmd.observed),1);
        w.put(cmd.attempt); w.put(cmd.dispatch);
        w.put(cmd.consumed.value_or(-1)); w.put(cmd.completed.value_or(-1));
        w.put(cmd.pins.size());
        for (const auto& p : cmd.pins) put_pin(w,p.use,p.serial);
    }
    w.put(report.holds.size());
    for (const auto& h : report.holds) {
        put_pin(w,h.use,h.active);
        w.put(h.published,1);
    }
}

std::optional<Time> timestamp(Decoder& r) {
    const auto n = r.get();
    if (n==UINT64_MAX) return {};
    if (n>INT64_MAX) r.valid = false;
    return static_cast<Time>(n);
}

bool valid(const GpuRecord& cmd) {
    const auto& g = cmd.grant;
    const auto s = cmd.observed;
    if (s==GpuStatus::Invalid)
        return !cmd.attempt && !cmd.dispatch && !cmd.consumed && !cmd.completed && cmd.pins.empty();
    if (!cmd.attempt || !cmd.dispatch) return false;
    if (cmd.consumed && (*cmd.consumed<g.earliest || *cmd.consumed>g.latest ||
                         *cmd.consumed>=g.expires)) return false;
    if (cmd.completed)
        return cmd.consumed && *cmd.completed>=*cmd.consumed &&
            (s==GpuStatus::Completed || s==GpuStatus::Late || s==GpuStatus::Failed || s==GpuStatus::Isolated);
    if (s==GpuStatus::Accepted) return true;
    if (s==GpuStatus::Submitted || s==GpuStatus::Unknown || s==GpuStatus::Drained)
        return cmd.consumed.has_value();
    return !cmd.consumed && (s==GpuStatus::Cancelled || s==GpuStatus::Expired || s==GpuStatus::Isolated);
}

bool decode(Decoder& r,GpuReport& report,std::uint64_t floor) {
    report.revision = r.get();
    if (!report.revision || report.revision<floor) return false;
    std::set<std::uint64_t> dispatches,serials;
    bool blocked = false;
    Time last = 0;
    for (auto& cmd : report.commands) {
        cmd.observed = static_cast<GpuStatus>(r.get(1));
        cmd.attempt = r.get(); cmd.dispatch = r.get();
        cmd.consumed = timestamp(r); cmd.completed = timestamp(r);
        const auto n = r.get();
        if (!r.valid || n>(r.bytes.size()-r.pos)/pin_bytes) return false;
        for (std::uint64_t i=0; i<n; ++i) {
            auto pin = get_pin(r,report.pool);
            if (!r.valid || !pin.serial || !serials.insert(pin.serial).second ||
                !(pin.use.holder.owner==cmd.grant.owner) ||
                (!pin.use.holder.delivery && i+1!=n)) return false;
            cmd.pins.push_back(pin);
        }
        if (!valid(cmd) || (cmd.dispatch && !dispatches.insert(cmd.dispatch).second)) return false;
        if (cmd.consumed) {
            if (blocked || *cmd.consumed<last) return false;
            last = cmd.completed.value_or(*cmd.consumed);
            blocked = cmd.recovered()==Stage::Unknown;
        }
    }
    const auto count = r.get();
    if (!r.valid || count>(r.bytes.size()-r.pos)/hold_bytes) return false;
    std::map<std::uint64_t,std::size_t> active,first,readers;
    std::set<std::tuple<std::uint64_t,std::uint64_t,std::uint64_t,std::uint64_t>> holders;
    for (std::uint64_t i=0; i<count; ++i) {
        const auto pin = get_pin(r,report.pool);
        const auto& use = pin.use;
        const auto& h = use.holder;
        const auto slot = use.ref.slot;
        const auto published = r.get(1);
        if (!r.valid || published>1 || (h.delivery && !published) ||
            !holders.emplace(slot,h.delivery ? h.owner.domain : 0,h.delivery ? h.owner.boot : 0,h.delivery).second ||
            (h.delivery && ++readers[slot]>report.pool.readers_per_slot) ||
            (pin.serial && !active.emplace(pin.serial,i).second)) return false;
        auto [it,inserted] = first.emplace(slot,i);
        if (!inserted) {
            const auto& prior = report.holds[it->second];
            if (!(prior.use.ref==use.ref) || prior.published!=published) return false;
        }
        // Old holders are always quarantined after losing the owning process.
        report.holds.push_back({use,pin.serial,true,published!=0});
    }
    for (const auto& cmd : report.commands) {
        const bool pending = cmd.recovered()==Stage::Unknown;
        for (const auto& pin : cmd.pins) {
            const auto it = active.find(pin.serial);
            if (it==active.end()) {
                if (pending) return false;
                continue;
            }
            auto& hold = report.holds[it->second];
            if (!(hold.use==pin.use)) return false;
            if (!pending) {
                if (cmd.observed!=GpuStatus::Accepted || cmd.consumed) return false;
                hold.active = 0; // queued only, no write-ahead handoff
            }
        }
    }
    return r.done();
}
} // namespace

Stage GpuRecord::recovered() const {
    if (observed==GpuStatus::Drained) return Stage::Drained;
    if (completed) return Stage::Completed;
    return consumed ? Stage::Unknown : Stage::Cancelled;
}
std::size_t GpuReport::released() const {
    std::size_t n = 0;
    for (const auto& cmd : commands) {
        if (cmd.recovered()==Stage::Unknown) break;
        ++n;
    }
    return n;
}
bool GpuReport::drained() const {
    return holds.empty() && released()==commands.size();
}

bool detail::GpuLog::can_accept(const GpuTicket& ticket) const {
    if (failed || !file->owned()) return false;
    for (const auto& cmd : report.commands)
        if (cmd.dispatch==ticket.dispatch || (cmd.dispatch && cmd.grant==ticket.grant)) return false;
    return true;
}
bool detail::GpuLog::pinned(std::uint64_t serial) const {
    if (!serial) return false;
    for (const auto& cmd : report.commands)
        for (const auto& pin : cmd.pins)
            if (serial==pin.serial) return true;
    return false;
}
bool detail::GpuLog::commit(GpuReport& next) {
    if (failed || !file->owned() || next.revision==UINT64_MAX) return false;
    failed = true;
    ++next.revision;
    Writer w(DurableFile::limit);
    encode(w,next);
    if (!file->save(w)) return false;
    failed = false;
    return true;
}
bool detail::GpuLog::save(const BufferPool& pool) noexcept {
    if (failed || !file->owned()) return false;
    try {
        report.holds = pool.inventory();
        return commit(report);
    } catch (...) {
        failed = true;
        return false;
    }
}
bool detail::GpuLog::record(const GpuReceipt& receipt,const std::vector<DeviceUse>& pins,
                            const BufferPool& pool) noexcept {
    if (failed || !file->owned()) return false;
    try {
        const auto& t = receipt.ticket;
        auto& cmd = report.commands.at(t.grant.generation-1);
        if (!(cmd.grant==t.grant) ||
            (cmd.dispatch && (cmd.dispatch!=t.dispatch || cmd.attempt!=t.attempt))) return false;
        cmd.observed = receipt.status;
        cmd.attempt = t.attempt; cmd.dispatch = t.dispatch;
        cmd.consumed = receipt.consumed; cmd.completed = receipt.completed;
        if (cmd.pins.empty()) cmd.pins = pins;
        return save(pool);
    } catch (...) {
        failed = true;
        return false;
    }
}

std::uint64_t GpuRecovery::revision(const BufferPool& pool) {
    const auto& log = pool.journal_;
    return log && !log->failed && log->file->owned() ? log->report.revision : 0;
}

bool GpuRecovery::provision(const std::string& directory,GlobalScheduler& scheduler,
                            const std::string& name,BufferPool& pool) {
    std::lock_guard lock(scheduler.mutex_);
    auto lane = scheduler.lanes_.find(name);
    if (lane==scheduler.lanes_.end() || lane->second.journal || lane->second.isolated ||
        pool.journal_ || pool.exported() || pool.sealed() || pool.serial_ || pool.stats().holders ||
        pool.permit_!=scheduler.permit_) return false;
    auto log = std::make_shared<detail::GpuLog>();
    auto& report = log->report;
    report.pool = pool.spec();
    // Reserve all potential pins and holds before issuing any device work.
    const auto holders = pool.slots_.size()+pool.readers_.size();
    if (holders>DurableFile::limit/hold_bytes) return false;
    auto remaining = DurableFile::limit-holders*hold_bytes;
    for (const auto& slot : scheduler.plan_.slots()) {
        if (slot.task.lane!=name) continue;
        const auto& r = scheduler.reservations_.at(slot.task.id);
        if (r.stage!=Stage::Granted || !(r.grant.run==report.pool.id.run) ||
            slot.task.inputs.size()+1>remaining/pin_bytes) return false;
        remaining -= (slot.task.inputs.size()+1)*pin_bytes;
        report.commands.push_back({r.grant});
    }
    Writer budget(remaining);
    encode(budget,report);
    if (!budget.valid) return false;
    log->file = DurableFile::open(directory,true);
    if (!log->file || !log->save(pool)) return false;
    pool.journal_ = lane->second.journal = std::move(log);
    return true;
}

std::unique_ptr<GpuRecovery> GpuRecovery::recover(const std::string& directory,PoolSpec pool,
        const std::vector<Grant>& grants,std::uint64_t minimum_revision) {
    if (grants.empty() || !pool.id.run.valid() || !pool.slots || !pool.slot_bytes ||
        !pool.readers_per_slot || grants.size()>DurableFile::limit/81) return {};
    auto log = std::make_shared<detail::GpuLog>();
    auto& report = log->report;
    report.pool = pool;
    for (const auto& g : grants) {
        if (!(g.run==pool.id.run) || g.lane!=grants.front().lane ||
            g.digest!=grants.front().digest || g.generation!=report.commands.size()+1) return {};
        report.commands.push_back({g});
    }
    Writer expected(DurableFile::limit);
    scope(expected,report);
    if (!expected.valid) return {};
    log->file = DurableFile::open(directory,false);
    if (!log->file) return {};
    const auto bytes = log->file->load();
    if (bytes.size()<expected.bytes.size() ||
        !std::equal(expected.bytes.begin(),expected.bytes.end(),bytes.begin())) return {};
    Decoder r{bytes,expected.bytes.size()};
    if (!decode(r,report,minimum_revision)) return {};
    return std::unique_ptr<GpuRecovery>(new GpuRecovery(std::move(log)));
}

const GpuReport& GpuRecovery::report() const { return log_->report; }

bool GpuRecovery::retire(const std::function<bool(const GpuReport&)>& verify) {
    if (!verify || !log_->file->owned() || log_->failed) return false;
    auto next = report();
    if (next.released()==next.commands.size() &&
        std::none_of(next.holds.begin(),next.holds.end(),[](const HeldBuffer& h){ return h.active; }))
        return false;
    try {
        if (!verify(next) || next.revision!=report().revision) return false;
    } catch (...) { return false; }
    for (auto& cmd : next.commands)
        if (cmd.recovered()==Stage::Unknown) cmd.observed = GpuStatus::Drained;
    next.holds.erase(std::remove_if(next.holds.begin(),next.holds.end(),
        [](const HeldBuffer& h) { return h.active!=0; }),next.holds.end());
    if (!log_->commit(next)) return false;
    log_->report = std::move(next);
    return true;
}
bool GpuRecovery::release(const BufferUse& use,const std::function<bool(const BufferUse&)>& verify) {
    if (!verify || !log_->file->owned() || log_->failed) return false;
    auto next = report();
    auto it = std::find_if(next.holds.begin(),next.holds.end(),[&](const HeldBuffer& h) {
        return h.use==use && !h.active;
    });
    if (it==next.holds.end()) return false;
    try {
        if (!verify(it->use) || next.revision!=report().revision) return false;
    } catch (...) { return false; }
    next.holds.erase(it);
    if (!log_->commit(next)) return false;
    log_->report = std::move(next);
    return true;
}
} // namespace andormu::edge
