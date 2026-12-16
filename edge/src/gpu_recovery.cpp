#include "gpu_log.hpp"
#include "hash.hpp"

#include <algorithm>
#include <climits>
#include <set>

namespace andormu::edge {
namespace {
using detail::DurableFile;
using ipc::wire::Writer;
using Decoder = ipc::wire::Reader;
constexpr unsigned magic = 0x474a5201; // GJR v1
constexpr unsigned fenced = 0x474a5202; // GJR v2 wraps the retired v1 history
constexpr unsigned guarded = 0x47564c01; // GVL v1 binds the grant scope to a witnessed volume
constexpr unsigned witnessed = 0x47575401; // GWT v1 requires independent revision receipts
constexpr std::size_t pin_bytes = 81, hold_bytes = pin_bytes+1;
constexpr std::size_t fence_bytes = 4+2*(2+36)+32+8+8+1;

void scope(Writer& w,const GpuReport& report) {
    const auto& s = report.pool;
    if (report.witnessed_digest) w.put(witnessed,4);
    if (report.required_volume) {
        w.put(guarded,4);
        w.put(*report.required_volume);
    }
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
    if (report.cold) {
        const auto& cut = *report.cold;
        w.put(fenced,4);
        w.string(cut.origin_boot);
        w.string(cut.restart.previous_boot);
        detail::put_run(w,cut.restart.target);
        w.put(cut.restart.min_transition);
        w.put(cut.source_revision);
        w.put(cut.importer_retired,1);
    }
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
    if (report.mapping) {
        const auto& m = *report.mapping;
        w.put(m.owner.domain); w.put(m.owner.boot);
        w.put(m.broker); w.put(m.worker); w.put(m.dispatch);
        w.put(m.unmapped,1);
        for (auto b : m.nonce) w.put(b,1);
        w.blob(m.expected);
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
    if (!r.done()) {
        auto& m = report.mapping.emplace();
        m.owner = {r.get(),r.get()};
        const auto broker = r.get(), worker = r.get();
        if (!broker || !worker || broker==worker || broker>INT_MAX || worker>INT_MAX) return false;
        m.broker = static_cast<int>(broker);
        m.worker = static_cast<int>(worker);
        m.dispatch = r.get();
        const auto unmapped = r.get(1);
        if (unmapped>1) return false;
        m.unmapped = unmapped;
        for (auto& b : m.nonce) b = static_cast<std::uint8_t>(r.get(1));
        m.expected = r.blob(ipc::max_packet);
        if (!r.done() || !detail::valid_retirement(report,m)) return false;
    }
    return true;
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
    return (!mapping || mapping->unmapped) && holds.empty() && released()==commands.size();
}

Writer detail::retirement_proof(const GpuMapping& m) {
    Writer w(ipc::max_packet+64);
    w.put(0x47525401,4); // GRT v1
    w.put(m.broker); w.put(m.worker);
    for (auto b : m.nonce) w.put(b,1);
    w.blob(m.expected);
    return w;
}

namespace {
std::uint64_t image_digest(const ipc::Packet& bytes) {
    detail::Hash hash;
    for (auto byte : bytes) hash.byte(byte);
    return hash.value;
}

bool acknowledge(const DurableFile& file,const GpuJournalWitness& witness,const GpuReport& report,
                 const std::string& boot,const std::string& required_boot) {
    if (!file.owned()) return false;
    if (!report.witnessed_digest) return !witness;
    if (!witness || report.commands.empty()) return false;
    const auto& grant = report.commands.front().grant;
    try {
        return witness({report.pool.id,grant.lane,boot,grant.digest,report.revision,
                        *report.witnessed_digest,required_boot}) && file.owned();
    } catch (...) { return false; }
}

bool acknowledge(const detail::GpuLog& log,const GpuReport& report,const std::string& boot) {
    return acknowledge(*log.file,log.witness,report,boot,log.file->boot());
}
} // namespace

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
    // No later mutation or backend call until the independent floor advances.
    // If the reply is lost, reopening will present these exact bytes again.
    if (next.witnessed_digest) next.witnessed_digest = image_digest(w.bytes);
    if (!acknowledge(*this,next,file->boot())) return false;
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
        if (!valid(cmd)) {
            failed = true;
            return false;
        }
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
                            const std::string& name,BufferPool& pool,
                            std::optional<std::uint64_t> required_volume,GpuJournalWitness witness) {
    std::lock_guard lock(scheduler.mutex_);
    auto lane = scheduler.lanes_.find(name);
    if (lane==scheduler.lanes_.end() || lane->second.journal || lane->second.isolated ||
        pool.journal_ || pool.exported() || pool.sealed() || pool.serial_ || pool.stats().holders ||
        pool.permit_!=scheduler.permit_ || lane->second.standby!=pool.standby() ||
        std::any_of(pool.slots_.begin(),pool.slots_.end(),
            [](const auto& slot){ return slot.ref.generation!=0; })) return false;
    auto log = std::make_shared<detail::GpuLog>();
    auto& report = log->report;
    report.pool = pool.spec();
    log->witness = std::move(witness);
    if (log->witness) report.witnessed_digest = 0;
    if (pool.permit_ && pool.permit_->required_volume_) {
        if (required_volume && required_volume!=pool.permit_->required_volume_) return false;
        required_volume = pool.permit_->required_volume_;
    }
    report.required_volume = required_volume;
    // Reserve all potential pins and holds before issuing any device work.
    const auto holders = pool.slots_.size()+pool.readers_.size();
    constexpr auto available = DurableFile::limit-ipc::max_packet-128-fence_bytes;
    if (holders>available/hold_bytes) return false;
    auto remaining = available-holders*hold_bytes;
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
    const auto maximum = DurableFile::limit-remaining+budget.bytes.size();
    if (pool.permit_ && pool.permit_->required_volume_ &&
        maximum>pool.permit_->witnessed_bytes_) return false;
    log->file = DurableFile::open(directory,true,required_volume);
    if (!log->file || !log->save(pool)) return false;
    pool.journal_ = lane->second.journal = std::move(log);
    return true;
}

namespace {
using detail::boot_id;

bool read_fence(Decoder& r,GpuReport& report,const std::string& boot) {
    if (r.get(4)!=fenced) return false;
    auto& cut = report.cold.emplace();
    cut.origin_boot = r.string();
    auto& restart = cut.restart;
    restart.previous_boot = r.string();
    restart.source = report.pool.id.run;
    restart.target = detail::get_run(r);
    restart.min_transition = r.get();
    cut.source_revision = r.get();
    const auto matched = r.get(1);
    cut.importer_retired = matched!=0;
    return r.valid && matched<=1 && cut.source_revision && restart.valid() &&
        boot_id(cut.origin_boot) && cut.origin_boot!=boot &&
        boot_id(restart.previous_boot) && restart.previous_boot!=boot;
}

bool device_retired(const GpuReport& report) {
    return (!report.mapping || report.mapping->unmapped) &&
        report.released()==report.commands.size() &&
        std::none_of(report.holds.begin(),report.holds.end(),[](const auto& h){return h.active;});
}

void retire_device(GpuReport& report) {
    if (report.mapping) report.mapping->unmapped = true;
    for (auto& cmd : report.commands)
        if (cmd.recovered()==Stage::Unknown) cmd.observed = GpuStatus::Drained;
    report.holds.erase(std::remove_if(report.holds.begin(),report.holds.end(),
        [](const HeldBuffer& h) { return h.active!=0; }),report.holds.end());
}

bool read_image(const DurableFile& file,GpuReport& report,PoolSpec pool,
                const std::vector<Grant>& grants,std::uint64_t minimum_revision,
                const std::string& previous_boot,std::size_t limit=DurableFile::limit) {
    if (grants.empty() || grants.size()>DurableFile::limit/81 ||
        !valid_buffer(pool,{pool.id,0,1,0,1,{Element::U8,1,1,1}})) return false;
    report.pool = pool;
    report.required_volume = file.required_volume();
    for (const auto& g : grants) {
        if (!(g.run==pool.id.run) || g.lane!=grants.front().lane ||
            g.digest!=grants.front().digest || g.generation!=report.commands.size()+1) return false;
        report.commands.push_back({g});
    }
    const auto bytes = file.load(limit,previous_boot);
    Decoder r{bytes};
    const auto& boot = previous_boot.empty() ? file.boot() : previous_boot;
    if (Decoder{bytes}.get(4)==fenced && !read_fence(r,report,boot)) return false;
    if (Decoder{bytes,r.pos}.get(4)==witnessed) report.witnessed_digest = image_digest(bytes);
    Writer expected(DurableFile::limit);
    scope(expected,report);
    if (!expected.valid) return false;
    if (bytes.size()-r.pos<expected.bytes.size() ||
        !std::equal(expected.bytes.begin(),expected.bytes.end(),bytes.begin()+r.pos)) return false;
    r.pos += expected.bytes.size();
    if (!decode(r,report,minimum_revision)) return false;
    if (report.witnessed_digest && (!minimum_revision || report.revision-minimum_revision>1))
        return false;
    if (!report.cold) return true;
    const auto& cut = *report.cold;
    return cut.source_revision<report.revision && device_retired(report) &&
        (!cut.importer_retired || report.mapping.has_value()) && cut.origin_boot!=file.boot();
}

bool matches_proof(const GpuReport& report,const std::string& directory,const std::string& boot) {
    if (!report.mapping) return false;
    auto proof = boot.empty() ? DurableFile::open(directory,false,report.required_volume)
                              : DurableFile::inspect(directory,report.required_volume);
    const auto expected = detail::retirement_proof(*report.mapping);
    return proof && expected.valid && proof->load(expected.capacity,boot)==expected.bytes;
}

std::size_t image_limit(const GpuJournalSource& source) {
    return source.storage ? source.storage->witness.bytes : DurableFile::limit;
}

std::unique_ptr<DurableFile> open_cold(const GpuJournalSource& source,bool inspect) {
    std::optional<std::uint64_t> volume;
    if (source.storage) {
        const auto& s = *source.storage;
        if (!s.witness.volume || verify_storage(s.trial_directory,s.witness).status!=StorageStatus::Ok)
            return {};
        volume = s.witness.volume;
    }
    return inspect ? DurableFile::inspect(source.directory,volume)
                   : DurableFile::open(source.directory,false,volume);
}

std::optional<GpuHistory> history(const DurableFile& file,const GpuJournalSource& source,
                                  const std::string& boot) {
    GpuHistory result{boot,{}};
    if (!source.minimum_revision || !boot_id(boot) || boot==file.boot() ||
        !read_image(file,result.report,source.pool,source.grants,source.minimum_revision,
                    boot,image_limit(source)))
        return {};
    if (!source.retirement_directory.empty()) {
        const auto& origin = result.report.cold ? result.report.cold->origin_boot : boot;
        if (!matches_proof(result.report,source.retirement_directory,origin)) return {};
        result.importer_retired = true;
    }
    return result;
}
} // namespace

std::optional<GpuHistory> GpuRecovery::inspect_after_power_loss(
        const GpuJournalSource& source,const std::string& previous_boot) {
    auto file = open_cold(source,true);
    if (!file) return {};
    return history(*file,source,previous_boot);
}

bool GpuRecovery::confirm_after_power_loss(const GpuJournalSource& source,
                                          const std::string& previous_boot) {
    if (!source.witness) return false;
    auto file = open_cold(source,true);
    if (!file) return false;
    const auto old = history(*file,source,previous_boot);
    return old && acknowledge(*file,source.witness,old->report,old->boot,old->boot);
}

std::unique_ptr<GpuRecovery> GpuRecovery::recover(const std::string& directory,PoolSpec pool,
        const std::vector<Grant>& grants,std::uint64_t minimum_revision,
        std::optional<std::uint64_t> required_volume,GpuJournalWitness witness) {
    auto log = std::make_shared<detail::GpuLog>();
    log->witness = std::move(witness);
    log->file = DurableFile::open(directory,false,required_volume);
    if (!log->file || !read_image(*log->file,log->report,pool,grants,minimum_revision,{}) ||
        log->report.cold || !acknowledge(*log,log->report,log->file->boot())) return {};
    return std::unique_ptr<GpuRecovery>(new GpuRecovery(std::move(log)));
}

std::unique_ptr<GpuRecovery> GpuRecovery::recover_after_power_loss(
        const GpuJournalSource& source,const ColdStart& restart,const ColdVerifier& verify) {
    if (!verify || !restart.valid() || !(restart.source==source.pool.id.run)) return {};
    auto log = std::make_shared<detail::GpuLog>();
    log->witness = source.witness;
    log->file = open_cold(source,false);
    if (!log->file) return {};
    auto old = history(*log->file,source,restart.previous_boot);
    if (!old || old->report.revision==UINT64_MAX) return {};
    const auto& prior = old->report.cold;
    if (prior) {
        const auto& reserved = prior->restart.target;
        if (restart.min_transition<prior->restart.min_transition ||
            restart.target.epoch<=reserved.epoch || restart.target.session==reserved.session ||
            restart.target.master_boot==reserved.master_boot) return {};
    }
    // Prepare and bound the complete replacement before asking a supervisor
    // to perform a potentially irreversible device action.
    auto& next = log->report;
    next = old->report;
    next.cold = GpuColdFence{prior ? prior->origin_boot : old->boot,restart,next.revision,
                            old->importer_retired || (prior && prior->importer_retired)};
    retire_device(next);
    Writer budget(image_limit(source));
    encode(budget,next);
    // Require the exact historical floor and approval of this kernel boot
    // before device verification or replacement of the old journal.
    if (!budget.valid || !acknowledge(*log,old->report,old->boot)) return {};
    try {
        if (!verify(next.cold->restart,*old)) return {};
    } catch (...) { return {}; }
    if (!log->commit(next)) return {};
    return std::unique_ptr<GpuRecovery>(new GpuRecovery(std::move(log)));
}

std::unique_ptr<GpuRecovery> GpuRecovery::resume_after_power_loss(
        const GpuJournalSource& source,const ColdStart& restart) {
    if (!source.minimum_revision || !restart.valid() || !(restart.source==source.pool.id.run))
        return {};
    auto log = std::make_shared<detail::GpuLog>();
    log->witness = source.witness;
    log->file = open_cold(source,false);
    auto& report = log->report;
    if (!log->file || !read_image(*log->file,report,source.pool,source.grants,
                                  source.minimum_revision,{},image_limit(source)) || !report.cold) return {};
    const auto& cut = *report.cold;
    if (cut.restart.previous_boot!=restart.previous_boot || !(cut.restart.target==restart.target) ||
        cut.restart.min_transition!=restart.min_transition) return {};
    if (!source.retirement_directory.empty() &&
        !matches_proof(report,source.retirement_directory,cut.origin_boot))
        return {};
    if (!acknowledge(*log,report,log->file->boot())) return {};
    return std::unique_ptr<GpuRecovery>(new GpuRecovery(std::move(log)));
}

const GpuReport& GpuRecovery::report() const { return log_->report; }

bool GpuRecovery::reconcile(const std::string& directory) {
    if (!log_->file->owned() || log_->failed || !report().mapping || report().mapping->unmapped)
        return false;
    if (!matches_proof(report(),directory,{})) return false;
    auto next = report();
    auto& m = *next.mapping;
    m.unmapped = true;
    for (auto& cmd : next.commands) {
        if (!m.dispatch || cmd.dispatch!=m.dispatch || cmd.recovered()!=Stage::Unknown) continue;
        for (const auto& pin : cmd.pins) {
            const auto it = std::find_if(next.holds.begin(),next.holds.end(),[&](const HeldBuffer& h){
                return h.active==pin.serial && h.use==pin.use;
            });
            if (it==next.holds.end()) return false;
            next.holds.erase(it);
        }
        cmd.observed = GpuStatus::Drained;
    }
    if (!log_->commit(next)) return false;
    log_->report = std::move(next);
    return true;
}

bool GpuRecovery::retire(const std::function<bool(const GpuReport&)>& verify) {
    if (!verify || !log_->file->owned() || log_->failed) return false;
    auto next = report();
    if (device_retired(next)) return false;
    try {
        if (!verify(next) || next.revision!=report().revision) return false;
    } catch (...) { return false; }
    retire_device(next);
    if (!log_->commit(next)) return false;
    log_->report = std::move(next);
    return true;
}
bool GpuRecovery::release(const BufferUse& use,const std::function<bool(const BufferUse&)>& verify) {
    if (!verify || !log_->file->owned() || log_->failed) return false;
    if (report().mapping && !report().mapping->unmapped) return false;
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
