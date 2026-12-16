#include "witness_wire.hpp"
#include <algorithm>

namespace andormu::edge {
namespace {
constexpr unsigned magic = 0x47574c01; // GWL v1
constexpr unsigned extended = 0x47574c02; // GWL v2 also retains abandoned approvals
constexpr std::size_t max_boots = 128, max_bytes = 8192;
bool valid_boot(const std::string& id) {
    return detail::boot_id(id) && id!="00000000-0000-0000-0000-000000000000";
}
}  // namespace

bool GpuWitnessScope::valid() const {
    return pool.run.valid() && pool.allocation && pool.generation && !lane.empty() &&
           lane.size()<=255 && lane.find('\0')==std::string::npos;
}
bool GpuWitnessScope::matches(const GpuJournalReceipt& r) const {
    return pool==r.pool && lane==r.lane && plan_digest==r.plan_digest;
}

GpuWitnessLedger::GpuWitnessLedger(GpuWitnessScope scope) : scope_(std::move(scope)) {}
GpuWitnessLedger::~GpuWitnessLedger() = default;

std::unique_ptr<GpuWitnessLedger> GpuWitnessLedger::provision(const std::string& dir,
        GpuWitnessScope scope,const std::string& boot,std::optional<std::uint64_t> volume) {
    if (!scope.valid() || !valid_boot(boot)) return {};
    auto ledger = std::unique_ptr<GpuWitnessLedger>(new GpuWitnessLedger(std::move(scope)));
    ledger->file_ = detail::DurableFile::open(dir,true,volume);
    ledger->boots_.push_back(boot);
    if (!ledger->file_ || !ledger->save({boot,0,0,boot})) return {};
    return ledger;
}

std::unique_ptr<GpuWitnessLedger> GpuWitnessLedger::recover(const std::string& dir,
        GpuWitnessScope scope,const std::string& authorized,std::uint64_t minimum,
        std::optional<WitnessRestart> restart,std::optional<std::uint64_t> volume) {
    if (!scope.valid() || !valid_boot(authorized) || (restart && !valid_boot(restart->previous_boot)))
        return {};
    auto ledger = std::unique_ptr<GpuWitnessLedger>(new GpuWitnessLedger(std::move(scope)));
    auto& file = ledger->file_;
    file = detail::DurableFile::open(dir,false,volume);
    if (!file) return {};
    auto& bytes = ledger->committed_;
    bytes = file->load(max_bytes,restart ? restart->previous_boot : "");
    ipc::wire::Reader r{bytes};
    const auto format = r.get(4);
    if ((format!=magic && format!=extended) || r.get()!=volume.value_or(0)) return {};
    if (!(detail::get_scope(r)==ledger->scope_)) return {};
    const auto state = detail::get_floor(r);
    const auto count = r.get(2);
    if (!count || count>max_boots || state.authorized_boot!=authorized ||
        state.revision<minimum || (restart && !(state==restart->expected))) return {};
    auto& boots = ledger->boots_;
    auto read_boots = [&](std::vector<std::string>& out,std::size_t n) {
        for (std::size_t i=0; i<n; ++i) {
            auto boot = r.string();
            if (!ledger->fresh_boot(boot)) return false;
            out.push_back(std::move(boot));
        }
        return true;
    };
    if (!read_boots(boots,count)) return {};
    if (format==extended) {
        const auto retired = r.get(2);
        if (count<2 || !retired || retired>max_boots-count ||
            !read_boots(ledger->abandoned_,retired)) return {};
    }
    const bool pending = state.boot!=authorized;
    if (!r.done() || boots.back()!=authorized || (pending && count<2) ||
        boots[count-1-pending]!=state.boot || (count>1 && state.revision<count-pending) ||
        (!state.revision && state.image_digest)) return {};
    ledger->floor_ = state;
    if (restart && !ledger->save(state)) return {};
    return ledger;
}

bool GpuWitnessLedger::save(const GpuWitnessFloor& next) {
    ipc::wire::Writer w(max_bytes);
    w.put(abandoned_.empty() ? magic : extended,4);
    w.put(file_->required_volume().value_or(0));
    detail::put_scope(w,scope_);
    detail::put_floor(w,next);
    w.put(boots_.size(),2);
    for (const auto& boot : boots_) w.string(boot);
    if (!abandoned_.empty()) {
        w.put(abandoned_.size(),2);
        for (const auto& boot : abandoned_) w.string(boot);
    }
    failed_ = true;
    if (!file_->save(w) || file_->load(max_bytes)!=w.bytes) return false;
    committed_ = std::move(w.bytes);
    floor_ = next;
    failed_ = false;
    return true;
}

bool GpuWitnessLedger::intact() const {
    if (failed_ || !file_->owned()) return false;
    // Never confirm a cached receipt over a missing, torn or rolled-back image.
    // Require a new exclusive recovery even if the file later reappears.
    if (file_->load(max_bytes)==committed_) return true;
    failed_ = true;
    return false;
}

std::optional<GpuWitnessFloor> GpuWitnessLedger::floor() const {
    if (!intact()) return {};
    return floor_;
}

bool GpuWitnessLedger::acknowledge(const GpuJournalReceipt& r) {
    if (!scope_.matches(r) || !r.revision || !intact()) return false;
    if (!r.required_boot.empty() && r.required_boot!=floor_.authorized_boot) return false;
    if (r.revision==floor_.revision)
        return r.boot==floor_.boot && r.image_digest==floor_.image_digest;
    if (r.boot!=floor_.authorized_boot || floor_.revision==UINT64_MAX ||
        r.revision!=floor_.revision+1) return false;
    return save({r.boot,r.revision,r.image_digest,r.boot});
}

bool GpuWitnessLedger::fresh_boot(const std::string& next) const {
    return valid_boot(next) && boots_.size()+abandoned_.size()<max_boots &&
           std::find(boots_.begin(),boots_.end(),next)==boots_.end() &&
           std::find(abandoned_.begin(),abandoned_.end(),next)==abandoned_.end();
}

bool GpuWitnessLedger::authorize_boot(const GpuWitnessFloor& expected,const std::string& next) {
    if (!intact() || !(floor_==expected) || !floor_.revision || !fresh_boot(next) ||
        floor_.authorized_boot!=floor_.boot) return false;
    failed_ = true; // keep the instance closed if allocation throws during the change
    boots_.push_back(next);
    return save({floor_.boot,floor_.revision,floor_.image_digest,next});
}

bool GpuWitnessLedger::replace_pending_boot(const GpuWitnessFloor& expected,const std::string& next) {
    if (!intact() || !(floor_==expected) || !fresh_boot(next) ||
        floor_.authorized_boot==floor_.boot) return false;
    // Only an unused approval can move. Persist the exclusion and replacement
    // in the same image. No synthetic receipt and no change to the last writer.
    failed_ = true;
    abandoned_.push_back(floor_.authorized_boot);
    boots_.back() = next;
    return save({floor_.boot,floor_.revision,floor_.image_digest,next});
}
}  // namespace andormu::edge
