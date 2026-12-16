#include "andormu/edge/reconciliation.hpp"
#include "journal.hpp"
#include "receipts.hpp"
#include "storage.hpp"

namespace andormu::edge {
namespace {
using namespace ipc;
using detail::DurableFile;
constexpr unsigned master_magic = 0x41435401; // ACT v1
constexpr unsigned cpu_magic = 0x43505501; // CPU v1
void header(wire::Writer& w,Slice s,Time activation) {
    w.put(cpu_magic,4); detail::put_run(w,s.run);
    w.put(s.local.domain); w.put(s.local.boot); w.put(s.digest);
    w.time(activation);
}
}  // namespace

namespace detail {
wire::Writer deployment(const RuntimeReport& report) {
    wire::Writer w(DurableFile::limit);
    w.put(master_magic,4); w.time(report.activation); w.put(report.domains.size());
    for (const auto& [id,d] : report.domains) {
        put_run(w,d.slice.run);
        w.put(id); w.put(d.slice.local.boot); w.put(d.slice.digest);
    }
    return w;
}

Status journal_capacity(Slice slice,const Plan& plan,std::size_t capacity) {
    // Reserve the maximum receipt size per occurrence plus both shutdown
    // notifications before the worker reports Ready.
    wire::Writer budget;
    header(budget,slice,0);
    const auto control = encode({slice,Kind::Drained,3,0});
    const auto fixed = budget.bytes.size()+2*(8+control.size());
    if (fixed>capacity) return Status::Full;
    std::size_t left = capacity-fixed;
    for (const auto& slot : plan.slots()) {
        const auto n = receipt_size(slice,slot);
        if (!n) return Status::Invalid;
        if (n+8>left) return Status::Full;
        left -= n+8;
    }
    return Status::Ok;
}

Status ReceiptJournal::provision(const std::string& directory,Slice slice,const Plan& plan) {
    const auto status = journal_capacity(slice,plan,DurableFile::limit);
    if (status!=Status::Ok) return status;
    file_ = DurableFile::open(directory,true);
    return file_ ? Status::Ok : Status::Lost;
}

Status ReceiptJournal::check_volume(std::uint64_t expected) const {
    if (!file_ || !file_->owned() || !expected) return Status::Invalid;
    const auto profile = inspect_volume(file_->directory_fd());
    if (profile.status!=StorageStatus::Ok) return Status::Lost;
    return profile.volume==expected ? Status::Ok : Status::Stale;
}

bool ReceiptJournal::activate(Slice slice,Time at) {
    header(log_,slice,at);
    return file_->save(log_);
}
bool ReceiptJournal::append(const Packet& packet) {
    if (packet.empty()) return false;
    log_.blob(packet);
    return file_->save(log_);
}
}  // namespace detail

namespace {
std::optional<ReceiptSnapshot> load_receipts(const std::string& directory,const std::string& boot) {
    auto file = DurableFile::open(directory,false);
    if (!file) return {};
    auto bytes = file->load(DurableFile::limit,boot);
    wire::Reader r{bytes};
    if (r.get(4)!=cpu_magic) return {};
    ReceiptSnapshot cut{{detail::get_run(r),{r.get(),r.get()},r.get()},r.time(),{}};
    if (!cut.slice.run.valid() || !cut.slice.local.valid() || cut.activation<=0) return {};
    while (r.valid && r.pos<bytes.size()) {
        cut.packets.push_back(r.blob(max_packet));
        const auto m = decode(cut.packets.back());
        if (!m || !(m->slice==cut.slice) || m->seq!=cut.packets.size()+2 ||
            m->sent_at<cut.activation) return {};
    }
    if (!r.done()) return {};
    return cut;
}
}  // namespace

std::optional<ReceiptSnapshot> read_receipts(const std::string& directory) {
    return load_receipts(directory,{});
}

RuntimeReport recover_runtime(const std::string& activation_directory,RunId run,
        const std::vector<RecoveryDomain>& domains,const std::string& previous_boot) {
    RuntimeReport report;
    if (!run.valid() || domains.empty()) return report;
    for (const auto& d : domains) {
        if (!d.owner.valid() || report.domains.count(d.owner.domain)) return {};
        report.domains[d.owner.domain].slice = {run,d.owner,fingerprint(d.plan)};
    }
    auto manifest = DurableFile::open(activation_directory,false);
    auto bytes = manifest ? manifest->load(DurableFile::limit,previous_boot) : Packet{};
    wire::Reader r{bytes};
    if (r.get(4)!=master_magic || (report.activation=r.time())<=0) {
        report.status = Status::Lost;
        return report;
    }
    // Byte equality also rejects missing or surplus domains, stale boots,
    // altered plans, non-canonical ordering and trailing bytes.
    auto expected = detail::deployment(report);
    if (!expected.valid || expected.bytes!=bytes) {
        report.status = Status::Stale;
        return report;
    }
    report.historical_boot = previous_boot;
    report.status = Status::Ok;
    for (const auto& d : domains) {
        auto& out = report.domains.at(d.owner.domain);
        auto replica = RuntimeReconciler::create(out.slice,d.graph,d.plan,report.activation);
        if (!replica) {
            report.status = Status::Invalid;
            continue;
        }
        out = replica->report(); // Ready barrier, even if activation delivery is unknown
        auto snapshot = load_receipts(d.receipt_directory,previous_boot);
        // A prior boot has its own monotonic origin. Still enforce all timing
        // relative to its exact deployment, with no live deltas or reactivation.
        auto status = snapshot ? replica->install_impl(*snapshot,!previous_boot.empty()) : Status::Lost;
        if (status==Status::Ok && replica->report().confirmed<d.min_confirmed) status = Status::Stale;
        if (status!=Status::Ok) {
            report.status = status;
            continue;
        }
        out = replica->report();
        if (!out.stopped && report.status==Status::Ok) report.status = Status::Gap;
    }
    return report;
}
}  // namespace andormu::edge
