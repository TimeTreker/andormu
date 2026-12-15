#include "andormu/edge/reconciliation.hpp"
#include "andormu/edge/validator.hpp"
#include "durable.hpp"
#include "receipts.hpp"

#include <algorithm>

namespace andormu::edge {
namespace {
using namespace ipc;
bool applicable(const Message& m,bool historical=false) {
    using namespace std::chrono;
    return (m.kind==Kind::Progress || m.kind==Kind::Drained || m.kind==Kind::Stopped) &&
        (historical || m.sent_at<=duration_cast<microseconds>(steady_clock::now().time_since_epoch()).count());
}

struct Prefix {
    Prefix(const Plan& plan,Slice slice) : state(plan) {
        report.slice = slice;
        report.ready = true;
        report.confirmed = 2;
    }
    detail::ReceiptState state;
    DomainReport report;
    std::vector<Packet> history;
    std::size_t bytes = 0;

    Status append(const Packet& packet,Time activation,bool historical=false) {
        if (packet.size()>max_packet || packet.size()+8>detail::DurableFile::limit-bytes)
            return Status::Full;
        const auto m = decode(packet);
        if (!m || !applicable(*m,historical)) return Status::Invalid;
        if (!(m->slice==report.slice)) return Status::Stale;
        if (m->seq!=report.confirmed+1) return Status::Invalid;
        const auto status = state.apply(*m,activation,report);
        if (status==Status::Ok || status==Status::Duplicate) {
            history.push_back(packet);
            bytes += packet.size()+8;
            ++report.confirmed;
        }
        return status;
    }
};
}  // namespace

struct RuntimeReconciler::Impl {
    Impl(Plan p,Slice expected,Time at,std::size_t limit)
        : plan(std::move(p)),activation(at),capacity(limit),prefix(plan,expected) {}
    Plan plan;
    Time activation;
    std::size_t capacity;
    Prefix prefix;
    std::map<std::uint64_t,Packet> pending;
    std::uint64_t required = 0;

    Status flush(Prefix& candidate) const {
        for (auto it=pending.upper_bound(candidate.report.confirmed); it!=pending.end(); ++it) {
            if (candidate.report.stopped) return Status::Invalid;
            if (it->first!=candidate.report.confirmed+1) return Status::Gap;
            if (std::next(it)!=pending.end()) {
                const auto message = decode(it->second);
                if (!message || message->kind==Kind::Stopped) return Status::Invalid;
            }
            const auto status = candidate.append(it->second,activation);
            if (status!=Status::Ok && status!=Status::Duplicate) return status;
        }
        return Status::Ok;
    }
    void trim() {
        pending.erase(pending.begin(),pending.upper_bound(prefix.report.confirmed));
    }
};

RuntimeReconciler::RuntimeReconciler(std::unique_ptr<Impl> impl) : impl_(std::move(impl)) {}
RuntimeReconciler::~RuntimeReconciler() = default;

std::unique_ptr<RuntimeReconciler> RuntimeReconciler::create(
        Slice expected,const Graph& graph,Plan plan,Time activation,std::size_t pending_limit) {
    if (!pending_limit || pending_limit>64 || activation<=0 || !expected.run.valid() ||
        !expected.local.valid() || expected.digest!=fingerprint(plan) || validate(graph,plan)) return {};
    for (const auto& slot : plan.slots()) if (!detail::receipt_size(expected,slot)) return {};
    return std::unique_ptr<RuntimeReconciler>(new RuntimeReconciler(
        std::make_unique<Impl>(std::move(plan),expected,activation,pending_limit)));
}

const DomainReport& RuntimeReconciler::report() const { return impl_->prefix.report; }
std::uint64_t RuntimeReconciler::next() const { return report().confirmed+1; }
bool RuntimeReconciler::needs_snapshot() const { return impl_->required!=0; }

Status RuntimeReconciler::accept(const Message& message) {
    auto& s = *impl_;
    if (!(message.slice==report().slice) || message.seq<3) return Status::Stale;
    auto packet = encode(message);
    if (packet.empty() || !applicable(message) || message.sent_at<s.activation) return Status::Invalid;
    const auto seq = message.seq;
    if (seq<next())
        return s.prefix.history[seq-3]==packet ? Status::Duplicate : Status::Conflict;
    if (report().stopped) return Status::Invalid;
    const auto it = s.pending.find(seq);
    if (it!=s.pending.end()) return it->second==packet ? Status::Duplicate : Status::Conflict;
    if (s.required || (seq>next() && s.pending.size()>=s.capacity)) {
        // Lost overlap requires a new cut covering even the highest discarded delta.
        s.required = std::max(s.required,seq);
        if (!s.pending.empty()) s.required = std::max(s.required,s.pending.rbegin()->first);
        return Status::Full;
    }
    if (seq>next()) {
        s.pending.emplace(seq,std::move(packet));
        return Status::Gap;
    }
    if (message.kind==Kind::Stopped && !s.pending.empty()) return Status::Invalid;
    auto status = s.prefix.append(packet,s.activation);
    if (status!=Status::Ok && status!=Status::Duplicate) return status;
    const auto applied = s.flush(s.prefix);
    s.trim();
    return applied==Status::Ok ? status : applied;
}

Status RuntimeReconciler::install(const ReceiptSnapshot& snapshot) {
    return install_impl(snapshot,false);
}

Status RuntimeReconciler::install_impl(const ReceiptSnapshot& snapshot,bool historical) {
    auto& s = *impl_;
    if (!(snapshot.slice==report().slice) || snapshot.activation!=s.activation ||
        snapshot.packets.size()<s.prefix.history.size()) return Status::Stale;
    if (snapshot.packets.size()+2<s.required) return Status::Full;
    Prefix candidate(s.plan,snapshot.slice);
    for (std::size_t i=0; i<snapshot.packets.size(); ++i) {
        const auto& packet = snapshot.packets[i];
        const auto overlap = s.pending.find(i+3);
        if ((i<s.prefix.history.size() && s.prefix.history[i]!=packet) ||
            (overlap!=s.pending.end() && overlap->second!=packet)) return Status::Conflict;
        const auto status = candidate.append(packet,s.activation,historical);
        if (status!=Status::Ok && status!=Status::Duplicate) return status;
    }
    const auto applied = s.flush(candidate);
    if (applied!=Status::Ok && applied!=Status::Gap) return applied;
    s.prefix = std::move(candidate);
    s.required = 0;
    s.trim();
    return applied;
}
}  // namespace andormu::edge
