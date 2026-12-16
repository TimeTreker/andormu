#include "andormu/edge/arbiter.hpp"
#include "durable.hpp"

#include <climits>
#include <set>
#include <unistd.h>

namespace andormu::edge {
namespace {
using ipc::Status;
using std::chrono::milliseconds;
enum class Op : std::uint8_t { Request=1, Commit=2, Abort=3 };
constexpr unsigned ledger = 0x41524201; // ARB v1
constexpr unsigned fenced = 0x41524202; // ARB v2, awaiting a cold-start commit
constexpr unsigned guarded = 0x41564c01; // AVL v1, retained on every later ruling

ipc::Packet encode(const TransitionKey& k,Op op) {
    if (!k.id || !k.source.valid() || !k.target.valid() || k.source.epoch>=k.target.epoch ||
        k.decide_before<=0 || k.decide_before>k.boundary) return {};
    ipc::wire::Writer w;
    w.put(0x45504301,4); // EPC v1
    w.put(static_cast<std::uint8_t>(op),1);
    w.put(k.id); w.put(k.digest);
    detail::put_run(w,k.source); detail::put_run(w,k.target);
    w.time(k.decide_before); w.time(k.boundary);
    return std::move(w.bytes);
}
}  // namespace

EpochArbiter::EpochArbiter(RunId current,GlobalScheduler::Clock clock)
    : anchor_(current),current_(current),clock_(std::move(clock)) {}
EpochArbiter::~EpochArbiter() = default;

bool EpochArbiter::persist(const std::optional<Ruling>& ruling,pid_t requester,bool promote) {
    if (!file_) return true;
    ipc::wire::Writer w;
    const bool restricted = pending_ && !promote;
    if (const auto volume = file_->required_volume()) {
        w.put(guarded,4);
        w.put(*volume);
    }
    w.put(restricted ? fenced : ledger,4); detail::put_run(w,anchor_);
    w.time(observed_); w.put(clock_failed_,1);
    w.put(static_cast<std::uint64_t>(requester));
    if (restricted) {
        detail::put_run(w,*pending_);
        w.put(ruling.has_value(),1);
    }
    if (ruling) w.blob(encode(ruling->key,ruling->verdict==Verdict::Commit ? Op::Commit : Op::Abort));
    return file_->save(w);
}

std::unique_ptr<EpochArbiter> EpochArbiter::provision(const std::string& directory,RunId anchor,
                                                       GlobalScheduler::Clock clock) {
    if (!anchor.valid() || !clock) return {};
    auto arbiter = std::make_unique<EpochArbiter>(anchor,std::move(clock));
    arbiter->file_ = detail::DurableFile::open(directory,true);
    if (!arbiter->file_ || !arbiter->persist({},0)) return {};
    return arbiter;
}

std::unique_ptr<EpochArbiter> EpochArbiter::recover(const std::string& directory,RunId anchor,
        std::uint64_t min_epoch,std::uint64_t min_transition,GlobalScheduler::Clock clock,
        std::optional<std::uint64_t> required_volume) {
    return open_ledger(directory,anchor,min_epoch,min_transition,std::move(clock),{},required_volume);
}

std::unique_ptr<EpochArbiter> EpochArbiter::open_ledger(const std::string& directory,RunId anchor,
        std::uint64_t min_epoch,std::uint64_t min_transition,GlobalScheduler::Clock clock,
        const std::string& previous_boot,std::optional<std::uint64_t> required_volume) {
    if (!anchor.valid() || !clock || min_epoch<anchor.epoch) return {};
    auto arbiter = std::make_unique<EpochArbiter>(anchor,std::move(clock));
    arbiter->file_ = detail::DurableFile::open(directory,false,required_volume);
    if (!arbiter->file_) return {};
    const auto bytes = arbiter->file_->load(ipc::max_packet,previous_boot);
    ipc::wire::Reader r{bytes};
    auto version = r.get(4);
    if (version==guarded) {
        if (!required_volume || r.get()!=*required_volume) return {};
        version = r.get(4);
    }
    if ((version!=ledger && version!=fenced) || !(detail::get_run(r)==anchor)) return {};
    arbiter->observed_ = r.time();
    const auto failed = r.get(1), pid = r.get();
    if (failed>1 || pid>INT_MAX) return {};
    arbiter->clock_failed_ = failed!=0;
    bool has_ruling = pid!=0;
    if (version==fenced) {
        arbiter->pending_ = detail::get_run(r);
        const auto present = r.get(1);
        if (present>1 || (!present && pid)) return {};
        has_ruling = present!=0;
    }
    if (has_ruling) {
        const auto packet = r.blob(ipc::max_packet);
        ipc::wire::Reader p{packet};
        if (p.get(4)!=0x45504301) return {};
        const auto op = static_cast<Op>(p.get(1));
        TransitionKey key{p.get(),p.get(),detail::get_run(p),detail::get_run(p),p.time(),p.time()};
        if (!p.done() || (op!=Op::Commit && op!=Op::Abort) || encode(key,op)!=packet ||
            key.source.epoch<anchor.epoch ||
            (key.source.epoch==anchor.epoch && !(key.source==anchor))) return {};
        arbiter->requester_ = static_cast<pid_t>(pid);
        arbiter->last_ = Ruling{key,op==Op::Commit ? Verdict::Commit : Verdict::Abort};
        arbiter->current_ = op==Op::Commit ? key.target : key.source;
    }
    if (!r.done() || arbiter->current_.epoch<min_epoch ||
        (arbiter->last_ ? arbiter->last_->key.id : 0)<min_transition) return {};
    if (arbiter->pending_) {
        const auto& target = *arbiter->pending_;
        const auto& source = arbiter->current_;
        if (!target.valid() || target.epoch<=source.epoch || target.session==source.session ||
            target.master_boot==source.master_boot) return {};
    }
    return arbiter;
}

std::unique_ptr<EpochArbiter> EpochArbiter::recover_after_power_loss(const std::string& directory,
        RunId anchor,const ColdStart& restart,const std::function<bool(const ColdStart&)>& verify,
        GlobalScheduler::Clock clock,std::optional<std::uint64_t> required_volume) {
    if (!restart.valid() || !verify) return {};
    auto a = open_ledger(directory,anchor,restart.source.epoch,restart.min_transition,
                         std::move(clock),restart.previous_boot,required_volume);
    if (!a || !(a->current_==restart.source) || (a->last_ && a->last_->key.id==UINT64_MAX)) return {};
    if (a->pending_ && (restart.target.epoch<=a->pending_->epoch ||
        restart.target.session==a->pending_->session ||
        restart.target.master_boot==a->pending_->master_boot)) return {};
    try {
        if (!verify(restart)) return {};
    } catch (...) {
        return {};
    }
    // Keep the old ruling for audit and the transition floor, but its PID
    // and steady-clock timestamps cannot authorize anything on this boot.
    a->requester_ = 0;
    a->observed_ = 0;
    a->clock_failed_ = false;
    a->pending_ = restart.target;
    if (!a->persist(a->last_,0)) return {};
    return a;
}

std::unique_ptr<EpochArbiter> EpochArbiter::recover_with_gpu(const std::string& directory,
        RunId anchor,const ColdStart& restart,const std::vector<ColdGpuLane>& inventory,
        const std::function<bool(const ColdStart&)>& verify,GlobalScheduler::Clock clock) {
    if (!restart.valid() || !verify || !clock || inventory.empty()) return {};
    std::set<std::string> lanes;
    std::set<std::pair<std::uint64_t,std::uint64_t>> pools;
    std::vector<std::unique_ptr<GpuRecovery>> locked;
    std::optional<std::uint64_t> volume;
    for (const auto& item : inventory) {
        const auto& source = item.journal;
        const auto& id = source.pool.id;
        if (!(id.run==restart.source) || source.grants.empty() ||
            !lanes.insert(source.grants.front().lane).second ||
            !pools.emplace(id.allocation,id.generation).second) return {};
        auto scope = restart;
        if (!item.previous_boot.empty()) scope.previous_boot = item.previous_boot;
        auto recovered = GpuRecovery::resume_after_power_loss(source,scope);
        if (!recovered || !recovered->report().drained()) return {};
        if (locked.empty()) volume = recovered->report().required_volume;
        else if (volume!=recovered->report().required_volume) return {};
        locked.push_back(std::move(recovered));
    }
    const auto requested = restart;
    return recover_after_power_loss(directory,anchor,requested,verify,std::move(clock),volume);
}

Status EpochArbiter::serve(const ipc::Channel& channel,pid_t master,const Ruling& policy,
                           milliseconds timeout) {
    const auto& k = policy.key;
    if (file_ && !file_->owned()) return Status::Lost;
    const auto request = encode(k,Op::Request);
    if (request.empty() || master==getpid() || !clock_ ||
        (policy.verdict!=Verdict::Commit && policy.verdict!=Verdict::Abort))
        return Status::Invalid;
    ipc::Packet packet;
    const auto received = channel.receive_packet(master,packet,timeout);
    if (received!=Status::Ok) return received;
    if (packet!=request) return Status::Conflict;

    if (pending_ && !(k.target==*pending_)) return Status::Stale;
    const bool duplicate = last_ && last_->key.id==k.id;
    if (duplicate) {
        if (requester_!=master || !(last_->key==k) || last_->verdict!=policy.verdict)
            return Status::Conflict;
    } else {
        if (!(current_==k.source) || (last_ && last_->key.id>k.id) || clock_failed_)
            return Status::Stale;
        Time at;
        try { at = clock_(); } catch (...) {
            clock_failed_ = true;
            persist(last_,requester_);
            return Status::Lost;
        }
        if (at<observed_) clock_failed_ = true;
        else observed_ = at;
        if (clock_failed_ || at>=k.decide_before)
            return persist(last_,requester_) ? Status::Stale : Status::Lost;
        // Commit before sending. A lost reply cannot authorize a competing successor.
        if (!persist(policy,master,policy.verdict==Verdict::Commit)) return Status::Lost;
        last_ = policy;
        requester_ = master;
        if (policy.verdict==Verdict::Commit) {
            current_ = k.target;
            pending_.reset();
        }
    }
    const auto reply = encode(k,last_->verdict==Verdict::Commit ? Op::Commit : Op::Abort);
    const auto sent = channel.send_packet(reply);
    return sent==Status::Ok && duplicate ? Status::Duplicate : sent;
}

std::optional<Ruling> request_ruling(const ipc::Channel& channel,pid_t supervisor,
                                     const TransitionKey& key,milliseconds timeout) {
    if (supervisor<=0 || supervisor==getpid() || timeout.count()<0 || timeout.count()>INT_MAX ||
        channel.send_packet(encode(key,Op::Request))!=Status::Ok) return {};
    ipc::Packet packet;
    if (channel.receive_packet(supervisor,packet,timeout)!=Status::Ok) return {};
    if (packet==encode(key,Op::Commit)) return Ruling{key,Verdict::Commit};
    if (packet==encode(key,Op::Abort)) return Ruling{key,Verdict::Abort};
    return {};
}
}  // namespace andormu::edge
