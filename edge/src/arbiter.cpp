#include "andormu/edge/arbiter.hpp"
#include "wire.hpp"

#include <climits>
#include <unistd.h>

namespace andormu::edge {
namespace {
using ipc::Status;
using std::chrono::milliseconds;
enum class Op : std::uint8_t { Request=1, Commit=2, Abort=3 };

ipc::Packet encode(const TransitionKey& k,Op op) {
    if (!k.id || !k.source.valid() || !k.target.valid() || k.source.epoch>=k.target.epoch ||
        k.decide_before<=0 || k.decide_before>k.boundary) return {};
    ipc::wire::Writer w;
    w.put(0x45504301,4); // EPC v1
    w.put(static_cast<std::uint8_t>(op),1);
    w.put(k.id); w.put(k.digest);
    for (const auto& run : {k.source,k.target}) {
        w.put(run.session); w.put(run.master_boot); w.put(run.epoch); w.put(run.version);
    }
    w.time(k.decide_before); w.time(k.boundary);
    return std::move(w.bytes);
}
}  // namespace

Status EpochArbiter::serve(const ipc::Channel& channel,pid_t master,const Ruling& policy,
                           milliseconds timeout) {
    const auto& k = policy.key;
    const auto request = encode(k,Op::Request);
    if (request.empty() || master==getpid() || !clock_ ||
        (policy.verdict!=Verdict::Commit && policy.verdict!=Verdict::Abort))
        return Status::Invalid;
    ipc::Packet packet;
    const auto received = channel.receive_packet(master,packet,timeout);
    if (received!=Status::Ok) return received;
    if (packet!=request) return Status::Conflict;

    const bool duplicate = last_ && last_->key.id==k.id;
    if (duplicate) {
        if (requester_!=master || !(last_->key==k) || last_->verdict!=policy.verdict)
            return Status::Conflict;
    } else {
        if (!(current_==k.source) || (last_ && last_->key.id>k.id) || clock_failed_)
            return Status::Stale;
        try {
            const auto at = clock_();
            if (at<observed_) {
                clock_failed_ = true;
                return Status::Stale;
            }
            observed_ = at;
            if (at>=k.decide_before) return Status::Stale;
        } catch (...) {
            clock_failed_ = true;
            return Status::Lost;
        }
        // Commit before sending. A lost reply cannot authorize a competing successor.
        last_ = policy;
        requester_ = master;
        if (policy.verdict==Verdict::Commit) current_ = k.target;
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
