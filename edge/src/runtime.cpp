#include "andormu/edge/runtime.hpp"
#include "andormu/edge/timeline.hpp"
#include "andormu/edge/validator.hpp"
#include "freeze.hpp"

#include <cerrno>
#include <climits>
#include <poll.h>

namespace andormu::edge {
namespace {
using namespace ipc;
using namespace std::chrono;
using Clock = steady_clock;
Time now() { return duration_cast<microseconds>(Clock::now().time_since_epoch()).count(); }

struct Link {
    const Channel& channel;
    pid_t peer;
    Slice slice;
    Inbox inbox;
    std::uint64_t seq = 0;

    Link(const Channel& c,pid_t pid,Slice s) : channel(c), peer(pid), slice(s), inbox(s) {}
    Status send(Kind kind,Time activation = 0,std::optional<Progress> p = {}) {
        auto status = channel.send({slice,kind,seq+1,now(),activation,std::move(p)});
        if (status == Status::Ok) ++seq;
        return status;
    }
    Status expect(Kind kind,Message& m,milliseconds timeout) {
        const auto deadline = Clock::now()+timeout;
        while (Clock::now() < deadline) {
            auto left = ceil<milliseconds>(deadline-Clock::now());
            auto status = channel.receive(peer,m,left);
            if (status != Status::Ok) return status;
            status = inbox.accept(m);
            if (status == Status::Duplicate) continue;
            if (status != Status::Ok) return status;
            return m.kind == kind ? Status::Ok : Status::Invalid;
        }
        return Status::Timeout;
    }
};

Progress progress(const CpuRecord& r) {
    Progress p{r.task,r.lane,r.sequence,r.planned,r.started,r.finished,r.outcome,{}};
    if (r.issue) p.issue = r.issue->code;
    if (r.snapshot)
        for (const auto& input : r.snapshot->inputs)
            p.inputs.emplace_back(input.port,input.producer);
    return p;
}

bool fits(const Slice& slice,const Slot& slot) {
    Progress p{slot.task.id,slot.task.lane,slot.sequence,slot.start,
               slot.start,slot.finish,CpuOutcome::Failed,{},Error::CallbackFailed};
    for (const auto& b : slot.task.inputs) p.inputs.emplace_back(b.port,b.producer);
    return !encode({slice,Kind::Progress,1,0,0,std::move(p)}).empty();
}

bool valid(const Progress& p,const Slot& slot) {
    if (p.lane != slot.task.lane || p.slot != slot.sequence || p.planned != slot.start)
        return false;
    switch (p.outcome) {
    case CpuOutcome::Completed:
    case CpuOutcome::Cancelled: if (p.issue) return false; break;
    case CpuOutcome::Expired: if (p.issue != Error::Deadline) return false; break;
    case CpuOutcome::Failed: if (p.issue != Error::CallbackFailed) return false; break;
    case CpuOutcome::Rejected:
        if (!p.issue || (p.finished && p.issue != Error::MissedSlot) ||
            p.issue == Error::Deadline || p.issue == Error::CallbackFailed) return false;
        break;
    }
    if (p.started) {
        if (!p.finished || *p.started < slot.start || *p.started >= slot.finish ||
            *p.finished < *p.started || p.outcome == CpuOutcome::Cancelled ||
            p.outcome == CpuOutcome::Rejected) return false;
        if (p.outcome != CpuOutcome::Failed &&
            (p.outcome == CpuOutcome::Expired) != (*p.finished > slot.task.deadline)) return false;
    } else {
        if (p.outcome != CpuOutcome::Cancelled && p.outcome != CpuOutcome::Rejected) return false;
        if (!p.finished) return p.inputs.empty();
        if (p.outcome != CpuOutcome::Rejected || *p.finished < slot.finish) return false;
    }
    if (p.inputs.size() != slot.task.inputs.size()) return false;
    for (std::size_t i=0; i<p.inputs.size(); ++i) {
        const auto& input = slot.task.inputs[i];
        if (p.inputs[i].first != input.port || p.inputs[i].second != input.producer) return false;
    }
    return true;
}

struct ObservedLane {
    explicit ObservedLane(std::size_t count) : timeline(count) {}
    Timeline timeline;
    Time free_at = 0;
};
struct Peer {
    Link link;
    DomainReport& report;
    Time boundary;
    std::map<std::string,const Slot*> slots;
    detail::Outputs outputs;
    std::map<std::string,ObservedLane> lanes;

    // Terminal notifications from a single dispatcher must prove each handoff.
    // A rejected later reservation can arrive before the active one completes.
    bool reconcile(const Progress& p,const Slot& slot) {
        auto& lane = lanes.at(p.lane);
        if (!p.finished) return lane.timeline.cancel(slot.sequence);
        auto frozen = detail::freeze(slot,outputs);
        const auto* snapshot = std::get_if<Snapshot>(&frozen);
        if (!snapshot || lane.free_at > slot.start || !lane.timeline.start(slot.sequence) ||
            !lane.timeline.complete(slot.sequence)) return false;
        lane.free_at = *p.finished;
        if (p.outcome == CpuOutcome::Completed)
            outputs.emplace(p.task,PriorOutput{slot.task.output_type,*p.finished,snapshot->origin});
        return true;
    }

    Status apply(Message& m,Time activation) {
        if (m.sent_at > now()) return Status::Invalid;
        if (!report.ready) {
            if (m.kind == Kind::Register && link.seq == 0) return link.send(Kind::Load);
            if (m.kind != Kind::Ready || link.seq != 1) return Status::Invalid;
            report.ready = true;
        } else if (!activation || m.sent_at < activation) {
            return Status::Invalid;
        } else if (report.drained) {
            if (m.kind != Kind::Stopped || link.seq != 3 || report.stopped) return Status::Invalid;
            report.stopped = true;
        } else if (m.kind == Kind::Drained) {
            if (report.records.size() != slots.size()) return Status::Invalid;
            report.drained = true;
            return link.send(Kind::Stop);
        } else {
            if (m.kind != Kind::Progress) return Status::Invalid;
            const auto& p = *m.progress;
            auto slot = slots.find(p.task);
            if (slot == slots.end() || !valid(p,*slot->second)) return Status::Invalid;
            if (p.finished && *p.finished-boundary > m.sent_at-activation)
                return Status::Invalid;
            const auto it = report.records.find(p.task);
            if (it != report.records.end()) {
                const auto& old = it->second;
                if (old.outcome != p.outcome || old.started != p.started ||
                    old.finished != p.finished || old.inputs != p.inputs || old.issue != p.issue)
                    return Status::Conflict;
                return Status::Duplicate;
            }
            if (!reconcile(p,*slot->second)) return Status::Invalid;
            report.records.emplace(p.task,p);
            report.delivery_us.push_back(now()-m.sent_at);
        }
        return Status::Ok;
    }
};

Status supervise(std::vector<Peer>& peers,RuntimeReport& result,milliseconds timeout,
                 milliseconds lead) {
    std::vector<pollfd> wait;
    for (const auto& p : peers) wait.push_back({p.link.channel.fd(),POLLIN,0});
    auto deadline = Clock::now()+timeout;
    std::size_t ready = 0, stopped = 0;
    while (stopped < peers.size()) {
        const auto left = ceil<milliseconds>(deadline-Clock::now()).count();
        if (left <= 0) return Status::Timeout;
        const int n = ::poll(wait.data(),wait.size(),static_cast<int>(left));
        if (n < 0 && errno == EINTR) continue;
        if (n < 0) return Status::Lost;
        if (!n) return Status::Timeout;
        for (std::size_t i=0; i<wait.size(); ++i) {
            if (!wait[i].revents) continue;
            auto& p = peers[i];
            Message m{};
            auto status = p.link.channel.receive(p.link.peer,m,milliseconds(0));
            if (status != Status::Ok) return status;
            status = p.link.inbox.accept(m);
            if (status == Status::Duplicate) continue;
            if (status != Status::Ok) return status;
            status = p.apply(m,result.activation);
            if (status != Status::Ok && status != Status::Duplicate) return status;
            p.report.confirmed = m.seq;
            if (status == Status::Duplicate) continue;
            deadline = Clock::now()+timeout;
            if (m.kind == Kind::Ready && ++ready == peers.size()) {
                result.activation = now()+duration_cast<microseconds>(lead).count();
                for (auto& target : peers) {
                    status = target.link.send(Kind::Activate,result.activation);
                    if (status != Status::Ok) return status;
                }
            }
            if (p.report.stopped) { wait[i].fd = -1; ++stopped; }
        }
    }
    return Status::Ok;
}
}  // namespace

RuntimeReport RuntimeMaster::run(std::vector<CpuDomain> domains,milliseconds timeout,
                                 milliseconds lead) {
    RuntimeReport result;
    if (used_ || !run_.valid() || domains.empty() || timeout.count() > INT_MAX ||
        lead.count() <= 0 || timeout <= lead) return result;
    used_ = true;
    std::vector<Peer> peers;
    std::set<std::string> tasks,lanes;
    std::set<pid_t> pids;
    for (const auto& d : domains) {
        if (!d.owner.valid() || d.pid <= 0 || !pids.insert(d.pid).second ||
            d.channel.fd() < 0 || result.domains.count(d.owner.domain) ||
            validate(d.graph,d.plan) || d.plan.boundary().at != domains.front().plan.boundary().at)
            return result;
        auto& report = result.domains[d.owner.domain];
        report.slice = {run_,d.owner,fingerprint(d.plan)};
        Peer peer{Link(d.channel,d.pid,report.slice),report,d.plan.boundary().at,{},
                  d.plan.boundary().outputs,{}};
        std::map<std::string,std::size_t> local;
        for (const auto& slot : d.plan.slots()) {
            if (!fits(report.slice,slot)) return result;
            if (!tasks.insert(slot.task.id).second || lanes.count(slot.task.lane)) return result;
            ++local[slot.task.lane];
            peer.slots.emplace(slot.task.id,&slot);
        }
        for (const auto& [name,count] : local) {
            lanes.insert(name);
            peer.lanes.try_emplace(name,count);
        }
        peers.push_back(std::move(peer));
    }
    result.status = supervise(peers,result,timeout,lead);
    return result;
}

LocalReport serve_cpu(Channel channel,pid_t master,RunId run,Owner owner,Graph graph,
                      Plan plan,CpuProgram program,milliseconds timeout) {
    if (timeout.count() <= 0 || timeout.count() > INT_MAX) return {Status::Invalid,{}};
    Link link(channel,master,{run,owner,fingerprint(plan)});
    for (const auto& slot : plan.slots())
        if (!fits(link.slice,slot)) return {Status::Invalid,{}};
    Message m{};
    auto status = link.send(Kind::Register);
    if (status == Status::Ok) status = link.expect(Kind::Load,m,timeout);
    if (status != Status::Ok) return {status,{}};
    LocalScheduler local(std::move(graph),std::move(plan),std::move(program));
    CpuHooks hooks;
    hooks.arm = [&]() -> std::optional<Clock::time_point> {
        status = link.send(Kind::Ready);
        if (status == Status::Ok) status = link.expect(Kind::Activate,m,timeout);
        if (status != Status::Ok) return {};
        const auto at = now();
        if (m.activate_at <= at || m.activate_at-at > duration_cast<microseconds>(timeout).count()) {
            status = Status::Invalid;
            return {};
        }
        return Clock::time_point(microseconds(m.activate_at));
    };
    hooks.terminal = [&](const CpuRecord& r) {
        if (status == Status::Ok) status = link.send(Kind::Progress,0,progress(r));
        return status == Status::Ok;
    };
    auto execution = local.run(hooks);
    if (status == Status::Ok && std::holds_alternative<Diagnostic>(execution))
        status = Status::Invalid;
    if (status == Status::Ok) status = link.send(Kind::Drained);
    if (status == Status::Ok) status = link.expect(Kind::Stop,m,timeout);
    if (status == Status::Ok) status = link.send(Kind::Stopped);
    return {status,std::move(execution)};
}
}  // namespace andormu::edge
