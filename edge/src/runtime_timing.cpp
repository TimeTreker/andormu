#include "receipts.hpp"
#include "cpu_timing.hpp"

namespace andormu::edge::detail {
using namespace ipc;
namespace {
std::optional<TimingLimit> rejected_limit(std::optional<Error> issue) {
    if (!issue) return {};
    switch (*issue) {
    case Error::MissedSlot: return TimingLimit::Start;
    case Error::Cutoff: return TimingLimit::Cutoff;
    case Error::NotVisible: return TimingLimit::Visibility;
    case Error::Age: return TimingLimit::Age;
    case Error::Skew: return TimingLimit::Skew;
    default: return {};
    }
}

bool same(const TimingEvent& a,const TimingEvent& b) {
    return a.task==b.task && a.lane==b.lane && a.port==b.port && a.constraint==b.constraint &&
           a.limit==b.limit && a.observed==b.observed && a.in_flight==b.in_flight &&
           a.output==b.output && a.action==b.action;
}
}  // namespace

// The transport has checked the slice, independent sequence and wire shape.
// ReceiptState owns the only view of confirmed producer outputs.
Status ReceiptState::observe(const Message& m,Time activation,DomainReport& report) {
    if (!activation || m.sent_at<activation || !report.ready || report.drained ||
        report.stopped || !m.timing) return Status::Invalid;
    const auto& e = *m.timing;
    const auto found = slots.find(e.task);
    if (found==slots.end() || report.records.count(e.task)) return Status::Invalid;
    const auto& slot = *found->second;
    refresh(slot);
    const auto elapsed = m.sent_at-activation;
    if (e.lane!=slot.task.lane || slot.start-boundary>elapsed ||
        slot.task.timeout[e.constraint]!=e.action ||
        (degraded_after && slot.task.timeout.skip_on_degrade && slot.start-boundary>*degraded_after))
        return Status::Invalid;

    const auto prior = report.timing.find(e.task);
    const bool chain = e.constraint==TimingLimit::EndToEnd;
    if (chain && !slot.end_to_end_deadline) return Status::Invalid;
    const bool hard = chain || e.constraint==TimingLimit::Deadline;
    if (prior!=report.timing.end()) {
        for (const auto& previous : prior->second)
            if (previous.constraint==e.constraint)
                return same(previous,e) ? Status::Duplicate : Status::Conflict;
        const auto& last = prior->second.back();
        if (!hard || prior->second.front().constraint!=TimingLimit::Budget ||
            last.observed>e.observed || (!last.in_flight &&
            (e.in_flight || last.observed!=e.observed || last.output!=TimingOutput::Suppressed)))
            return Status::Invalid;
    } else if (hard) return Status::Invalid;

    // A running callback must have had a legal handoff. The lane and all
    // required producers were reconciled before this task was dispatched.
    if (e.constraint!=TimingLimit::Start || e.in_flight) {
        const auto& lane = lanes.at(e.lane);
        if (lane.timeline.released()!=slot.sequence-1 || lane.free_at>slot.start) return Status::Invalid;
    }
    if (e.constraint==TimingLimit::Start || e.constraint==TimingLimit::Budget || hard) {
        if ((e.constraint!=TimingLimit::Start || e.in_flight) &&
            !std::holds_alternative<Snapshot>(freeze(slot,outputs))) return Status::Invalid;
        const auto bound = chain ? *slot.end_to_end_deadline :
            e.constraint==TimingLimit::Deadline ? slot.task.deadline :
            e.constraint==TimingLimit::Start ? slot.cpu_start_limit() : slot.finish;
        if (e.limit!=bound || e.observed-boundary>elapsed) return Status::Invalid;
        if (e.constraint==TimingLimit::Budget) {
            const bool pending = e.in_flight && e.action==TimeoutAction::Warn &&
                                 e.observed<=slot.completion_limit();
            if ((e.output==TimingOutput::Pending)!=pending ||
                (e.observed>slot.completion_limit() && e.output==TimingOutput::Published)) return Status::Invalid;
        }
    } else {
        // Registration includes modeled transfer. It can exceed sender time.
        // Recompute the exact failed port, threshold and value at logical freeze.
        auto frozen = freeze(slot,outputs);
        const auto* issue = std::get_if<Diagnostic>(&frozen);
        if (!issue || rejected_limit(issue->code)!=e.constraint) return Status::Invalid;
        CpuRecord r;
        r.task = e.task; r.lane = e.lane; r.issue = *issue;
        TimingFlags flags;
        std::vector<TimingEvent> expected;
        observe_timing(slot,r,outputs,flags,slot.start,false,expected);
        if (expected.size()!=1 || !same(e,expected.front())) return Status::Invalid;
    }
    report.timing[e.task].push_back(e);
    if (e.action==TimeoutAction::Degrade && !degraded_after) {
        degraded_after = elapsed;
        report.degraded = true;
    }
    return Status::Ok;
}

// Require the exact set of crossings before accepting a live terminal. A
// notification about active work is a lower bound on its eventual finish.
bool ReceiptState::matches_timing(const Progress& p,const DomainReport& report) const {
    const auto found = slots.find(p.task);
    if (found==slots.end()) return false;
    const auto& slot = *found->second;
    if (degraded_after && slot.task.timeout.skip_on_degrade && slot.start-boundary>*degraded_after &&
        p.outcome!=CpuOutcome::Cancelled) return false;
    const auto it = report.timing.find(p.task);
    const auto issue = rejected_limit(p.issue);
    if (!p.started) {
        if (!issue) return it==report.timing.end();
        if (it==report.timing.end() || it->second.size()!=1) return false;
        const auto& e = it->second.front();
        if (e.constraint!=*issue) return false;
        if (!p.finished) return !e.in_flight;
        return e.in_flight ? e.observed<=*p.finished : e.observed==*p.finished;
    }
    if (!p.finished) return false;
    if (*p.finished<=slot.finish) return it==report.timing.end();
    const bool late = *p.finished>slot.task.deadline;
    const bool stale = slot.end_to_end_deadline && *p.finished>*slot.end_to_end_deadline;
    if (it==report.timing.end() || it->second.size()!=1u+late+stale ||
        it->second.front().constraint!=TimingLimit::Budget) return false;
    for (const auto& e : it->second) {
        if (e.in_flight) {
            if (e.observed>*p.finished) return false;
        } else if (e.observed!=*p.finished) return false;
        if (e.output!=TimingOutput::Pending &&
            (e.output==TimingOutput::Published)!=(p.outcome==CpuOutcome::Completed)) return false;
    }
    return true;
}
}  // namespace andormu::edge::detail
