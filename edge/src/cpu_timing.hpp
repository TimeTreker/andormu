#pragma once

#include "andormu/edge/cpu.hpp"
#include "freeze.hpp"
#include <algorithm>
#include <limits>

namespace andormu::edge::detail {
struct TimingFlags {
    bool slot = false;
    bool deadline = false;
    bool end_to_end = false;
};

// The worker can reject entry under the inbox lock, then wait for the
// scheduler lock to post that exact claim as its terminal timestamp.
// An in-flight alert must never be later than that terminal.
inline Time observe_claim(const Slot& slot,CpuRecord& record,std::optional<Time> claimed,Time at) {
    if (!claimed) return at;
    if (*claimed>=slot.cpu_start_limit()) return std::min(at,*claimed);
    record.started = claimed;
    return at;
}

// Observe after collecting ready receipts. A late dispatcher must compare
// against actual worker completion, never against receipt retirement.
inline Time observe_timing(const Slot& s, const CpuRecord& r, const Outputs& outputs,
                           TimingFlags& sent, Time now, bool active,
                           std::vector<TimingEvent>& events) {
    constexpr auto never = std::numeric_limits<Time>::max();
    const auto emit = [&](TimingLimit kind, Time limit, Time observed,
                          TimingOutput output, const std::string& port = {}) {
        events.push_back({r.task,r.lane,port,kind,limit,observed,active,output,s.task.timeout[kind]});
    };
    const auto suppressed = TimingOutput::Suppressed;
    if (!r.started) {
        if (active || (r.issue && r.issue->code==Error::MissedSlot)) {
            const Time at = active ? now : r.finished.value_or(r.decision);
            if (at<s.cpu_start_limit()) return s.cpu_start_limit();
            if (!sent.slot) emit(TimingLimit::Start,s.cpu_start_limit(),at,suppressed);
            sent.slot = true;
        } else if (r.issue) {
            const auto& issue = *r.issue;
            if (issue.code==Error::Skew && s.task.max_skew) {
                Time oldest = never, newest = 0;
                for (const auto& b : s.task.inputs) {
                    const auto sample = outputs.at(b.producer).stamp.sampled;
                    oldest = std::min(oldest,sample);
                    newest = std::max(newest,sample);
                }
                emit(TimingLimit::Skew,*s.task.max_skew,newest-oldest,suppressed);
            }
            for (const auto& b : s.task.inputs) {
                if (b.port!=issue.detail) continue;
                auto it = outputs.find(b.producer);
                if (it==outputs.end()) continue;
                if (issue.code==Error::Cutoff && b.timing)
                    emit(TimingLimit::Cutoff,b.timing->cutoff,it->second.finish+b.transfer,suppressed,b.port);
                if (issue.code==Error::NotVisible)
                    emit(TimingLimit::Visibility,s.start,it->second.finish+b.transfer,suppressed,b.port);
                if (issue.code==Error::Age && b.max_age)
                    emit(TimingLimit::Age,*b.max_age,s.start-it->second.stamp.sampled,suppressed,b.port);
            }
        }
        return never;
    }

    const Time at = r.finished.value_or(now);
    if (!sent.slot && at>s.finish) {
        const auto state = active && at<=s.completion_limit() &&
                           s.task.timeout[TimingLimit::Budget]==TimeoutAction::Warn ? TimingOutput::Pending :
                           r.output ? TimingOutput::Published : suppressed;
        emit(TimingLimit::Budget,s.finish,at,state);
        sent.slot = true;
    }
    if (!sent.deadline && at>s.task.deadline) {
        emit(TimingLimit::Deadline,s.task.deadline,at,suppressed);
        sent.deadline = true;
    }
    if (s.end_to_end_deadline && !sent.end_to_end && at>*s.end_to_end_deadline) {
        emit(TimingLimit::EndToEnd,*s.end_to_end_deadline,at,suppressed);
        sent.end_to_end = true;
    }
    if (!active) return never;
    Time bound = sent.slot ? never : s.finish;
    if (!sent.deadline) bound = std::min(bound,s.task.deadline);
    if (s.end_to_end_deadline && !sent.end_to_end) bound = std::min(bound,*s.end_to_end_deadline);
    return bound==never ? never : bound+1;  // Completion at the bound is legal.
}
}  // namespace andormu::edge::detail
