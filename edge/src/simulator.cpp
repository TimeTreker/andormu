#include "andormu/edge/simulator.hpp"
#include "andormu/edge/timeline.hpp"

#include "freeze.hpp"

#include <functional>
#include <limits>
#include <map>
#include <queue>
#include <tuple>

namespace andormu::edge {
namespace {
enum class Action { Budget, Deadline, EndToEnd, Finish, TryStart };
struct Event {
    Time at;
    Action action;
    const Slot* slot;
    bool operator>(const Event& rhs) const {
        return std::tie(at,action,slot->task.id) >
               std::tie(rhs.at,rhs.action,rhs.slot->task.id);
    }
};

constexpr auto limit = std::numeric_limits<Time>::max();
}  // namespace

Result<Trace> simulate(const Plan& plan, const std::vector<Injection>& injections) {
    std::map<std::string, std::size_t> counts;
    std::map<std::string, Time> starts;
    std::priority_queue<Event, std::vector<Event>, std::greater<Event>> queue;
    for (const auto& slot : plan.slots()) {
        ++counts[slot.task.lane];
        starts.emplace(slot.task.id,slot.start);
        queue.push({slot.start,Action::TryStart,&slot});
    }
    std::map<std::string, std::optional<Time>> overrides;
    for (const auto& inj : injections) {
        if (!starts.count(inj.task) || !overrides.emplace(inj.task,inj.duration).second)
            return Diagnostic{Error::InvalidInjection,inj.task,"unknown or duplicate"};
        if (inj.duration && (*inj.duration <= 0 || *inj.duration > limit - starts.at(inj.task)))
            return Diagnostic{Error::InvalidInjection,inj.task,"duration out of range"};
    }

    std::map<std::string, Timeline> lanes;
    for (const auto& [name,count] : counts) lanes.try_emplace(name,count);
    auto outputs = plan.boundary().outputs;
    std::map<std::string,Stamp> running;
    bool degraded = false, stopped = false;
    auto apply = [&](TimeoutAction policy) {
        degraded |= policy==TimeoutAction::Degrade;
        stopped |= policy==TimeoutAction::Stop;
    };
    Trace trace;
    while (!queue.empty()) {
        const Event e = queue.top();
        queue.pop();
        const auto& slot = *e.slot;
        const auto& t = slot.task;
        auto& lane = lanes.at(t.lane);
        if (e.action==Action::Budget || e.action==Action::Deadline || e.action==Action::EndToEnd) {
            if (running.count(t.id))
                apply(t.timeout[e.action==Action::Budget ? TimingLimit::Budget :
                                e.action==Action::Deadline ? TimingLimit::Deadline : TimingLimit::EndToEnd]);
            continue;
        }
        if (e.action == Action::Finish) {
            auto active = running.find(t.id);
            if (active == running.end() || !lane.complete(slot.sequence))
                return Diagnostic{Error::Invariant,t.id,"unmatched completion"};
            const auto expired = slot.expiry(e.at);
            Record record{e.at,t.id,expired ? Phase::Expired : Phase::Completed,
                          lane.released(),e.at > slot.finish,{},{}};
            if (expired) record.issue = Diagnostic{*expired,t.id,"late output"};
            else outputs.emplace(t.id,PriorOutput{t.output_type,e.at,active->second});
            running.erase(active);
            trace.push_back(std::move(record));
            continue;
        }

        const auto injected = overrides.find(t.id);
        const bool cancel = stopped || (degraded && t.timeout.skip_on_degrade) ||
                            (injected != overrides.end() && !injected->second);
        std::optional<Diagnostic> reason;
        std::optional<Snapshot> snapshot;
        if (!cancel) {
            if (lane.released() != slot.sequence - 1) {
                reason = Diagnostic{Error::Blocked,t.id,t.lane};
            } else {
                auto result = detail::freeze(slot,outputs);
                if (auto* error = std::get_if<Diagnostic>(&result)) {
                    reason = *error;
                    switch (error->code) {
                    case Error::Cutoff: apply(t.timeout[TimingLimit::Cutoff]); break;
                    case Error::NotVisible: apply(t.timeout[TimingLimit::Visibility]); break;
                    case Error::Age: apply(t.timeout[TimingLimit::Age]); break;
                    case Error::Skew: apply(t.timeout[TimingLimit::Skew]); break;
                    default: break;
                    }
                }
                else snapshot = std::get<Snapshot>(std::move(result));
            }
        }
        if (cancel || reason) {
            if (!lane.cancel(slot.sequence))
                return Diagnostic{Error::Invariant,t.id,"cannot close unstarted slot"};
            trace.push_back({e.at,t.id,cancel ? Phase::Cancelled : Phase::Rejected,
                             lane.released(),false,{},std::move(reason)});
            continue;
        }

        if (!lane.start(slot.sequence))
            return Diagnostic{Error::Invariant,t.id,"slot unavailable"};
        running.emplace(t.id,snapshot->origin);
        // Cross inclusive completion bounds on the next microsecond. A timer
        // only sees whether the occurrence is still running at that time.
        if (slot.finish<limit && t.timeout[TimingLimit::Budget]>=TimeoutAction::Degrade)
            queue.push({slot.finish+1,Action::Budget,&slot});
        if (t.deadline<limit && t.timeout[TimingLimit::Deadline]>=TimeoutAction::Degrade)
            queue.push({t.deadline+1,Action::Deadline,&slot});
        if (slot.end_to_end_deadline && *slot.end_to_end_deadline<limit &&
            t.timeout[TimingLimit::EndToEnd]>=TimeoutAction::Degrade)
            queue.push({*slot.end_to_end_deadline+1,Action::EndToEnd,&slot});
        trace.push_back({e.at,t.id,Phase::Started,lane.released(),false,std::move(snapshot),{}});
        const Time duration = injected == overrides.end() ? t.budget : *injected->second;
        queue.push({e.at + duration,Action::Finish,&slot});
    }
    for (const auto& [lane,count] : counts)
        if (lanes.at(lane).released() != count)
            return Diagnostic{Error::Invariant,{},"unretired slots on " + lane};
    return trace;
}
}  // namespace andormu::edge
