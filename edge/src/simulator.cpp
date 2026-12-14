#include "andormu/edge/simulator.hpp"
#include "andormu/edge/timeline.hpp"

#include <functional>
#include <limits>
#include <map>
#include <queue>
#include <tuple>

namespace andormu::edge {
namespace {
enum class Action { Finish, TryStart };
struct Event {
    Time at;
    Action action;
    const Slot* slot;
    bool operator>(const Event& rhs) const {
        return std::tie(at,action,slot->task.id) >
               std::tie(rhs.at,rhs.action,rhs.slot->task.id);
    }
};

struct Output {
    Time finish;
    Stamp stamp;
};

using Outputs = std::map<std::string, Output>;
constexpr auto limit = std::numeric_limits<Time>::max();

Result<Snapshot> freeze(const Slot& slot, const Outputs& outputs) {
    std::vector<Arrival> candidates;
    for (const auto& binding : slot.task.inputs) {
        auto it = outputs.find(binding.producer);
        if (it == outputs.end())
            return Diagnostic{Error::MissingInput, slot.task.id, binding.port};
        const auto& out = it->second;
        if (out.finish > limit - binding.transfer)
            return Diagnostic{Error::Overflow, slot.task.id, binding.port};
        candidates.push_back({binding.port, binding.producer,
                              out.finish + binding.transfer, out.stamp});
    }
    return resolve(slot.task,slot.start,std::move(candidates));
}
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
    Outputs outputs;
    for (const auto& [id, prior] : plan.boundary().outputs)
        outputs.emplace(id, Output{prior.finish, prior.stamp});
    std::map<std::string,Stamp> running;
    Trace trace;
    while (!queue.empty()) {
        const Event e = queue.top();
        queue.pop();
        const auto& slot = *e.slot;
        const auto& t = slot.task;
        auto& lane = lanes.at(t.lane);
        if (e.action == Action::Finish) {
            auto active = running.find(t.id);
            if (active == running.end() || !lane.complete(slot.sequence))
                return Diagnostic{Error::Invariant,t.id,"unmatched completion"};
            const bool expired = e.at > t.deadline;
            Record record{e.at,t.id,expired ? Phase::Expired : Phase::Completed,
                          lane.released(),e.at > slot.finish,{},{}};
            if (expired) record.issue = Diagnostic{Error::Deadline,t.id,"late output"};
            else outputs.emplace(t.id,Output{e.at,active->second});
            running.erase(active);
            trace.push_back(std::move(record));
            continue;
        }

        const auto injected = overrides.find(t.id);
        const bool cancel = injected != overrides.end() && !injected->second;
        std::optional<Diagnostic> reason;
        std::optional<Snapshot> snapshot;
        if (!cancel) {
            if (lane.released() != slot.sequence - 1) {
                reason = Diagnostic{Error::Blocked,t.id,t.lane};
            } else {
                auto result = freeze(slot,outputs);
                if (auto* error = std::get_if<Diagnostic>(&result)) reason = *error;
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
