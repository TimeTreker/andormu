#include "andormu/edge/modes.hpp"

#include <algorithm>
#include <limits>
#include <tuple>

namespace andormu::edge {
namespace {
struct Event {
    Time at;
    bool reserve;
    const Demand* demand;
};
}  // namespace

Result<TransitionReport> assess_transition(const TransitionBudget& b) {
    const auto& c = b.coverage;
    TransitionReport report;
    report.covered = std::min({b.horizon,c.grants,c.clock,c.inputs,c.state,c.device,c.valid_output});
    if (b.horizon<=0 || b.allowed_gap<0 || b.response_deadline<0 || report.covered<0)
        return Diagnostic{Error::InvalidTime,{},"invalid transition or service window"};
    if (b.resources.empty())
        return Diagnostic{Error::InvalidProgram,{},"missing capacity limits"};

    // Pair each release with its own reservation. A retained log cannot
    // assume its reader will acknowledge records during a partition.
    std::vector<Event> events;
    for (const auto& d : b.demands) {
        const auto it = b.resources.find(d.resource);
        if (it==b.resources.end() || !d.units || (it->second.retained && d.released_at))
            return Diagnostic{Error::InvalidProgram,d.resource,"unaccounted demand or release"};
        if (d.start<0 || d.start>=b.horizon || (d.released_at && *d.released_at<=d.start))
            return Diagnostic{Error::InvalidTime,d.resource,"invalid demand interval"};
        events.push_back({d.start,true,&d});
        if (d.released_at && *d.released_at<b.horizon)
            events.push_back({*d.released_at,false,&d});
    }
    std::sort(events.begin(),events.end(),[](const Event& a,const Event& b) {
        return std::tie(a.at,a.reserve,a.demand->resource) <
               std::tie(b.at,b.reserve,b.demand->resource);
    });
    std::map<std::string,std::uint64_t> used;
    auto observe = [&](const std::string& resource,Time at,std::uint64_t count) {
        auto& peak = report.peak[resource];
        peak = std::max(peak,count);
        if (count>b.resources.at(resource).limit && !report.exhausted)
            report.exhausted = Shortfall{resource,at};
    };
    for (const auto& [name,capacity] : b.resources) {
        if (name.empty()) return Diagnostic{Error::InvalidProgram,{},"empty resource name"};
        used[name] = capacity.initial;
        observe(name,0,capacity.initial);
    }
    for (const auto& event : events) {
        const auto& d = *event.demand;
        auto& count = used.at(d.resource);
        if (!event.reserve) {
            count -= d.units;
            continue;
        }
        if (d.units>std::numeric_limits<std::uint64_t>::max()-count)
            return Diagnostic{Error::Overflow,d.resource,"capacity sum"};
        count += d.units;
        observe(d.resource,event.at,count);
    }
    if (report.exhausted) report.covered = std::min(report.covered,report.exhausted->at);

    const auto& r = b.recovery;
    bool bounded = true;
    Time total = 0;
    for (const auto& part : {r.detect,r.isolate,r.drain,r.reconcile,r.activate,r.first_output,r.margin}) {
        if (!part) { bounded = false; continue; }
        if (*part<0) return Diagnostic{Error::InvalidTime,{},"negative recovery bound"};
        if (*part>std::numeric_limits<Time>::max()-total)
            return Diagnostic{Error::Overflow,{},"recovery bound sum"};
        total += *part;
    }
    if (bounded) {
        report.takeover = total;
        report.gap = std::max<Time>(0,total-report.covered);
        report.fits = !report.exhausted && total<=b.horizon && total<=b.response_deadline &&
                      *report.gap<=b.allowed_gap;
    }
    return report;
}
}  // namespace andormu::edge
