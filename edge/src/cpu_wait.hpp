#pragma once

#include "andormu/edge/cpu.hpp"
#include <algorithm>
#include <atomic>

namespace andormu::edge::detail {

// One estimator per waiting thread. Keep the current release unchanged
// across receipt interrupts, spurious wakeups and supervision rechecks.
struct WaitWindow {
    Time low = 0, high = 0, predicted = 0;
    Time release = -1, selected = 0;
    CpuWaitStats stats{};

    void configure(const AdaptiveWait& config,bool mailbox=false) {
        const auto* lead = mailbox && config.worker_lead ? &*config.worker_lead : nullptr;
        low = lead ? lead->min_us : config.min_us;
        high = predicted = lead ? lead->max_us : config.max_us;
    }

    Time lead(Time at) {
        if (release!=at) {
            release = at;
            selected = predicted;
            if (!stats.min_lead_us || selected<stats.min_lead_us) stats.min_lead_us = selected;
            stats.max_lead_us = std::max(stats.max_lead_us,selected);
        }
        return selected;
    }

    // React immediately to a slow timer. A decaying peak with a small
    // margin avoids growing the poll window on every callback overrun.
    void observe(Time late) {
        if (late<0) return;
        ++stats.samples;
        const Time sample = std::min(late,high);
        const Time target = sample+std::max<Time>(16,sample/4);
        const Time decay = (predicted+31)/32;
        const auto next = std::clamp(std::max(target,predicted-decay),low,high);
        if (next>predicted) ++stats.increases;
        if (next<predicted) ++stats.decreases;
        predicted = next;
    }

    void merge(CpuWaitStats& sum) const {
        sum.samples += stats.samples;
        sum.increases += stats.increases;
        sum.decreases += stats.decreases;
        sum.worker_polls += stats.worker_polls;
        sum.worker_fallbacks += stats.worker_fallbacks;
        if (stats.min_lead_us && (!sum.min_lead_us || sum.min_lead_us>stats.min_lead_us))
            sum.min_lead_us = stats.min_lead_us;
        sum.max_lead_us = std::max(sum.max_lead_us,stats.max_lead_us);
    }
};

// Assign early timers before activation. Oldest opportunity first, with
// the slot end and stable plan order breaking ties. A frequently scheduled
// lane cannot take every early wake from a slower peer in a repeated burst.
struct PollTurn {
    std::size_t* last;
    Time finish;
    bool* park;
};

inline void assign_timers(std::vector<PollTurn>& burst,std::size_t limit,std::size_t ticket) {
    if (burst.size()<=limit) return;
    std::stable_sort(burst.begin(),burst.end(),[](const auto& a,const auto& b) {
        return *a.last!=*b.last ? *a.last<*b.last : a.finish<b.finish;
    });
    for (std::size_t j=0; j<burst.size(); ++j) {
        *burst[j].park = j>=limit;
        if (j<limit) *burst[j].last = ticket;
    }
}

// Timers for adjacent releases can overlap. Never spin on a contended token.
class PollLimit {
    std::atomic<int> active{0};
public:
    bool acquire(int limit) {
        auto n = active.load(std::memory_order_relaxed);
        return n<limit && active.compare_exchange_strong(n,n+1,std::memory_order_relaxed);
    }
    void release() { active.fetch_sub(1,std::memory_order_relaxed); }
};
}  // namespace andormu::edge::detail
