#pragma once

#include "andormu/edge/cpu.hpp"
#include <algorithm>
#include <atomic>
#include <thread>
#if defined(__x86_64__) || defined(_M_X64)
#include <emmintrin.h>
#endif

namespace andormu::edge::detail {

inline void pause_worker() {
#if defined(__x86_64__) || defined(_M_X64)
    _mm_pause();
#else
    std::this_thread::yield();
#endif
}

// Receipt collection serializes writers under commit (local) or mutex
// (observed). The mode is only a hint to timers, never a dispatch permit.
struct PressureMonitor {
    std::atomic<bool> active{false};
    std::int64_t count = 0, late = 0;
    bool previous_high = false;

    std::size_t observe(const WakePressure& p,Time delay,CpuPressureStats& stats) {
        const bool delayed = delay>=p.late_us;
        ++stats.samples;
        stats.late += delayed;
        const bool on = active.load(std::memory_order_relaxed);
        stats.active_samples += on;
        late += delayed;
        if (++count==p.window) {
            const bool high = late>=p.enter;
            if (!on && previous_high && high) {
                active.store(true,std::memory_order_relaxed);
                ++stats.entries;
            } else if (on && late<=p.exit) {
                active.store(false,std::memory_order_relaxed);
                ++stats.exits;
            }
            previous_high = high;
            count = late = 0;
        }
        return stats.samples;
    }
};

// One estimator per waiting thread. Keep the current release unchanged
// across receipt interrupts, spurious wakeups and supervision rechecks.
struct WaitWindow {
    Time low = 0, high = 0, predicted = 0;
    Time release = -1, selected = 0;
    const PressureMonitor* pressure = nullptr;
    Time busy_low = 0, busy_high = 0;
    int normal = 0, peak = 0, limit = 0;
    bool extra = false;
    CpuWaitStats stats{};

    void configure(const AdaptiveWait& config,bool mailbox=false,const PressureMonitor* monitor=nullptr) {
        const auto* lead = mailbox && config.worker_lead ? &*config.worker_lead : nullptr;
        low = lead ? lead->min_us : config.min_us;
        high = predicted = lead ? lead->max_us : config.max_us;
        if (mailbox) {
            normal = config.normal_limit();
            peak = config.max_polling_workers;
        }
        if (config.pressure) {
            pressure = monitor;
            busy_high = mailbox ? config.pressure->worker_max_us : high;
            busy_low = mailbox ? std::min(low,busy_high) : config.pressure->dispatcher_min_us;
        }
    }

    Time lead(Time at,std::size_t rank=0) {
        if (release!=at) {
            release = at;
            // Pin the quota and lead together even when this timer parks.
            // A dispatcher has no mailbox rank and never uses a permit.
            const bool busy = pressure && pressure->active.load(std::memory_order_relaxed);
            limit = busy ? peak : normal;
            extra = false;
            if (peak && rank>=static_cast<std::size_t>(limit)) {
                selected = 0;
                return selected;
            }
            selected = predicted;
            if (busy) {
                extra = peak && rank>=static_cast<std::size_t>(normal);
                stats.extra_selections += extra;
                selected = std::clamp(predicted,busy_low,busy_high);
                ++stats.pressure_selections;
                stats.pressure_adjustments += selected!=predicted;
            }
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
        sum.pressure_selections += stats.pressure_selections;
        sum.pressure_adjustments += stats.pressure_adjustments;
        sum.extra_selections += stats.extra_selections;
        sum.extra_polls += stats.extra_polls;
        if (stats.min_lead_us && (!sum.min_lead_us || sum.min_lead_us>stats.min_lead_us))
            sum.min_lead_us = stats.min_lead_us;
        sum.max_lead_us = std::max(sum.max_lead_us,stats.max_lead_us);
    }
};

// Only contested releases affect a lane's account. Never charge a lane
// for a release in which it did not participate.
struct PollAccount {
    std::size_t last = 0;
    std::int64_t credit = 0;
    std::size_t rank = 0;
};

struct PollTurn {
    PollAccount* account;
    Time finish;
    std::optional<bool>* offer;
};

inline void assign_timers(std::vector<PollTurn>& burst,std::size_t limit,std::size_t ticket,
                          PollPolicy policy) {
    if (burst.size()<=limit) return;
    // The share is identical for every participant, so apply it after
    // sorting. Use integer rounding to keep independent plans identical.
    constexpr std::int64_t unit = 1LL<<24;
    const auto width = static_cast<std::int64_t>(burst.size());
    const auto share = (unit*static_cast<std::int64_t>(limit)+width/2)/width;
    std::stable_sort(burst.begin(),burst.end(),[policy](const auto& a,const auto& b) {
        const auto& x = *a.account;
        const auto& y = *b.account;
        if (policy==PollPolicy::FairShare && x.credit!=y.credit) return x.credit>y.credit;
        return x.last!=y.last ? x.last<y.last : a.finish<b.finish;
    });
    for (std::size_t j=0; j<burst.size(); ++j) {
        auto& account = *burst[j].account;
        account.rank = j;
        const bool selected = j<limit;
        *burst[j].offer = selected;
        if (selected) account.last = ticket;
        if (policy==PollPolicy::FairShare)
            account.credit = std::clamp(account.credit+share-(selected ? unit : 0),-unit,unit);
    }
}

// Timers for adjacent releases can overlap. Never spin on a contended token.
class PollLimit {
    std::atomic<std::size_t> active{0};
public:
    bool acquire(int limit) {
        if (limit<=0) return false;
        const auto cap = static_cast<std::size_t>(limit);
        // Each concurrent arrival gets a distinct count even if all workers
        // woke together. An excess reservation is never a permit to poll.
        if (active.fetch_add(1,std::memory_order_relaxed)<cap) return true;
        release();
        return false;
    }
    void release() { active.fetch_sub(1,std::memory_order_relaxed); }
};

// A permit covers spinning only. A worker that takes over dispatch can
// block on another inbox and must hand its permit back before doing so.
class PollPermit {
    PollLimit* held;
public:
    PollPermit(PollLimit& pool,int limit) : held(pool.acquire(limit) ? &pool : nullptr) {}
    PollPermit(const PollPermit&) = delete;
    PollPermit& operator=(const PollPermit&) = delete;
    ~PollPermit() { release(); }
    explicit operator bool() const { return held!=nullptr; }
    void release() {
        if (held) held->release();
        held = nullptr;
    }
};

inline Time poll_grace(Time lead,const Slot& slot) {
    return std::min<Time>({lead,50,slot.cpu_start_limit()-slot.start});
}
}  // namespace andormu::edge::detail
