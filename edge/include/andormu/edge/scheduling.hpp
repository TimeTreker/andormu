#pragma once

#include <array>
#include <cstdint>
#include <map>
#include <optional>
#include <string>

namespace andormu::edge {
enum class CpuPolicy : std::uint8_t { Other, Fifo, RoundRobin, RealtimeKitRoundRobin };
inline constexpr std::array cpu_policy_names{"other","fifo","rr","rtkit_rr"};

struct ThreadSchedule {
    std::optional<int> cpu{};
    CpuPolicy policy = CpuPolicy::Other;
    int priority = 0;
    std::optional<int> fair_slice_us{}; // Linux SCHED_OTHER, verified on the target thread

    std::optional<int> rtkit_nice{}; // request only on an explicitly enabled Linux build

    bool configure_on_self() const { return fair_slice_us || rtkit_nice || policy==CpuPolicy::RealtimeKitRoundRobin; }
    bool valid() const {
        return (!cpu || (*cpu>=0 && *cpu<1024)) && policy<=CpuPolicy::RealtimeKitRoundRobin &&
            (policy==CpuPolicy::Other ? priority==0 : priority>0 && priority<=99) &&
            (!fair_slice_us || (policy==CpuPolicy::Other && *fair_slice_us>=100 && *fair_slice_us<=100000)) &&
            (!rtkit_nice || (policy==CpuPolicy::Other && *rtkit_nice>=-20 && *rtkit_nice<0));
    }
    bool operator==(const ThreadSchedule& other) const {
        return cpu==other.cpu && policy==other.policy && priority==other.priority &&
               fair_slice_us==other.fair_slice_us && rtkit_nice==other.rtkit_nice;
    }
};

struct WorkerLead {
    int min_us = 0, max_us = 0;
    bool valid() const { return 1<=min_us && min_us<=max_us && max_us<=1000; }
    bool operator==(const WorkerLead& other) const {
        return min_us==other.min_us && max_us==other.max_us;
    }
};

struct WakePressure {
    std::int64_t window = 0, late_us = 0, enter = 0, exit = 0;
    std::int64_t dispatcher_min_us = 0, worker_max_us = 0;
    std::optional<std::int64_t> normal_polling_workers{};

    bool operator==(const WakePressure& other) const {
        return window==other.window && late_us==other.late_us && enter==other.enter &&
               exit==other.exit && dispatcher_min_us==other.dispatcher_min_us &&
               worker_max_us==other.worker_max_us && normal_polling_workers==other.normal_polling_workers;
    }
};

enum class PollPolicy : std::uint8_t { Oldest, FairShare };
inline constexpr std::array poll_policy_names{"oldest","fair_share"};

struct AdaptiveWait {
    int min_us = 0;
    int max_us = 0;
    int max_polling_workers = 0; // excludes the dispatcher's own wait
    std::optional<WorkerLead> worker_lead{}; // mailbox workers only
    std::optional<WakePressure> pressure{};
    PollPolicy poll_policy = PollPolicy::Oldest;
    bool initial_release_only = false; // supervised logical t=0 burst
    bool window_release_only = false; // supervised burst exactly at this plan's boundary

    int normal_limit() const {
        return pressure && pressure->normal_polling_workers ?
               static_cast<int>(*pressure->normal_polling_workers) : max_polling_workers;
    }

    bool valid() const {
        if (initial_release_only && window_release_only) return false;
        if (poll_policy>PollPolicy::FairShare ||
            (poll_policy==PollPolicy::FairShare && !max_polling_workers)) return false;
        if (pressure) {
            const auto& p = *pressure;
            const auto worker = worker_lead.value_or(WorkerLead{min_us,max_us});
            if (p.normal_polling_workers &&
                (*p.normal_polling_workers<1 || *p.normal_polling_workers>=max_polling_workers)) return false;
            const int floor = p.normal_polling_workers ? 1 : worker.min_us;
            if (!(0<=p.exit && p.exit<p.enter && p.enter<=p.window && p.window<=100000 &&
                  p.late_us>0 && min_us<=p.dispatcher_min_us && p.dispatcher_min_us<=max_us &&
                  floor<=p.worker_max_us && p.worker_max_us<=worker.max_us)) return false;
        }
        return 1<=min_us && min_us<=max_us && max_us<=1000 &&
               0<=max_polling_workers && max_polling_workers<=1024 &&
               (!worker_lead || (max_polling_workers && worker_lead->valid()));
    }
    bool operator==(const AdaptiveWait& other) const {
        return min_us==other.min_us && max_us==other.max_us &&
               max_polling_workers==other.max_polling_workers && worker_lead==other.worker_lead &&
               pressure==other.pressure && poll_policy==other.poll_policy &&
               initial_release_only==other.initial_release_only &&
               window_release_only==other.window_release_only;
    }
};

struct CpuAdmission {
    int max_in_flight = 0; // handoff through receipt collection, per local scheduler
    int reserve_cpus = 0;  // additional logical CPUs required at startup

    bool valid() const {
        return max_in_flight>=1 && max_in_flight<=1024 &&
               reserve_cpus>=0 && reserve_cpus<=1024-max_in_flight;
    }
    bool operator==(const CpuAdmission& other) const {
        return max_in_flight==other.max_in_flight && reserve_cpus==other.reserve_cpus;
    }
};

struct CpuSchedule {
    std::optional<ThreadSchedule> dispatcher{};
    std::map<std::string,ThreadSchedule> workers{}; // keyed by lane
    std::optional<int> timer_slack_ns{};            // dispatcher only
    std::optional<AdaptiveWait> adaptive_wait{};
    std::optional<CpuAdmission> admission{};

    bool has_thread_settings() const { return dispatcher || !workers.empty() || timer_slack_ns; }
    bool empty() const { return !has_thread_settings() && !adaptive_wait && !admission; }
    bool valid() const {
        if (admission && !admission->valid()) return false;
        if (adaptive_wait && !adaptive_wait->valid()) return false;
        if (dispatcher && !dispatcher->valid()) return false;
        if (timer_slack_ns && (*timer_slack_ns<1 || *timer_slack_ns>1000000)) return false;
        for (const auto& [lane,params] : workers)
            if (lane.empty() || !params.valid()) return false;
        return true;
    }
    bool operator==(const CpuSchedule& other) const {
        return dispatcher==other.dispatcher && workers==other.workers &&
               timer_slack_ns==other.timer_slack_ns && adaptive_wait==other.adaptive_wait &&
               admission==other.admission;
    }
};
}  // namespace andormu::edge
