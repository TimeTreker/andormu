#pragma once

#include <array>
#include <cstdint>
#include <map>
#include <optional>
#include <string>

namespace andormu::edge {
enum class CpuPolicy : std::uint8_t { Other, Fifo, RoundRobin };
inline constexpr std::array cpu_policy_names{"other","fifo","rr"};

struct ThreadSchedule {
    std::optional<int> cpu{};
    CpuPolicy policy = CpuPolicy::Other;
    int priority = 0;

    bool valid() const {
        return (!cpu || (*cpu>=0 && *cpu<1024)) && policy<=CpuPolicy::RoundRobin &&
            (policy==CpuPolicy::Other ? priority==0 : priority>0 && priority<=99);
    }
    bool operator==(const ThreadSchedule& other) const {
        return cpu==other.cpu && policy==other.policy && priority==other.priority;
    }
};

struct WorkerLead {
    int min_us = 0, max_us = 0;
    bool valid() const { return 1<=min_us && min_us<=max_us && max_us<=1000; }
    bool operator==(const WorkerLead& other) const {
        return min_us==other.min_us && max_us==other.max_us;
    }
};

struct AdaptiveWait {
    int min_us = 0;
    int max_us = 0;
    int max_polling_workers = 0; // excludes the dispatcher's own wait
    std::optional<WorkerLead> worker_lead{}; // mailbox workers only

    bool valid() const {
        return 1<=min_us && min_us<=max_us && max_us<=1000 &&
               0<=max_polling_workers && max_polling_workers<=1024 &&
               (!worker_lead || (max_polling_workers && worker_lead->valid()));
    }
    bool operator==(const AdaptiveWait& other) const {
        return min_us==other.min_us && max_us==other.max_us &&
               max_polling_workers==other.max_polling_workers && worker_lead==other.worker_lead;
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
