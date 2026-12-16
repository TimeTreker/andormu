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

struct CpuSchedule {
    std::optional<ThreadSchedule> dispatcher{};
    std::map<std::string,ThreadSchedule> workers{}; // keyed by lane
    std::optional<int> timer_slack_ns{};            // dispatcher only

    bool empty() const { return !dispatcher && workers.empty() && !timer_slack_ns; }
    bool valid() const {
        if (dispatcher && !dispatcher->valid()) return false;
        if (timer_slack_ns && (*timer_slack_ns<1 || *timer_slack_ns>1000000)) return false;
        for (const auto& [lane,params] : workers)
            if (lane.empty() || !params.valid()) return false;
        return true;
    }
    bool operator==(const CpuSchedule& other) const {
        return dispatcher==other.dispatcher && workers==other.workers && timer_slack_ns==other.timer_slack_ns;
    }
};
}  // namespace andormu::edge
