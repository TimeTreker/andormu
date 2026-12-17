#pragma once

#include "andormu/edge/compiler.hpp"
#include <algorithm>
#include <bitset>
#include <tuple>

namespace andormu::edge::detail {
inline std::optional<std::size_t> pinned_cpu(const CpuSchedule& cpu,const std::string& lane) {
    auto it = cpu.workers.find(lane);
    if (it==cpu.workers.end() || !it->second.cpu) return {};
    return static_cast<std::size_t>(*it->second.cpu);
}

// The caller has checked the schedule and all slot intervals. Plans may
// arrive in topological order. Release before acquire at equal times.
inline std::optional<Diagnostic> check_cpu_capacity(const CpuSchedule& cpu,
                                                    const std::vector<Slot>& slots) {
    if (!cpu.admission) return {};
    struct Event {
        Time at;
        bool start;
        const Task* task;
        std::optional<std::size_t> pin;
    };
    std::vector<Event> events;
    events.reserve(2*slots.size());
    for (const auto& s : slots) {
        auto pin = pinned_cpu(cpu,s.task.lane);
        events.push_back({s.start,true,&s.task,pin});
        events.push_back({s.finish,false,&s.task,pin});
    }
    std::sort(events.begin(),events.end(),[](const Event& a,const Event& b) {
        return std::tie(a.at,a.start,a.task->id)<std::tie(b.at,b.start,b.task->id);
    });
    std::bitset<1024> busy;
    if (cpu.dispatcher && cpu.dispatcher->cpu)
        busy.set(static_cast<std::size_t>(*cpu.dispatcher->cpu));
    int active = 0;
    for (const auto& e : events) {
        if (e.start) {
            if (++active>cpu.admission->max_in_flight)
                return Diagnostic{Error::Capacity,e.task->id,"overlapping slots exceed max_in_flight"};
            if (e.pin && busy.test(*e.pin))
                return Diagnostic{Error::ResourceConflict,e.task->id,"overlapping CPU affinity"};
        } else --active;
        if (e.pin) busy.set(*e.pin,e.start);
    }
    return {};
}
}  // namespace andormu::edge::detail
