#pragma once

#include "andormu/edge/graph.hpp"
#ifdef __linux__
#include <sys/resource.h>
#include <time.h>
#endif

namespace andormu::edge::detail {
// Bracket the operation on one thread. Never replace unavailable samples
// with zero activity. Both CPU clock reads must be inside the wall interval.
struct ThreadReading {
#ifdef __linux__
    timespec cpu{};
    rusage usage{};
    bool sample() {
        return getrusage(RUSAGE_THREAD,&usage)==0 && clock_gettime(CLOCK_THREAD_CPUTIME_ID,&cpu)==0;
    }
    template<class Activity>
    void record(const ThreadReading& before,Time elapsed_ns,Activity& out) const {
        const Time delta = (cpu.tv_sec-before.cpu.tv_sec)*1000000000LL + cpu.tv_nsec-before.cpu.tv_nsec;
        const auto voluntary = usage.ru_nvcsw-before.usage.ru_nvcsw;
        const auto involuntary = usage.ru_nivcsw-before.usage.ru_nivcsw;
        if (delta>=0 && delta<=elapsed_ns && voluntary>=0 && involuntary>=0) {
            out.cpu_ns = delta;
            out.voluntary = voluntary;
            out.involuntary = involuntary;
        }
    }
#else
    bool sample() { return false; }
    template<class Activity>
    void record(const ThreadReading&,Time,Activity&) const {}
#endif
};
}  // namespace andormu::edge::detail
