#pragma once

#include "andormu/edge/deployment.hpp"
#include "check.hpp"
#include "../src/thread_reading.hpp"

#include <chrono>
#include <fstream>
#include <string>
#include <thread>

namespace andormu::edge::test {
// Linux can still count an exited task in /proc after join returns.
// Bound the observation here without moving any runtime deadline.
struct ThreadObservation {
    int threads = 0, samples = 0;
    Time elapsed_us = 0, last_read_us = 0;
    SyncActivity observer{};
    Time started_us = 0;
};

// Decide using the completion time of the read. A descheduled observer
// must not accept a single-thread sample obtained after the deadline.
enum class Observation { Accept, Reread, Yield, Timeout };
inline constexpr auto observation_limit = std::chrono::milliseconds(2);

constexpr Observation decide(int threads,int samples,std::chrono::steady_clock::duration elapsed) {
    if (elapsed>observation_limit) return Observation::Timeout;
    if (threads==1) return Observation::Accept;
    if (elapsed==observation_limit) return Observation::Timeout;
    // One immediate reread before giving up the rest of the time slice.
    return samples==1 ? Observation::Reread : Observation::Yield;
}

inline bool observe_single_thread(ThreadObservation& observed) {
    using namespace std::chrono;
    const auto start = steady_clock::now();
    const auto limit = start+observation_limit;
    detail::ThreadReading before, after;
    const bool measured = before.sample();
    auto last_read = start;
    std::ifstream status("/proc/self/status");
    std::string line;
    int count = 0, samples = 0;
    do {
        status.clear();
        status.seekg(0);
        while (std::getline(status,line) && line.rfind("Threads:",0)!=0) {}
        CHECK(line.rfind("Threads:",0)==0);
        count = std::stoi(line.substr(8));
        CHECK(count>0);
        ++samples;
        last_read = steady_clock::now();
        const auto action = decide(count,samples,last_read-start);
        if (action==Observation::Accept) return true;
        if (action==Observation::Timeout) break;
        if (action==Observation::Yield) std::this_thread::yield();
    } while (steady_clock::now()<limit);
    // No diagnostic below may retry or overturn a missed observation.
    const bool complete = measured && after.sample();
    const auto elapsed = steady_clock::now()-start;
    observed = {count,samples,duration_cast<microseconds>(elapsed).count(),
                duration_cast<microseconds>(last_read-start).count(),{},
                duration_cast<microseconds>(start.time_since_epoch()).count()};
    if (complete) after.record(before,duration_cast<nanoseconds>(elapsed).count(),observed.observer);
    return false;
}
}  // namespace andormu::edge::test
