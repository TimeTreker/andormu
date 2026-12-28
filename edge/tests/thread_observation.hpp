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

inline bool observe_single_thread(ThreadObservation& observed) {
    using namespace std::chrono;
    const auto start = steady_clock::now();
    const auto limit = start+2ms;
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
        if (count==1) return true;
        last_read = steady_clock::now();
        std::this_thread::yield();
    } while (steady_clock::now()<limit);
    // Everything below is diagnostic. The last count, observer scheduling
    // and later task listing describe different intervals. None may retry
    // or overturn the missed observation.
    const bool complete = measured && after.sample();
    const auto elapsed = steady_clock::now()-start;
    observed = {count,samples,duration_cast<microseconds>(elapsed).count(),
                duration_cast<microseconds>(last_read-start).count(),{},
                duration_cast<microseconds>(start.time_since_epoch()).count()};
    if (complete) after.record(before,duration_cast<nanoseconds>(elapsed).count(),observed.observer);
    return false;
}
}  // namespace andormu::edge::test
