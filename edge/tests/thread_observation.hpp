#pragma once

#include "andormu/edge/deployment.hpp"
#include "check.hpp"
#include "../src/thread_reading.hpp"

#include <cerrno>
#include <chrono>
#include <fstream>
#include <string>
#include <thread>
#include <sys/stat.h>

namespace andormu::edge::test {
// Linux can still count an exited task in /proc after join returns.
// Bound the observation here without moving any runtime deadline.
struct ThreadObservation {
    int threads = 0, samples = 0;
    Time elapsed_us = 0, last_read_us = 0;
    SyncActivity observer{};
    Time started_us = 0;
};

// Diagnostic only, after a failed observation. Do not start a new thread
// between the join and this follow-up (TIDs can be reused). Bracket each
// lookup so a preempted reader cannot inflate the last known presence.
struct TaskVisibility {
    Time last_present_us = -1, first_absent_us = -1;
    int error = 0;
};

inline TaskVisibility follow_task(pid_t tid,const ThreadObservation& missed) {
    using namespace std::chrono;
    TaskVisibility result;
    if (tid<=0) return {-1,-1,EINVAL};
    const auto path = "/proc/self/task/"+std::to_string(tid);
    const auto limit = steady_clock::now()+10ms;
    auto offset = [&](steady_clock::time_point at) {
        return duration_cast<microseconds>(at.time_since_epoch()).count()-missed.started_us;
    };
    do {
        struct stat info{};
        const auto start = steady_clock::now();
        if (stat(path.c_str(),&info)<0) {
            const auto error = errno;
            if (error==ENOENT) result.first_absent_us = offset(steady_clock::now());
            else result.error = error;
            break;
        }
        result.last_present_us = offset(start);
        std::this_thread::sleep_for(100us);
    } while (steady_clock::now()<limit);
    return result;
}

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
