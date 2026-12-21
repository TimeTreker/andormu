#pragma once

#include "cpu_wait.hpp"
#include <condition_variable>
#include <mutex>

namespace andormu::edge::detail {
// One dispatcher. Arm and interrupt under the scheduler mutex, then
// publish the receipt or stop by releasing that mutex. A wake is only
// a hint: the dispatcher still has to collect and supervise as usual.
class ReceiptPark {
    using Clock = std::chrono::steady_clock;
    using Lock = std::unique_lock<std::mutex>;
    std::mutex gate;
    std::condition_variable changed;
    bool armed = false; // scheduler mutex
    std::atomic<bool> interrupted{false};

public:
    bool interrupt() {
        if (!armed) return false;
        interrupted.store(true,std::memory_order_release);
        return true;
    }

    void notify() {
        // Cross the predicate-to-wait gap. If the worker arrives late,
        // a new wait may get a harmless spurious wake, never a new grant.
        { Lock handshake(gate); }
        changed.notify_one();
    }

    bool wait(Lock& scheduler,Clock::time_point until,Clock::time_point wake,
              Clock::time_point epoch,OpeningHandoff::DispatchInterval::Park* trace) {
        using Micros = std::chrono::microseconds;
        auto stamp = [&] { return std::chrono::duration_cast<Micros>(Clock::now()-epoch).count(); };
        interrupted.store(false,std::memory_order_relaxed);
        armed = true;
        scheduler.unlock();
        bool timeout = false;
        try {
            while (!interrupted.load(std::memory_order_acquire) && Clock::now()<until)
                pause_worker();
            if (!interrupted.load(std::memory_order_acquire)) {
                Lock guard(gate);
                if (!interrupted.load(std::memory_order_acquire)) {
                    if (trace) trace->parking = stamp();
                    timeout = changed.wait_until(guard,wake)==std::cv_status::timeout;
                }
            }
        } catch (...) {
            scheduler.lock();
            armed = false;
            throw;
        }
        // Never hold the gate when acquiring the scheduler mutex.
        if (trace) trace->relocking = stamp();
        scheduler.lock();
        armed = false;
        if (trace) {
            trace->relocked = stamp();
            trace->timeout = timeout;
            trace->until = std::chrono::duration_cast<Micros>(until-epoch).count();
        }
        return timeout;
    }
};
} // namespace andormu::edge::detail
