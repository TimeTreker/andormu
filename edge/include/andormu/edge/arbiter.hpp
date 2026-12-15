#pragma once

#include "ipc.hpp"
#include "transition.hpp"

namespace andormu::edge {
// Linux, one supervisor thread per authority. Provision policy independently
// of the request channel. Loss of this volatile ledger requires external recovery.
class EpochArbiter {
public:
    EpochArbiter(RunId current,GlobalScheduler::Clock clock)
        : current_(current),clock_(std::move(clock)) {}
    EpochArbiter(const EpochArbiter&) = delete;
    EpochArbiter& operator=(const EpochArbiter&) = delete;
    RunId current() const { return current_; }
    std::optional<Ruling> last() const { return last_; }
    ipc::Status serve(const ipc::Channel& channel,pid_t master,const Ruling& policy,
                      std::chrono::milliseconds timeout);
private:
    RunId current_;
    GlobalScheduler::Clock clock_;
    Time observed_ = 0;
    bool clock_failed_ = false;
    pid_t requester_ = 0;
    std::optional<Ruling> last_;
};

// Synchronous adapter for ModeManager's Arbiter callback. No automatic resend.
std::optional<Ruling> request_ruling(const ipc::Channel& channel,pid_t supervisor,
                                     const TransitionKey& key,std::chrono::milliseconds timeout);
}  // namespace andormu::edge
