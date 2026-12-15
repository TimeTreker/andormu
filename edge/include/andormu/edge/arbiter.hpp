#pragma once

#include "ipc.hpp"
#include "transition.hpp"

namespace andormu::edge {
namespace detail { class DurableFile; }
// Linux, one supervisor thread per authority. Provision policy independently
// of the request channel. The ordinary constructor is for volatile deployments.
class EpochArbiter {
public:
    EpochArbiter(RunId current,GlobalScheduler::Clock clock);
    ~EpochArbiter();
    // Use a dedicated, existing directory. Never provision in response to
    // recovery failure. The anchor is the original independently trusted RunId.
    static std::unique_ptr<EpochArbiter> provision(const std::string& directory,RunId anchor,
                                                   GlobalScheduler::Clock clock);
    static std::unique_ptr<EpochArbiter> recover(const std::string& directory,RunId anchor,
        std::uint64_t min_epoch,std::uint64_t min_transition,GlobalScheduler::Clock clock);
    EpochArbiter(const EpochArbiter&) = delete;
    EpochArbiter& operator=(const EpochArbiter&) = delete;
    RunId current() const { return current_; }
    std::optional<Ruling> last() const { return last_; }
    ipc::Status serve(const ipc::Channel& channel,pid_t master,const Ruling& policy,
                      std::chrono::milliseconds timeout);
private:
    bool persist(const std::optional<Ruling>& ruling,pid_t requester);
    std::unique_ptr<detail::DurableFile> file_;
    RunId anchor_,current_;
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
