#pragma once

#include "ipc.hpp"
#include "gpu_recovery.hpp"
#include "power.hpp"
#include "transition.hpp"

namespace andormu::edge {
namespace detail { class DurableFile; }
// Supervisor's independently provisioned list of all dedicated GPU lanes.
// A further outage can leave the last writes of two journals on different
// boots. Override the prior boot only from an independent witness.
struct ColdGpuLane {
    GpuJournalSource journal;
    std::string previous_boot{};
};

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
        std::uint64_t min_epoch,std::uint64_t min_transition,GlobalScheduler::Clock clock,
        std::optional<std::uint64_t> required_volume={});
    // Independent supervisor only. Verify all old entry points and device
    // access are excluded before resetting the clock and replay identity.
    static std::unique_ptr<EpochArbiter> recover_after_power_loss(const std::string& directory,
        RunId anchor,const ColdStart& restart,const std::function<bool(const ColdStart&)>& verify,
        GlobalScheduler::Clock clock,std::optional<std::uint64_t> required_volume={});
    // Lock and recheck every migrated GPU journal through persistence of
    // the target. The supervisor must still verify all physical exclusions.
    static std::unique_ptr<EpochArbiter> recover_with_gpu(const std::string& directory,
        RunId anchor,const ColdStart& restart,const std::vector<ColdGpuLane>& inventory,
        const std::function<bool(const ColdStart&)>& verify,GlobalScheduler::Clock clock);
    std::optional<RunId> pending_target() const { return pending_; }
    EpochArbiter(const EpochArbiter&) = delete;
    EpochArbiter& operator=(const EpochArbiter&) = delete;
    RunId current() const { return current_; }
    std::optional<Ruling> last() const { return last_; }
    ipc::Status serve(const ipc::Channel& channel,pid_t master,const Ruling& policy,
                      std::chrono::milliseconds timeout);
private:
    static std::unique_ptr<EpochArbiter> open_ledger(const std::string& directory,RunId anchor,
        std::uint64_t min_epoch,std::uint64_t min_transition,GlobalScheduler::Clock clock,
        const std::string& previous_boot,std::optional<std::uint64_t> required_volume);
    bool persist(const std::optional<Ruling>& ruling,pid_t requester,bool promote=false);
    std::unique_ptr<detail::DurableFile> file_;
    RunId anchor_,current_;
    GlobalScheduler::Clock clock_;
    Time observed_ = 0;
    bool clock_failed_ = false;
    pid_t requester_ = 0;
    std::optional<Ruling> last_;
    std::optional<RunId> pending_;
};

// Synchronous adapter for ModeManager's Arbiter callback. No automatic resend.
std::optional<Ruling> request_ruling(const ipc::Channel& channel,pid_t supervisor,
                                     const TransitionKey& key,std::chrono::milliseconds timeout);
}  // namespace andormu::edge
