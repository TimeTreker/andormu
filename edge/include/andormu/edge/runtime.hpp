#pragma once

#include "admission.hpp"
#include "permit.hpp"

namespace andormu::edge {
namespace detail { struct CpuRotation; struct MasterWindow; class StreamMaster; }
struct CpuDomain {
    Owner owner;
    pid_t pid;
    ipc::Channel channel;
    Graph graph;
    Plan plan;
    const CpuExchange* exchange = nullptr;
};
// Worker dispatcher stamps, published only after the requested checkpoint
// succeeds. Closing the per-window duplicate does not close the session.
struct WorkerStop {
    Time received_us = 0, returned_us = 0, closed_us = 0, checkpoint_us = 0;
};
struct DomainReport {
    ipc::Slice slice;
    std::uint64_t confirmed = 0;
    bool ready = false, drained = false, stopped = false;
    std::map<std::string,ipc::Progress> records;
    std::vector<Time> delivery_us;
    std::map<std::string,std::size_t> released; // contiguous terminal slots by lane
    // Live diagnostics only. One event per violated constraint per occurrence.
    std::map<std::string,std::vector<TimingEvent>> timing{};
    bool degraded = false;
    // Live peer send times on the local monotonic clock. Zero when absent.
    Time registered_us = 0, ready_sent_us = 0;
    Time recovery_check_us = 0; // actual recovery Activate deadline check, including rejection
    // Local live diagnostic stamps. Send times bracket the start of the
    // attempt, even when the channel or the recovery deadline rejects it.
    Time register_received_us = 0, load_sending_us = 0, ready_received_us = 0;
    Time activate_sending_us = 0, drained_received_us = 0, stopped_received_us = 0;
    Time stopped_sent_us = 0;
    int register_cpu = -1, stopped_cpu = -1; // Master at acceptance, opening audit only
    // Several peers can share one successful poll. Work is cumulative from
    // its return through this message's inbox check, never additive by peer.
    struct Reception {
        std::uint64_t batch = 0;
        bool nonblocking = false;
        OpeningTrace::Operation wait{}, work{};
        Time receiving_us = 0;
        Time wait_queue_ns = -1; // per batch, unavailable on nonblocking calls
    };
    Reception registration{}, readiness{};
    Time stop_sending_us = 0;
    WorkerStop worker_stop{};
};
enum class SupervisionFault { None, Supervisor, Storage, Worker, ProgressTimeout, TimingStop, ActivationElapsed };
// Recovery requires a future grant for every domain. An ordinary rolling
// window can still report missed slots against its original epoch.
enum class ActivationDecision { Deny, Continue, Recover };
using ActivationGuard = std::function<ActivationDecision(Time)>;
using TimingObserver = std::function<void(const ipc::Slice&, const TimingEvent&)>;
struct RuntimeReport {
    ipc::Status status = ipc::Status::Invalid;
    Time activation = 0;
    std::map<std::uint64_t,DomainReport> domains;
    std::string historical_boot{}; // nonempty times belong to a prior Linux boot
    StartupStage startup = StartupStage::Reference;
    std::optional<StorageStatus> storage{};
    SupervisionFault fault = SupervisionFault::None;
    std::uint64_t failed_domain = 0, renewals = 0;
    Time inspected_us = 0; // live, unprepared Master only
    Time first_recovery_check_us = 0; // first Activate deadline check, even if it expired
    struct StopPoll {
        std::uint64_t domain = 0, attempts = 0;
        Time until_us = 0;
        bool received = false; // Stopped observed by a nonblocking poll
    } stop_poll{};
    struct ReadyPoll {
        Time until_us = 0; // one shared budget from the last authenticated Register
        bool after_load = false;
        Time first_attempt_us = 0; // decision time, zero if no nonblocking attempt
        std::uint64_t attempts = 0, received = 0;
    } ready_poll{};
    struct RegisterPoll {
        Time begin_us = 0, until_us = 0;
        std::uint64_t attempts = 0, received = 0; // authenticated Registers only
        bool after_first = false;
    } register_poll{};
};

// Single use. Owns the channels, not process creation or waitpid.
// timeout bounds each worker's interval without new progress.
class RuntimeMaster {
public:
    explicit RuntimeMaster(RunId run) : run_(run) {}
    RuntimeMaster(RunId run,StartupGate gate) : run_(run),gate_(std::move(gate)) {
        permit_->required_volume_ = gate_->policy.witness.volume;
        permit_->witnessed_bytes_ = gate_->policy.witness.bytes;
    }
    // Bind the same handle at construction of local grant and buffer owners.
    Permit permit() const { return permit_; }
    // Configure once before threads and fork. A null result denies GPU sharing.
    Watch gpu_watch();
    // The optional observer runs on the supervision thread. Do not block or throw.
    RuntimeReport run(std::vector<CpuDomain> domains, std::chrono::milliseconds timeout,
                      std::chrono::milliseconds lead = std::chrono::milliseconds(20),
                      const std::string& activation_directory = {}, TimingObserver timing = {},
                      Time rolling_origin = 0,
                      const ActivationGuard& before_activate = {});
private:
    friend class detail::StreamMaster;
    RuntimeReport execute(detail::MasterWindow&,std::chrono::milliseconds,
                          std::chrono::milliseconds,const std::string&,TimingObserver,
                          Time,const ActivationGuard&);
    RunId run_;
    std::shared_ptr<RunPermit> permit_{new RunPermit(run_)};
    std::optional<StartupGate> gate_;
    bool used_ = false;
};

struct LocalReport {
    ipc::Status status;
    std::optional<Result<CpuReport>> execution;
};

// Runs in the child with an independently provisioned slice and local payloads.
LocalReport serve_cpu(ipc::Channel channel, pid_t master, RunId run, Owner owner,
                      Graph graph, Plan plan, CpuProgram program,
                      std::chrono::milliseconds timeout,const std::string& receipt_directory = {},
                      std::optional<std::uint64_t> required_volume = {},
                      std::chrono::milliseconds max_lease = std::chrono::seconds(1),
                      detail::CpuRotation* rotation = nullptr);
}  // namespace andormu::edge
