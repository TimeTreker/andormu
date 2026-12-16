#pragma once

#include "gpu.hpp"
#include "ipc.hpp"

namespace andormu::edge {
struct GpuPeer {
    ipc::Slice slice;
    std::string lane;
    PoolSpec pool;
    Time origin; // steady-clock us at session time zero, shared by both processes
    std::chrono::milliseconds timeout;
    std::string reset_pci{}; // optional independently provisioned physical reset scope
    Watch watch{}; // required on both ends for a permit-bound pool, installed before fork
    std::string retirement_directory{}; // dedicated importer-owned log for a journaled export
    std::optional<std::uint64_t> required_volume{}; // same witnessed volume as the exporter
};
enum class WorkerControl { Cooperative, ManagedChild };

// Exporter-side adapter. One live mapping and at most one outstanding command.
// Bind with GpuExec::bind_peer. Call close after draining and before freeing the pool.
class RemoteGpu final : public GpuBackend {
public:
    static Result<std::unique_ptr<RemoteGpu>> connect(ipc::Channel channel,pid_t worker,
                                                       GpuPeer peer,GpuExport& memory,
                                                       std::optional<ipc::Channel> recovery={},
                                                       WorkerControl control=WorkerControl::Cooperative);
    ~RemoteGpu() override;
    bool close();
    // Permanent shutdown. Retry Timeout on the same object.
    ipc::Status reconcile(GpuExec& exec,std::chrono::milliseconds wait);
    // ManagedChild only. Seal the lane, kill the pinned direct child, wait for
    // process exit without reaping. Ok proves exclusion, never device drain.
    ipc::Status force_isolate(GpuExec& exec,std::chrono::milliseconds wait);
    // Ask a separately provisioned supervisor for proof of whole-domain reset.
    // Use a private channel. Preserve it across Timeout retries.
    ipc::Status confirm_reset(GpuExec& exec,const ipc::Channel& channel,pid_t supervisor,
                              std::chrono::milliseconds wait);
    bool excluded() const { return excluded_; }
    ipc::Status status() const { return status_; }
private:
    RemoteGpu(ipc::Channel channel,pid_t worker,GpuPeer peer,GpuExport& memory,
              std::optional<ipc::Channel> recovery);
    bool supports(const std::string&) const override;
    bool supports_pool(const BufferPool& pool) const override;
    bool accepts(const GpuTicket& ticket,const Snapshot& snapshot) const override;
    bool enqueue(const GpuTicket& ticket,const Snapshot& snapshot) override;
    DeviceSignal query(const GpuTicket& ticket) override;
    bool fail(ipc::Status status);
    bool record_unmap();
    ipc::Status seal(GpuExec& exec);
    ipc::Channel channel_;
    pid_t worker_;
    GpuPeer peer_;
    GpuExport& memory_;
    std::optional<ipc::Channel> recovery_;
    ipc::Packet expected_retirement_;
    ipc::Status status_ = ipc::Status::Ok;
    std::uint64_t sequence_ = 1;
    Time launch_until_ = 0;
    std::optional<GpuTicket> active_;
    // Done can race revocation before the scheduler accepts completion.
    std::optional<GpuTicket> reported_;
    std::chrono::steady_clock::time_point deadline_;
    bool exposed_ = false;
    int pidfd_ = -1;
    pid_t controller_ = 0;
    bool signalled_ = false, excluded_ = false;
    pid_t verifier_ = 0;
    ipc::Packet expected_reset_;
};

// Trusted supervisor, one request. The platform callback must independently
// verify exclusion, no outstanding DMA and invalidation of the entire mapping.
ipc::Status attest_gpu_reset(const ipc::Channel& channel,pid_t broker,const GpuPeer& peer,
    pid_t worker,const std::function<bool()>& verify,std::chrono::milliseconds wait);

// Importer-side checked entry. The trusted manifest is provisioned independently
// of the socket. It contains this boot's grants from the one global authority.
ipc::Status serve_gpu(ipc::Channel channel,pid_t broker,const GpuPeer& peer,
                      const Plan& plan,const std::vector<Grant>& manifest,GpuBackend& backend,
                      std::optional<ipc::Channel> recovery={});
}  // namespace andormu::edge
