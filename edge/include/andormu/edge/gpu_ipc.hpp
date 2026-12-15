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
};

// Exporter-side adapter. One live mapping and at most one outstanding command.
// Bind with GpuExec::bind_peer. Call close after draining and before freeing the pool.
class RemoteGpu final : public GpuBackend {
public:
    static Result<std::unique_ptr<RemoteGpu>> connect(ipc::Channel channel,pid_t worker,
                                                       GpuPeer peer,GpuExport& memory);
    ~RemoteGpu() override;
    bool close();
    ipc::Status status() const { return status_; }
private:
    RemoteGpu(ipc::Channel channel,pid_t worker,GpuPeer peer,GpuExport& memory);
    bool supports(const std::string&) const override;
    bool supports_pool(const BufferPool& pool) const override;
    bool accepts(const GpuTicket& ticket,const Snapshot& snapshot) const override;
    bool enqueue(const GpuTicket& ticket,const Snapshot& snapshot) override;
    DeviceSignal query(const GpuTicket& ticket) override;
    bool fail(ipc::Status status);
    ipc::Channel channel_;
    pid_t worker_;
    GpuPeer peer_;
    GpuExport& memory_;
    ipc::Status status_ = ipc::Status::Ok;
    std::uint64_t sequence_ = 1;
    std::optional<GpuTicket> active_;
    std::chrono::steady_clock::time_point deadline_;
    bool exposed_ = false;
};

// Importer-side checked entry. The trusted manifest is provisioned independently
// of the socket. It contains this boot's grants from the one global authority.
ipc::Status serve_gpu(ipc::Channel channel,pid_t broker,const GpuPeer& peer,
                      const Plan& plan,const std::vector<Grant>& manifest,GpuBackend& backend);
}  // namespace andormu::edge
