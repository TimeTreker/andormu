#pragma once

#include "gpu.hpp"
#include <cuda.h>

namespace andormu::edge {
// A dedicated device allocation. Private algorithm workspace is always separate.
class CudaPool final : public GpuExport {
public:
    static Result<std::unique_ptr<CudaPool>> create(PoolSpec spec,StartMode start=StartMode::Active,
                                                    Permit permit={});
    ~CudaPool() override;
    CudaPool(const CudaPool&) = delete;
    CudaPool& operator=(const CudaPool&) = delete;
    BufferPool& ledger() override { return *ledger_; }
    std::string pci_address() const override { return pci_address_; }
    bool exported() const { return importer_.has_value(); }
private:
    friend class CudaBackend;
    CudaPool() = default;
    bool expose(Owner peer,GpuHandle& handle) override;
    bool unmapped(Owner peer) override;
    bool discard_after_reset(Owner peer) override;
    std::optional<Owner> importer_;
    std::string pci_address_;
    std::unique_ptr<BufferPool> ledger_;
    CUcontext context_ = nullptr;
    CUdeviceptr base_ = 0;
};
struct CudaCall {
    const GpuTicket& ticket;
    const Snapshot& snapshot;
    const std::vector<CUstream>& streams;
    CUdeviceptr workspace;
    std::size_t bytes;
    const std::vector<CUdeviceptr>& buffers; // in ticket order, reads then optional write
};
// Enqueue only on the supplied streams. Do not retain the workspace after
// completion or enqueue additional work after returning.
using CudaPass = std::function<CUresult(const CudaCall&)>;

class CudaBackend final : public GpuBackend {
public:
    // The caller keeps the same CUDA driver context current through teardown.
    static Result<std::unique_ptr<CudaBackend>> create(
        std::map<std::string,CudaPass> passes,std::size_t streams,std::size_t bytes,
        CudaPool* pool=nullptr);
    ~CudaBackend() override;
    CudaBackend(const CudaBackend&) = delete;
    CudaBackend& operator=(const CudaBackend&) = delete;
    // Permanently revoke this local backend and its exclusive lane. Recheck
    // Unknown on the owning thread until every stream has drained. A remote
    // mapping requires its own isolation and cannot be cleared here.
    GpuStatus force_isolate(GpuExec& exec,const GpuTicket& ticket);

private:
    CudaBackend() = default;
    bool current() const;
    bool supports(const std::string& task) const override;
    bool supports_pool(const BufferPool& pool) const override;
    bool open_import(const PoolSpec& spec,const GpuHandle& handle) override;
    bool close_import() override;
    bool enqueue(const GpuTicket&,const Snapshot&) override;
    DeviceSignal query(const GpuTicket&) override;

    CUcontext context_ = nullptr;
    std::map<std::string,CudaPass> passes_;
    std::vector<CUstream> streams_;
    std::vector<CUevent> events_;
    CUdeviceptr workspace_ = 0;
    std::size_t bytes_ = 0;
    std::optional<GpuTicket> active_;
    bool recorded_ = false;
    bool revoked_ = false, teardown_failed_ = false;
    CudaPool* pool_ = nullptr;
    CUdeviceptr imported_ = 0;
    PoolSpec imported_spec_{};
    std::vector<CUdeviceptr> addresses_;
};
}  // namespace andormu::edge
