#pragma once

#include "gpu.hpp"
#include <cuda.h>

namespace andormu::edge {
// A dedicated device allocation. Private algorithm workspace is always separate.
class CudaPool {
public:
    static Result<std::unique_ptr<CudaPool>> create(PoolSpec spec);
    ~CudaPool();
    CudaPool(const CudaPool&) = delete;
    CudaPool& operator=(const CudaPool&) = delete;
    BufferPool& ledger() { return *ledger_; }
private:
    friend class CudaBackend;
    CudaPool() = default;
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

private:
    CudaBackend() = default;
    bool current() const;
    bool supports(const std::string& task) const override;
    bool supports_pool(const BufferPool& pool) const override;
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
    CudaPool* pool_ = nullptr;
    std::vector<CUdeviceptr> addresses_;
};
}  // namespace andormu::edge
