#pragma once

#include "gpu.hpp"
#include <cuda.h>

namespace andormu::edge {
struct CudaCall {
    const GpuTicket& ticket;
    const Snapshot& snapshot;
    const std::vector<CUstream>& streams;
    CUdeviceptr workspace;
    std::size_t bytes;
};
// Enqueue only on the supplied streams. Do not retain the workspace after
// completion or enqueue additional work after returning.
using CudaPass = std::function<CUresult(const CudaCall&)>;

class CudaBackend final : public GpuBackend {
public:
    // The caller keeps the same CUDA driver context current through teardown.
    static Result<std::unique_ptr<CudaBackend>> create(
        std::map<std::string,CudaPass> passes,std::size_t streams,std::size_t bytes);
    ~CudaBackend() override;
    CudaBackend(const CudaBackend&) = delete;
    CudaBackend& operator=(const CudaBackend&) = delete;

private:
    CudaBackend() = default;
    bool current() const;
    bool supports(const std::string& task) const override;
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
};
}  // namespace andormu::edge
