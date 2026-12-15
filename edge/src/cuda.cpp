#include "andormu/edge/cuda.hpp"

namespace andormu::edge {
Result<std::unique_ptr<CudaBackend>> CudaBackend::create(
        std::map<std::string,CudaPass> passes,std::size_t streams,std::size_t bytes) {
    if (passes.empty() || !streams || streams > 64 || !bytes)
        return Diagnostic{Error::InvalidProgram,{},"CUDA registry, stream count or workspace"};
    for (const auto& [task,pass] : passes)
        if (task.empty() || !pass) return Diagnostic{Error::InvalidProgram,task,"CUDA pass"};
    auto b = std::unique_ptr<CudaBackend>(new CudaBackend);
    if (cuCtxGetCurrent(&b->context_) != CUDA_SUCCESS || !b->context_)
        return Diagnostic{Error::WorkerUnavailable,{},"no current CUDA context"};
    b->passes_ = std::move(passes);
    b->streams_.resize(streams);
    b->events_.resize(streams);
    b->bytes_ = bytes;
    if (cuMemAlloc(&b->workspace_,bytes) != CUDA_SUCCESS)
        return Diagnostic{Error::Capacity,{},"CUDA workspace"};
    for (std::size_t i=0; i<streams; ++i) {
        if (cuStreamCreate(&b->streams_[i],CU_STREAM_NON_BLOCKING) != CUDA_SUCCESS ||
            cuEventCreate(&b->events_[i],CU_EVENT_DISABLE_TIMING) != CUDA_SUCCESS)
            return Diagnostic{Error::WorkerUnavailable,{},"CUDA stream or event"};
    }
    return b;
}

bool CudaBackend::current() const {
    CUcontext ctx = nullptr;
    return context_ && cuCtxGetCurrent(&ctx) == CUDA_SUCCESS && ctx == context_;
}
CudaBackend::~CudaBackend() {
    // An unresolved submission may still touch the workspace. Leave it and
    // its handles with the owning context for controlled teardown.
    if (active_ || !current()) return;
    for (auto event : events_) if (event) cuEventDestroy(event);
    for (auto stream : streams_) if (stream) cuStreamDestroy(stream);
    if (workspace_) cuMemFree(workspace_);
}
bool CudaBackend::supports(const std::string& task) const {
    return passes_.count(task) && current();
}
bool CudaBackend::enqueue(const GpuTicket& ticket,const Snapshot& snapshot) {
    if (active_ || !current()) return false;
    active_ = ticket;
    const auto& pass = passes_.at(ticket.grant.task);
    if (pass({ticket,snapshot,streams_,workspace_,bytes_}) != CUDA_SUCCESS) return false;
    // Root waits on all children. Never expose an unrecorded or partially
    // joined event, even if querying such an event would return success.
    for (std::size_t i=1; i<streams_.size(); ++i) {
        if (cuEventRecord(events_[i],streams_[i]) != CUDA_SUCCESS ||
            cuStreamWaitEvent(streams_[0],events_[i],0) != CUDA_SUCCESS) return false;
    }
    recorded_ = cuEventRecord(events_[0],streams_[0]) == CUDA_SUCCESS;
    return recorded_;
}
DeviceSignal CudaBackend::query(const GpuTicket& ticket) {
    if (!active_ || !(*active_ == ticket) || !recorded_ || !current())
        return DeviceSignal::Unknown;
    const auto result = cuEventQuery(events_[0]);
    if (result == CUDA_ERROR_NOT_READY) return DeviceSignal::Pending;
    if (result != CUDA_SUCCESS) return DeviceSignal::Unknown;
    recorded_ = false;
    active_.reset();
    return DeviceSignal::Complete;
}
}  // namespace andormu::edge
