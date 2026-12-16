#include "andormu/edge/cuda.hpp"
#include <cctype>
#include <cstring>

namespace andormu::edge {
Result<std::unique_ptr<CudaPool>> CudaPool::create(PoolSpec spec,StartMode start,Permit permit) {
    auto ledger = BufferPool::create(spec,Storage::External,start,std::move(permit));
    if (auto* error = std::get_if<Diagnostic>(&ledger)) return *error;
    auto pool = std::unique_ptr<CudaPool>(new CudaPool);
    pool->ledger_ = std::get<std::unique_ptr<BufferPool>>(std::move(ledger));
    if (cuCtxGetCurrent(&pool->context_) != CUDA_SUCCESS || !pool->context_)
        return Diagnostic{Error::WorkerUnavailable,{},"no current CUDA context"};
#ifdef __linux__
    CUdevice device{};
    char bdf[32]{};
    if (cuCtxGetDevice(&device)==CUDA_SUCCESS &&
        cuDeviceGetPCIBusId(bdf,sizeof(bdf),device)==CUDA_SUCCESS) {
        pool->pci_address_ = bdf;
        for (auto& c : pool->pci_address_)
            c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    }
#endif
    const auto bytes = spec.slots*spec.slot_bytes;
    if (cuMemAlloc(&pool->base_,bytes) != CUDA_SUCCESS ||
        cuMemsetD8(pool->base_,0,bytes) != CUDA_SUCCESS || cuStreamSynchronize(nullptr) != CUDA_SUCCESS)
        return Diagnostic{Error::Capacity,{},"CUDA pool allocation or initialization"};
    return pool;
}
CudaPool::~CudaPool() {
    CUcontext current = nullptr;
    if (base_ && !importer_ && !ledger_->stats().holders && cuCtxGetCurrent(&current)==CUDA_SUCCESS &&
        context_==current) cuMemFree(base_);
}
bool CudaPool::expose(Owner peer,GpuHandle& handle) {
    CUcontext ctx = nullptr;
    CUipcMemHandle native{};
    static_assert(sizeof(native.reserved)==std::tuple_size<GpuHandle>::value);
    const auto& spec = ledger_->spec();
    // Only dedicated whole allocations may be shared. Keep private suballocations out.
    constexpr std::size_t granularity = 2*1024*1024;
    if (importer_ || ledger_->sealed() || !peer.valid() || spec.slots*spec.slot_bytes%granularity ||
        cuCtxGetCurrent(&ctx)!=CUDA_SUCCESS || ctx!=context_ ||
        cuIpcGetMemHandle(&native,base_)!=CUDA_SUCCESS) return false;
    std::memcpy(handle.data(),native.reserved,handle.size());
    importer_ = peer;
    return true;
}
bool CudaPool::unmapped(Owner peer) {
    if (!importer_ || !(*importer_==peer)) return false;
    importer_.reset();
    return true;
}
bool CudaPool::discard_after_reset(Owner peer) {
    if (!ledger_->sealed() || !unmapped(peer)) return false;
    base_ = 0;
    context_ = nullptr;
    return true;
}

Result<std::unique_ptr<CudaBackend>> CudaBackend::create(
        std::map<std::string,CudaPass> passes,std::size_t streams,std::size_t bytes,CudaPool* pool) {
    if (passes.empty() || !streams || streams > 64 || !bytes)
        return Diagnostic{Error::InvalidProgram,{},"CUDA registry, stream count or workspace"};
    for (const auto& [task,pass] : passes)
        if (task.empty() || !pass) return Diagnostic{Error::InvalidProgram,task,"CUDA pass"};
    auto b = std::unique_ptr<CudaBackend>(new CudaBackend);
    if (cuCtxGetCurrent(&b->context_) != CUDA_SUCCESS || !b->context_)
        return Diagnostic{Error::WorkerUnavailable,{},"no current CUDA context"};
    if (pool && pool->context_ != b->context_)
        return Diagnostic{Error::InvalidProgram,{},"CUDA pool context"};
    b->pool_ = pool;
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
    return context_ && (!pool_ || pool_->base_) &&
        cuCtxGetCurrent(&ctx) == CUDA_SUCCESS && ctx == context_;
}
CudaBackend::~CudaBackend() {
    // An unresolved submission may still touch the workspace. Leave it and
    // its handles with the owning context for controlled teardown.
    if (active_ || !current()) return;
    if (imported_) close_import();
    for (auto event : events_) if (event) cuEventDestroy(event);
    for (auto stream : streams_) if (stream) cuStreamDestroy(stream);
    if (workspace_) cuMemFree(workspace_);
}
bool CudaBackend::supports(const std::string& task) const {
    return !revoked_ && passes_.count(task) && current();
}
bool CudaBackend::supports_pool(const BufferPool& pool) const {
    return pool_ && &pool_->ledger()==&pool;
}
bool CudaBackend::open_import(const PoolSpec& spec,const GpuHandle& handle) {
    if (revoked_ || !current() || active_ || imported_ || pool_ ||
        !valid_buffer(spec,{spec.id,0,1,0,1,{Element::U8,1,1,1}})) return false;
    CUipcMemHandle native{};
    std::memcpy(native.reserved,handle.data(),handle.size());
    CUdeviceptr mapped = 0;
    if (cuIpcOpenMemHandle(&mapped,native,CU_IPC_MEM_LAZY_ENABLE_PEER_ACCESS)!=CUDA_SUCCESS)
        return false;
    std::size_t size = 0;
    CUdevice current_device{}, source_device{};
    if (cuCtxGetDevice(&current_device)!=CUDA_SUCCESS ||
        cuPointerGetAttribute(&source_device,CU_POINTER_ATTRIBUTE_DEVICE_ORDINAL,mapped)!=CUDA_SUCCESS ||
        source_device!=current_device ||
        cuPointerGetAttribute(&size,CU_POINTER_ATTRIBUTE_RANGE_SIZE,mapped)!=CUDA_SUCCESS ||
        size < spec.slots*spec.slot_bytes) {
        cuIpcCloseMemHandle(mapped);
        return false;
    }
    imported_ = mapped;
    imported_spec_ = spec;
    return true;
}
bool CudaBackend::close_import() {
    if (!imported_ || active_ || !current() || cuIpcCloseMemHandle(imported_)!=CUDA_SUCCESS)
        return false;
    imported_ = 0;
    return true;
}
bool CudaBackend::enqueue(const GpuTicket& ticket,const Snapshot& snapshot) {
    if (revoked_ || active_ || !current()) return false;
    active_ = ticket;
    addresses_.clear();
    for (const auto& use : ticket.buffers) {
        const auto base = pool_ ? pool_->base_ : imported_;
        const auto& spec = pool_ ? pool_->ledger().spec() : imported_spec_;
        if (!base || !valid_buffer(spec,use.ref)) return false;
        addresses_.push_back(base+use.ref.offset);
    }
    const auto& pass = passes_.at(ticket.grant.task);
    if (pool_ && pool_->ledger().sealed()) return false;
    if (pass({ticket,snapshot,streams_,workspace_,bytes_,addresses_}) != CUDA_SUCCESS) return false;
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
    if (revoked_ || !active_ || !(*active_ == ticket) || !recorded_ || !current())
        return DeviceSignal::Unknown;
    const auto result = cuEventQuery(events_[0]);
    if (result == CUDA_ERROR_NOT_READY) return DeviceSignal::Pending;
    if (result != CUDA_SUCCESS) return DeviceSignal::Unknown;
    recorded_ = false;
    active_.reset();
    return DeviceSignal::Complete;
}

GpuStatus CudaBackend::force_isolate(GpuExec& exec,const GpuTicket& ticket) {
    auto* entry = exec.match(ticket);
    if (!entry || entry->backend!=this || imported_ ||
        exec.pool_!=(pool_ ? &pool_->ledger() : nullptr) || (pool_ && pool_->exported()))
        return GpuStatus::Invalid;
    if (revoked_ && entry->receipt.status==GpuStatus::Drained) return GpuStatus::Drained;
    if (!active_ || !(*active_==ticket) ||
        (entry->receipt.status!=GpuStatus::Submitted && entry->receipt.status!=GpuStatus::Unknown))
        return GpuStatus::Invalid;
    revoked_ = true;
    if (!exec.seal()) return GpuStatus::Conflict;
    if (entry->receipt.status==GpuStatus::Submitted) exec.quarantine(*entry);
    if (teardown_failed_ || !current()) return GpuStatus::Unknown;
    // A pass may have queued work and then failed before recording its fence.
    // Inspect the original streams directly, with the submit path disabled.
    for (auto stream : streams_)
        if (cuStreamQuery(stream)!=CUDA_SUCCESS) return GpuStatus::Unknown;
    for (auto& stream : streams_) {
        if (cuStreamDestroy(stream)!=CUDA_SUCCESS) {
            teardown_failed_ = true;
            return GpuStatus::Unknown;
        }
        stream = nullptr;
    }
    if (!exec.retire_unknown(*entry)) {
        teardown_failed_ = true;
        return GpuStatus::Conflict;
    }
    active_.reset();
    recorded_ = false;
    return GpuStatus::Drained;
}
}  // namespace andormu::edge
