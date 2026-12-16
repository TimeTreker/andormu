#include "workload.hpp"
#include <cuda.h>

namespace trial {
namespace {
// A small bounded arithmetic load, JIT-compiled once before the scheduler arms.
constexpr char kernel[] = R"ptx(
.version 7.0
.target sm_75
.address_size 64
.visible .entry trial_mix(.param .u64 dst, .param .u32 count,
                         .param .u32 seed, .param .u32 passes) {
    .reg .pred %p;
    .reg .b64 %addr, %offset;
    .reg .b32 %idx, %block, %size, %thread, %n, %v, %left;
    mov.u32 %block, %ctaid.x;
    mov.u32 %size, %ntid.x;
    mov.u32 %thread, %tid.x;
    mad.lo.u32 %idx, %block, %size, %thread;
    ld.param.u32 %n, [count];
    setp.ge.u32 %p, %idx, %n;
    @%p bra END;
    ld.param.u32 %v, [seed];
    add.u32 %v, %v, %idx;
    ld.param.u32 %left, [passes];
LOOP:
    mad.lo.u32 %v, %v, 1664525, 1013904223;
    sub.u32 %left, %left, 1;
    setp.ne.u32 %p, %left, 0;
    @%p bra LOOP;
    ld.param.u64 %addr, [dst];
    mul.wide.u32 %offset, %idx, 4;
    add.u64 %addr, %addr, %offset;
    st.global.u32 [%addr], %v;
END:
    ret;
}
)ptx";

struct Context {
    CUcontext expected;
    bool current;
    explicit Context(CUcontext ctx) : expected(ctx), current(cuCtxPushCurrent(ctx)==CUDA_SUCCESS) {}
    bool pop() {
        CUcontext actual{};
        if (!current) return false;
        current = false;
        return cuCtxPopCurrent(&actual)==CUDA_SUCCESS && actual==expected;
    }
    ~Context() { if (current) pop(); }
};

struct DeviceLoad {
    CUdevice device{};
    CUcontext context{};
    CUmodule module{};
    CUfunction function{};
    CUstream stream{};
    CUdeviceptr buffer{};
    void* results = nullptr;
    std::uint32_t count = 0, passes = 0;
    bool healthy = false;

    bool initialize(const andormu::edge::TrialLoad& spec) {
        count = static_cast<std::uint32_t>(spec.gpu_bytes/4);
        passes = static_cast<std::uint32_t>(spec.gpu_passes);
        if (!count || !passes || cuInit(0)!=CUDA_SUCCESS || cuDeviceGet(&device,0)!=CUDA_SUCCESS ||
            cuDevicePrimaryCtxRetain(&context,device)!=CUDA_SUCCESS) return false;
        Context guard(context);
        healthy = guard.current && cuModuleLoadData(&module,kernel)==CUDA_SUCCESS &&
            cuModuleGetFunction(&function,module,"trial_mix")==CUDA_SUCCESS &&
            cuStreamCreate(&stream,CU_STREAM_NON_BLOCKING)==CUDA_SUCCESS &&
            cuMemAlloc(&buffer,spec.gpu_bytes)==CUDA_SUCCESS &&
            cuMemHostAlloc(&results,8,0)==CUDA_SUCCESS && guard.pop();
        return healthy && execute(1);
    }

    bool execute(std::uint32_t seed) {
        if (!healthy) return false;
        healthy = false; // Never resubmit after an unresolved driver error.
        Context guard(context);
        void* args[] = {&buffer,&count,&seed,&passes};
        auto* words = static_cast<std::uint32_t*>(results);
        if (!guard.current ||
            cuLaunchKernel(function,(count+255)/256,1,1,256,1,1,0,stream,args,nullptr)!=CUDA_SUCCESS ||
            cuMemcpyDtoHAsync(words,buffer,4,stream)!=CUDA_SUCCESS ||
            cuMemcpyDtoHAsync(words+1,buffer+4*(count-1),4,stream)!=CUDA_SUCCESS ||
            cuStreamSynchronize(stream)!=CUDA_SUCCESS || !guard.pop()) return false;
        auto expected = [&](std::uint32_t index) {
            auto x = seed+index;
            for (std::uint32_t i=0; i<passes; ++i) x = x*1664525U+1013904223U;
            return x;
        };
        healthy = words[0]==expected(0) && words[1]==expected(count-1);
        return healthy;
    }

    ~DeviceLoad() {
        if (!context) return;
        Context guard(context);
        // Leave unresolved storage to process teardown. Never reset the device.
        if (!guard.current || (stream && cuStreamSynchronize(stream)!=CUDA_SUCCESS)) return;
        if (results) cuMemFreeHost(results);
        if (buffer) cuMemFree(buffer);
        if (stream) cuStreamDestroy(stream);
        if (module) cuModuleUnload(module);
        if (guard.pop()) cuDevicePrimaryCtxRelease(device);
    }
};
}  // namespace

GpuWork make_gpu_work(const andormu::edge::TrialLoad& spec) {
    auto state = std::make_shared<DeviceLoad>();
    if (!state->initialize(spec)) return {};
    return [state](std::uint32_t seed){ return state->execute(seed); };
}
}  // namespace trial
