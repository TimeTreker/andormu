#include "workload.hpp"
#include "andormu/edge/gpu.hpp"
#include <cuda.h>
#include <mutex>
#include <ostream>

using namespace andormu::edge;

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
    CUevent fence{};
    CUdeviceptr buffer{};
    void* results = nullptr;
    std::uint32_t count = 0, passes = 0;
    bool healthy = false;

    bool initialize(const TrialLoad& spec,int ordinal) {
        count = static_cast<std::uint32_t>(spec.gpu_bytes/4);
        passes = static_cast<std::uint32_t>(spec.gpu_passes);
        if (!count || !passes || cuInit(0)!=CUDA_SUCCESS || cuDeviceGet(&device,ordinal)!=CUDA_SUCCESS ||
            cuDevicePrimaryCtxRetain(&context,device)!=CUDA_SUCCESS) return false;
        Context guard(context);
        healthy = guard.current && cuModuleLoadData(&module,kernel)==CUDA_SUCCESS &&
            cuModuleGetFunction(&function,module,"trial_mix")==CUDA_SUCCESS &&
            cuStreamCreate(&stream,CU_STREAM_NON_BLOCKING)==CUDA_SUCCESS &&
            cuEventCreate(&fence,CU_EVENT_DISABLE_TIMING)==CUDA_SUCCESS &&
            cuMemAlloc(&buffer,spec.gpu_bytes)==CUDA_SUCCESS &&
            cuMemHostAlloc(&results,8,0)==CUDA_SUCCESS && guard.pop();
        return healthy && enqueue(1) && wait(1)==DeviceSignal::Complete;
    }

    bool enqueue(std::uint32_t seed) {
        if (!healthy) return false;
        healthy = false; // Never resubmit after an unresolved driver error.
        Context guard(context);
        void* args[] = {&buffer,&count,&seed,&passes};
        auto* words = static_cast<std::uint32_t*>(results);
        if (!guard.current ||
            cuLaunchKernel(function,(count+255)/256,1,1,256,1,1,0,stream,args,nullptr)!=CUDA_SUCCESS ||
            cuMemcpyDtoHAsync(words,buffer,4,stream)!=CUDA_SUCCESS ||
            cuMemcpyDtoHAsync(words+1,buffer+4*(count-1),4,stream)!=CUDA_SUCCESS ||
            cuEventRecord(fence,stream)!=CUDA_SUCCESS || !guard.pop()) return false;
        return true;
    }

    DeviceSignal wait(std::uint32_t seed) {
        Context guard(context);
        if (!guard.current || cuEventSynchronize(fence)!=CUDA_SUCCESS || !guard.pop())
            return DeviceSignal::Unknown;
        auto* words = static_cast<std::uint32_t*>(results);
        auto expected = [&](std::uint32_t index) {
            auto x = seed+index;
            for (std::uint32_t i=0; i<passes; ++i) x = x*1664525U+1013904223U;
            return x;
        };
        healthy = words[0]==expected(0) && words[1]==expected(count-1);
        return healthy ? DeviceSignal::Complete : DeviceSignal::FailedAndDrained;
    }

    ~DeviceLoad() {
        if (!context) return;
        Context guard(context);
        // Leave unresolved storage to process teardown. Never reset the device.
        if (!guard.current || (stream && cuStreamSynchronize(stream)!=CUDA_SUCCESS)) return;
        if (fence) cuEventDestroy(fence);
        if (results) cuMemFreeHost(results);
        if (buffer) cuMemFree(buffer);
        if (stream) cuStreamDestroy(stream);
        if (module) cuModuleUnload(module);
        if (guard.pop()) cuDevicePrimaryCtxRelease(device);
    }
};
// One CPU worker owns this backend, its Exec, and all streams on this lane.
// Every generation gets an immutable ticket before the dispatcher arms.
struct Command {
    GpuTicket ticket;
    DeviceLoad* device;
    std::uint32_t seed = 0;
    GpuStatus status = GpuStatus::Cancelled;
};

struct Lane final : GpuBackend {
    Watch watch;
    int ordinal = 0;
    std::vector<Command> commands;
    std::size_t next = 0;
    std::unique_ptr<GpuExec> exec;

    bool allowed() const {
#ifdef __linux__
        if (watch) return watch->valid_until()>0;
#endif
        return true;
    }
    bool supports(const std::string& id) const override {
        return next<commands.size() && commands[next].ticket.grant.task==id;
    }
    bool enqueue(const GpuTicket& ticket,const Snapshot&) override {
        auto& cmd = commands.at(next);
        return cmd.ticket==ticket && allowed() && cmd.device->enqueue(cmd.seed);
    }
    DeviceSignal query(const GpuTicket& ticket) override {
        auto& cmd = commands.at(next);
        return cmd.ticket==ticket ? cmd.device->wait(cmd.seed) : DeviceSignal::Unknown;
    }

    bool execute(GlobalScheduler& global,const CpuCall& call,std::uint32_t seed) {
        const auto index = call.slot.sequence-1;
        if (index<next || index>=commands.size() || !allowed()) return false;
        // Earlier CPU slots on this serial lane have already retired. Missing
        // inputs or cancelled slots must not leave holes in the GPU timeline.
        while (next<index) {
            if (!global.cancel(commands[next].ticket.grant)) return false;
            ++next;
        }
        auto& cmd = commands[next];
        const auto& ticket = cmd.ticket;
        if (ticket.grant.task!=call.slot.task.id) return false;
        cmd.seed = seed;
        cmd.status = exec->accept(ticket,call.snapshot.inputs);
        if (cmd.status==GpuStatus::Accepted) cmd.status = exec->submit(ticket);
        if (cmd.status==GpuStatus::Submitted) cmd.status = exec->poll(ticket);
        if (cmd.status==GpuStatus::Early || cmd.status==GpuStatus::Blocked ||
            cmd.status==GpuStatus::Invalid || cmd.status==GpuStatus::Conflict) {
            if (exec->cancel(ticket)!=GpuStatus::Cancelled) global.cancel(ticket.grant);
        }
        ++next;
        if (!allowed() && cmd.status==GpuStatus::Completed) cmd.status = GpuStatus::Isolated;
        return cmd.status==GpuStatus::Completed;
    }
};

struct Managed final : GpuWork {
    using Clock = std::chrono::steady_clock;
    std::once_flag armed;
    Clock::time_point epoch{};
    std::unique_ptr<GlobalScheduler> global;
    std::map<std::string,DeviceLoad> devices;
    std::map<std::string,Lane> lanes;

    bool execute(const CpuCall& call,std::uint32_t seed) override {
        if (!call.epoch) return false;
        std::call_once(armed,[&]{ epoch = *call.epoch; });
        return epoch==*call.epoch && lanes.at(call.slot.task.lane).execute(*global,call,seed);
    }
    bool close() override {
        bool ok = true;
        for (auto& [name,lane] : lanes) {
            if (!lane.exec->seal()) ok = false;
            const auto state = global->lane(name);
            if (!state || state->released!=lane.commands.size()) ok = false;
        }
        return ok;
    }
    void write(std::ostream& out,const std::string& id) const override {
        auto r = global->lookup(id);
        if (!r) return;
        const auto& lane = lanes.at(r->grant.lane);
        const auto& cmd = lane.commands.at(r->grant.generation-1);
        const char* status = "rejected";
        switch (cmd.status) {
        case GpuStatus::Completed: status = "completed"; break;
        case GpuStatus::Cancelled: status = "cancelled"; break;
        case GpuStatus::Expired: status = "expired"; break;
        case GpuStatus::Late: status = "late"; break;
        case GpuStatus::Isolated: status = "isolated"; break;
        case GpuStatus::Failed: status = "failed"; break;
        default: break;
        }
        out << ",\"gpu\":{\"device\":" << lane.ordinal << ",\"generation\":" << r->grant.generation
            << ",\"latest_us\":" << r->grant.latest << ",\"status\":\"" << status << '"';
        if (r->consumed) out << ",\"consumed_us\":" << *r->consumed;
        if (r->completed) out << ",\"completed_us\":" << *r->completed;
        out << '}';
    }
};
}  // namespace

Result<std::unique_ptr<GpuWork>> make_gpu_work(const TrialProfile& profile,const Graph& graph,
        const Plan& plan,RunId run,Owner owner,Watch watch) {
    auto state = std::make_unique<Managed>();
    std::map<std::string,Lease> leases;
    for (const auto& slot : plan.slots())
        if (profile.gpu_lanes.count(slot.task.lane))
            leases.emplace(slot.task.id,Lease{owner,slot.finish});
    auto authority = GlobalScheduler::create(run,graph,plan,leases,
        [p=state.get(),at=plan.boundary().at] {
            const auto elapsed = Managed::Clock::now()-p->epoch;
            return at+std::chrono::duration_cast<std::chrono::microseconds>(elapsed).count();
        });
    if (auto* d = std::get_if<Diagnostic>(&authority)) return *d;
    state->global = std::get<std::unique_ptr<GlobalScheduler>>(std::move(authority));
    std::uint64_t dispatch = 0;
    for (const auto& slot : plan.slots()) {
        const auto& t = slot.task;
        auto reservation = state->global->lookup(t.id);
        if (!reservation) continue;
        const auto node = t.id.substr(0,t.id.find('/'));
        auto& lane = state->lanes[t.lane];
        lane.ordinal = profile.gpu_lanes.at(t.lane);
        auto [it,fresh] = state->devices.try_emplace(node);
        if (fresh && !it->second.initialize(profile.loads.at(node),lane.ordinal))
            return Diagnostic{Error::WorkerUnavailable,node,"CUDA setup or warmup failed"};
        if (slot.sequence!=lane.commands.size()+1)
            return Diagnostic{Error::Invariant,t.id,"unordered GPU grants"};
        lane.commands.push_back({{reservation->grant,1,++dispatch},&it->second});
    }
    for (auto& [name,lane] : state->lanes) {
        lane.watch = watch;
        lane.exec = std::make_unique<GpuExec>(*state->global,owner,name,lane);
    }
    return std::unique_ptr<GpuWork>(std::move(state));
}
}  // namespace trial
