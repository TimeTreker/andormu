#include "andormu/edge/cuda.hpp"
#include "check.hpp"
#include "fixtures.hpp"
#include <chrono>
#include <future>
#include <thread>

using namespace andormu::edge;
using namespace std::chrono;
using S = GpuStatus;

namespace {
// The driver JITs this small pass before the session clock starts.
constexpr char kernel[] = R"ptx(
.version 7.0
.target sm_75
.address_size 64
.visible .entry twice(.param .u64 dst, .param .u32 value) {
    .reg .b64 %p;
    .reg .b32 %v;
    ld.param.u64 %p, [dst];
    ld.param.u32 %v, [value];
    add.u32 %v, %v, %v;
    st.global.u32 [%p], %v;
    ret;
}
)ptx";

struct Gate {
    std::promise<void> entered, release;
};
void CUDA_CB hold_child(void* user) {
    auto& gate = *static_cast<Gate*>(user);
    gate.entered.set_value();
    CHECK(gate.release.get_future().wait_for(5s)==std::future_status::ready);
}

void exercise(CUfunction fn,int* results) {
    Gate gate;
    CUevent root_done{};
    CHECK(cuEventCreate(&root_done,CU_EVENT_DISABLE_TIMING)==CUDA_SUCCESS);
    CUdeviceptr prior = 0;
    int calls = 0;
    CudaPass pass = [&](const CudaCall& call) {
        ++calls;
        CHECK(call.streams.size()==2 && call.bytes==2*sizeof(int));
        CHECK(call.buffers.size()==1 && call.buffers[0]!=call.workspace);
        if (prior) CHECK(prior==call.workspace);
        prior = call.workspace;
        for (int i=0; i<2; ++i) {
            auto dst = (calls==1 ? call.buffers[0] : call.workspace)+i*sizeof(int);
            int input = 20+calls+i;
            void* args[] = {&dst,&input};
            auto stream = call.streams[i];
            auto result = cuLaunchKernel(fn,1,1,1,1,1,1,0,stream,args,nullptr);
            if (result!=CUDA_SUCCESS) return result;
            result = cuMemcpyDtoHAsync(results+i,dst,sizeof(int),stream);
            if (result!=CUDA_SUCCESS) return result;
            if (calls==2) {
                result = cuMemcpyDtoHAsync(results+2+i,call.buffers[0]+i*sizeof(int),sizeof(int),stream);
                if (result!=CUDA_SUCCESS) return result;
            }
        }
        if (calls==1) {
            auto result = cuEventRecord(root_done,call.streams[0]);
            if (result!=CUDA_SUCCESS) return result;
            return cuLaunchHostFunc(call.streams[1],hold_child,&gate);
        }
        return CUDA_SUCCESS;
    };
    auto arena = std::get<std::unique_ptr<CudaPool>>(
        CudaPool::create({{{1,2,3,4},1,1},1,64,1}));
    auto& pool = arena->ledger();
    auto device = std::get<std::unique_ptr<CudaBackend>>(
        CudaBackend::create({{"first",pass},{"second",pass}},2,2*sizeof(int),arena.get()));
    auto second = fixtures::after("second","first","GPU0",1,500000,3000000);
    second.release = 1000000;
    Graph graph{"hardware",{fixtures::source("first","GPU0",0,500000,2000000),second}};
    const auto plan = std::get<Plan>(compile(graph));
    constexpr Owner owner{1,10};
    const auto start = steady_clock::now();
    auto clock = [&] { return duration_cast<microseconds>(steady_clock::now()-start).count(); };
    auto global = std::get<std::unique_ptr<GlobalScheduler>>(GlobalScheduler::create(
        {1,2,3,4},graph,plan,{{"first",{owner,2000000}},{"second",{owner,3000000}}},clock));
    GpuExec gpu(*global,owner,"GPU0",*device,&pool);
    auto writer = pool.acquire(owner,{Element::I32,1,2,8}).value();
    BufferUse reader{writer.ref,{owner,1}};
    GpuTicket a{global->lookup("first")->grant,1,100,{writer}};
    GpuTicket b{global->lookup("second")->grant,1,101,{reader}};
    auto drain = [&](const GpuTicket& ticket) {
        auto status = gpu.poll(ticket);
        while (status==S::Submitted && clock()<5000000) {
            std::this_thread::sleep_for(50us);
            status = gpu.poll(ticket);
        }
        CHECK(status==S::Completed);
    };
    CHECK(gpu.accept(a,{})==S::Accepted && gpu.submit(a)==S::Submitted);
    CHECK(gate.entered.get_future().wait_for(2s)==std::future_status::ready);
    CHECK(cuEventSynchronize(root_done)==CUDA_SUCCESS);
    CHECK(gpu.poll(a)==S::Submitted && global->lane("GPU0")->released==0);
    CHECK(!pool.release(writer) && !pool.publish(writer,{reader.holder}));
    gate.release.set_value();
    drain(a);
    CHECK(results[0]==42 && results[1]==44 && calls==1);
    CHECK(gpu.submit(a)==S::Completed && calls==1);
    CHECK(pool.publish(writer,{reader.holder}) && pool.release(writer));
    auto receipt = *gpu.receipt(a);
    CHECK(gpu.accept(b,{{"in","first",*receipt.completed,{0,1,1}}})==S::Accepted);
    std::this_thread::sleep_until(start+microseconds(b.grant.earliest));
    CHECK(gpu.submit(b)==S::Submitted);
    CHECK(!pool.release(reader) && !pool.stats().available);
    CHECK(gpu.poll(a)==S::Completed && global->lane("GPU0")->released==1);
    drain(b);
    CHECK(results[0]==44 && results[1]==46 && calls==2);
    CHECK(results[2]==42 && results[3]==44);
    CHECK(pool.release(reader) && pool.stats().available==1);
    CHECK(global->lane("GPU0")->released==2);
    CHECK(cuEventDestroy(root_done)==CUDA_SUCCESS);
    std::cout << "2 passes, 2 streams, joined fence, verified outputs and workspace reuse\n";
}
void isolate(CUfunction fn,bool partial) {
    Gate gate;
    constexpr RunId run{7,5,3,1};
    constexpr Owner owner{3,7};
    auto arena = std::get<std::unique_ptr<CudaPool>>(CudaPool::create({{run,1,1},1,64,1}));
    auto& pool = arena->ledger();
    int calls = 0;
    CudaPass pass = [&](const CudaCall& call) {
        ++calls;
        auto dst = partial ? call.buffers.at(0) : call.workspace;
        int value = 19;
        void* args[] = {&dst,&value};
        auto stream = call.streams.at(1);
        CHECK(cuLaunchKernel(fn,1,1,1,1,1,1,0,stream,args,nullptr)==CUDA_SUCCESS);
        CHECK(cuLaunchHostFunc(stream,hold_child,&gate)==CUDA_SUCCESS);
        // Model a failed pass after real GPU work, before the join is recorded.
        return partial ? CUDA_ERROR_UNKNOWN : CUDA_SUCCESS;
    };
    auto backend = std::get<std::unique_ptr<CudaBackend>>(CudaBackend::create(
        {{"first",pass},{"later",pass}},2,64,partial ? arena.get() : nullptr));
    Graph graph{"isolation",{fixtures::source("first","gpu",0,5,30),
                              fixtures::source("later","gpu",1,5,30)}};
    auto global = std::get<std::unique_ptr<GlobalScheduler>>(GlobalScheduler::create(
        run,graph,std::get<Plan>(compile(graph)),{{"first",{owner,30}},{"later",{owner,30}}},
        []{return Time{0};}));
    GpuExec gpu(*global,owner,"gpu",*backend,partial ? &pool : nullptr);
    GpuTicket t{global->lookup("first")->grant,1,1};
    if (partial) t.buffers.push_back(pool.acquire(owner,{Element::I32,1,1,4}).value());
    CHECK(gpu.accept(t,{})==S::Accepted);
    CHECK(gpu.submit(t)==(partial ? S::Unknown : S::Submitted));
    CHECK(gate.entered.get_future().wait_for(2s)==std::future_status::ready);
    auto wrong = t;
    ++wrong.attempt;
    CHECK(backend->force_isolate(gpu,wrong)==S::Invalid);
    CHECK(!pool.sealed() && global->lookup("later")->stage==Stage::Granted);
    CHECK(backend->force_isolate(gpu,t)==S::Unknown);
    CHECK(global->lane("gpu")->isolated && !global->lane("gpu")->released);
    CHECK(global->lookup("later")->stage==Stage::Cancelled);
    if (partial) CHECK(pool.sealed() && pool.stats().device_uses==1 && !pool.release(t.buffers[0]));
    gate.release.set_value();
    const auto until = steady_clock::now()+3s;
    while (backend->force_isolate(gpu,t)==S::Unknown && steady_clock::now()<until)
        std::this_thread::sleep_for(50us);
    CHECK(backend->force_isolate(gpu,t)==S::Drained && !gpu.receipt(t)->completed);
    CHECK(gpu.submit(t)==S::Drained && calls==1 && global->lane("gpu")->released==2);
    CHECK(!pool.stats().device_uses && !pool.stats().holders);
    if (partial) CHECK(!pool.publish(t.buffers[0],{{owner,1}}) && !pool.acquire(owner,{Element::I32,1,1,4}));
}
}  // namespace

int main(int argc,char** argv) {
    CHECK(cuInit(0)==CUDA_SUCCESS);
    CUdevice device{};
    CUcontext ctx{};
    CHECK(cuDeviceGet(&device,0)==CUDA_SUCCESS);
    CHECK(cuDevicePrimaryCtxRetain(&ctx,device)==CUDA_SUCCESS);
    CHECK(cuCtxSetCurrent(ctx)==CUDA_SUCCESS);
    CUmodule module{};
    CUfunction fn{};
    CHECK(cuModuleLoadData(&module,kernel)==CUDA_SUCCESS);
    CHECK(cuModuleGetFunction(&fn,module,"twice")==CUDA_SUCCESS);
    void* pinned = nullptr;
    CHECK(cuMemHostAlloc(&pinned,4*sizeof(int),0)==CUDA_SUCCESS);
    if (argc==2 && std::string(argv[1])=="--isolate") {
        isolate(fn,true);
        isolate(fn,false);
    } else exercise(fn,static_cast<int*>(pinned));
    CHECK(cuMemFreeHost(pinned)==CUDA_SUCCESS);
    CHECK(cuModuleUnload(module)==CUDA_SUCCESS);
    CHECK(cuCtxSetCurrent(nullptr)==CUDA_SUCCESS);
    CHECK(cuDevicePrimaryCtxRelease(device)==CUDA_SUCCESS);
}
