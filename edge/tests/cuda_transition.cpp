#include "andormu/edge/arbiter.hpp"
#include "andormu/edge/cuda.hpp"
#include "transition_fixture.hpp"

#include <sys/wait.h>
#include <thread>
#include <unistd.h>

using namespace std::chrono;
namespace {
constexpr char kernel[] = R"ptx(
.version 7.0
.target sm_75
.address_size 64
.visible .entry step(.param .u64 dst, .param .u32 prior) {
    .reg .b64 %p;
    .reg .b32 %v;
    ld.param.u64 %p, [dst];
    ld.param.u32 %v, [prior];
    add.u32 %v, %v, 1;
    st.global.u32 [%p], %v;
    ret;
}
)ptx";

ModeChange policy() {
    auto c = change();
    c.budget.resources.emplace("workspace",CapacityLimit{128,64});
    c.budget.demands.push_back({"workspace",64,0});
    return c;
}

void supervise(ipc::Channel server,pid_t parent) {
    // Independently derive the approved key from the deployment fixture.
    Time now = 0;
    Mode old(now,StartMode::Active), next(now,StartMode::Standby,updated);
    auto config = std::get<Manager>(ModeManager::prepare(*old.state,*next.state,policy(),
        [](const TransitionKey&){return std::nullopt;}));
    EpochArbiter arbiter(config->key().source,[&]{return now;});
    CHECK(arbiter.serve(server,parent,{config->key(),Verdict::Commit},15s)==ipc::Status::Ok);
    CHECK(arbiter.current()==config->key().target);
}

struct CudaMode {
    std::unique_ptr<GlobalScheduler> global;
    std::unique_ptr<CudaPool> pool;
    std::unique_ptr<CudaBackend> backend;
    std::unique_ptr<GpuExec> gpu;
    std::unique_ptr<StateStore> state;
    CudaMode(Time& now,StartMode start,const StateValue& initial,CUfunction fn,unsigned* result) {
        global = calendar(now,start);
        const auto run = global->lookup("write")->grant.run;
        pool = std::get<std::unique_ptr<CudaPool>>(CudaPool::create({{run,1,run.epoch},1,64,1},start));
        auto pass = [this,fn,result](const CudaCall& call) {
            auto dst = call.buffers.at(0);
            unsigned input = state->checkpoint().at("p").bytes.at(0);
            void* args[] = {&dst,&input};
            auto stream = call.streams.at(1);
            auto status = cuLaunchKernel(fn,1,1,1,1,1,1,0,stream,args,nullptr);
            if (status!=CUDA_SUCCESS) return status;
            return cuMemcpyDtoHAsync(result,dst,sizeof(*result),stream);
        };
        backend = std::get<std::unique_ptr<CudaBackend>>(CudaBackend::create(
            {{"write",pass},{"other",pass}},2,64,pool.get()));
        gpu = std::make_unique<GpuExec>(*global,writer,"gpu",*backend,&pool->ledger());
        CHECK(gpu->bind_peer(other,*backend));
        state = std::get<std::unique_ptr<StateStore>>(
            StateStore::create(*gpu,{{"p",{initial,8,{"write"}}}}));
    }
    GpuTicket step(unsigned* result,unsigned expected) {
        const auto parent = state->checkpoint().at("p");
        auto& ledger = pool->ledger();
        const auto out = ledger.acquire(writer,layout).value();
        GpuTicket t{global->lookup("write")->grant,1,1,{out}};
        CHECK(gpu->accept(t,{})==GpuStatus::Accepted && gpu->submit(t)==GpuStatus::Submitted);
        auto status = gpu->poll(t);
        while (status==GpuStatus::Submitted) {
            std::this_thread::sleep_for(50us);
            status = gpu->poll(t);
        }
        CHECK(status==GpuStatus::Completed && *result==expected);
        CHECK(!ledger.publish(out,{reader}));
        CHECK(state->commit("p",parent.next_tick,parent.version,t,
              {static_cast<std::uint8_t>(*result)},{reader})==Publish::Committed);
        CHECK(ledger.release(out) && ledger.release({out.ref,reader}));
        return t;
    }
};
}  // namespace

int main() {
    auto [client,server] = ipc::Channel::pair();
    const auto parent = getpid();
    auto child = fork();
    CHECK(child>=0);
    if (!child) {
        client.close();
        supervise(std::move(server),parent);
        _exit(0);
    }
    server.close();
    CUdevice device{};
    CUcontext ctx{};
    CUmodule module{};
    CUfunction fn{};
    void* pinned = nullptr;
    CHECK(cuInit(0)==CUDA_SUCCESS && cuDeviceGet(&device,0)==CUDA_SUCCESS);
    CHECK(cuDevicePrimaryCtxRetain(&ctx,device)==CUDA_SUCCESS && cuCtxSetCurrent(ctx)==CUDA_SUCCESS);
    CHECK(cuModuleLoadData(&module,kernel)==CUDA_SUCCESS);
    CHECK(cuModuleGetFunction(&fn,module,"step")==CUDA_SUCCESS);
    CHECK(cuMemHostAlloc(&pinned,sizeof(unsigned),0)==CUDA_SUCCESS);
    {
        Time now = 0;
        auto* result = static_cast<unsigned*>(pinned);
        CudaMode old(now,StartMode::Active,seed,fn,result);
        const auto t = old.step(result,2);
        const auto checkpoint = old.state->checkpoint().at("p");
        CHECK(checkpoint==updated);
        CudaMode next(now,StartMode::Standby,checkpoint,fn,result);
        auto m = std::get<Manager>(ModeManager::prepare(*old.state,*next.state,policy(),
            [&](const TransitionKey& k){return request_ruling(client,child,k,2s);}));
        CHECK(m->drain() && m->reconcile());
        install(*m);
        CHECK(m->decide()==Phase::Committed && !next.pool->ledger().acquire(writer,layout));
        now = 20;
        CHECK(m->activate()==Phase::Active && old.pool->ledger().sealed());
        CHECK(next.gpu->accept(t,{})==GpuStatus::Invalid);
        next.step(result,3);
        CHECK(next.state->checkpoint().at("p").version==5);
    }
    CHECK(cuMemFreeHost(pinned)==CUDA_SUCCESS && cuModuleUnload(module)==CUDA_SUCCESS);
    CHECK(cuCtxSetCurrent(nullptr)==CUDA_SUCCESS && cuDevicePrimaryCtxRelease(device)==CUDA_SUCCESS);
    int status;
    CHECK(waitpid(child,&status,0)==child && WIFEXITED(status) && !WEXITSTATUS(status));
    std::cout << "CUDA epochs 7 -> 8, state 1 -> 2 -> 3, separate Linux arbiter\n";
}
