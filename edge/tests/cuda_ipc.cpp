#include "andormu/edge/cuda.hpp"
#include "andormu/edge/gpu_ipc.hpp"
#include "check.hpp"
#include "fixtures.hpp"

#include <sys/wait.h>
#include <thread>
#include <unistd.h>

using namespace andormu::edge;
using namespace std::chrono;
using S = GpuStatus;

namespace {
constexpr RunId run{71,12,9,45};
constexpr Owner local{1,8}, remote{2,15};
constexpr PoolSpec spec{{run,1,1},2,1024*1024,1};
constexpr Layout layout{Element::I32,1,1,sizeof(int)};
constexpr char kernel[] = R"ptx(
.version 7.0
.target sm_75
.address_size 64
.visible .entry transform(.param .u64 src, .param .u64 dst, .param .u32 factor, .param .u32 bias) {
    .reg .b64 %s, %d;
    .reg .b32 %v, %a, %b;
    ld.param.u64 %s, [src];
    ld.param.u64 %d, [dst];
    ld.param.u32 %a, [factor];
    ld.param.u32 %b, [bias];
    ld.global.u32 %v, [%s];
    mad.lo.u32 %v, %v, %a, %b;
    st.global.u32 [%d], %v;
    ret;
}
)ptx";

struct Context {
    CUdevice device{};
    CUmodule module{};
    CUfunction fn{};
    Context() {
        CUcontext ctx{};
        CHECK(cuInit(0)==CUDA_SUCCESS);
        CHECK(cuDeviceGet(&device,0)==CUDA_SUCCESS);
        CHECK(cuDevicePrimaryCtxRetain(&ctx,device)==CUDA_SUCCESS);
        CHECK(cuCtxSetCurrent(ctx)==CUDA_SUCCESS);
        CHECK(cuModuleLoadData(&module,kernel)==CUDA_SUCCESS);
        CHECK(cuModuleGetFunction(&fn,module,"transform")==CUDA_SUCCESS);
    }
    ~Context() {
        CHECK(cuModuleUnload(module)==CUDA_SUCCESS);
        CHECK(cuCtxSetCurrent(nullptr)==CUDA_SUCCESS);
        CHECK(cuDevicePrimaryCtxRelease(device)==CUDA_SUCCESS);
    }
    CudaPass pass(int multiplier,int addend) {
        return [this,multiplier,addend](const CudaCall& c) mutable {
            CHECK(c.buffers.size()==2 && c.buffers[0]!=c.buffers[1]);
            auto src = c.buffers[0], dst = c.buffers[1];
            void* args[] = {&src,&dst,&multiplier,&addend};
            return cuLaunchKernel(fn,1,1,1,1,1,1,0,c.streams[1],args,nullptr);
        };
    }
};

void worker(ipc::Channel channel,pid_t parent,const GpuPeer& peer,const Plan& plan,
            const std::vector<Grant>& grants) {
    Context ctx;
    auto pass = ctx.pass(2,0);
    auto backend = std::get<std::unique_ptr<CudaBackend>>(
        CudaBackend::create({{"double1",pass},{"double2",pass}},2,64));
    CHECK(serve_gpu(std::move(channel),parent,peer,plan,grants,*backend)==ipc::Status::Ok);
}

void broker(ipc::Channel channel,pid_t child,const GpuPeer& peer,GlobalScheduler& global) {
    Context ctx;
    auto arena = std::get<std::unique_ptr<CudaPool>>(CudaPool::create(spec));
    auto& pool = arena->ledger();
    void* result = nullptr;
    CHECK(cuMemHostAlloc(&result,sizeof(int),0)==CUDA_SUCCESS);
    auto producer = [](const CudaCall& c) {
        return cuMemsetD32Async(c.buffers.at(0),21,1,c.streams[0]);
    };
    auto read = [&](const CudaCall& c) {
        return cuMemcpyDtoHAsync(result,c.buffers.at(0),sizeof(int),c.streams[0]);
    };
    auto backend = std::get<std::unique_ptr<CudaBackend>>(CudaBackend::create(
        {{"seed",producer},{"increment",ctx.pass(1,1)},{"read",read}},2,64,arena.get()));
    auto linked = RemoteGpu::connect(std::move(channel),child,peer,*arena);
    CHECK(std::holds_alternative<std::unique_ptr<RemoteGpu>>(linked));
    auto& other = *std::get<std::unique_ptr<RemoteGpu>>(linked);
    GpuExec gpu(global,local,"gpu",*backend,&pool);
    CHECK(arena->exported() && gpu.bind_peer(remote,other));
    CHECK(!gpu.bind_peer(remote,other));
    std::optional<BufferUse> input;
    std::optional<Time> finished;
    std::optional<BufferUse> stale;
    const auto& slots = global.plan().slots();
    CHECK(slots.size()==5);
    for (std::size_t i=0; i<slots.size(); ++i) {
        const auto& slot = slots[i];
        const auto grant = global.lookup(slot.task.id)->grant;
        GpuTicket t{grant,1,100+i};
        std::vector<Arrival> arrivals;
        if (input) {
            t.buffers.push_back(*input);
            arrivals.push_back({"in",slots[i-1].task.id,*finished,{0,1,1}});
        }
        std::optional<BufferUse> out;
        if (i+1<slots.size()) {
            out = pool.acquire(grant.owner,layout);
            CHECK(out && out->ref.slot==i%2 && out->ref.generation==i/2+1);
            t.buffers.push_back(*out);
        }
        CHECK(gpu.accept(t,arrivals)==S::Accepted);
        std::this_thread::sleep_until(steady_clock::time_point(microseconds(peer.origin+slot.start)));
        CHECK(gpu.submit(t)==S::Submitted);
        CHECK(gpu.submit(t)==S::Submitted);
        if (input) CHECK(!pool.release(*input));
        if (stale) CHECK(!pool.release(*stale));
        CHECK(global.lane("gpu")->released==i);
        GpuStatus status;
        do {
            std::this_thread::sleep_for(100us);
            status = gpu.poll(t);
        } while (status==S::Submitted);
        CHECK(status==S::Completed && global.lane("gpu")->released==i+1);
        finished = gpu.receipt(t)->completed;
        if (input) {
            CHECK(pool.release(*input));
            stale = input;
        }
        if (out) {
            const auto owner = global.lookup(slots[i+1].task.id)->grant.owner;
            Reader recipient{owner,1}; // deliberately reuse delivery ID across generations
            CHECK(pool.publish(*out,{recipient}) && pool.release(*out));
            input = BufferUse{out->ref,recipient};
        }
    }
    CHECK(*static_cast<int*>(result)==86);
    CHECK(pool.stats().available==2 && !pool.stats().device_uses);
    CHECK(other.close() && !arena->exported());
    CHECK(cuMemFreeHost(result)==CUDA_SUCCESS);
    std::cout << "CUDA IPC: 21 -> 42 -> 43 -> 86, five grants and two slot generations\n";
}
}  // namespace

int main() {
    Graph g{"exchange",{fixtures::source("seed","gpu",0,100000,8000000)}};
    std::map<std::string,Lease> leases{{"seed",{local,8000000}}};
    for (const auto* id : {"double1","increment","double2","read"}) {
        const auto i = g.tasks.size();
        auto t = fixtures::after(id,g.tasks.back().id,"gpu",static_cast<unsigned>(i),100000,8000000);
        t.release = 3000000+static_cast<Time>(i-1)*300000;
        g.tasks.push_back(t);
        leases[id] = {i%2 ? remote : local,8000000};
    }
    const auto plan = std::get<Plan>(compile(g));
    const auto start = steady_clock::now();
    auto clock = [&] { return duration_cast<microseconds>(steady_clock::now()-start).count(); };
    auto global = std::get<std::unique_ptr<GlobalScheduler>>(
        GlobalScheduler::create(run,g,plan,leases,clock));
    GpuPeer peer{{run,remote,fingerprint(plan)},"gpu",spec,
                 duration_cast<microseconds>(start.time_since_epoch()).count(),10s};
    std::vector<Grant> grants{global->lookup("double1")->grant,global->lookup("double2")->grant};
    // Fork before the first driver call. The child uses only its manifest.
    auto [a,b] = ipc::Channel::pair();
    const auto parent = getpid();
    auto pid = fork();
    CHECK(pid>=0);
    if (!pid) {
        global.reset();
        a.close();
        worker(std::move(b),parent,peer,plan,grants);
        _exit(0);
    }
    b.close();
    broker(std::move(a),pid,peer,*global);
    int status;
    CHECK(waitpid(pid,&status,0)==pid && WIFEXITED(status) && !WEXITSTATUS(status));
}
