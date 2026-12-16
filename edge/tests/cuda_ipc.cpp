#include "andormu/edge/cuda.hpp"
#include "andormu/edge/gpu_ipc.hpp"
#include "andormu/edge/gpu_recovery.hpp"
#include "andormu/edge/runtime.hpp"
#include "check.hpp"
#include "fixtures.hpp"
#include "recovery_fixture.hpp"
#ifdef EDGE_TEST_WITNESS
#include "witness_fixture.hpp"
#endif

#include <future>
#include <sys/ioctl.h>
#include <sys/prctl.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>

using namespace andormu::edge;
using namespace std::chrono;
using S = GpuStatus;

namespace {
constexpr RunId run{71,12,9,45};
constexpr Owner local{1,8}, remote{2,15};
constexpr PoolSpec spec{{run,1,1},2,1024*1024,2};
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

void CUDA_CB hold_stream(void* ptr) {
    char signal;
    CHECK(::read(*static_cast<int*>(ptr),&signal,1)==1 && signal=='g');
}

enum class FailurePoint { Queued, Submitted, Completing, Witness };

void worker(ipc::Channel channel,pid_t parent,const GpuPeer& peer,const Plan& plan,
            const std::vector<Grant>& grants,ipc::Channel recovery,int gate,FailurePoint point) {
    Context ctx;
    auto twice = ctx.pass(2,0);
    auto pass = [&](const CudaCall& call) {
        CHECK(point!=FailurePoint::Queued);
        auto result = twice(call);
        if (gate<0 || point==FailurePoint::Completing || result!=CUDA_SUCCESS) return result;
        return cuLaunchHostFunc(call.streams[1],hold_stream,&gate);
    };
    auto backend = std::get<std::unique_ptr<CudaBackend>>(
        CudaBackend::create({{"double1",pass},{"double2",pass}},2,64));
    auto status = serve_gpu(std::move(channel),parent,peer,plan,grants,*backend,std::move(recovery));
    CHECK(status==(gate<0 ? ipc::Status::Ok : ipc::Status::Lost));
}

// Fail an independent CPU domain while the GPU importer is still live.
// Use the reference Master so this test needs neither VFIO nor a storage witness.
struct CpuFailure {
    RuntimeMaster master{run};
    Watch unrelated = RuntimeMaster(run).gpu_watch();
    FailurePoint point = FailurePoint::Submitted;
    std::uint64_t revoke_at = 0;
    bool during_completion = false;
    std::future<RuntimeReport> report;
    pid_t pid = -1;
    int trigger = -1;
    const Owner cpu{3,9};

    void start(ipc::Channel& gpu,ipc::Channel& recovery,int gate) {
        Graph g{"cpu",{fixtures::source("wait","cpu",0,8000000,10000000)}};
        auto p = std::get<Plan>(compile(g));
        const auto parent = getpid();
        auto [a,b] = ipc::Channel::pair();
        int control[2];
        CHECK(pipe(control)==0);
        pid = fork();
        CHECK(pid>=0);
        if (!pid) {
            gpu.close();
            recovery.close();
            ::close(gate);
            ::close(control[1]);
            a.close();
            CHECK(master.permit()->state()==PermitState::Revoked);
            CpuProgram program;
            program.cpu_lanes = {"cpu"};
            program.callbacks["wait"] = [&](const CpuCall&) -> int {
                char signal;
                CHECK(::read(control[0],&signal,1)==1 && signal=='x');
                _exit(0); // leave no terminal receipt
            };
            serve_cpu(std::move(b),parent,run,cpu,g,p,std::move(program),10s);
            _exit(1);
        }
        ::close(control[0]);
        trigger = control[1];
        b.close();
        std::vector<CpuDomain> domains;
        domains.push_back({cpu,pid,std::move(a),g,p});
        report = std::async(std::launch::async,[this,workers=std::move(domains)]() mutable {
            return master.run(std::move(workers),10s,50ms);
        });
        const auto until = steady_clock::now()+2s;
        while (master.permit()->state()==PermitState::Waiting && steady_clock::now()<until)
            std::this_thread::sleep_for(1ms);
        CHECK(master.permit()->state()==PermitState::Active);
    }

    void lose_worker() {
        CHECK(::write(trigger,"x",1)==1);
        ::close(trigger);
        CHECK(report.wait_for(2s)==std::future_status::ready);
        auto r = report.get();
        CHECK(r.status==ipc::Status::Lost && r.fault==SupervisionFault::Worker);
        CHECK(r.failed_domain==cpu.domain && master.permit()->state()==PermitState::Revoked);
        int status;
        CHECK(waitpid(pid,&status,0)==pid && WIFEXITED(status) && !WEXITSTATUS(status));
    }

    void queue_then_revoke(GpuExec& gpu,const GpuTicket& t,pid_t child,int socket) {
        CHECK(kill(child,SIGSTOP)==0);
        int status,bytes;
        CHECK(waitpid(child,&status,WUNTRACED)==child && WIFSTOPPED(status));
        CHECK(ioctl(socket,TIOCOUTQ,&bytes)==0 && !bytes);
        // Observe the actual queued packet before stopping the CPU domain.
        // The GPU thread is blocked waiting for Submitted at this point.
        auto trigger_loss = std::async(std::launch::async,[this,socket] {
            const auto end = steady_clock::now()+2s;
            int pending = 0;
            do {
                CHECK(ioctl(socket,TIOCOUTQ,&pending)==0);
                if (!pending) std::this_thread::sleep_for(100us);
            } while (!pending && steady_clock::now()<end);
            CHECK(pending>0);
            lose_worker();
        });
        CHECK(gpu.submit(t)==S::Unknown);
        trigger_loss.get();
    }
};

void broker(ipc::Channel channel,pid_t child,const GpuPeer& peer,GlobalScheduler& global,
            ipc::Channel recovery,int gate,bool force,CpuFailure* failure,const std::string& journal,
            GpuJournalWitness witness) {
    Context ctx;
    auto arena = std::get<std::unique_ptr<CudaPool>>(CudaPool::create(
        spec,StartMode::Active,failure ? failure->master.permit() : nullptr));
    auto& pool = arena->ledger();
    if (failure && failure->point==FailurePoint::Witness) {
        CHECK(witness && !journal.empty());
        witness = [failure,send=std::move(witness)](const GpuJournalReceipt& r) {
            if (!send(r)) return false;
            // Delay delivery to the broker after the service committed the
            // remote submission. The importer still has a blocked CUDA stream.
            if (r.revision==failure->revoke_at) failure->lose_worker();
            return true;
        };
    }
    if (!journal.empty()) CHECK(GpuRecovery::provision(journal,global,"gpu",pool,{},witness));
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
    auto bound = peer;
    bound.reset_pci = arena->pci_address();
    CHECK(bound.reset_pci.size()==12);
    auto wrong = bound;
    wrong.reset_pci[5] = wrong.reset_pci[5]=='0' ? '1' : '0';
    auto unused = ipc::Channel::pair();
    CHECK(failed(RemoteGpu::connect(std::move(unused.first),child,wrong,*arena),Error::InvalidProgram));
    if (failure) {
        auto mismatch = bound;
        mismatch.watch.reset();
        CHECK(failed(RemoteGpu::connect(ipc::Channel::pair().first,child,mismatch,*arena),Error::InvalidProgram));
        mismatch.watch = failure->unrelated;
        CHECK(mismatch.watch && failed(RemoteGpu::connect(ipc::Channel::pair().first,child,mismatch,*arena),
                                       Error::InvalidProgram));
    }
    CHECK(!arena->exported());
    const int socket = channel.fd();
    auto linked = RemoteGpu::connect(std::move(channel),child,bound,*arena,std::move(recovery),
        force ? WorkerControl::ManagedChild : WorkerControl::Cooperative);
    CHECK(std::holds_alternative<std::unique_ptr<RemoteGpu>>(linked));
    auto& other = *std::get<std::unique_ptr<RemoteGpu>>(linked);
    GpuExec gpu(global,local,"gpu",*backend,&pool);
    CHECK(arena->exported() && gpu.bind_peer(remote,other));
    CHECK(!gpu.bind_peer(remote,other));
    std::optional<BufferUse> input;
    std::optional<Time> finished;
    std::optional<BufferUse> stale;
    const Reader diagnostic{local,2};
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
        const bool queued = i==1 && failure && failure->point==FailurePoint::Queued;
        const bool completing = i==1 && failure && failure->point==FailurePoint::Completing;
        const bool witnessing = i==1 && failure && failure->point==FailurePoint::Witness;
        if (queued) failure->queue_then_revoke(gpu,t,child,socket);
        else if (witnessing) {
            // Intent, remote launch identity, then Submitted.
            failure->revoke_at = GpuRecovery::revision(pool)+3;
            CHECK(gpu.submit(t)==S::Unknown && !failure->report.valid());
            CHECK(gpu.receipt(t)->status==S::Unknown && pool.stats().quarantined==2);
            CHECK(GpuRecovery::revision(pool)==failure->revoke_at+1);
        } else {
            CHECK(gpu.submit(t)==S::Submitted);
            CHECK(gpu.submit(t)==S::Submitted);
        }
        if (input) CHECK(!pool.release(*input));
        if (stale) CHECK(!pool.release(*stale));
        CHECK(global.lane("gpu")->released==i);
        if (gate>=0 && i==1) {
            if (failure) {
                if (completing) {
                    // Revoke while the scheduler samples completion, after
                    // the broker has consumed Done from the command socket.
                    failure->during_completion = true;
                    const auto until = steady_clock::now()+2s;
                    while (gpu.poll(t)==S::Submitted && steady_clock::now()<until)
                        std::this_thread::sleep_for(100us);
                    CHECK(!failure->during_completion);
                } else if (!queued && !witnessing) failure->lose_worker();
                CHECK(pool.sealed() && pool.exported() && !pool.stats().available);
                CHECK(global.lookup("double1")->stage==Stage::Unknown);
                CHECK(global.lookup("increment")->stage==Stage::Cancelled);
                CHECK(gpu.check_supervision()==PermitState::Revoked);
                CHECK(gpu.poll(t)==S::Unknown && pool.stats().quarantined==2);
                CHECK(!pool.release(*input) && !pool.release(*out));
                CHECK(global.lane("gpu")->released==1);
            }
            if (!completing) CHECK(other.reconcile(gpu,10ms)==ipc::Status::Timeout);
            CHECK(arena->exported() && pool.sealed() && pool.stats().device_uses==2);
            CHECK(gpu.poll(t)==S::Unknown && !pool.release(*out));
            CHECK(global.lane("gpu")->isolated && global.lane("gpu")->released==1);
            if (force) {
                CHECK(other.force_isolate(gpu,5s)==ipc::Status::Ok && other.excluded());
                CHECK(other.reconcile(gpu,1s)==ipc::Status::Lost);
                CHECK(gpu.poll(t)==S::Unknown && global.lane("gpu")->released==1);
                CHECK(arena->exported() && pool.exported() && pool.stats().device_uses==2);
                CHECK(!pool.acquire(remote,layout) && !pool.release(*input) && !pool.release(*out));
                CHECK(pool.release({input->ref,diagnostic}));
                CHECK(cuMemFreeHost(result)==CUDA_SUCCESS);
                return;
            }
            if (queued) CHECK(kill(child,SIGCONT)==0);
            else if (!completing) CHECK(::write(gate,"g",1)==1);
            if (!journal.empty()) {
                // Keep the allocation alive through CUDA unmapping. Lose the
                // broker before it consumes the independent Retired frame.
                joined(child);
                CHECK(pool.exported() && pool.stats().device_uses==2);
                _exit(0);
            }
            CHECK(other.reconcile(gpu,5s)==ipc::Status::Ok);
            CHECK(!arena->exported() && gpu.poll(t)==S::Drained && !gpu.receipt(t)->completed);
            CHECK(global.lane("gpu")->released==5 && !pool.stats().device_uses);
            CHECK(!pool.publish(*out,{{local,3}}) && !pool.release(*input));
            CHECK(pool.stats().holders==1 && pool.release({input->ref,diagnostic}));
            CHECK(pool.inventory().empty() && !pool.acquire(local,layout));
            CHECK(cuMemFreeHost(result)==CUDA_SUCCESS);
            std::cout << "CUDA IPC verified retirement and unmapping with the diagnostic reader retained\n";
            return;
        }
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
            std::vector<Reader> readers{recipient};
            if (gate>=0) readers.push_back(diagnostic);
            CHECK(pool.publish(*out,readers) && pool.release(*out));
            input = BufferUse{out->ref,recipient};
        }
    }
    CHECK(*static_cast<int*>(result)==86);
    CHECK(pool.stats().available==2 && !pool.stats().device_uses);
    CHECK(other.close() && !arena->exported());
    CHECK(cuMemFreeHost(result)==CUDA_SUCCESS);
    std::cout << "CUDA IPC: 21 -> 42 -> 43 -> 86, five grants and two slot generations\n";
}
void recover_broker(const Directory& journal,const Directory& proof,const Graph& graph,
                    const Plan& plan,const std::map<std::string,Lease>& leases,pid_t broker_pid,
                    bool reboot,std::uint16_t port) {
    auto authority = std::get<std::unique_ptr<GlobalScheduler>>(
        GlobalScheduler::create(run,graph,plan,leases,[]{return 0;}));
    std::vector<Grant> manifest;
    for (const auto& slot : plan.slots()) manifest.push_back(authority->lookup(slot.task.id)->grant);
    joined(broker_pid);
    GpuJournalSource source{journal.path,spec,manifest,2,proof.path};
#ifdef EDGE_TEST_WITNESS
    std::optional<GpuWitnessClient> witness;
    if (port) {
        witness = witness_fixture::client({spec.id,"gpu",fingerprint(plan)},port);
        source.witness = witness->callback();
        source.minimum_revision = witness->query().value().revision;
        CHECK(source.minimum_revision>2);
    }
#else
    CHECK(!port);
#endif
    const ColdStart cold{prior_boot,run,{72,13,10,46},0};
    auto check_old = [&](const GpuReport& r) {
        CHECK(r.mapping && r.mapping->broker==broker_pid);
        CHECK(r.released()==1 && r.commands[0].recovered()==Stage::Completed);
        CHECK(r.commands[1].recovered()==Stage::Unknown && r.commands[1].pins.size()==2);
        CHECK(r.mapping->dispatch==101 && r.holds.size()==3 && !r.mapping->unmapped);
    };
    std::unique_ptr<GpuRecovery> log;
    if (reboot) {
        // Only the closed test files change boot identity. The process tree
        // has already drained and unmapped on a real CUDA device.
        journal.previous();
        CHECK(!GpuRecovery::inspect_after_power_loss(source,prior_boot));
        proof.previous();
        auto old = GpuRecovery::inspect_after_power_loss(source,prior_boot);
        CHECK(old && old->importer_retired);
        check_old(old->report);
        CHECK(!GpuRecovery::recover_after_power_loss(source,cold,
            [](const auto&,const auto&){return false;}));
        log = GpuRecovery::recover_after_power_loss(source,cold,
            [&](const auto& restart,const auto& history){
                check_old(history.report);
                return history.importer_retired && restart.target==cold.target;
            });
        CHECK(log && log->report().cold && log->report().cold->importer_retired);
    } else {
        log = GpuRecovery::recover(journal.path,spec,manifest,source.minimum_revision,{},source.witness);
        CHECK(log);
        check_old(log->report());
        CHECK(log->reconcile(proof.path));
    }
    const auto& r = log->report();
    CHECK(!log->reconcile(proof.path));
    CHECK(r.released()==5 && r.mapping->unmapped && r.commands[1].recovered()==Stage::Drained);
    CHECK(!r.commands[1].completed && r.holds.size()==1 && !r.drained());
    const Reader diagnostic{local,2};
    CHECK(log->release(r.holds.front().use,[&](const auto& u){return u.holder==diagnostic;}));
    source.minimum_revision = r.revision;
    log.reset();
    log = reboot ? GpuRecovery::resume_after_power_loss(source,cold) :
        GpuRecovery::recover(journal.path,spec,manifest,source.minimum_revision,{},source.witness);
    CHECK(log && log->report().drained());
#ifdef EDGE_TEST_WITNESS
    if (witness) {
        const auto floor = witness->query().value();
        CHECK(floor.revision==source.minimum_revision && floor.image_digest==log->report().witnessed_digest);
        std::cout << "CUDA journal witnessed through revision " << floor.revision << '\n';
    }
#endif
    std::cout << "CUDA IPC recovered two device accesses and retained the diagnostic reader\n";
}
}  // namespace

int main(int argc,char** argv) {
    const bool force = argc==2 && std::string(argv[1])=="--force";
    const bool reboot = argc==2 && std::string(argv[1])=="--durable-power";
    std::uint16_t port = 0;
    bool revoke = false;
    const bool manifest = argc==2 && std::string(argv[1])=="manifest";
#ifdef EDGE_TEST_WITNESS
    const std::string arg = argc==2 ? argv[1] : "";
    revoke = arg.find("--witness-revoke=")==0;
    if (revoke || arg.find("--witness=")==0)
        port = static_cast<std::uint16_t>(std::stoul(arg.substr(arg.find('=')+1)));
#else
    CHECK(!manifest);
#endif
    const bool durable = port || reboot || (argc==2 && std::string(argv[1])=="--durable");
    std::optional<CpuFailure> failure;
    if (argc==2 && std::string(argv[1])=="--supervision") failure.emplace();
    if (argc==2 && std::string(argv[1])=="--queued") failure.emplace().point = FailurePoint::Queued;
    if (argc==2 && std::string(argv[1])=="--completion") failure.emplace().point = FailurePoint::Completing;
    CHECK(argc==1 || force || durable || failure || manifest || (argc==2 && std::string(argv[1])=="--retire"));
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
#ifdef EDGE_TEST_WITNESS
    const GpuWitnessScope scope{spec.id,"gpu",fingerprint(plan)};
    if (manifest) {
        witness_fixture::manifest(scope);
        return 0;
    }
#endif
    std::optional<Directory> journal,proof;
    if (durable) {
        journal.emplace();
        proof.emplace();
        const auto supervisor = getpid();
        const auto writer = fork();
        CHECK(writer>=0);
        if (writer) {
            recover_broker(*journal,*proof,g,plan,leases,writer,reboot,port);
            return 0;
        }
        CHECK(prctl(PR_SET_PDEATHSIG,SIGKILL)==0 && getppid()==supervisor);
        failure.emplace();
        if (revoke) failure->point = FailurePoint::Witness;
    }
    const auto start = steady_clock::now();
    auto clock = [&] {
        if (failure && failure->during_completion) {
            failure->during_completion = false;
            failure->lose_worker();
        }
        return duration_cast<microseconds>(steady_clock::now()-start).count();
    };
    auto global = std::get<std::unique_ptr<GlobalScheduler>>(
        GlobalScheduler::create(run,g,plan,leases,clock,StartMode::Active,
                                failure ? failure->master.permit() : nullptr));
    GpuPeer peer{{run,remote,fingerprint(plan)},"gpu",spec,
                 duration_cast<microseconds>(start.time_since_epoch()).count(),10s};
    if (durable) peer.retirement_directory = proof->path;
    if (failure) {
        peer.watch = failure->master.gpu_watch();
        CHECK(peer.watch);
    }
    std::vector<Grant> grants{global->lookup("double1")->grant,global->lookup("double2")->grant};
    // Fork before the first driver call. The child uses only its manifest.
    auto [a,b] = ipc::Channel::pair();
    auto [rx,tx] = ipc::Channel::pair();
    int gate[2]{-1,-1};
    if (argc==2) CHECK(pipe(gate)==0);
    const auto parent = getpid();
    auto pid = fork();
    CHECK(pid>=0);
    if (!pid) {
        CHECK(prctl(PR_SET_PDEATHSIG,SIGKILL)==0 && getppid()==parent);
        global.reset();
        a.close();
        rx.close();
        if (gate[1]>=0) ::close(gate[1]);
        worker(std::move(b),parent,peer,plan,grants,std::move(tx),gate[0],
               failure ? failure->point : FailurePoint::Submitted);
        if (gate[0]>=0) ::close(gate[0]);
        _exit(0);
    }
    b.close();
    tx.close();
    if (gate[0]>=0) ::close(gate[0]);
    if (failure) failure->start(a,rx,gate[1]);
    GpuJournalWitness witness;
#ifdef EDGE_TEST_WITNESS
    if (port) witness = witness_fixture::client(scope,port).callback();
#endif
    broker(std::move(a),pid,peer,*global,std::move(rx),gate[1],force,failure ? &*failure : nullptr,
           durable ? journal->path : std::string{},witness);
    CHECK(!durable);
    if (gate[1]>=0) ::close(gate[1]);
    int status;
    CHECK(waitpid(pid,&status,0)==pid);
    if (force) CHECK(WIFSIGNALED(status) && WTERMSIG(status)==SIGKILL);
    else CHECK(WIFEXITED(status) && !WEXITSTATUS(status));
}
