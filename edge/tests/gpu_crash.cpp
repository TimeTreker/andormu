#include "andormu/edge/gpu_ipc.hpp"
#include "andormu/edge/gpu_recovery.hpp"
#include "andormu/edge/runtime.hpp"
#include "fixtures.hpp"
#include "recovery_fixture.hpp"
#include "../src/gpu_log.hpp"
#include "../src/storage.hpp"
#include <future>
#include <sys/prctl.h>
#include <thread>

using namespace andormu::edge;
using namespace std::chrono;
using ipc::Status;
namespace {
constexpr RunId run{11,32,5,8};
constexpr Owner worker{2,16}, reader{3,1}, cpu{4,2};
constexpr PoolSpec spec{{run,3,1},2,64,2};
constexpr Layout layout{Element::U8,1,64,64};
enum class Cut { Idle, Running, WorkerLost, UnmapFailed, ProofFailed, Closed, Reboot };

Time now() { return duration_cast<microseconds>(steady_clock::now().time_since_epoch()).count(); }
struct Memory final : GpuExport {
    std::unique_ptr<BufferPool> pool;
    explicit Memory(Permit permit) : pool(std::get<std::unique_ptr<BufferPool>>(
        BufferPool::create(spec,Storage::External,StartMode::Active,permit))) {}
    BufferPool& ledger() override { return *pool; }
    bool expose(Owner owner,GpuHandle& h) override {
        CHECK(owner==worker);
        h.fill(77);
        return true;
    }
    bool unmapped(Owner owner) override { return owner==worker; }
};
struct Device final : GpuBackend {
    Cut cut;
    int gate;
    Device(Cut c,int fd) : cut(c),gate(fd) {}
    bool supports(const std::string& task) const override { return task=="work"; }
    bool open_import(const PoolSpec& p,const GpuHandle& handle) override {
        CHECK(p.id==spec.id && handle[0]==77);
        return true;
    }
    bool enqueue(const GpuTicket& t,const Snapshot&) override {
        CHECK(t.dispatch==37 && t.buffers[0].ref.slot==1);
        return true;
    }
    DeviceSignal query(const GpuTicket&) override {
        char ch;
        CHECK(read(gate,&ch,1)==1);
        if (cut==Cut::WorkerLost) _exit(0);
        return DeviceSignal::Complete;
    }
    bool close_import() override { return cut!=Cut::UnmapFailed; }
};

auto scheduler(const Graph& graph,const Plan& plan,Time origin,Permit permit={}) {
    return std::get<std::unique_ptr<GlobalScheduler>>(GlobalScheduler::create(
        run,graph,plan,{{"work",{worker,4000000}}},[origin]{return now()-origin;},
        StartMode::Active,permit));
}

void broker(Cut cut,const Directory& dir,const Directory& evidence,const Graph& graph,
            const Plan& plan,const Grant& grant,int pid_pipe,int gate,
            std::optional<std::uint64_t> volume) {
    RuntimeMaster master(run);
    GpuPeer peer{{run,worker,fingerprint(plan)},"gpu",spec,now(),3s,{},master.gpu_watch(),evidence.path};
    peer.required_volume = volume;
    CHECK(peer.watch);
    const auto parent = getpid();
    auto [a,b] = ipc::Channel::pair();
    const auto child = fork();
    CHECK(child>=0);
    if (!child) {
        a.close();
        close(pid_pipe);
        Device device(cut,gate);
        const auto result = serve_gpu(std::move(b),parent,peer,plan,{grant},device);
        CHECK(result==(cut==Cut::Closed ? Status::Ok : Status::Lost));
        _exit(0);
    }
    b.close();
    close(gate);
    CHECK(write(pid_pipe,&child,sizeof(child))==sizeof(child));
    close(pid_pipe);
    // Activate supervision over a real CPU control channel. Fork before
    // starting any threads and before acquiring the Master journal lock.
    Graph cg{"cpu",{fixtures::source("tick","cpu",0,10000,5000000)}};
    auto cp = std::get<Plan>(compile(cg));
    ipc::Slice slice{run,cpu,fingerprint(cp)};
    auto [server,client] = ipc::Channel::pair();
    std::vector<CpuDomain> domains;
    domains.push_back({cpu,parent,std::move(server),cg,cp});
    auto runtime = std::async(std::launch::async,[&] { return master.run(std::move(domains),3s); });
    ipc::Message msg{};
    CHECK(client.send({slice,ipc::Kind::Register,1,now()})==Status::Ok);
    CHECK(client.receive(parent,msg,1s)==Status::Ok && msg.kind==ipc::Kind::Load);
    CHECK(client.send({slice,ipc::Kind::Ready,2,now()})==Status::Ok);
    CHECK(client.receive(parent,msg,1s)==Status::Ok && msg.kind==ipc::Kind::Activate);
    std::this_thread::sleep_until(steady_clock::time_point(microseconds(msg.activate_at)));
    auto global = scheduler(graph,plan,peer.origin,master.permit());
    Memory memory(master.permit());
    auto& pool = memory.ledger();
    CHECK(GpuRecovery::provision(dir.path,*global,"gpu",pool,volume));
    auto plain = peer;
    if (volume) {
        plain.required_volume.reset();
        CHECK(std::holds_alternative<Diagnostic>(
            RemoteGpu::connect(ipc::Channel::pair().first,child,plain,memory)));
    }
    plain.retirement_directory.clear();
    CHECK(std::holds_alternative<Diagnostic>(
        RemoteGpu::connect(ipc::Channel::pair().first,child,plain,memory)));
    auto remote = std::get<std::unique_ptr<RemoteGpu>>(
        RemoteGpu::connect(std::move(a),child,peer,memory));
    if (cut==Cut::Idle || cut==Cut::Closed) {
        if (cut==Cut::Closed) CHECK(remote->close());
        _exit(0);
    }
    auto ref = pool.acquire(worker,layout).value();
    CHECK(pool.publish(ref,{{reader,1}}) && pool.release(ref));
    GpuExec exec(*global,worker,"gpu",*remote,&pool);
    GpuTicket t{grant,1,37,{pool.acquire(worker,layout).value()}};
    CHECK(exec.accept(t,{})==GpuStatus::Accepted);
    CHECK(exec.submit(t)==GpuStatus::Submitted);
    _exit(0); // lose Master and exporter with the importer still in query
}

void exercise(Cut cut,std::optional<std::uint64_t> volume={}) {
    Directory dir(volume ? "." : "/tmp"),evidence(volume ? "." : "/tmp");
    Graph graph{"crash",{fixtures::source("work","gpu",0,10000,4000000)}};
    auto plan = std::get<Plan>(compile(graph));
    const auto grant = scheduler(graph,plan,now())->lookup("work")->grant;
    int ids[2], gate[2];
    CHECK(pipe(ids)==0 && pipe(gate)==0);
    auto master = fork();
    CHECK(master>=0);
    if (!master) {
        close(ids[0]);
        close(gate[1]);
        broker(cut,dir,evidence,graph,plan,grant,ids[1],gate[0],volume);
    }
    close(ids[1]);
    close(gate[0]);
    pid_t child = -1;
    CHECK(read(ids[0],&child,sizeof(child))==sizeof(child));
    close(ids[0]);
    joined(master);
    if (volume) CHECK(!GpuRecovery::recover(dir.path,spec,{grant},2));
    auto log = GpuRecovery::recover(dir.path,spec,{grant},2,volume);
    CHECK(log && log->report().mapping);
    const auto& report = log->report();
    CHECK(report.mapping->broker==master && report.mapping->worker==child);
    CHECK(report.drained()==(cut==Cut::Closed));
    const bool launched = cut!=Cut::Idle && cut!=Cut::Closed;
    if (launched) {
        CHECK(report.mapping->dispatch==37 && report.released()==0 && report.holds.size()==2);
        CHECK(report.commands[0].recovered()==Stage::Unknown && report.holds[1].active);
        CHECK(!log->reconcile(evidence.path)); // importer still owns the proof directory
        CHECK(!log->release(report.holds[0].use,[](const auto&){return true;}));
        if (cut==Cut::ProofFailed) std::ofstream(evidence.path+"/pending")<<"blocked";
        CHECK(write(gate[1],"g",1)==1);
    }
    close(gate[1]);
    joined(child);
    const auto before = report.revision;
    if (cut==Cut::Reboot) {
        GpuJournalSource source{dir.path,spec,{grant},before};
        Directory trial(".");
        if (volume) {
            StorageReceipt receipt{prior_boot,*volume,334,1,1,4096};
            CHECK(detail::DurableFile::open(trial.path,true)->save(detail::trial_record(receipt)));
            trial.previous();
            source.storage = GpuStorage{receipt,trial.path};
        }
        CHECK(!GpuRecovery::inspect_after_power_loss(source,prior_boot));
        log.reset();
        const auto boot = detail::DurableFile::inspect(dir.path)->boot();
        CHECK(!GpuRecovery::inspect_after_power_loss(source,boot));
        dir.previous();
        std::ofstream(dir.path+"/pending")<<"torn";
        const auto historical = GpuRecovery::inspect_after_power_loss(source,prior_boot);
        CHECK(historical && !historical->importer_retired && historical->report.holds.size()==2);
        source.retirement_directory = evidence.path;
        CHECK(!GpuRecovery::inspect_after_power_loss(source,prior_boot)); // mixed boots
        evidence.previous();
        std::ofstream(evidence.path+"/pending")<<"torn";
        auto prior = GpuRecovery::inspect_after_power_loss(source,prior_boot);
        CHECK(prior && prior->importer_retired && !prior->report.mapping->unmapped);
        CHECK(prior->report.commands[0].recovered()==Stage::Unknown && !prior->report.drained());
        CHECK(prior->report.revision==before && prior->report.holds[1].active);
        CHECK(std::filesystem::exists(dir.path+"/pending"));
        CHECK(std::filesystem::exists(evidence.path+"/pending"));
        evidence.corrupt();
        CHECK(!GpuRecovery::inspect_after_power_loss(source,prior_boot));
        const ColdStart restart{prior_boot,run,{12,33,6,9},14};
        auto verify = [&](const ColdStart& s,const GpuHistory& h) {
            return s.target==restart.target && h.importer_retired && h.report.mapping &&
                h.report.mapping->dispatch==37 && !h.report.mapping->unmapped;
        };
        CHECK(!GpuRecovery::recover_after_power_loss(source,restart,verify));
        evidence.corrupt();
        CHECK(!GpuRecovery::recover_after_power_loss(source,restart,
            [](const auto&,const auto&){return false;}));
        log = GpuRecovery::recover_after_power_loss(source,restart,verify);
        CHECK(log && log->report().cold && log->report().cold->importer_retired);
        CHECK(log->report().mapping->unmapped && log->report().holds.size()==1);
        CHECK(log->report().commands[0].recovered()==Stage::Drained && !log->report().drained());
        CHECK(!log->reconcile(evidence.path));
        log.reset();
        log = GpuRecovery::resume_after_power_loss(source,restart);
        CHECK(log && log->report().revision==before+1);
        CHECK(log->release(log->report().holds.front().use,
            [](const auto& u){return u.holder.owner==reader;}));
        CHECK(log->report().drained());
        return;
    }
    if (cut==Cut::WorkerLost || cut==Cut::UnmapFailed || cut==Cut::ProofFailed) {
        CHECK(!log->reconcile(evidence.path) && !report.mapping->unmapped);
        CHECK(report.revision==before && report.holds.size()==2 && !report.released());
        CHECK(log->retire([](const GpuReport& r){ return r.mapping->dispatch==37; }));
    } else if (cut!=Cut::Closed) {
        // Even a checksummed proof with the same PIDs and a different nonce
        // or last command must not retire this generation.
        for (bool nonce : {false,true}) {
            Directory stale;
            auto m = *report.mapping;
            if (nonce) m.nonce.front()^=1;
            else m.expected.back()^=1;
            CHECK(detail::DurableFile::open(stale.path,true)->save(detail::retirement_proof(m)));
            CHECK(!log->reconcile(stale.path) && report.revision==before);
        }
        evidence.corrupt();
        CHECK(!log->reconcile(evidence.path));
        evidence.corrupt();
        if (launched) {
            // Receipt verification alone cannot release pins when the
            // replacement writer fails to persist the resulting inventory.
            std::ofstream(dir.path+"/pending")<<"blocked";
            CHECK(!log->reconcile(evidence.path));
            CHECK(report.revision==before && !report.mapping->unmapped && report.holds.size()==2);
            log.reset();
            log = GpuRecovery::recover(dir.path,spec,{grant},before);
            CHECK(log && !log->report().mapping->unmapped && log->report().holds.size()==2);
        }
        CHECK(log->reconcile(evidence.path));
    }
    CHECK(log->report().mapping->unmapped && !log->reconcile(evidence.path));
    const auto floor = log->report().revision;
    log.reset();
    log = GpuRecovery::recover(dir.path,spec,{grant},floor);
    CHECK(log && log->report().mapping->unmapped && log->report().released()==1);
    const auto& r = log->report();
    if (launched) {
        CHECK(r.commands[0].recovered()==Stage::Drained && !r.commands[0].completed);
        CHECK(!r.drained() && r.holds.size()==1 && r.holds.front().use.holder.owner==reader);
        CHECK(log->release(r.holds.front().use,[](const auto& u){return u.holder.owner==reader;}));
    }
    CHECK(r.drained());
}
} // namespace

int main() {
    CHECK(prctl(PR_SET_CHILD_SUBREAPER,1)==0);
    for (auto cut : {Cut::Running,Cut::Idle,Cut::Closed,Cut::WorkerLost,Cut::UnmapFailed,
                     Cut::ProofFailed,Cut::Reboot}) exercise(cut);
    const auto profile = inspect_storage(".");
    if (profile.status==StorageStatus::Ok) exercise(Cut::Reboot,profile.volume);
}
