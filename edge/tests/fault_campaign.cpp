#include "andormu/edge/pool.hpp"
#include "andormu/edge/gpu_recovery.hpp"
#include "andormu/edge/gpu_witness.hpp"
#include "andormu/edge/state.hpp"
#include "andormu/edge/arbiter.hpp"
#include "andormu/edge/reconciliation.hpp"
#include "../src/platform_io.hpp"
#include "fixtures.hpp"
#include "recovery_fixture.hpp"

#include <algorithm>
#include <cerrno>
#include <random>
#include <sys/stat.h>

using namespace andormu::edge;
using namespace std::chrono_literals;
using ipc::Status;

namespace {
constexpr Owner producer{2,7},consumer{3,8},observer{4,9};
enum class Cut { Partial, FileSync, Replace, DirectorySync, Full, Clean };
constexpr const char* names[] = {"partial-write","file-sync","rename","directory-sync","enospc","clean"};
struct Scenario {
    unsigned generation;
    Cut cut;
};
constexpr int interrupted = 86;
// Only the selected child writer is armed. The verifier, callback threads
// and production library have no injected behavior.
thread_local Scenario armed{0,Cut::Clean};
thread_local unsigned writes = 0;
thread_local bool injected = false;
bool selected(Cut point) {
    return armed.cut==point && writes==armed.generation;
}
}  // namespace

extern "C" ssize_t __real_write(int,const void*,size_t);
extern "C" ssize_t __wrap_write(int fd,const void* data,size_t size) {
    if (armed.cut!=Cut::Clean) {
        struct stat st{};
        if (!fstat(fd,&st) && S_ISREG(st.st_mode)) {
            ++writes;
            if (selected(Cut::Partial)) {
                CHECK(size>=2 && __real_write(fd,data,size/2)==static_cast<ssize_t>(size/2));
                _exit(interrupted);
            }
            if (selected(Cut::Full)) {
                injected = true;
                errno = ENOSPC;
                return -1;
            }
        }
    }
    return __real_write(fd,data,size);
}
extern "C" int __real_fsync(int);
extern "C" int __wrap_fsync(int fd) {
    const auto rc = __real_fsync(fd);
    if (!rc && (selected(Cut::FileSync) || selected(Cut::DirectorySync))) {
        struct stat st{};
        CHECK(fstat(fd,&st)==0);
        if ((S_ISREG(st.st_mode) && selected(Cut::FileSync)) ||
            (S_ISDIR(st.st_mode) && selected(Cut::DirectorySync))) _exit(interrupted);
    }
    return rc;
}
extern "C" int __real_renameat(int,const char*,int,const char*);
extern "C" int __wrap_renameat(int from,const char* a,int to,const char* b) {
    const auto rc = __real_renameat(from,a,to,b);
    if (!rc && selected(Cut::Replace)) _exit(interrupted);
    return rc;
}

namespace {
const Graph graph{"cut",{fixtures::source("a","lane",0,40000,200000),
                         fixtures::after("b","a","lane",1,40000,300000)}};
const auto plan = std::get<Plan>(compile(graph));

void journal(RunId run,Scenario scenario) {
    Directory master,worker;
    auto [a,b] = ipc::Channel::pair();
    const auto parent = getpid();
    const auto child = fork();
    CHECK(child>=0);
    if (!child) {
        a.close();
        CpuProgram p;
        p.cpu_lanes = {"lane"};
        p.callbacks["a"] = [](const CpuCall&){return 1;};
        p.callbacks["b"] = [](const CpuCall& c){return 1+std::any_cast<int>(*c.inputs.at("in"));};
        armed = scenario;
        auto result = serve_cpu(std::move(b),parent,run,producer,graph,plan,std::move(p),3s,worker.path);
        if (scenario.cut==Cut::Full) CHECK(injected && result.status==Status::Lost);
        else CHECK(scenario.cut==Cut::Clean && result.status==Status::Ok);
        _exit(0);
    }
    b.close();
    std::vector<CpuDomain> domains;
    domains.push_back({producer,child,std::move(a),graph,plan});
    auto live = RuntimeMaster(run).run(std::move(domains),3s,40ms,master.path);
    const bool clean = scenario.cut==Cut::Clean;
    int status = 0;
    CHECK(waitpid(child,&status,0)==child && WIFEXITED(status));
    CHECK(WEXITSTATUS(status)==(clean || scenario.cut==Cut::Full ? 0 : interrupted));
    CHECK(live.status==(clean ? Status::Ok : Status::Lost));
    // The five replacements are activation, two task receipts, drain and
    // stop. The child always dies or fails before sending the target packet.
    const auto prior = clean ? 5u : scenario.generation-1;
    const auto visible = prior+(scenario.cut==Cut::Replace || scenario.cut==Cut::DirectorySync);
    const auto& delivered = live.domains.at(producer.domain);
    CHECK(live.activation>0 && delivered.confirmed==1+std::max(1u,prior));
    CHECK(delivered.drained==(prior>=4) && delivered.stopped==clean);
    CHECK(std::filesystem::exists(worker.path+"/pending")==
          (scenario.cut==Cut::Partial || scenario.cut==Cut::Full || scenario.cut==Cut::FileSync));

    RecoveryDomain d{producer,graph,plan,worker.path,delivered.confirmed};
    for (int attempt=0; attempt<2; ++attempt) {
        // Repeated reopen must not promote a staging file or invent progress.
        auto restored = recover_runtime(master.path,run,{d});
        CHECK(restored.activation==live.activation);
        CHECK(restored.status==(!visible ? Status::Lost : visible==5 ? Status::Ok : Status::Gap));
        const auto& record = restored.domains.at(producer.domain);
        CHECK(record.confirmed==1+std::max(1u,visible));
        const auto count = std::min(2u,visible ? visible-1 : 0u);
        CHECK(record.records.size()==count);
        if (count) CHECK(record.released.at("lane")==count);
        CHECK(record.drained==(visible>=4) && record.stopped==(visible==5));
        for (const auto& [task,p] : delivered.records) {
            const auto& stored = record.records.at(task);
            CHECK(p.started==stored.started && p.finished==stored.finished &&
                  p.outcome==stored.outcome && p.inputs==stored.inputs);
        }
        CHECK(!std::filesystem::exists(worker.path+"/pending"));
    }
    if (visible) {
        d.min_confirmed = visible+2;
        CHECK(recover_runtime(master.path,run,{d}).status==Status::Stale);
    }
}

struct Device final : GpuBackend {
    int marker;
    explicit Device(int fd) : marker(fd) {}
    bool supports(const std::string&) const override { return true; }
    bool supports_pool(const BufferPool&) const override { return true; }
    bool enqueue(const GpuTicket&,const Snapshot&) override {
        CHECK(write(marker,"x",1)==1);
        return true;
    }
    DeviceSignal query(const GpuTicket&) override { return DeviceSignal::Complete; }
};

// Five durability boundaries, with one command and a single exact device pin.
// A pipe independent of the journal observes whether the backend was entered.
void gpu_journal(RunId run,Scenario scenario) {
    using S = GpuStatus;
    Directory dir;
    const PoolSpec spec{{run,1,1},1,64,1};
    const Graph g{"gpu",{fixtures::source("work","gpu",0,10,500)}};
    auto global = std::get<std::unique_ptr<GlobalScheduler>>(GlobalScheduler::create(
        run,g,std::get<Plan>(compile(g)),{{"work",{producer,500}}},[]{return 0;}));
    const auto grant = global->lookup("work")->grant;
    const auto n = scenario.generation;
    const bool full = scenario.cut==Cut::Full;
    const bool replaced = scenario.cut==Cut::Replace || scenario.cut==Cut::DirectorySync;
    int markers[2];
    CHECK(pipe(markers)==0);
    auto writer = fork();
    CHECK(writer>=0);
    if (!writer) {
        close(markers[0]);
        auto pool = std::get<std::unique_ptr<BufferPool>>(BufferPool::create(spec,Storage::External));
        CHECK(GpuRecovery::provision(dir.path,*global,"gpu",*pool));
        Device backend(markers[1]);
        GpuExec gpu(*global,producer,"gpu",backend,pool.get());
        GpuTicket ticket{grant,1,77,{pool->acquire(producer,{Element::U8,1,64,64}).value()}};
        CHECK(gpu.accept(ticket,{})==S::Accepted && GpuRecovery::revision(*pool)==3);
        if (n<=3) armed = scenario; // intent, submitted, completed
        auto status = gpu.submit(ticket);
        if (status==S::Submitted && n!=4) status = gpu.poll(ticket);
        if (n<=3) {
            CHECK(full && injected && pool->sealed() && !GpuRecovery::revision(*pool));
            CHECK(status==(n==3 ? S::Isolated : S::Unknown));
        } else CHECK(status==(n==4 ? S::Submitted : S::Completed));
        _exit(0);
    }
    close(markers[1]);
    auto wait_writer = [&](pid_t pid,bool cut) {
        int status;
        CHECK(waitpid(pid,&status,0)==pid && WIFEXITED(status));
        CHECK(WEXITSTATUS(status)==(cut && !full ? interrupted : 0));
    };
    wait_writer(writer,n<=3);
    char marker;
    CHECK(read(markers[0],&marker,1)==(n==1 ? 0 : 1));
    CHECK(read(markers[0],&marker,1)==0);
    close(markers[0]);
    auto verify = [](const auto&){return true;};
    if (n>=4) {
        // Lose the replacement process while committing verified drain or
        // returning the business holder after device completion.
        auto replacement = fork();
        CHECK(replacement>=0);
        if (!replacement) {
            auto log = GpuRecovery::recover(dir.path,spec,{grant},5);
            CHECK(log);
            auto before = log->report().revision;
            armed = {1,scenario.cut};
            if (n==4) CHECK(!log->retire(verify));
            else CHECK(!log->release(log->report().holds.front().use,verify));
            CHECK(full && injected && log->report().revision==before);
            _exit(0);
        }
        wait_writer(replacement,true);
    }
    const auto floor = (n<=3 ? 2+n : n+1)+replaced;
    auto log = GpuRecovery::recover(dir.path,spec,{grant},floor);
    CHECK(log && log->report().revision==floor);
    const auto& r = log->report();
    const auto stage = n==1 && !replaced ? Stage::Cancelled :
        n==4 && replaced ? Stage::Drained :
        (n==3 && replaced) || n==5 ? Stage::Completed : Stage::Unknown;
    CHECK(r.commands.front().recovered()==stage);
    CHECK(r.drained()==(n>=4 && replaced));
    if (stage==Stage::Unknown) {
        CHECK(!r.released() && r.holds.size()==1 && r.holds.front().active);
        CHECK(log->retire(verify));
    }
    if (!r.holds.empty()) CHECK(log->release(r.holds.front().use,verify));
    CHECK(r.drained());
    auto revision = r.revision;
    log.reset();
    log = GpuRecovery::recover(dir.path,spec,{grant},revision);
    CHECK(log && log->report().drained() && !log->retire(verify));
}

// A linked output misses its deadline during the witness call. Interrupt
// the local and witness images for staging and withdrawal, then the local
// producer return. Recovery must honor even the undelivered reader list
// if the last surviving image still contains it.
void publication(RunId run,Scenario scenario) {
    Directory journal,service;
    const PoolSpec spec{{run,1,1},1,64,2};
    const Graph g{"gpu",{fixtures::source("work","gpu",0,10,500)}};
    Time now = 0;
    auto global = std::get<std::unique_ptr<GlobalScheduler>>(GlobalScheduler::create(
        run,g,std::get<Plan>(compile(g)),{{"work",{producer,500}}},[&]{return now;}));
    const auto grant = global->lookup("work")->grant;
    const GpuWitnessScope scope{spec.id,"gpu",grant.digest};
    std::string boot;
    CHECK(std::ifstream("/proc/sys/kernel/random/boot_id")>>boot);
    CHECK(GpuWitnessLedger::provision(service.path,scope,boot));
    const std::vector<Reader> readers{{consumer,1},{observer,2}};
    int markers[2];
    CHECK(pipe(markers)==0);
    const auto writer = fork();
    CHECK(writer>=0);
    if (!writer) {
        close(markers[0]);
        auto ledger = GpuWitnessLedger::recover(service.path,scope,boot,0);
        auto pool = std::get<std::unique_ptr<BufferPool>>(BufferPool::create(spec,Storage::External));
        CHECK(ledger && GpuRecovery::provision(journal.path,*global,"gpu",*pool,{},
            [&](const auto& receipt) {
                if (!ledger->acknowledge(receipt)) return false;
                if (receipt.revision==7) now = 501;
                return true;
            }));
        Device backend(markers[1]);
        GpuExec gpu(*global,producer,"gpu",backend,pool.get());
        Partition seq{{"v1",0,1,{1}},1,{"work"}};
        auto state = std::get<std::unique_ptr<StateStore>>(StateStore::create(gpu,{{"p",seq}}));
        const auto out = pool->acquire(producer,{Element::U8,1,64,64}).value();
        const GpuTicket ticket{grant,1,77,{out}};
        CHECK(gpu.accept(ticket,{})==GpuStatus::Accepted && gpu.submit(ticket)==GpuStatus::Submitted);
        CHECK(gpu.poll(ticket)==GpuStatus::Completed && GpuRecovery::revision(*pool)==6);
        armed = scenario;
        const auto result = state->commit("p",1,0,ticket,{2},readers);
        CHECK(!state->record("p",1) && state->checkpoint().at("p")==seq.initial);
        if (scenario.generation==5) CHECK(result==Publish::Expired && !pool->release(out));
        else CHECK(result==Publish::Closed);
        CHECK(scenario.cut==Cut::Full && injected && pool->sealed() && !GpuRecovery::revision(*pool));
        _exit(0);
    }
    close(markers[1]);
    int status;
    CHECK(waitpid(writer,&status,0)==writer && WIFEXITED(status));
    CHECK(WEXITSTATUS(status)==(scenario.cut==Cut::Full ? 0 : interrupted));
    char marker;
    CHECK(read(markers[0],&marker,1)==1 && read(markers[0],&marker,1)==0);
    close(markers[0]);

    const bool replaced = scenario.cut==Cut::Replace || scenario.cut==Cut::DirectorySync;
    const auto visible = scenario.generation-1+replaced;
    const auto floor = 6+visible/2, local = 6+(visible+1)/2;
    auto ledger = GpuWitnessLedger::recover(service.path,scope,boot,6);
    CHECK(ledger && ledger->floor()->revision==floor);
    auto ack = [&](const auto& r) { return ledger->acknowledge(r); };
    auto log = GpuRecovery::recover(journal.path,spec,{grant},floor,{},ack);
    CHECK(log && log->report().revision==local && ledger->floor()->revision==local);
    const auto& cmd = log->report().commands.front();
    CHECK(cmd.recovered()==Stage::Completed && cmd.pins.size()==1);
    const auto out = cmd.pins.front().use;
    const auto holds = log->report().holds;
    CHECK(holds.size()==(local==7 ? 3u : local==9 ? 0u : 1u));
    for (std::size_t i=0; i<holds.size(); ++i) {
        const auto expected = i ? BufferUse{out.ref,readers[i-1]} : out;
        const auto& h = holds[i];
        CHECK(h.use==expected && h.lost && !h.active && h.published==(local==7));
        CHECK(!log->release(h.use,[](const auto&){ return false; }));
        CHECK(log->release(h.use,[&](const auto& use){ return use==expected; }));
    }
    CHECK(log->report().drained());
    log.reset();
    const auto final = ledger->floor().value();
    log = GpuRecovery::recover(journal.path,spec,{grant},final.revision,{},ack);
    CHECK(log && log->report().drained() && log->report().witnessed_digest==final.image_digest);
}

void gpu_power(RunId run,Scenario scenario) {
    Directory dir,authority;
    const PoolSpec spec{{run,1,1},2,64,1};
    const Layout layout{Element::U8,1,64,64};
    const Graph g{"gpu",{fixtures::source("work","gpu",0,10,500)}};
    auto clock = []{return 0;};
    auto global = std::get<std::unique_ptr<GlobalScheduler>>(GlobalScheduler::create(
        run,g,std::get<Plan>(compile(g)),{{"work",{producer,500}}},clock));
    const auto grant = global->lookup("work")->grant;
    {
        auto pool = std::get<std::unique_ptr<BufferPool>>(BufferPool::create(spec,Storage::External));
        CHECK(GpuRecovery::provision(dir.path,*global,"gpu",*pool));
        auto diagnostic = pool->acquire(producer,layout).value();
        CHECK(pool->publish(diagnostic,{{observer,1}}) && pool->release(diagnostic));
        // Unknown device access in addition to the independent business reader.
        auto pin = pool->begin(pool->acquire(producer,layout).value()).value();
        CHECK(pool->end(pin,AccessEnd::Unknown));
        CHECK(GpuRecovery::revision(*pool)==7);
    }
    global.reset();
    dir.previous();
    const ColdStart first{prior_boot,run,{run.session+1,run.master_boot+1,run.epoch+1,1},0};
    auto scope = first;
    GpuJournalSource source{dir.path,spec,{grant},7};
    auto verify = [](const auto&,const auto&){return true;};
    auto returned = [](const auto& u){return u.holder.owner==observer;};
    auto approve = [](const auto&){return true;};
    const auto n = scenario.generation;
    const bool release = n==2 || n==4;
    const bool authority_write = n==5;
    const bool replaced = scenario.cut==Cut::Replace || scenario.cut==Cut::DirectorySync;
    if (n>=3 && !authority_write) {
        CHECK(GpuRecovery::recover_after_power_loss(source,first,verify));
        ++source.minimum_revision;
        scope.previous_boot = "93a73265-d491-43ea-af6b-335c61f33fe1";
        dir.previous(scope.previous_boot);
        ++scope.target.epoch;
        ++scope.target.master_boot;
        ++scope.target.session;
    }
    if (release || authority_write) {
        auto log = GpuRecovery::recover_after_power_loss(source,scope,verify);
        CHECK(log && log->report().holds.size()==1);
        if (authority_write) {
            CHECK(log->release(log->report().holds.front().use,returned));
            CHECK(EpochArbiter::provision(authority.path,run,clock));
            authority.previous();
        }
        source.minimum_revision = log->report().revision;
    }
    const auto writer = fork();
    CHECK(writer>=0);
    if (!writer) {
        armed = {1,scenario.cut};
        if (authority_write) {
            CHECK(!EpochArbiter::recover_with_gpu(authority.path,run,scope,{{source}},approve,clock));
        } else if (release) {
            auto log = GpuRecovery::resume_after_power_loss(source,scope);
            CHECK(log && !log->release(log->report().holds.front().use,returned));
            CHECK(!log->report().drained());
        } else CHECK(!GpuRecovery::recover_after_power_loss(source,scope,verify));
        CHECK(injected && scenario.cut==Cut::Full);
        _exit(0);
    }
    int status;
    CHECK(waitpid(writer,&status,0)==writer && WIFEXITED(status));
    CHECK(WEXITSTATUS(status)==(scenario.cut==Cut::Full ? 0 : interrupted));
    if (authority_write) {
        auto arbiter = EpochArbiter::recover(authority.path,run,run.epoch,0,clock);
        CHECK(static_cast<bool>(arbiter)==replaced);
        if (!replaced)
            arbiter = EpochArbiter::recover_with_gpu(authority.path,run,scope,{{source}},approve,clock);
        CHECK(arbiter && arbiter->current()==run && arbiter->pending_target()==scope.target);
    } else {
        auto log = GpuRecovery::resume_after_power_loss(source,scope);
        CHECK(static_cast<bool>(log)==(release || replaced));
        if (!log) {
            auto old = GpuRecovery::inspect_after_power_loss(source,scope.previous_boot);
            CHECK(old && old->report.revision==source.minimum_revision);
            if (n==1) CHECK(old->report.holds.size()==2 && old->report.holds[1].active);
            log = GpuRecovery::recover_after_power_loss(source,scope,verify);
        }
        CHECK(log && log->report().revision==source.minimum_revision+(!release || replaced));
        CHECK(log->report().drained()==(release && replaced));
        if (!log->report().drained()) {
            CHECK(log->report().holds.size()==1);
            CHECK(log->release(log->report().holds.front().use,returned));
        }
        source.minimum_revision = log->report().revision;
        log.reset();
    }
    auto final = GpuRecovery::resume_after_power_loss(source,scope);
    CHECK(final && final->report().drained() && final->report().cold->origin_boot==prior_boot);
}

void witness(RunId run,Scenario scenario) {
    Directory dir;
    using Ledger = GpuWitnessLedger;
    const GpuWitnessScope scope{{run,1,1},"gpu",91};
    const std::string next = "93a73265-d491-43ea-af6b-335c61f33fe1";
    CHECK(Ledger::provision(dir.path,scope,prior_boot));
    const GpuWitnessFloor states[] = {
        {prior_boot,0,0,prior_boot}, {prior_boot,1,101,prior_boot},
        {prior_boot,2,102,prior_boot}, {prior_boot,2,102,next},
        {next,3,103,next}, {next,4,104,next}
    };
    auto receipt = [&](unsigned i) {
        const auto& s = states[i];
        return GpuJournalReceipt{scope.pool,scope.lane,s.boot,scope.plan_digest,s.revision,s.image_digest};
    };
    auto step = [&](Ledger& ledger,unsigned i) {
        return i==3 ? ledger.authorize_boot(states[2],next) : ledger.acknowledge(receipt(i));
    };
    const auto n = scenario.generation;
    const auto writer = fork();
    CHECK(writer>=0);
    if (!writer) {
        auto ledger = Ledger::recover(dir.path,scope,prior_boot,0);
        CHECK(ledger);
        armed = scenario;
        for (unsigned i=1; i<n; ++i) CHECK(step(*ledger,i));
        CHECK(!step(*ledger,n) && scenario.cut==Cut::Full && injected);
        CHECK(!ledger->floor() && !ledger->acknowledge(receipt(1)));
        _exit(0);
    }
    int status;
    CHECK(waitpid(writer,&status,0)==writer && WIFEXITED(status));
    CHECK(WEXITSTATUS(status)==(scenario.cut==Cut::Full ? 0 : interrupted));
    const bool replaced = scenario.cut==Cut::Replace || scenario.cut==Cut::DirectorySync;
    const auto visible = n-1+replaced;
    const auto& saved = states[visible];
    CHECK(!Ledger::recover(dir.path,scope,saved.authorized_boot,saved.revision+1));
    auto ledger = Ledger::recover(dir.path,scope,saved.authorized_boot,states[n-1].revision);
    CHECK(ledger && ledger->floor().value()==saved);
    CHECK(!std::filesystem::exists(dir.path+"/pending"));
    if (visible) {
        CHECK(ledger->acknowledge(receipt(visible)));
        auto conflict = receipt(visible);
        ++conflict.image_digest;
        CHECK(!ledger->acknowledge(conflict));
    }
    for (unsigned i=visible+1; i<=5; ++i) CHECK(step(*ledger,i));
    ledger.reset();
    ledger = Ledger::recover(dir.path,scope,next,4);
    CHECK(ledger && ledger->floor().value()==states[5]);
}

void interrupted_handoff(RunId run,Scenario scenario) {
    Directory dir;
    using Ledger = GpuWitnessLedger;
    const GpuWitnessScope scope{{run,1,1},"gpu",91};
    const std::string b = "93a73265-d491-43ea-af6b-335c61f33fe1";
    const std::string c = "93a73265-d491-43ea-af6b-335c61f33fe2";
    const std::string d = "93a73265-d491-43ea-af6b-335c61f33fe3";
    const std::string e = "93a73265-d491-43ea-af6b-335c61f33fe4";
    const GpuWitnessFloor states[] = {
        {prior_boot,1,101,b}, {prior_boot,1,101,c}, {prior_boot,1,101,d},
        {prior_boot,1,101,d}, {d,2,102,d}, {d,2,102,e}
    };
    const WitnessRestart reboot{"cfd3a411-3545-43cf-a6d4-51d977bad436",states[2]};
    const auto n = scenario.generation;
    auto step = [&](Ledger& ledger,unsigned i) {
        if (i<=2) return ledger.replace_pending_boot(states[i-1],states[i].authorized_boot);
        if (i==4) return ledger.acknowledge({scope.pool,"gpu",d,91,2,102});
        CHECK(i==5);
        return ledger.authorize_boot(states[4],e);
    };
    {
        auto ledger = Ledger::provision(dir.path,scope,prior_boot);
        CHECK(ledger && ledger->acknowledge({scope.pool,"gpu",prior_boot,91,1,101}));
        CHECK(ledger->authorize_boot(ledger->floor().value(),b));
        for (unsigned i=1; i<n; ++i)
            if (i!=3) CHECK(step(*ledger,i));
        CHECK(ledger->floor().value()==states[n-1]);
    }
    // At save three the witness host itself reboots while D is pending.
    if (n==3) dir.previous(reboot.previous_boot);
    const auto writer = fork();
    CHECK(writer>=0);
    if (!writer) {
        const auto& before = states[n-1];
        if (n==3) {
            armed = {1,scenario.cut};
            CHECK(!Ledger::recover(dir.path,scope,d,1,reboot));
        } else {
            auto ledger = Ledger::recover(dir.path,scope,before.authorized_boot,before.revision);
            CHECK(ledger);
            armed = {1,scenario.cut};
            CHECK(!step(*ledger,n) && !ledger->floor());
        }
        CHECK(injected && scenario.cut==Cut::Full);
        _exit(0);
    }
    int status;
    CHECK(waitpid(writer,&status,0)==writer && WIFEXITED(status));
    CHECK(WEXITSTATUS(status)==(scenario.cut==Cut::Full ? 0 : interrupted));
    const bool replaced = scenario.cut==Cut::Replace || scenario.cut==Cut::DirectorySync;
    const auto visible = n-1+replaced;
    const auto& expected = states[visible];
    auto ledger = Ledger::recover(dir.path,scope,expected.authorized_boot,states[n-1].revision);
    if (n==3 && !replaced) {
        CHECK(!ledger);
        ledger = Ledger::recover(dir.path,scope,d,1,reboot);
    }
    CHECK(ledger && ledger->floor().value()==expected && !std::filesystem::exists(dir.path+"/pending"));
    for (unsigned i=visible+1; i<=5; ++i)
        if (i!=3) CHECK(step(*ledger,i));
    ledger.reset();
    ledger = Ledger::recover(dir.path,scope,e,2);
    CHECK(ledger && ledger->floor().value()==states[5]);
    for (const auto& retired : {b,c}) {
        CHECK(!ledger->replace_pending_boot(states[5],retired));
        CHECK(!ledger->acknowledge({scope.pool,"gpu",retired,91,3,103}));
    }
}

void pressure(RunId run,std::mt19937& random) {
    constexpr unsigned capacity = 8;
    constexpr Layout layout{Element::U8,1,64,64};
    auto pool = std::get<std::unique_ptr<BufferPool>>(BufferPool::create({{run,12,1},capacity,64,2}));
    std::vector<DeviceUse> stale;
    for (unsigned cycle=1; cycle<=128; ++cycle) {
        std::vector<DeviceUse> pending;
        for (unsigned i=0; i<capacity; ++i) {
            auto item = pool->acquire(producer,layout);
            CHECK(item && item->ref.generation==cycle && pool->write(*item));
            CHECK(*pool->write(*item)==std::byte{});
            *pool->write(*item) = std::byte{42};
            const Reader reader{consumer,cycle};
            CHECK(pool->publish(*item,{reader,{observer,cycle}}) && pool->release(*item));
            auto token = pool->begin({item->ref,reader});
            CHECK(token);
            pending.push_back(*token);
        }
        CHECK(!pool->acquire(producer,layout));
        for (const auto& old : stale) {
            CHECK(!pool->end(old,AccessEnd::Complete) && !pool->release(old.use));
            CHECK(!pool->recover(old.use,true,true));
        }
        std::shuffle(pending.begin(),pending.end(),random);
        if (random()%2) pool->disconnect(consumer);
        else for (const auto& token : pending) CHECK(pool->end(token,AccessEnd::Unknown));
        auto full = pool->stats();
        CHECK(!full.available && full.device_uses==capacity && full.quarantined==capacity);
        for (const auto& token : pending) {
            BufferUse diagnostic{token.use.ref,{observer,cycle}};
            CHECK(!pool->read(diagnostic) && !pool->release(token.use));
            CHECK(!pool->recover(token.use,true,false) && !pool->recover(token.use,false,true));
            const bool first = random()%2;
            if (first) CHECK(pool->release(diagnostic));
            CHECK(pool->recover(token.use,true,true));
            CHECK(!pool->end(token,AccessEnd::Complete));
            if (!first) {
                CHECK(pool->read(diagnostic) && *pool->read(diagnostic)==std::byte{42});
                CHECK(pool->release(diagnostic));
            }
        }
        auto free = pool->stats();
        CHECK(free.available==capacity && !free.device_uses && !free.holders && !free.quarantined);
        stale = std::move(pending);
    }
}
}  // namespace

int main(int argc,char** argv) {
    unsigned seed = 2147,rounds = 1;
    if (argc>3 || (argc>=2 && !detail::number(argv[1],seed)) ||
        (argc==3 && !detail::number(argv[2],rounds)) || !rounds || rounds>1000) {
        std::cerr << "usage: test_fault_campaign [SEED [ROUNDS_1_TO_1000]]\n";
        return 2;
    }
    std::mt19937 random(seed);
    unsigned deployments = 0;
    for (unsigned round=1; round<=rounds; ++round) {
        std::vector<Scenario> scenarios;
        for (unsigned generation=1; generation<=5; ++generation)
            for (auto cut : {Cut::Partial,Cut::FileSync,Cut::Replace,Cut::DirectorySync,Cut::Full})
                scenarios.push_back({generation,cut});
        std::shuffle(scenarios.begin(),scenarios.end(),random);
        scenarios.push_back({0,Cut::Clean});
        for (auto scenario : scenarios) {
            std::cout << "seed=" << seed << " round=" << round << " save=" << scenario.generation
                      << " cut=" << names[static_cast<unsigned>(scenario.cut)] << std::endl;
            journal({++deployments,round,1,1},scenario);
            if (scenario.cut!=Cut::Clean) {
                gpu_journal({deployments,round,3,1},scenario);
                gpu_power({deployments,round,4,1},scenario);
                witness({deployments,round,5,1},scenario);
                interrupted_handoff({deployments,round,6,1},scenario);
                publication({deployments,round,7,1},scenario);
            }
        }
        pressure({deployments,round,2,1},random);
    }
    std::cout << "passed deployments=" << deployments << " faults=" << rounds*150
              << " slot_reclamations=" << rounds*1024 << '\n';
}
