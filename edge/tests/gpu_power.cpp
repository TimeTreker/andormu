#include "andormu/edge/gpu_recovery.hpp"
#include "andormu/edge/arbiter.hpp"
#include "andormu/edge/runtime.hpp"
#include "fixtures.hpp"
#include "recovery_fixture.hpp"
#include "../src/durable.hpp"
#include "../src/storage.hpp"

using namespace andormu::edge;
namespace {
constexpr RunId run{1,11,5,3}, target{2,12,6,4};
constexpr Owner worker{8,16}, reader{9,17};
constexpr PoolSpec spec{{run,1,2},3,64,1};
constexpr Layout layout{Element::U8,1,64,64};
const ColdStart restart{prior_boot,run,target,7};
constexpr char intermediate[] = "93a73265-d491-43ea-af6b-335c61f33fe1";

struct Device final : GpuBackend {
    unsigned calls = 0;
    bool supports(const std::string&) const override { return true; }
    bool supports_pool(const BufferPool&) const override { return true; }
    bool enqueue(const GpuTicket&,const Snapshot&) override { ++calls; return true; }
    DeviceSignal query(const GpuTicket&) override { return DeviceSignal::Pending; }
};

GpuJournalSource create(const Directory& dir,bool empty=false,const std::string& lane="gpu",
                        PoolSpec pool_spec=spec) {
    Graph graph{"gpu",{fixtures::source("a",lane,0,1,50),fixtures::source("b",lane,1,1,50)}};
    auto global = std::get<std::unique_ptr<GlobalScheduler>>(GlobalScheduler::create(
        run,graph,std::get<Plan>(compile(graph)),{{"a",{worker,50}},{"b",{worker,50}}},[]{return 0;}));
    const auto a = global->lookup("a")->grant, b = global->lookup("b")->grant;
    auto pid = fork();
    CHECK(pid>=0);
    if (!pid) {
        auto pool = std::get<std::unique_ptr<BufferPool>>(BufferPool::create(pool_spec,Storage::External));
        CHECK(GpuRecovery::provision(dir.path,*global,lane,*pool));
        if (empty) _exit(0);
        Device device;
        GpuExec exec(*global,worker,lane,device,pool.get());
        auto diagnostic = pool->acquire(worker,layout).value();
        CHECK(pool->publish(diagnostic,{{reader,4}}) && pool->release(diagnostic));
        GpuTicket first{a,1,12,{pool->acquire(worker,layout).value()}};
        GpuTicket queued{b,1,13,{pool->acquire(worker,layout).value()}};
        CHECK(exec.accept(first,{})==GpuStatus::Accepted);
        CHECK(exec.accept(queued,{})==GpuStatus::Accepted);
        CHECK(exec.submit(first)==GpuStatus::Submitted);
        CHECK(GpuRecovery::revision(*pool)==10);
        _exit(0);
    }
    joined(pid);
    dir.previous();
    return {dir.path,pool_spec,{a,b},empty ? 1u : 10u};
}

void exercise() {
    Directory dir;
    auto source = create(dir);
    int calls = 0;
    auto verify = [&](const ColdStart& s,const GpuHistory& old) {
        ++calls;
        const auto& r = old.report;
        CHECK(old.boot==prior_boot && s.target==target && !old.importer_retired);
        CHECK(!r.cold && !r.released() && r.holds.size()==3 && r.holds[1].active);
        CHECK(r.commands[0].recovered()==Stage::Unknown && r.commands[1].recovered()==Stage::Cancelled);
        CHECK(!GpuRecovery::inspect_after_power_loss(source,prior_boot));
        return true;
    };
    CHECK(!GpuRecovery::resume_after_power_loss(source,restart));
    CHECK(!GpuRecovery::recover_after_power_loss(source,restart,{}));
    CHECK(!GpuRecovery::recover_after_power_loss(source,restart,
        [](const auto&,const auto&)->bool {throw 1;}));
    CHECK(!GpuRecovery::recover_after_power_loss(source,restart,
        [](const auto&,const auto&){return false;}));
    auto bad = restart;
    ++bad.source.version;
    CHECK(!GpuRecovery::recover_after_power_loss(source,bad,verify));
    bad = restart;
    bad.previous_boot = intermediate;
    CHECK(!GpuRecovery::recover_after_power_loss(source,bad,verify));
    bad = restart;
    bad.target.epoch = run.epoch;
    CHECK(!GpuRecovery::recover_after_power_loss(source,bad,verify));
    auto stale = source;
    ++stale.minimum_revision;
    CHECK(!GpuRecovery::recover_after_power_loss(stale,restart,verify));
    CHECK(!calls);
    auto log = GpuRecovery::recover_after_power_loss(source,restart,verify);
    CHECK(log && calls==1 && !GpuRecovery::resume_after_power_loss(source,restart));
    const auto& r = log->report();
    CHECK(r.cold && r.cold->origin_boot==prior_boot && r.cold->source_revision==10);
    CHECK(r.revision==11 && r.released()==2 && !r.drained());
    CHECK(r.commands[0].recovered()==Stage::Drained && !r.commands[0].completed);
    CHECK(r.commands[1].recovered()==Stage::Cancelled && r.holds.size()==2);
    CHECK(r.holds[0].use.holder.owner==reader && !r.holds[1].active);
    CHECK(!log->retire([](const auto&){return true;}));
    CHECK(!log->release(r.holds[0].use,[](const auto&){return false;}));
    CHECK(log->release(r.holds[1].use,[](const auto& u){return u.holder.owner==worker;}));
    source.minimum_revision = r.revision;
    log.reset();
    CHECK(!GpuRecovery::recover(dir.path,spec,source.grants,1));
    CHECK(!GpuRecovery::recover_after_power_loss(source,restart,verify) && calls==1);
    bad = restart;
    ++bad.target.version;
    CHECK(!GpuRecovery::resume_after_power_loss(source,bad));
    bad = restart;
    ++bad.min_transition;
    CHECK(!GpuRecovery::resume_after_power_loss(source,bad));
    log = GpuRecovery::resume_after_power_loss(source,restart);
    CHECK(log && log->report().holds.size()==1);
    log.reset();

    // A further reboot invalidates even an already recorded target.
    dir.previous(intermediate);
    auto again = restart;
    again.previous_boot = intermediate;
    CHECK(!GpuRecovery::recover_after_power_loss(source,again,verify));
    again.target = {3,13,7,5};
    --again.min_transition;
    CHECK(!GpuRecovery::recover_after_power_loss(source,again,verify));
    ++again.min_transition;
    log = GpuRecovery::recover_after_power_loss(source,again,[&](const auto& s,const auto& old){
        CHECK(s.target==again.target && old.boot==intermediate && old.report.cold);
        CHECK(old.report.cold->origin_boot==prior_boot && old.report.cold->restart.target==target);
        ++calls;
        return true;
    });
    CHECK(log && calls==2 && log->report().cold->origin_boot==prior_boot);
    CHECK(log->release(log->report().holds.front().use,
        [](const auto& u){return u.holder.owner==reader;}));
    source.minimum_revision = log->report().revision;
    log.reset();
    log = GpuRecovery::resume_after_power_loss(source,again);
    CHECK(log && log->report().drained());
    log.reset();
    dir.corrupt();
    CHECK(!GpuRecovery::resume_after_power_loss(source,again));
}
void arbitration() {
    Directory first,second,authority;
    auto pool2 = spec;
    ++pool2.id.allocation;
    auto one = create(first);
    auto two = create(second,true,"gpu2",pool2);
    auto clock = []{return 0;};
    CHECK(EpochArbiter::provision(authority.path,run,clock));
    authority.previous();
    ColdStart cold{prior_boot,run,target,0};
    auto verify = [](const auto&,const auto&){return true;};
    unsigned calls = 0;
    auto recover = [&](const std::vector<ColdGpuLane>& inventory) {
        return EpochArbiter::recover_with_gpu(authority.path,run,cold,inventory,[&](const auto& s){
            ++calls;
            CHECK(!detail::DurableFile::inspect(first.path) && !detail::DurableFile::inspect(second.path));
            CHECK(!detail::DurableFile::inspect(authority.path));
            return s.target==cold.target;
        },clock);
    };
    CHECK(!recover({}) && !recover({{one},{two}}));
    auto log = GpuRecovery::recover_after_power_loss(one,cold,verify);
    CHECK(log && !log->report().drained());
    log.reset();
    CHECK(GpuRecovery::recover_after_power_loss(two,cold,verify));
    CHECK(!recover({{two},{one}})); // outstanding reader and queued holder
    log = GpuRecovery::resume_after_power_loss(one,cold);
    CHECK(log);
    const auto held = log->report().holds;
    for (const auto& h : held) CHECK(log->release(h.use,[](const auto&){return true;}));
    CHECK(log->report().drained() && !recover({{two},{one}})); // busy
    log.reset();
    CHECK(!recover({{two},{two}}));
    auto missing = one;
    missing.directory += "/absent";
    CHECK(!recover({{two},{missing}}));
    auto high = one;
    high.minimum_revision = 88;
    CHECK(!recover({{two},{high}}));
    ++cold.target.version;
    CHECK(!recover({{two},{one}}));
    --cold.target.version;
    CHECK(!calls);

    // Power fails before the authority update. The GPU logs are now from
    // a newer boot than the still untouched authority ledger.
    first.previous(intermediate);
    second.previous(intermediate);
    cold.target = {3,13,7,5};
    auto newer = cold;
    newer.previous_boot = intermediate;
    CHECK(GpuRecovery::recover_after_power_loss(one,newer,verify));
    CHECK(GpuRecovery::recover_after_power_loss(two,newer,verify));
    CHECK(!recover({{one},{two}}) && !calls);
    const std::vector<ColdGpuLane> inventory{{one,intermediate},{two,intermediate}};
    CHECK(!EpochArbiter::recover_with_gpu(authority.path,run,cold,inventory,
        [](const auto&){return false;},clock));
    auto arbiter = recover(inventory);
    CHECK(arbiter && calls==1 && arbiter->current()==run && arbiter->pending_target()==newer.target);
    arbiter.reset();
    arbiter = EpochArbiter::recover(authority.path,run,run.epoch,0,clock);
    CHECK(arbiter && arbiter->pending_target()==newer.target);
}
void witness(bool lost_reply) {
    Directory dir;
    const auto clock = []{return 0;};
    Graph graph{"witness",{fixtures::source("a","gpu",0,1,50)}};
    auto global = std::get<std::unique_ptr<GlobalScheduler>>(GlobalScheduler::create(
        run,graph,std::get<Plan>(compile(graph)),{{"a",{worker,50}}},clock));
    const auto grant = global->lookup("a")->grant;
    std::optional<GpuJournalReceipt> last;
    std::string authorized;
    bool disconnected = false;
    auto record = [&](const GpuJournalReceipt& receipt) {
        CHECK(receipt.pool==spec.id && receipt.lane=="gpu" && receipt.plan_digest==grant.digest);
        CHECK(receipt.boot.size()==36);
        if (authorized.empty()) authorized = receipt.boot;
        if (receipt.required_boot!=authorized) return false;
        if (last && last->revision==receipt.revision)
            return last->image_digest==receipt.image_digest && last->boot==receipt.boot;
        CHECK(receipt.revision==(last ? last->revision+1 : 1));
        if (disconnected && !lost_reply) return false;
        last = receipt;
        if (disconnected) throw 1; // receipt persisted but the reply was lost
        return true;
    };
    {
        auto pool = std::get<std::unique_ptr<BufferPool>>(BufferPool::create(spec,Storage::External));
        CHECK(GpuRecovery::provision(dir.path,*global,"gpu",*pool,{},record));
        Device device;
        GpuExec exec(*global,worker,"gpu",device,pool.get());
        GpuTicket ticket{grant,1,11,{pool->acquire(worker,layout).value()}};
        CHECK(exec.accept(ticket,{})==GpuStatus::Accepted && last->revision==3);
        disconnected = true;
        CHECK(exec.submit(ticket)==GpuStatus::Unknown && !device.calls && pool->sealed());
        CHECK(!GpuRecovery::revision(*pool));
        CHECK(last->revision==(lost_reply ? 4u : 3u));
    }
    global.reset();
    disconnected = false;
    CHECK(!GpuRecovery::recover(dir.path,spec,{grant},last->revision)); // no downgrade
    CHECK(!GpuRecovery::recover(dir.path,spec,{grant},2,{},record)); // more than one ahead
    auto log = GpuRecovery::recover(dir.path,spec,{grant},last->revision,{},record);
    CHECK(log && last->revision==4 && log->report().witnessed_digest==last->image_digest);
    CHECK(log->report().commands.front().recovered()==Stage::Unknown);
    log.reset();
    last->image_digest^=1;
    CHECK(!GpuRecovery::recover(dir.path,spec,{grant},4,{},record));
    last->image_digest^=1;
    dir.previous();
    last->boot = prior_boot; // simulate the same old boot in both external and local records
    const auto successor = authorized;
    authorized = prior_boot;
    GpuJournalSource source{dir.path,spec,{grant},4};
    int verifications = 0;
    auto verify = [&](const auto&,const auto&){++verifications;return true;};
    CHECK(GpuRecovery::inspect_after_power_loss(source,prior_boot));
    CHECK(!GpuRecovery::recover_after_power_loss(source,restart,verify) && !verifications);
    source.witness = record;
    CHECK(GpuRecovery::confirm_after_power_loss(source,prior_boot));
    CHECK(!GpuRecovery::recover_after_power_loss(source,restart,verify) && !verifications);
    authorized = successor;
    CHECK(!GpuRecovery::confirm_after_power_loss(source,prior_boot));
    disconnected = true;
    CHECK(!GpuRecovery::recover_after_power_loss(source,restart,verify));
    CHECK(verifications==1 && last->revision==(lost_reply ? 5u : 4u));
    disconnected = false;
    source.minimum_revision = last->revision;
    log = GpuRecovery::resume_after_power_loss(source,restart);
    CHECK(log && last->revision==5 && last->boot!=prior_boot && log->report().drained());
    CHECK(log->report().witnessed_digest==last->image_digest && verifications==1);
}

void storage() {
    Directory dir("."),authority("."),trial(".");
    const auto profile = inspect_storage(".");
    const auto volume = profile.volume ? profile.volume : 42;
    CHECK(!detail::DurableFile::open(dir.path,true,volume+1));
    CHECK(!std::filesystem::exists(dir.path+"/lock"));
    if (profile.status!=StorageStatus::Ok) {
        std::cout << "Guarded GPU storage unavailable on this volume\n";
        return;
    }
    StorageReceipt witness{prior_boot,volume,331,1,1,32768};
    CHECK(detail::DurableFile::open(trial.path,true)->save(detail::trial_record(witness)));
    const auto clock = []{return 0;};
    GpuJournalSource source{dir.path,spec,{},1};
    for (bool small : {true,false}) {
        auto [a,b] = ipc::Channel::pair();
        StartupPolicy policy{};
        policy.witness = witness;
        if (small) policy.witness.bytes = 4096;
        RuntimeMaster master(run,{policy,trial.path,getpid(),std::move(a)});
        Graph g{"storage",{fixtures::source("task","gpu",0,1,50)}};
        auto scheduler = std::get<std::unique_ptr<GlobalScheduler>>(GlobalScheduler::create(
            run,g,std::get<Plan>(compile(g)),{{"task",{worker,50}}},clock,StartMode::Active,master.permit()));
        auto pool = std::get<std::unique_ptr<BufferPool>>(BufferPool::create(
            spec,Storage::External,StartMode::Active,master.permit()));
        CHECK(!GpuRecovery::provision(dir.path,*scheduler,"gpu",*pool,volume+1));
        if (small) {
            CHECK(!GpuRecovery::provision(dir.path,*scheduler,"gpu",*pool));
            CHECK(!std::filesystem::exists(dir.path+"/lock"));
            continue;
        }
        CHECK(GpuRecovery::provision(dir.path,*scheduler,"gpu",*pool));
        source.grants.push_back(scheduler->lookup("task")->grant);
    }
    CHECK(!GpuRecovery::recover(dir.path,spec,source.grants,1));
    CHECK(GpuRecovery::recover(dir.path,spec,source.grants,1,volume));
    dir.previous();
    CHECK(EpochArbiter::provision(authority.path,run,clock));
    authority.previous();
    ColdStart cold{prior_boot,run,target,0};
    int calls = 0;
    auto verify = [&](const auto&,const auto& history){
        ++calls;
        return history.report.required_volume==volume;
    };
    CHECK(!GpuRecovery::recover_after_power_loss(source,cold,verify));
    source.storage = GpuStorage{witness,trial.path};
    CHECK(!GpuRecovery::recover_after_power_loss(source,cold,verify)); // same boot trial
    trial.previous();
    ++source.storage->witness.volume;
    CHECK(!GpuRecovery::recover_after_power_loss(source,cold,verify));
    --source.storage->witness.volume;
    trial.corrupt();
    CHECK(!GpuRecovery::recover_after_power_loss(source,cold,verify));
    trial.corrupt();
    Directory small(".");
    source.storage->witness.bytes = 64;
    source.storage->trial_directory = small.path;
    CHECK(detail::DurableFile::open(small.path,true)->save(detail::trial_record(source.storage->witness)));
    small.previous();
    CHECK(!GpuRecovery::recover_after_power_loss(source,cold,verify));
    source.storage = GpuStorage{witness,trial.path};
    CHECK(!calls && GpuRecovery::recover_after_power_loss(source,cold,verify) && calls==1);
    auto approve = [](const auto&){return true;};
    CHECK(EpochArbiter::recover_with_gpu(authority.path,run,cold,{{source}},approve,clock));
    CHECK(!EpochArbiter::recover(authority.path,run,run.epoch,0,clock));
    CHECK(!EpochArbiter::recover(authority.path,run,run.epoch,0,clock,volume+1));
    CHECK(EpochArbiter::recover(authority.path,run,run.epoch,0,clock,volume));
    source.storage.reset();
    CHECK(!GpuRecovery::resume_after_power_loss(source,cold));
    std::cout << "Guarded GPU journal and arbiter checked on the local volume\n";
}
} // namespace

int main() {
    exercise();
    arbitration();
    witness(false);
    witness(true);
    storage();
    Directory clean;
    auto source = create(clean,true);
    CHECK(!GpuRecovery::recover_after_power_loss(source,restart,
        [](const auto&,const auto&){return false;}));
    auto log = GpuRecovery::recover_after_power_loss(source,restart,
        [](const auto&,const auto& old){return old.report.drained();});
    CHECK(log && log->report().drained() && log->report().revision==2);
}
