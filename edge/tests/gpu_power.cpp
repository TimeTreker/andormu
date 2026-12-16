#include "andormu/edge/gpu_recovery.hpp"
#include "fixtures.hpp"
#include "recovery_fixture.hpp"
#include "../src/durable.hpp"

using namespace andormu::edge;
namespace {
constexpr RunId run{1,11,5,3}, target{2,12,6,4};
constexpr Owner worker{8,16}, reader{9,17};
constexpr PoolSpec spec{{run,1,2},3,64,1};
constexpr Layout layout{Element::U8,1,64,64};
const ColdStart restart{prior_boot,run,target,7};
constexpr char intermediate[] = "93a73265-d491-43ea-af6b-335c61f33fe1";

struct Device final : GpuBackend {
    bool supports(const std::string&) const override { return true; }
    bool supports_pool(const BufferPool&) const override { return true; }
    bool enqueue(const GpuTicket&,const Snapshot&) override { return true; }
    DeviceSignal query(const GpuTicket&) override { return DeviceSignal::Pending; }
};

GpuJournalSource create(const Directory& dir,bool empty=false) {
    Graph graph{"gpu",{fixtures::source("a","gpu",0,1,50),fixtures::source("b","gpu",1,1,50)}};
    auto global = std::get<std::unique_ptr<GlobalScheduler>>(GlobalScheduler::create(
        run,graph,std::get<Plan>(compile(graph)),{{"a",{worker,50}},{"b",{worker,50}}},[]{return 0;}));
    const auto a = global->lookup("a")->grant, b = global->lookup("b")->grant;
    auto pid = fork();
    CHECK(pid>=0);
    if (!pid) {
        auto pool = std::get<std::unique_ptr<BufferPool>>(BufferPool::create(spec,Storage::External));
        CHECK(GpuRecovery::provision(dir.path,*global,"gpu",*pool));
        if (empty) _exit(0);
        Device device;
        GpuExec exec(*global,worker,"gpu",device,pool.get());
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
    return {dir.path,spec,{a,b},empty ? 1u : 10u};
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
} // namespace

int main() {
    exercise();
    Directory clean;
    auto source = create(clean,true);
    CHECK(!GpuRecovery::recover_after_power_loss(source,restart,
        [](const auto&,const auto&){return false;}));
    auto log = GpuRecovery::recover_after_power_loss(source,restart,
        [](const auto&,const auto& old){return old.report.drained();});
    CHECK(log && log->report().drained() && log->report().revision==2);
}
