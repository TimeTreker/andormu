#include "andormu/edge/gpu_recovery.hpp"
#include "fixtures.hpp"
#include "recovery_fixture.hpp"
#include "../src/durable.hpp"

using namespace andormu::edge;
namespace {
constexpr RunId run{12,8,6,4};
constexpr Owner owner{10,2}, reader{11,3};
constexpr PoolSpec spec{{run,1,7},3,64,2};
constexpr Layout layout{Element::U8,1,64,64};
using S = GpuStatus;
enum class Cut { Accepted, InBackend, Submitted, Unknown, Completed, Released, Storage, Late };

struct Device final : GpuBackend {
    Cut cut;
    GlobalScheduler& scheduler;
    int calls = 0;
    Device(Cut mode,GlobalScheduler& global) : cut(mode),scheduler(global) {}
    bool supports(const std::string&) const override { return true; }
    bool supports_pool(const BufferPool&) const override { return true; }
    bool enqueue(const GpuTicket& ticket,const Snapshot&) override {
        CHECK(++calls==1);
        CHECK(!scheduler.submitted(ticket.grant) && !scheduler.complete(ticket.grant));
        if (cut==Cut::InBackend) _exit(0);
        return cut!=Cut::Unknown;
    }
    DeviceSignal query(const GpuTicket&) override { return DeviceSignal::Complete; }
};

auto scheduler(GlobalScheduler::Clock clock) {
    Graph g{"log",{fixtures::source("a","gpu",0,2),fixtures::source("b","gpu",1,2),
                   fixtures::source("c","gpu",2,2)}};
    return std::get<std::unique_ptr<GlobalScheduler>>(GlobalScheduler::create(
        run,g,std::get<Plan>(compile(g)),{{"a",{owner,50}},{"b",{owner,50}},{"c",{owner,50}}},clock));
}
std::vector<Grant> manifest() {
    auto global = scheduler([]{ return 0; });
    auto lane = global->inventory("gpu").value();
    std::vector<Grant> grants;
    for (const auto& r : lane.reservations) grants.push_back(r.grant);
    return grants;
}

void writer(const Directory& dir,Cut cut,const std::vector<Grant>& grants) {
    int samples = 0;
    auto global = scheduler([&] { return cut==Cut::Late && ++samples>1 ? 60 : 0; });
    auto used = std::get<std::unique_ptr<BufferPool>>(BufferPool::create(spec,Storage::External));
    CHECK(used->release(used->acquire(owner,layout).value()));
    CHECK(!GpuRecovery::provision(dir.path,*global,"gpu",*used));
    auto pool = std::get<std::unique_ptr<BufferPool>>(BufferPool::create(spec,Storage::External));
    CHECK(GpuRecovery::provision(dir.path,*global,"gpu",*pool));
    CHECK(GpuRecovery::revision(*pool)==1);
    CHECK(!GpuRecovery::recover(dir.path,spec,grants,1));
    CHECK(global->consume(grants[0])==Decision::Isolated);
    Device backend(cut,*global);
    GpuExec wrong(*global,owner,"gpu",backend);
    CHECK(wrong.accept({grants[0],1,1},{})==S::Invalid);
    GpuExec gpu(*global,owner,"gpu",backend,pool.get());
    auto diagnostic = pool->acquire(owner,layout).value();
    CHECK(pool->publish(diagnostic,{{reader,11}}) && pool->release(diagnostic));
    GpuTicket a{grants[0],1,15,{pool->acquire(owner,layout).value()}};
    GpuTicket b{grants[1],2,16,{pool->acquire(owner,layout).value()}};
    CHECK(gpu.accept(a,{})==S::Accepted && gpu.accept(b,{})==S::Accepted);
    GpuExec duplicate(*global,owner,"gpu",backend,pool.get());
    CHECK(duplicate.accept({grants[0],2,17},{})==S::Conflict);
    CHECK(!pool->end({a.buffers[0],pool->inventory()[1].active},AccessEnd::Complete));
    CHECK(GpuRecovery::revision(*pool)==8);
    if (cut==Cut::Accepted) _exit(0);
    if (cut==Cut::Storage) std::ofstream(dir.path+"/pending")<<"block staging";
    auto status = gpu.submit(a);
    CHECK(cut!=Cut::InBackend);
    if (cut==Cut::Storage || cut==Cut::Late) {
        CHECK(status==S::Unknown && !backend.calls && !global->lane("gpu")->released);
        if (cut==Cut::Storage) CHECK(pool->sealed() && !GpuRecovery::revision(*pool));
        _exit(0);
    }
    CHECK(status==(cut==Cut::Unknown ? S::Unknown : S::Submitted));
    CHECK(!global->complete(grants[0]) && !global->lane("gpu")->released);
    if (cut==Cut::Completed || cut==Cut::Released) {
        CHECK(gpu.poll(a)==S::Completed);
        if (cut==Cut::Released) {
            CHECK(gpu.cancel(b)==S::Cancelled);
            CHECK(pool->release(a.buffers.front()) && pool->release(b.buffers.front()));
            CHECK(pool->release({diagnostic.ref,{reader,11}}));
        }
    }
    _exit(0); // skip all destructors and normal sealing
}

void exercise(Cut cut) {
    Directory dir;
    const auto grants = manifest();
    auto child = fork();
    CHECK(child>=0);
    if (!child) writer(dir,cut,grants);
    joined(child);
    auto wrong = grants;
    ++wrong[1].owner.boot;
    CHECK(!GpuRecovery::recover(dir.path,spec,wrong,1));
    auto stale = spec;
    ++stale.id.generation;
    CHECK(!GpuRecovery::recover(dir.path,stale,grants,1));
    CHECK(!GpuRecovery::recover(dir.path,spec,grants,100));
    auto recovered = GpuRecovery::recover(dir.path,spec,grants,8);
    CHECK(recovered && !GpuRecovery::recover(dir.path,spec,grants,1));
    const auto& r = recovered->report();
    const bool pending = cut==Cut::Submitted || cut==Cut::Unknown || cut==Cut::InBackend || cut==Cut::Late;
    const bool done = cut==Cut::Completed || cut==Cut::Released;
    CHECK(r.commands.size()==3 && r.released()==(pending ? 0u : 3u));
    CHECK(r.commands[0].recovered()==(pending ? Stage::Unknown : done ? Stage::Completed : Stage::Cancelled));
    CHECK(r.commands[0].dispatch==15 && r.commands[0].pins.size()==1);
    CHECK(r.commands[0].completed.has_value()==done);
    CHECK(r.commands[1].recovered()==Stage::Cancelled && r.commands[2].recovered()==Stage::Cancelled);
    CHECK(r.drained()==(cut==Cut::Released));
    if (cut==Cut::Released) return;
    CHECK(r.holds.size()==3 && r.holds[0].published && r.holds[0].use.holder.delivery==11);
    for (const auto& h : r.holds) CHECK(h.lost);
    CHECK(!r.holds[0].active && !r.holds[2].active);
    if (pending) {
        CHECK(r.holds[1].active==r.commands[0].pins[0].serial);
        CHECK(!recovered->release(r.holds[1].use,[](const auto&){return true;}));
        CHECK(!recovered->retire([](const auto&){return false;}));
        CHECK(!recovered->retire([](const auto&) -> bool {throw 1;}));
        CHECK(recovered->retire([](const GpuReport& report){
            return report.commands[0].grant.owner==owner && report.commands[0].dispatch==15;
        }));
        CHECK(r.holds.size()==2 && !r.commands[0].completed && r.commands[0].recovered()==Stage::Drained);
        CHECK(!recovered->retire([](const auto&){return true;}));
    }
    const auto floor = r.revision;
    recovered.reset();
    recovered = GpuRecovery::recover(dir.path,spec,grants,floor);
    CHECK(recovered && recovered->report().released()==3);
    const auto remaining = recovered->report().holds;
    CHECK(remaining.size()==(pending ? 2u : 3u));
    for (auto h : remaining) {
        CHECK(!recovered->release(h.use,[](const auto&){return false;}));
        CHECK(recovered->release(h.use,[](const auto&){return true;}));
        CHECK(!recovered->release(h.use,[](const auto&){return true;}));
    }
    recovered.reset();
    recovered = GpuRecovery::recover(dir.path,spec,grants,floor);
    CHECK(recovered && recovered->report().drained());
    recovered.reset();
    dir.corrupt();
    CHECK(!GpuRecovery::recover(dir.path,spec,grants,1));
    dir.corrupt();
    dir.previous();
    CHECK(!GpuRecovery::recover(dir.path,spec,grants,1));
    const GpuJournalSource source{dir.path,spec,grants,floor};
    const auto prior = GpuRecovery::inspect_after_power_loss(source,prior_boot);
    CHECK(prior && prior->boot==prior_boot && prior->report.drained() && !prior->importer_retired);
    CHECK(!GpuRecovery::inspect_after_power_loss(source,{}));
    CHECK(!GpuRecovery::inspect_after_power_loss(source,"66666666-0000-1111-2222-333333333333"));
    CHECK(!GpuRecovery::inspect_after_power_loss({dir.path,spec,wrong,1},prior_boot));
    CHECK(!GpuRecovery::inspect_after_power_loss({dir.path,stale,grants,1},prior_boot));
    CHECK(!GpuRecovery::inspect_after_power_loss({dir.path,spec,grants,0},prior_boot));
    CHECK(!GpuRecovery::inspect_after_power_loss({dir.path,spec,grants,100},prior_boot));
    dir.corrupt();
    CHECK(!GpuRecovery::inspect_after_power_loss(source,prior_boot));
}
} // namespace

int main() {
    for (auto cut : {Cut::Accepted,Cut::InBackend,Cut::Submitted,Cut::Unknown,Cut::Completed,
                     Cut::Released,Cut::Storage,Cut::Late}) exercise(cut);
}
