#pragma once

#include "andormu/edge/transition.hpp"
#include "fixtures.hpp"
#include "check.hpp"

using namespace andormu::edge;
namespace {
using Phase = ModePhase;
using Manager = std::unique_ptr<ModeManager>;
constexpr Owner writer{1,4}, other{3,6}, publisher{2,5};
constexpr Reader reader{{4,7},1};
constexpr Layout layout{Element::U8,1,4,4};
const StateValue seed{"s",3,8,{1}}, updated{"s",4,9,{2}};
ModeChange change() {
    return {15,16,20,publisher,{{"p",Migration::Inherit}},
        {50,30,30,{10,10,10,10,10,10},{2,2,2,2,2,2,2},{{"bytes",{128,64}}},{{"bytes",64,0}}}};
}
struct Device final : GpuBackend {
    DeviceSignal signal = DeviceSignal::Complete;
    bool available = true;
    bool supports(const std::string&) const override { return available; }
    bool supports_pool(const BufferPool&) const override { return true; }
    bool enqueue(const GpuTicket&,const Snapshot&) override { return true; }
    DeviceSignal query(const GpuTicket&) override { return signal; }
};
struct Actors {
    std::uint64_t master = 10;
    Owner submitter = writer, peer = other;
    std::uint64_t session = 1;
};
std::unique_ptr<GlobalScheduler> calendar(Time& now,StartMode start,std::uint64_t epoch=8,
                                           Actors actors={}) {
    const bool standby = start==StartMode::Standby;
    const RunId run{actors.session,actors.master,standby ? epoch : 7,standby ? 42u : 41u};
    Graph g{standby ? "new" : "old",{fixtures::source("write","gpu",0,2,40),
                                    fixtures::source("other","gpu",1,2,50)}};
    if (standby) g.tasks[0].release = 20;
    g.tasks[1].release = 30;
    return std::get<std::unique_ptr<GlobalScheduler>>(GlobalScheduler::create(
        run,g,std::get<Plan>(compile(g)),{{"write",{actors.submitter,40}},{"other",{actors.peer,50}}},
        [&now]{return now;},start));
}
struct Mode {
    Device device;
    std::unique_ptr<GlobalScheduler> global;
    std::unique_ptr<BufferPool> pool;
    std::unique_ptr<GpuExec> gpu;
    std::unique_ptr<StateStore> state;
    Mode(Time& now,StartMode start,StateValue initial=seed,std::uint64_t epoch=8,Actors actors={}) {
        global = calendar(now,start,epoch,actors);
        const auto run = global->lookup("write")->grant.run;
        pool = std::get<std::unique_ptr<BufferPool>>(
            BufferPool::create({{run,1,run.epoch},1,64,1},Storage::Host,start));
        gpu = std::make_unique<GpuExec>(*global,actors.submitter,"gpu",device,pool.get());
        CHECK(gpu->bind_peer(actors.peer,device));
        state = std::get<std::unique_ptr<StateStore>>(
            StateStore::create(*gpu,{{"p",{std::move(initial),8,{"write"}}}}));
    }
    GpuTicket start() {
        auto grant = global->lookup("write")->grant;
        auto out = pool->acquire(grant.owner,layout).value();
        GpuTicket t{grant,1,1,{out}};
        CHECK(gpu->accept(t,{})==GpuStatus::Accepted && gpu->submit(t)==GpuStatus::Submitted);
        return t;
    }
};
void install(ModeManager& m) {
    CHECK(m.installed(m.key(),Endpoint::Submission,writer));
    CHECK(m.installed(m.key(),Endpoint::Submission,writer));
    CHECK(!m.installed(m.key(),Endpoint::Submission,{other.domain,other.boot+1}));
    CHECK(m.decide()==Phase::Installing);
    CHECK(m.installed(m.key(),Endpoint::Submission,other));
    CHECK(m.decide()==Phase::Installing);
    CHECK(m.installed(m.key(),Endpoint::Publication,publisher));
}
}  // namespace
