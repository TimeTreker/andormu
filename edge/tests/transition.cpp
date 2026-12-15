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
struct Mode {
    Device device;
    std::unique_ptr<GlobalScheduler> global;
    std::unique_ptr<BufferPool> pool;
    std::unique_ptr<GpuExec> gpu;
    std::unique_ptr<StateStore> state;
    Mode(Time& now,StartMode start,StateValue initial=seed,std::uint64_t epoch=8) {
        const bool standby = start==StartMode::Standby;
        const RunId run{1,10,standby ? epoch : 7,standby ? 42u : 41u};
        Graph g{standby ? "new" : "old",{fixtures::source("write","gpu",0,2,40),
                                        fixtures::source("other","gpu",1,2,50)}};
        if (standby) g.tasks[0].release = 20;
        g.tasks[1].release = 30;
        global = std::get<std::unique_ptr<GlobalScheduler>>(GlobalScheduler::create(
            run,g,std::get<Plan>(compile(g)),{{"write",{writer,40}},{"other",{other,50}}},
            [&now]{return now;},start));
        pool = std::get<std::unique_ptr<BufferPool>>(
            BufferPool::create({{run,1,run.epoch},1,64,1},Storage::Host,start));
        gpu = std::make_unique<GpuExec>(*global,writer,"gpu",device,pool.get());
        CHECK(gpu->bind_peer(other,device));
        state = std::get<std::unique_ptr<StateStore>>(
            StateStore::create(*gpu,{{"p",{std::move(initial),8,{"write"}}}}));
    }
    GpuTicket start() {
        auto out = pool->acquire(writer,layout).value();
        GpuTicket t{global->lookup("write")->grant,1,1,{out}};
        CHECK(gpu->accept(t,{})==GpuStatus::Accepted && gpu->submit(t)==GpuStatus::Submitted);
        return t;
    }
};
std::optional<Ruling> approve(const TransitionKey& key) { return Ruling{key,Verdict::Commit}; }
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

int main() {
    {
        Time now = 0;
        Mode old(now,StartMode::Active), next(now,StartMode::Standby,updated);
        auto t = old.start();
        now = 2;
        CHECK(old.gpu->poll(t)==GpuStatus::Completed);
        CHECK(old.state->commit("p",8,3,t,{2},{reader})==Publish::Committed);
        CHECK(old.pool->release(t.buffers.back()));
        auto spec = change();
        spec.rules.clear();
        CHECK(failed(ModeManager::prepare(*old.state,*next.state,spec,approve),Error::InvalidBoundary));
        spec = change();
        spec.budget.resources.at("bytes").limit = 127;
        CHECK(failed(ModeManager::prepare(*old.state,*next.state,spec,approve),Error::Capacity));
        int requests = 0;
        auto m = std::get<Manager>(ModeManager::prepare(*old.state,*next.state,change(),
            [&](const TransitionKey& k){++requests; return approve(k);}));
        CHECK(failed(ModeManager::prepare(*old.state,*next.state,change(),approve),Error::ResourceConflict));
        CHECK(!m->installed(m->key(),Endpoint::Submission,writer));
        CHECK(m->drain() && !m->reconcile() && !requests);
        CHECK(old.pool->release({t.buffers.back().ref,reader}) && m->reconcile());
        install(*m);
        CHECK(!requests && m->decide()==Phase::Committed && requests==1);
        CHECK(m->decide()==Phase::Committed && requests==1 && !m->abort());
        CHECK(!next.pool->acquire(writer,layout) && m->activate()==Phase::Committed);
        now = 20;
        CHECK(m->activate()==Phase::Active && m->activate()==Phase::Active);
        CHECK(next.state->checkpoint().at("p")==updated);
        CHECK(old.pool->sealed() && !old.pool->acquire(writer,layout));
        CHECK(next.global->consume(t.grant)==Decision::Stale);
        CHECK(next.gpu->accept(t,{})==GpuStatus::Invalid);
        auto u = next.start();
        CHECK(next.gpu->poll(u)==GpuStatus::Completed);
        CHECK(next.state->commit("p",9,4,t,{3},{reader})==Publish::Invalid);
        CHECK(next.state->commit("p",9,4,u,{3},{reader})==Publish::Committed);
        CHECK(next.pool->release(u.buffers.back()) && next.pool->release({u.buffers.back().ref,reader}));
    }
    for (int fault=0; fault<10; ++fault) {
        Time now = 0;
        Mode old(now,StartMode::Active), next(now,StartMode::Standby);
        int calls = 0;
        auto arbiter = [&](TransitionKey k)->std::optional<Ruling> {
            ++calls;
            if (fault==0) return {};
            if (fault==1) ++k.target.epoch;
            if (fault==2) throw 1;
            if (fault==3) now = 16;
            return Ruling{k,fault==4 ? Verdict::Abort : Verdict::Commit};
        };
        auto m = std::get<Manager>(ModeManager::prepare(*old.state,*next.state,change(),arbiter));
        CHECK(m->drain() && m->reconcile());
        install(*m);
        if (fault==5) now = 16;
        auto phase = m->decide();
        CHECK(calls==(fault==5 ? 0 : 1));
        if (fault>=6) {
            CHECK(phase==Phase::Committed);
            now = fault==6 ? 21 : 20;
            if (fault==7) CHECK(next.global->isolate("gpu"));
            if (fault==8) next.device.available = false;
            if (fault==9) {
                auto conflict = m->key();
                ++conflict.digest;
                CHECK(!m->installed(conflict,Endpoint::Submission,writer));
            }
            CHECK(m->activate()==Phase::Isolated && m->decision()==Verdict::Commit);
        } else CHECK(phase==((fault==4 || fault==5) ? Phase::Aborted : Phase::Isolated));
        CHECK(next.pool->sealed() && old.pool->sealed());
        CHECK(m->decide()!=Phase::Active && calls<=1);
    }
    for (int scenario=0; scenario<8; ++scenario) {
        Time now = 0;
        Mode old(now,StartMode::Active);
        Mode next(now,StartMode::Standby,updated,scenario==0 ? 7 : 8);
        auto spec = change();
        if (scenario==0) {
            CHECK(failed(ModeManager::prepare(*old.state,*next.state,spec,approve),Error::InvalidBoundary));
            continue;
        }
        if (scenario!=1) spec.rules["p"] = Migration::Reset;
        auto m = std::get<Manager>(ModeManager::prepare(*old.state,*next.state,spec,approve));
        if (scenario==2) {
            CHECK(m->abort() && !old.pool->sealed() && next.pool->sealed());
            Mode another(now,StartMode::Standby);
            CHECK(failed(ModeManager::prepare(*old.state,*another.state,spec,approve),Error::ResourceConflict));
            continue;
        }
        if (scenario==3 || scenario==4) {
            auto t = old.start();
            CHECK(m->drain() && !m->reconcile());
            old.device.signal = scenario==3 ? DeviceSignal::Unknown : DeviceSignal::Complete;
            CHECK(old.gpu->poll(t)==(scenario==3 ? GpuStatus::Unknown : GpuStatus::Isolated));
            CHECK(!m->reconcile());
            if (scenario==3) {
                // The scripted device never touches host memory. Model a supervisor
                // confirming that fact for cleanup. The grant still lacks a receipt.
                CHECK(old.pool->recover(t.buffers.back(),true,true));
                CHECK(!old.pool->stats().holders && !m->reconcile());
                CHECK(old.global->lookup("write")->stage==Stage::Unknown);
                continue;
            }
            CHECK(old.pool->release(t.buffers.back()));
        } else CHECK(m->drain());
        if (scenario==1) {
            CHECK(!m->reconcile() && m->phase()==Phase::Isolated);
            continue;
        }
        CHECK(m->reconcile());
        if (scenario==5) {
            auto wrong = m->key();
            ++wrong.digest;
            CHECK(!m->installed(wrong,Endpoint::Submission,writer) && m->phase()==Phase::Isolated);
            continue;
        }
        install(*m);
        if (scenario==6) CHECK(next.global->cancel(next.global->lookup("write")->grant));
        if (scenario==6) { CHECK(m->decide()==Phase::Aborted); continue; }
        CHECK(m->decide()==Phase::Committed);
        now = 20;
        CHECK(m->activate()==Phase::Active && next.state->checkpoint().at("p")==updated);
    }
}
