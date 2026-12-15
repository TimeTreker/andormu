#include "transition_fixture.hpp"

namespace {
std::optional<Ruling> approve(const TransitionKey& key) { return Ruling{key,Verdict::Commit}; }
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
