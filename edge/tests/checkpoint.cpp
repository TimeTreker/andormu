#include "andormu/edge/checkpoint.hpp"
#include "transition_fixture.hpp"
#include "recovery_fixture.hpp"

namespace {
constexpr PoolId pool{{1,10,7,41},1,7};
void capture(const Directory& dir) {
    const auto child = fork();
    CHECK(child>=0);
    if (!child) {
        Time now = 0;
        Mode old(now,StartMode::Active);
        CHECK(!RetiredLane::archive(dir.path,*old.state));
        auto t = old.start();
        now = 2;
        CHECK(old.gpu->poll(t)==GpuStatus::Completed);
        CHECK(old.state->commit("p",8,3,t,{2},{reader})==Publish::Committed);
        CHECK(old.pool->release(t.buffers.back()) && old.gpu->seal());
        CHECK(!RetiredLane::archive(dir.path,*old.state));
        CHECK(old.pool->release({t.buffers.back().ref,reader}));
        CHECK(RetiredLane::archive(dir.path,*old.state));
        Mode next(now,StartMode::Standby,updated);
        CHECK(failed(ModeManager::prepare(*old.state,*next.state,change(),
            [](const TransitionKey& k){return Ruling{k,Verdict::Commit};}),Error::ResourceConflict));
        _exit(0);
    }
    joined(child);
}
}  // namespace

int main() {
    Time now = 0;
    const auto plan = calendar(now,StartMode::Active)->plan();
    for (const auto fault : {0,1,2}) {
        Directory dir;
        capture(dir);
        auto wrong = pool;
        ++wrong.generation;
        CHECK(!RetiredLane::restore(dir.path,wrong,"gpu",plan));
        CHECK(!RetiredLane::restore(dir.path,pool,"other",plan));
        CHECK(!RetiredLane::restore(dir.path,pool,"gpu",calendar(now,StartMode::Standby)->plan()));
        auto cut = RetiredLane::restore(dir.path,pool,"gpu",plan);
        CHECK(cut && !cut->attempted() && cut->checkpoint().at("p")==updated);
        now = 3;
        int calls = 0;
        auto decide = [&](const TransitionKey& k) -> std::optional<Ruling> {
            ++calls;
            if (fault==1) return {};
            return Ruling{k,Verdict::Commit};
        };
        Mode mismatch(now,StartMode::Standby);
        CHECK(failed(cut->prepare(*mismatch.state,change(),decide),Error::InvalidBoundary));
        Mode next(now,StartMode::Standby,cut->checkpoint().at("p"));
        auto m = std::get<Manager>(cut->prepare(*next.state,change(),decide));
        CHECK(m->phase()==Phase::Installing && m->reconcile());
        CHECK(!next.pool->acquire(writer,layout));
        cut.reset();
        CHECK(!RetiredLane::restore(dir.path,pool,"gpu",plan));
        install(*m);
        CHECK(!calls);
        if (fault==2) CHECK(std::filesystem::create_directory(dir.path+"/pending"));
        const auto phase = m->decide();
        CHECK(calls==(fault==2 ? 0 : 1));
        if (fault) {
            CHECK(phase==Phase::Isolated && next.pool->sealed());
        } else {
            CHECK(phase==Phase::Committed && m->activate()==Phase::Committed);
            now = 20;
            CHECK(m->activate()==Phase::Active);
            auto ticket = next.start();
            CHECK(next.gpu->poll(ticket)==GpuStatus::Completed);
            CHECK(next.state->commit("p",9,4,ticket,{3},{reader})==Publish::Committed);
            CHECK(next.pool->release(ticket.buffers.back()));
            CHECK(next.pool->release({ticket.buffers.back().ref,reader}));
        }
        const auto key = m->key();
        m.reset();
        if (fault==2) CHECK(std::filesystem::remove(dir.path+"/pending"));
        auto audit = RetiredLane::restore(dir.path,pool,"gpu",plan);
        CHECK(audit && audit->checkpoint().at("p")==updated);
        if (fault==2) CHECK(!audit->attempted());
        else {
            CHECK(audit->attempted() && *audit->attempted()==key);
            Mode replay(now,StartMode::Standby,updated);
            CHECK(failed(audit->prepare(*replay.state,change(),decide),Error::ResourceConflict));
        }
        audit.reset();
        dir.corrupt();
        CHECK(!RetiredLane::restore(dir.path,pool,"gpu",plan));
    }
    {
        Directory dir;
        now = 0;
        Mode old(now,StartMode::Active);
        auto t = old.start();
        old.device.signal = DeviceSignal::Unknown;
        CHECK(old.gpu->poll(t)==GpuStatus::Unknown);
        CHECK(old.gpu->seal() && !RetiredLane::archive(dir.path,*old.state));
        // The scripted backend never accesses memory. A supervisor can prove
        // buffer safety here, but the missing grant receipt still blocks export.
        CHECK(old.pool->recover(t.buffers.back(),true,true));
        CHECK(!old.pool->stats().device_uses && !RetiredLane::archive(dir.path,*old.state));
        CHECK(!RetiredLane::restore(dir.path,pool,"gpu",plan));
    }
}
