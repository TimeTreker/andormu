#include "andormu/edge/cpu.hpp"
#include "check.hpp"
#include "fixtures.hpp"

#include <future>
#include <thread>

using namespace andormu::edge;
using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;

namespace {
Graph ticks() {
    Graph g{"ticks",{}};
    for (unsigned i=0; i<4; ++i) {
        Time at = i*50000;
        auto t = fixtures::source(std::to_string(i),"timer",i,40000,at+50000);
        t.source->sampled = t.release = at;
        g.tasks.push_back(t);
    }
    return g;
}

void normal(Time lead) {
    const auto g = ticks();
    CpuProgram p;
    p.cpu_lanes.insert("timer");
    p.wake_ahead_us = lead;
    const auto caller = std::this_thread::get_id();
    std::thread::id owner;
    for (const auto& t : g.tasks) {
        p.callbacks[t.id] = [&](const CpuCall& call) {
            auto id = std::this_thread::get_id();
            CHECK(id!=caller);
            if (call.slot.sequence==1) owner = id;
            CHECK(owner==id && call.slot.sequence!=2);
            CHECK(call.epoch && Clock::now()>=*call.epoch+std::chrono::microseconds(call.slot.start));
            CHECK(call.snapshot.origin.sampled==call.slot.start);
            if (call.slot.sequence==3) throw 1;
            return call.slot.sequence;
        };
    }
    LocalScheduler engine(g,std::get<Plan>(compile(g)),p);
    CHECK(engine.cancel("1"));
    const auto result = std::get<CpuReport>(engine.run());
    CHECK(result.records.size()==4);
    const auto& r = result.records;
    CHECK(r[1].outcome==CpuOutcome::Cancelled && !r[1].dispatched && !r[1].started);
    CHECK(r[2].outcome==CpuOutcome::Failed && !r[2].output && r[2].issue->code==Error::CallbackFailed);
    for (unsigned i : {0u,3u}) {
        CHECK(r[i].outcome==CpuOutcome::Completed && r[i].decision>=r[i].planned);
        CHECK(r[i].dispatched && r[i].started && r[i].finished);
        CHECK(*r[i].dispatched>=r[i].decision && *r[i].started>=*r[i].dispatched);
        CHECK(*r[i].finished>=*r[i].started && r[i].retired>=*r[i].finished);
        CHECK(std::any_cast<std::size_t>(*r[i].output)==i+1);
    }
    for (const auto& tick : r) CHECK(tick.released==tick.sequence);
}

void stalled(bool stop,bool adaptive=false) {
    auto g = ticks();
    CpuProgram p;
    p.cpu_lanes.insert("timer");
    if (adaptive) g.cpu.adaptive_wait = AdaptiveWait{300,500,1,WorkerLead{50,80}};
    else p.wake_ahead_us = 500;
    std::promise<void> entered, release;
    auto started = entered.get_future();
    auto gate = release.get_future();
    p.callbacks["0"] = [&](const CpuCall&) {
        entered.set_value();
        CHECK(gate.wait_for(3s)==std::future_status::ready);
        return 1;
    };
    for (unsigned i=1; i<4; ++i) {
        if (stop) {
            g.tasks[i].release += 65000000;
            g.tasks[i].deadline += 65000000;
        }
        p.callbacks[std::to_string(i)] = [](const CpuCall&) { CHECK(false); return 0; };
    }
    LocalScheduler engine(g,std::get<Plan>(compile(g)),p);
    auto pending = std::async(std::launch::async,[&]{return engine.run();});
    CHECK(started.wait_for(2s)==std::future_status::ready);
    CHECK(!engine.cancel("0"));
    if (stop) engine.request_stop();
    CHECK(engine.wait_terminal("3",2s) && !engine.wait_terminal("0",0ms));
    release.set_value();
    const auto report = std::get<CpuReport>(pending.get());
    if (adaptive) {
        CHECK(report.waiting.dispatcher_max_us==500 && report.waiting.dispatcher_min_us>=300);
        CHECK(report.waiting.dispatcher_min_us==report.waiting.min_lead_us);
        CHECK(!report.waiting.worker_max_us && !report.waiting.worker_polls);
    }
    const auto& active = report.records[0];
    CHECK(active.released==4 && active.started && active.finished);
    if (!stop) CHECK(active.outcome==CpuOutcome::Expired && !active.output);
    for (unsigned i=1; i<4; ++i) {
        const auto& r = report.records[i];
        CHECK(!r.started && !r.dispatched && !r.released);
        if (stop) CHECK(r.outcome==CpuOutcome::Cancelled);
        else CHECK(r.outcome==CpuOutcome::Rejected &&
                   (r.issue->code==Error::Blocked || r.issue->code==Error::MissedSlot));
    }
}
}  // namespace

int main() {
    normal(0);
    normal(500);
    stalled(false);
    stalled(true);
    stalled(false,true);
}
