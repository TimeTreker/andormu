#include "andormu/edge/cpu.hpp"
#include "andormu/edge/simulator.hpp"
#include "check.hpp"
#include "fixtures.hpp"

#include <future>
#include <limits>
#include <thread>

using namespace andormu::edge;
using namespace fixtures;
using namespace std::chrono_literals;

int main() {
    // Both workers must enter before either can return. No timing-based inference
    // of parallel execution and no sleep to guess when the other worker started.
    Graph g{"parallel",{source("left","L",0,100000,200000),
                        source("right","R",0,100000,200000),
                        after("sum","left","L",1,100000,200000)}};
    g.tasks[2].inputs.push_back({"other","right","data",0,{},{}});
    const auto plan = std::get<Plan>(compile(g));
    const auto sim = std::get<Trace>(simulate(plan));
    std::promise<std::thread::id> l,r;
    auto left = l.get_future();
    auto right = r.get_future();
    CpuProgram p;
    p.cpu_lanes = {"L","R"};
    p.callbacks["left"] = [&](const CpuCall&) {
        l.set_value(std::this_thread::get_id());
        CHECK(right.wait_for(2s)==std::future_status::ready);
        CHECK(right.get()!=std::this_thread::get_id());
        return 17;
    };
    p.callbacks["right"] = [&](const CpuCall&) {
        r.set_value(std::this_thread::get_id());
        CHECK(left.wait_for(2s)==std::future_status::ready);
        CHECK(left.get()!=std::this_thread::get_id());
        return 25;
    };
    p.callbacks["sum"] = [](const CpuCall& call) {
        return std::any_cast<int>(*call.inputs.at("in")) +
               std::any_cast<int>(*call.inputs.at("other"));
    };
    LocalScheduler scheduler(g,plan,std::move(p));
    CHECK(!scheduler.advance_to(1));
    auto report = std::get<CpuReport>(scheduler.run());
    CHECK(report.records.size()==3);
    std::size_t i = 0;
    for (const auto& ref : sim) {
        if (ref.phase!=Phase::Started) continue;
        const auto& actual = report.records.at(i++);
        CHECK(actual.task==ref.task && actual.planned==ref.at);
        CHECK(actual.outcome==CpuOutcome::Completed && !actual.issue);
        CHECK(actual.dispatched && actual.started && actual.finished);
        CHECK(actual.decision>=ref.at && *actual.dispatched>=actual.decision);
        CHECK(*actual.started>=*actual.dispatched && *actual.finished>=*actual.started);
        CHECK(actual.retired>=*actual.finished);
        CHECK(actual.snapshot->inputs.size()==ref.snapshot->inputs.size());
        for (std::size_t j=0; j<actual.snapshot->inputs.size(); ++j)
            CHECK(actual.snapshot->inputs[j].producer==ref.snapshot->inputs[j].producer);
    }
    CHECK(i==3 && std::any_cast<int>(*report.records.back().output)==42);

    // The second decision sees revocation even while the first callback
    // is waiting. Already handed-off work must still finish and drain.
    Graph guarded{"stop",{source("active","A",0,500000,1000000),
                          source("waiting","B",0,500000,3000000)}};
    guarded.tasks[1].release = 2000000;
    CpuProgram jobs;
    jobs.cpu_lanes = {"A","B"};
    std::promise<void> entered,revoked;
    auto ready = entered.get_future();
    auto release = revoked.get_future();
    jobs.callbacks["active"] = [&](const CpuCall&) {
        entered.set_value();
        CHECK(release.wait_for(1s)==std::future_status::ready);
        return 3;
    };
    jobs.callbacks["waiting"] = [](const CpuCall&) { CHECK(false); return 0; };
    CpuHooks hooks;
    using Clock = std::chrono::steady_clock;
    hooks.supervise = [&]() -> std::optional<Clock::time_point> {
        if (ready.wait_for(0ms)!=std::future_status::ready) return Clock::now()+20ms;
        revoked.set_value();
        return {};
    };
    const auto schedule = std::get<Plan>(compile(guarded));
    auto stopped = std::get<CpuReport>(LocalScheduler(guarded,schedule,jobs).run(hooks));
    CHECK(stopped.supervision_stopped && stopped.records[0].outcome==CpuOutcome::Completed);
    CHECK(stopped.records[1].outcome==CpuOutcome::Cancelled && !stopped.records[1].dispatched);
    hooks.supervise = []{ return Clock::now()-1s; };
    auto denied = std::get<CpuReport>(LocalScheduler(guarded,schedule,jobs).run(hooks));
    CHECK(denied.supervision_stopped && !denied.records[0].dispatched && !denied.records[1].dispatched);

    // A wake hint never authorizes a callback or revives a cancelled command.
    Graph warm{"warm",{source("one","A",0,50000,100000),source("two","B",0,50000,100000),
                       source("three","A",1,50000,200000)}};
    warm.tasks[0].release = warm.tasks[1].release = 20000;
    warm.tasks[2].release = 100000;
    const auto warmed = std::get<Plan>(compile(warm));
    CpuProgram probe;
    probe.cpu_lanes = {"A","B"};
    probe.callbacks["one"] = probe.callbacks["three"] = [](const CpuCall&){ return 1; };
    probe.callbacks["two"] = [](const CpuCall&){ CHECK(false); return 0; };
    probe.wake_ahead_us = 1001;
    CHECK(failed(LocalScheduler(warm,warmed,probe).run(),Error::InvalidProgram));
    probe.wake_ahead_us = 1000;
    CHECK(failed(LocalScheduler(warm,warmed,probe,CpuClock::Manual).run(),Error::InvalidProgram));
    CHECK(std::get<CpuReport>(LocalScheduler(warm,warmed,probe).run(hooks)).supervision_stopped);
    LocalScheduler early(warm,warmed,probe);
    CHECK(early.cancel("two"));
    auto results = std::get<CpuReport>(early.run());
    CHECK(results.records[2].outcome==CpuOutcome::Completed);
    for (const auto& record : results.records) {
        if (record.task=="two") {
            CHECK(record.outcome==CpuOutcome::Cancelled && !record.dispatched && !record.started);
        } else {
            CHECK(record.outcome==CpuOutcome::Completed && record.decision>=record.planned);
            CHECK(record.started && *record.started>=record.planned);
        }
    }

    // A cancelled hint on one lane must not authorize the next command early.
    // Stop must interrupt a worker parked for a distant release.
    Graph gaps{"gaps",{}};
    CpuProgram hinted;
    hinted.cpu_lanes.insert("timer");
    hinted.wake_ahead_us = 500;
    for (unsigned i=0; i<4; ++i) {
        auto task = source(std::to_string(i),"timer",i,20000,70000000);
        task.release = i==3 ? 65000000 : i*30000;
        gaps.tasks.push_back(task);
        hinted.callbacks[task.id] = [i](const CpuCall& c) {
            CHECK(i==0 || i==2);
            CHECK(c.epoch && Clock::now()>=*c.epoch+std::chrono::microseconds(c.slot.start));
            return i;
        };
    }
    LocalScheduler parked(gaps,std::get<Plan>(compile(gaps)),hinted);
    CHECK(parked.cancel("1"));
    auto pending = std::async(std::launch::async,[&]{return parked.run();});
    CHECK(parked.wait_terminal("2",2s));
    parked.request_stop();
    CHECK(pending.wait_for(2s)==std::future_status::ready);
    const auto closed = std::get<CpuReport>(pending.get());
    CHECK(closed.records[0].output && closed.records[2].output);
    for (unsigned i : {1u,3u})
        CHECK(!closed.records[i].dispatched && closed.records[i].outcome==CpuOutcome::Cancelled);

    // The epoch represents the window boundary, not logical zero. A distant
    // slot must not overflow conversion to native clock ticks or delay stop.
    constexpr auto far = std::numeric_limits<Time>::max();
    Graph resumed{"resume",{source("tick","A",0,50000,180000),
                             source("far","A",1,10,far)},
                  {100000,{},{{"A",100000}},"resume"}};
    resumed.tasks[0].release = 120000;
    resumed.tasks[1].release = far-20;
    const auto plan2 = std::get<Plan>(compile(resumed));
    CpuProgram timed;
    timed.wake_ahead_us = 1000;
    timed.cpu_lanes.insert("A");
    timed.callbacks["tick"] = [](const CpuCall& call) {
        CHECK(call.epoch && Clock::now()>=*call.epoch+20ms);
        return 1;
    };
    timed.callbacks["far"] = [](const CpuCall&){ CHECK(false); return 0; };
    LocalScheduler resumed_run(resumed,plan2,timed);
    auto running = std::async(std::launch::async,[&]{return resumed_run.run();});
    CHECK(resumed_run.wait_terminal("tick",2s));
    resumed_run.request_stop();
    CHECK(running.wait_for(2s)==std::future_status::ready);
    auto window = std::get<CpuReport>(running.get());
    CHECK(window.records[0].output && window.records[0].decision>=120000);
    CHECK(window.records[1].outcome==CpuOutcome::Cancelled && !window.records[1].dispatched);

    // A release inside a wake window must still recheck supervision. The
    // initial permit expires before the first slot, including on late wakeup.
    Clock::time_point activation;
    CpuHooks lease;
    lease.arm = [&]{return activation=Clock::now();};
    lease.supervise = [&]{return activation+19500us;};
    auto revoked_run = std::get<CpuReport>(LocalScheduler(resumed,plan2,timed).run(lease));
    CHECK(revoked_run.supervision_stopped);
    for (const auto& r : revoked_run.records)
        CHECK(r.outcome==CpuOutcome::Cancelled && !r.dispatched && !r.started);
}
