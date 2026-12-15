#include "andormu/edge/cpu.hpp"
#include "andormu/edge/simulator.hpp"
#include "check.hpp"
#include "fixtures.hpp"

#include <atomic>
#include <future>
#include <stdexcept>
#include <thread>

using namespace andormu::edge;
using namespace fixtures;
using namespace std::chrono_literals;

namespace {
auto launch(LocalScheduler& scheduler) {
    return std::async(std::launch::async,[&scheduler] { return scheduler.run(); });
}
CpuProgram bind_all(const Graph& g) {
    CpuProgram p;
    for (const auto& task : g.tasks) {
        p.cpu_lanes.insert(task.lane);
        p.callbacks[task.id] = [](const CpuCall&) { return 1; };
    }
    return p;
}
void admission() {
    auto graph = timed();
    auto plan = std::get<Plan>(compile(graph));
    auto program = bind_all(graph);
    std::atomic<int> calls{0};
    program.callbacks["plan"] = [&](const CpuCall&) { return ++calls; };
    auto check = [&](CpuProgram candidate, Error error) {
        LocalScheduler s(graph,plan,std::move(candidate));
        CHECK(failed(s.run(),error));
        CHECK(!s.wait_terminal("plan",0ms));
        CHECK(!calls);
    };
    auto candidate = program;
    candidate.max_workers = 1;
    check(candidate,Error::Capacity);
    candidate = program;
    candidate.max_tasks = 1;
    check(candidate,Error::Capacity);
    candidate = program;
    candidate.cpu_lanes.erase("ctrl");
    check(candidate,Error::InvalidProgram);
    candidate = program;
    candidate.callbacks["control"] = {};
    check(candidate,Error::InvalidProgram);
    candidate = program;
    candidate.callbacks["unused"] = program.callbacks.at("control");
    check(candidate,Error::InvalidProgram);
    graph.revision = "other";
    check(program,Error::PlanMismatch);

    Graph g{"carry",{after("next","prior","cpu",0,4)},
            {10,{{"prior",{"data",5,{1,2,3}}}},{{"cpu",10}},"carry"}};
    g.tasks[0].release = 10;
    plan = std::get<Plan>(compile(g));
    auto p = bind_all(g);
    LocalScheduler missing(g,plan,p,CpuClock::Manual);
    CHECK(failed(missing.run(),Error::InvalidProgram));
    p.imports["prior"] = std::make_shared<const std::any>(40);
    p.callbacks["next"] = [](const CpuCall& c) {
        CHECK(c.snapshot.origin.sampled==1);
        return std::any_cast<int>(*c.inputs.at("in"))+2;
    };
    LocalScheduler resume(g,plan,p,CpuClock::Manual);
    auto report = std::get<CpuReport>(resume.run());
    CHECK(report.records[0].started==10 && std::any_cast<int>(*report.records[0].output)==42);
    CHECK(failed(resume.run(),Error::InvalidProgram));
}

// A real callback stays blocked while the controller advances the logical clock.
void timing(Time finish) {
    auto g = timed();
    auto plan = std::get<Plan>(compile(g));
    auto program = bind_all(g);
    std::promise<void> entered, release;
    auto ready = entered.get_future();
    auto gate = release.get_future();
    program.callbacks["plan"] = [&](const CpuCall&) {
        entered.set_value();
        gate.wait();
        return 21;
    };
    program.callbacks["control"] = [](const CpuCall& call) {
        return 2*std::any_cast<int>(*call.inputs.at("in"));
    };
    LocalScheduler s(g,plan,program,CpuClock::Manual);
    auto running = launch(s);
    CHECK(s.advance_to(40) && !s.advance_to(39));
    CHECK(ready.wait_for(2s)==std::future_status::ready);
    CHECK(!s.cancel("plan") && !s.cancel("unknown"));
    CHECK(s.advance_to(finish));
    release.set_value();
    CHECK(s.wait_terminal("plan",2s));
    CHECK(s.advance_to(80));
    auto report = std::get<CpuReport>(running.get());
    auto sim = std::get<Trace>(simulate(plan,{{"plan",finish-40}}));
    CHECK(report.revision==g.revision && report.records.size()==2);
    const auto& producer = report.records[0];
    const auto& consumer = report.records[1];
    CHECK(producer.started==40 && producer.finished==finish);
    CHECK(producer.overrun==(finish>72));
    CHECK(consumer.planned==80 && consumer.decision==80 && consumer.released==1);
    if (finish<73) {
        CHECK(consumer.outcome==CpuOutcome::Completed && consumer.started==sim[2].at);
        const auto& a = consumer.snapshot->inputs.at(0);
        const auto& b = sim[2].snapshot->inputs.at(0);
        CHECK(a.producer==b.producer && a.registered==b.registered);
        CHECK(std::any_cast<int>(*consumer.output)==42);
    } else {
        CHECK(!consumer.started && !consumer.output && !consumer.snapshot);
        CHECK(consumer.issue->code==Error::Cutoff && consumer.issue->code==sim[2].issue->code);
    }
}

void drain(bool stop) {
    Graph g{"drain",{source("A","cpu",0,5,12),source("B","cpu",1,5),
                     source("C","cpu",2,5)}};
    auto p = bind_all(g);
    std::promise<void> entered, release;
    auto ready = entered.get_future();
    auto gate = release.get_future();
    p.callbacks["A"] = [&](const CpuCall&) {
        entered.set_value();
        gate.wait();
        return 7;
    };
    LocalScheduler s(g,std::get<Plan>(compile(g)),p,CpuClock::Manual);
    CHECK(s.cancel("B") && !s.cancel("B"));
    auto future = launch(s);
    CHECK(ready.wait_for(2s)==std::future_status::ready);
    if (stop) s.request_stop();
    else {
        CHECK(s.advance_to(5) && s.wait_terminal("B",2s));
        CHECK(s.advance_to(10));
    }
    CHECK(s.wait_terminal("C",2s));
    CHECK(future.wait_for(0ms)==std::future_status::timeout);
    CHECK(s.advance_to(13));
    release.set_value();
    auto report = std::get<CpuReport>(future.get());
    const auto& r = report.records;
    CHECK(r[0].outcome==CpuOutcome::Expired && r[0].released==3 && !r[0].output);
    CHECK(r[1].outcome==CpuOutcome::Cancelled && r[1].released==0);
    CHECK(r[2].released==0 && !r[2].dispatched);
    if (stop) CHECK(r[2].outcome==CpuOutcome::Cancelled);
    else CHECK(r[2].issue->code==Error::Blocked);
}

void delayed_dispatch() {
    // Late wakeup must not admit an input that was still in transit at freeze.
    Graph g{"late",{source("source","one",0,10),after("read","source","two",0,10)}};
    g.tasks[1].inputs[0].transfer = 2;
    auto p = bind_all(g);
    std::promise<void> entered, release;
    auto ready = entered.get_future();
    auto gate = release.get_future();
    p.callbacks["source"] = [&](const CpuCall&) {
        entered.set_value();
        gate.wait();
        return 7;
    };
    LocalScheduler s(g,std::get<Plan>(compile(g)),p,CpuClock::Manual);
    auto future = launch(s);
    CHECK(ready.wait_for(2s)==std::future_status::ready);
    CHECK(s.advance_to(11));
    release.set_value();
    CHECK(s.wait_terminal("source",2s));
    CHECK(s.advance_to(14));
    auto report = std::get<CpuReport>(future.get());
    const auto& read = report.records.at(1);
    CHECK(read.planned==12 && read.decision==14 && !read.started);
    CHECK(read.issue && read.issue->code==Error::NotVisible);
}

void errors() {
    Graph g{"fail",{source("A","one",0,10),after("B","A","two",0,10),
                    source("C","one",1,10),source("D","one",2,10)}};
    auto p = bind_all(g);
    p.callbacks["A"] = [](const CpuCall&) -> int { throw std::runtime_error("test"); };
    p.callbacks["C"] = [](const CpuCall&) { return std::any{}; };
    auto plan = std::get<Plan>(compile(g));
    LocalScheduler s(g,plan,p,CpuClock::Manual);
    auto f = launch(s);
    CHECK(s.wait_terminal("A",2s));
    CHECK(s.advance_to(10) && s.wait_terminal("C",2s) && s.wait_terminal("B",2s));
    CHECK(s.advance_to(20));
    auto report = std::get<CpuReport>(f.get());
    const auto& r = report.records;
    CHECK(r[0].issue->code==Error::CallbackFailed);
    CHECK(r[1].issue->code==Error::MissingInput);
    CHECK(r[2].issue->code==Error::CallbackFailed);
    CHECK(r[3].outcome==CpuOutcome::Completed && r[3].released==3);
    LocalScheduler late(g,plan,p,CpuClock::Manual);
    CHECK(late.advance_to(30));
    const auto missed = std::get<CpuReport>(late.run());
    for (const auto& event : missed.records) {
        CHECK(!event.started && event.issue->code==Error::MissedSlot);
    }
}
}  // namespace

int main() {
    admission();
    for (Time x : {53,72,73}) timing(x);
    drain(false);
    drain(true);
    delayed_dispatch();
    errors();
}
