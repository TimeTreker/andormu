#include "andormu/edge/cpu.hpp"
#include "check.hpp"
#include "fixtures.hpp"

#include <atomic>
#include <future>
#include <thread>

using namespace andormu::edge;
using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;

namespace {
void simultaneous(unsigned width,Time lead) {
    Graph graph{"groups",{}};
    CpuProgram program;
    program.wake_ahead_us = lead;
    std::atomic<unsigned> calls{0};
    std::promise<void> entered;
    auto barrier = entered.get_future().share();
    for (unsigned i=0; i<width; ++i) {
        const auto lane = std::to_string(i);
        program.cpu_lanes.insert(lane);
        auto first = fixtures::source("a"+lane,lane,0,40000,90000);
        first.release = 10000;
        auto second = fixtures::after("b"+lane,first.id,lane,1,50000,200000);
        second.release = 100000;
        graph.tasks.push_back(first);
        graph.tasks.push_back(second);
        program.callbacks[first.id] = [&,i](const CpuCall& call) {
            CHECK(call.epoch && Clock::now()>=*call.epoch+10ms && i!=0);
            if (++calls==width-1) entered.set_value();
            CHECK(barrier.wait_for(2s)==std::future_status::ready);
            return i;
        };
        program.callbacks[second.id] = [&,i](const CpuCall& call) {
            CHECK(call.epoch && Clock::now()>=*call.epoch+100ms && i!=0);
            CHECK(std::any_cast<unsigned>(*call.inputs.at("in"))==i);
            ++calls;
            return i;
        };
    }
    LocalScheduler scheduler(graph,std::get<Plan>(compile(graph)),program);
    CHECK(scheduler.cancel("a0"));
    const auto result = std::get<CpuReport>(scheduler.run());
    CHECK(result.records.size()==width*2 && calls==2*(width-1));
    Time last = 0;
    for (const auto& r : result.records) {
        CHECK(r.decision>=r.planned && r.decision>=last && r.sequence==r.released);
        last = r.decision;
        if (r.task=="a0") CHECK(r.outcome==CpuOutcome::Cancelled && !r.dispatched);
        else if (r.task=="b0") CHECK(!r.started && r.issue->code==Error::MissingInput);
        else CHECK(r.outcome==CpuOutcome::Completed && r.started && *r.started>=r.planned);
    }
}

void stop_waiters() {
    Graph g{"stop",{fixtures::source("a","A",0,10000,70000000),
                    fixtures::source("b","B",0,10000,70000000)}};
    g.tasks[0].release = g.tasks[1].release = 65000000;
    CpuProgram p;
    p.cpu_lanes = {"A","B"};
    p.callbacks["a"] = p.callbacks["b"] = [](const CpuCall&){CHECK(false); return 0;};
    LocalScheduler scheduler(g,std::get<Plan>(compile(g)),p);
    std::promise<void> armed;
    CpuHooks hooks;
    hooks.arm = [&]{armed.set_value(); return Clock::now();};
    auto run = std::async(std::launch::async,[&]{return scheduler.run(hooks);});
    CHECK(armed.get_future().wait_for(2s)==std::future_status::ready);
    scheduler.request_stop();
    CHECK(run.wait_for(2s)==std::future_status::ready);
    const auto report = std::get<CpuReport>(run.get());
    for (const auto& r : report.records) CHECK(!r.dispatched && r.outcome==CpuOutcome::Cancelled);
}

void revoke() {
    Graph g{"lease",{fixtures::source("a","A",0,50000,100000),
                     fixtures::source("b","B",0,50000,100000)}};
    CpuProgram p;
    p.cpu_lanes = {"A","B"};
    p.callbacks["a"] = [](const CpuCall&){return 1;};
    p.callbacks["b"] = [](const CpuCall&){CHECK(false); return 0;};
    unsigned checks = 0;
    CpuHooks hooks;
    hooks.supervise = [&]() -> std::optional<Clock::time_point> {
        if (++checks==1) return Clock::now()+1s;
        return {};
    };
    const auto r = std::get<CpuReport>(LocalScheduler(g,std::get<Plan>(compile(g)),p).run(hooks));
    CHECK(r.supervision_stopped && r.records[0].outcome==CpuOutcome::Completed);
    CHECK(r.records[1].outcome==CpuOutcome::Cancelled && !r.records[1].dispatched);
}
}  // namespace

int main() {
    simultaneous(8,0);
    simultaneous(8,500);
    simultaneous(9,0);
    stop_waiters();
    revoke();
}
