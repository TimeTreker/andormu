#include "andormu/edge/cpu.hpp"
#include "andormu/edge/validator.hpp"
#include "check.hpp"
#include "../src/cpu_schedule.hpp"
#include "fixtures.hpp"

#include <pthread.h>
#include <sched.h>
#include <sys/prctl.h>
#include <sys/resource.h>
#include <fstream>
#include <future>
#include <thread>

using namespace andormu::edge;
using namespace std::chrono_literals;

namespace {
void static_capacity() {
    Graph g{"peak",{fixtures::source("a","left",0,10),fixtures::source("b","right",0,5)}};
    g.tasks[1].release = 9;
    auto plan = std::get<Plan>(compile(g));
    auto conflict = [&](Error code) {
        CHECK(failed(compile(g),code));
        CHECK(validate_slots(g,plan.revision(),plan.boundary(),plan.slots())->code==code);
    };
    g.cpu.admission = CpuAdmission{1,0};
    conflict(Error::Capacity);
    g.cpu.admission = CpuAdmission{2,0};
    g.cpu.workers["left"] = g.cpu.workers["right"] = ThreadSchedule{0};
    conflict(Error::ResourceConflict);
    g.tasks[1].release = 10;
    g.cpu.admission = CpuAdmission{1,0};
    plan = std::get<Plan>(compile(g));
    CHECK(!validate(g,plan)); // The CPU and the permit can be reused at exactly 10.
    g.cpu.dispatcher = ThreadSchedule{0};
    conflict(Error::ResourceConflict);
}

void overload(int cpu,bool pin) {
    Graph g{"overload",{fixtures::source("a","left",0,80000,1000000),
                        fixtures::source("b","right",0,80000,1000000),
                        fixtures::source("c","right",1,80000,1000000)}};
    g.tasks[1].release = 100000;
    g.tasks[2].release = 250000;
    g.cpu.admission = CpuAdmission{pin ? 2 : 1,0};
    if (pin) g.cpu.workers["left"] = g.cpu.workers["right"] = ThreadSchedule{cpu};
    CpuProgram program;
    program.cpu_lanes = {"left","right"};
    std::promise<void> release;
    auto gate = release.get_future();
    program.callbacks["a"] = [&](const CpuCall&) {
        CHECK(gate.wait_for(2s)==std::future_status::ready);
        return 1;
    };
    program.callbacks["b"] = [](const CpuCall&){CHECK(false); return 2;};
    program.callbacks["c"] = [](const CpuCall&){return 3;};
    LocalScheduler scheduler(g,std::get<Plan>(compile(g)),program);
    auto result = std::async(std::launch::async,[&]{return scheduler.run();});
    CHECK(scheduler.wait_terminal("b",2s));
    release.set_value();
    auto report = std::get<CpuReport>(result.get());
    CHECK(report.records[0].overrun && report.peak_in_flight==1);
    const auto& b = report.records[1];
    CHECK(b.outcome==CpuOutcome::Rejected && b.issue->code==Error::Capacity);
    CHECK(!b.dispatched && !b.started && !b.output && b.released==1);
    CHECK(report.records[2].output && report.records[2].released==2);
}

cpu_set_t affinity() {
    cpu_set_t mask{};
    CHECK(!pthread_getaffinity_np(pthread_self(),sizeof(mask),&mask));
    return mask;
}

void check_thread(int cpu) {
    auto mask = affinity();
    CHECK(CPU_COUNT(&mask)==1 && CPU_ISSET(static_cast<std::size_t>(cpu),&mask));
    int policy;
    sched_param p{};
    CHECK(!pthread_getschedparam(pthread_self(),&policy,&p));
    CHECK(policy==SCHED_OTHER && p.sched_priority==0);
}

bool unprivileged() {
    rlimit limit{};
    if (getrlimit(RLIMIT_RTPRIO,&limit)!=0 || limit.rlim_cur || sched_getscheduler(0)!=SCHED_OTHER)
        return false;
    std::ifstream status("/proc/self/status");
    std::string key;
    while (status>>key) {
        if (key=="CapEff:") {
            unsigned long long caps = 0;
            return (status>>std::hex>>caps) && !caps;
        }
        std::getline(status,key);
    }
    return false;
}
}

int main() {
    auto original = affinity();
    const auto slack = prctl(PR_GET_TIMERSLACK,0UL,0UL,0UL,0UL);
    const auto caller = std::this_thread::get_id();
    const auto original_slice = detail::fair_slice_ns();
    int first = -1, last = -1, excluded = -1;
    for (int i=0; i<CPU_SETSIZE; ++i) {
        if (CPU_ISSET(static_cast<std::size_t>(i),&original)) {
            if (first<0) first = i;
            last = i;
        } else excluded = i;
    }
    CHECK(first>=0 && slack>0);
    static_capacity();
    overload(first,false);
    if (first!=last) overload(first,true);
    Graph graph{"pinned",{fixtures::source("input","io",0,10000,1000000)}};
    graph.cpu.dispatcher = ThreadSchedule{first};
    graph.cpu.workers["io"] = ThreadSchedule{last};
    graph.cpu.timer_slack_ns = 1;
    bool armed = false, called = false;
    CpuProgram program;
    program.cpu_lanes.insert("io");
    program.callbacks["input"] = [&](const CpuCall&) {
        CHECK(armed);
        check_thread(last);
        if (const auto slice = graph.cpu.workers.at("io").fair_slice_us)
            CHECK(detail::fair_slice_ns()==*slice*1000);
        called = true;
        return 1;
    };
    CpuHooks hooks;
    hooks.arm = [&] {
        CHECK(caller!=std::this_thread::get_id());
        check_thread(first);
        if (const auto slice = graph.cpu.dispatcher->fair_slice_us)
            CHECK(detail::fair_slice_ns()==*slice*1000);
        CHECK(prctl(PR_GET_TIMERSLACK,0UL,0UL,0UL,0UL)==1);
        armed = true;
        return std::chrono::steady_clock::now();
    };
    auto run = [&](CpuClock clock=CpuClock::Steady) {
        armed = called = false;
        LocalScheduler scheduler(graph,std::get<Plan>(compile(graph)),program,clock);
        auto result = scheduler.run(clock==CpuClock::Manual ? CpuHooks{} : hooks);
        auto restored = affinity();
        CHECK(CPU_EQUAL(&original,&restored));
        CHECK(detail::fair_slice_ns()==original_slice);
        CHECK(prctl(PR_GET_TIMERSLACK,0UL,0UL,0UL,0UL)==slack);
        return result;
    };
    CHECK(std::holds_alternative<CpuReport>(run()) && armed && called);
    CHECK(failed(run(CpuClock::Manual),Error::InvalidProgram) && !armed && !called);
    const auto valid = graph.cpu;
    for (const int level : {-21,-20,-1,0,1}) {
        auto request = *valid.dispatcher;
        request.rtkit_nice = level;
        CHECK(request.valid()==(level>=-20 && level<0));
        request.policy = CpuPolicy::Fifo;
        request.priority = 1;
        CHECK(!request.valid());
    }
#ifndef ANDORMU_EDGE_RTKIT
    // Never contact the system bus during unattended tests.
    const ThreadSchedule rr{{},CpuPolicy::RealtimeKitRoundRobin,1};
    graph.cpu.workers.at("io") = rr;
    CHECK(failed(run(),Error::WorkerUnavailable) && !armed && !called);
    graph.cpu = valid;
    graph.cpu.dispatcher = rr;
    CHECK(failed(run(),Error::WorkerUnavailable) && !armed && !called);
    graph.cpu = valid;
    graph.cpu.workers.at("io").rtkit_nice = -10;
    CHECK(failed(run(),Error::WorkerUnavailable) && !armed && !called);
    graph.cpu = valid;
    graph.cpu.dispatcher->rtkit_nice = -10;
    CHECK(failed(run(),Error::WorkerUnavailable) && !armed && !called);
    graph.cpu = valid;
#endif
    graph.cpu.dispatcher->fair_slice_us = 100;
    graph.cpu.workers.at("io").fair_slice_us = 200;
    const bool supported = std::async(std::launch::async,[] {
        return detail::set_fair_slice(100) && detail::fair_slice_ns()==100000 &&
               detail::set_fair_slice(200) && detail::fair_slice_ns()==200000;
    }).get();
    auto result = run();
    if (supported) CHECK(std::holds_alternative<CpuReport>(result) && armed && called);
    else CHECK(failed(result,Error::WorkerUnavailable) && !armed && !called);
    if (excluded>=0) {
        graph.cpu.workers.at("io").cpu = excluded;
        CHECK(failed(run(),Error::WorkerUnavailable) && !armed && !called);
    }
    graph.cpu = valid;
    if (CPU_COUNT(&original)<1024) {
        graph.cpu = {};
        graph.cpu.admission = CpuAdmission{1,CPU_COUNT(&original)};
        CHECK(failed(run(),Error::Capacity) && !armed && !called);
        graph.cpu = valid;
    }
    if (excluded>=0) {
        graph.cpu.workers.at("io").cpu = excluded;
        CHECK(failed(run(),Error::WorkerUnavailable) && !armed && !called);
        graph.cpu = valid;
        graph.cpu.dispatcher->cpu = excluded;
        CHECK(failed(run(),Error::WorkerUnavailable) && !armed && !called);
    }
    if (unprivileged()) {
        graph.cpu = valid;
        graph.cpu.workers.at("io") = ThreadSchedule{{},CpuPolicy::Fifo,1};
        CHECK(failed(run(),Error::WorkerUnavailable) && !armed && !called);
        graph.cpu = valid;
        graph.cpu.dispatcher = ThreadSchedule{{},CpuPolicy::RoundRobin,1};
        CHECK(failed(run(),Error::WorkerUnavailable) && !armed && !called);
    }
}
