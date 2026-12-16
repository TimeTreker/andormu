#include "andormu/edge/cpu.hpp"
#include "check.hpp"
#include "fixtures.hpp"

#include <pthread.h>
#include <sched.h>
#include <sys/prctl.h>
#include <sys/resource.h>
#include <fstream>
#include <thread>

using namespace andormu::edge;

namespace {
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
    int first = -1, last = -1, excluded = -1;
    for (int i=0; i<CPU_SETSIZE; ++i) {
        if (CPU_ISSET(static_cast<std::size_t>(i),&original)) {
            if (first<0) first = i;
            last = i;
        } else excluded = i;
    }
    CHECK(first>=0 && slack>0);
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
        called = true;
        return 1;
    };
    CpuHooks hooks;
    hooks.arm = [&] {
        CHECK(caller!=std::this_thread::get_id());
        check_thread(first);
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
        CHECK(prctl(PR_GET_TIMERSLACK,0UL,0UL,0UL,0UL)==slack);
        return result;
    };
    CHECK(std::holds_alternative<CpuReport>(run()) && armed && called);
    CHECK(failed(run(CpuClock::Manual),Error::InvalidProgram) && !armed && !called);
    const auto valid = graph.cpu;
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
