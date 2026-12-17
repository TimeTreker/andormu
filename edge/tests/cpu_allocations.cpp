#include "andormu/edge/cpu.hpp"
#include "fixtures.hpp"
#include "check.hpp"

#include <atomic>
#include <cstdlib>
#include <new>
#include <thread>

using namespace andormu::edge;

namespace {
// This executable alone intercepts ordinary C++ allocations. No probe in the
// production library, and no replacement of the platform's aligned allocator.
std::atomic<bool> counting{false};
std::atomic<std::size_t> allocations{0};
const auto caller = std::this_thread::get_id();
std::atomic<bool> fail_worker{false};
}

void* operator new(std::size_t size) {
    if (fail_worker.load(std::memory_order_relaxed) && std::this_thread::get_id()!=caller &&
        fail_worker.exchange(false)) throw std::bad_alloc();
    if (counting.load(std::memory_order_relaxed))
        allocations.fetch_add(1,std::memory_order_relaxed);
    if (auto* p = std::malloc(size ? size : 1)) return p;
    throw std::bad_alloc();
}
void* operator new[](std::size_t n) { return ::operator new(n); }
void operator delete(void* p) noexcept { std::free(p); }
void operator delete[](void* p) noexcept { std::free(p); }
void operator delete(void* p,std::size_t) noexcept { std::free(p); }
void operator delete[](void* p,std::size_t) noexcept { std::free(p); }

int main() {
    const std::string left = "long_left_source_identifier", right = "long_right_source_identifier";
    const std::string port = "port_with_a_long_identifier";
    Graph graph{"allocations",{fixtures::source(left,"left",0,100000,500000),
                               fixtures::source(right,"right",0,100000,500000),
                               fixtures::after("merge",left,"left",1,100000,500000)}};
    graph.tasks[2].inputs.push_back({port,right,"data",0,{},{}});
    CpuValue retained;
    auto run = [&](bool observed, Time lead, std::optional<AdaptiveWait> wait = {}) {
        graph.cpu.adaptive_wait = wait;
        auto plan = std::get<Plan>(compile(graph));
        CpuProgram program;
        program.wake_ahead_us = lead;
        program.cpu_lanes = {"left","right"};
        program.callbacks[left] = [](const CpuCall&){return 17;};
        program.callbacks[right] = [](const CpuCall&){return 25;};
        program.callbacks["merge"] = [&](const CpuCall& c) {
            retained = c.inputs.at(port);
            return std::any_cast<int>(*c.inputs.at("in"))+std::any_cast<int>(*retained);
        };
        LocalScheduler scheduler(graph,std::move(plan),std::move(program));
        CpuHooks hooks;
        hooks.arm = [] {
            counting.store(true);
            return std::chrono::steady_clock::now();
        };
        if (observed) hooks.timing = [](const TimingEvent&){CHECK(false);};
        auto report = std::get<CpuReport>(scheduler.run(hooks));
        counting.store(false);
        CHECK(report.records.size()==3);
        for (const auto& record : report.records) CHECK(record.outcome==CpuOutcome::Completed);
        CHECK(std::any_cast<int>(*report.records.back().output)==42);
    };
    run(true,0);    // observed, queued receipts
    run(false,0);   // local retirement, blocking waits
    run(false,500);
    run(false,0,AdaptiveWait{200,500,2});
    run(false,0,AdaptiveWait{200,500,1,{},{},PollPolicy::FairShare});
    for (bool observed : {false,true})
        run(observed,0,AdaptiveWait{200,500,2,{},WakePressure{1,1,1,0,300,300}});
    run(false,0,AdaptiveWait{300,500,2,WorkerLead{100,200}});
    run(false,0,AdaptiveWait{80,250,0});
    graph.cpu.adaptive_wait.reset();
    CHECK(retained && std::any_cast<int>(*retained)==25);
    std::cout << "ordinary allocations from arm through join: " << allocations.load() << '\n';
    CHECK(allocations.load()==0);

    // One lane cannot prepare its output owners. No arm or callback is
    // allowed, and startup must join every other lane before propagating.
    auto plan = std::get<Plan>(compile(graph));
    CpuProgram p;
    p.cpu_lanes = {"left","right"};
    for (const auto& t : graph.tasks)
        p.callbacks[t.id] = [](const CpuCall&){CHECK(false); return 0;};
    CpuHooks hooks;
    hooks.arm = []{CHECK(false); return std::chrono::steady_clock::now();};
    LocalScheduler denied(graph,plan,p);
    fail_worker = true;
    try {
        (void)denied.run(hooks);
        CHECK(false);
    } catch (const std::bad_alloc&) {
        CHECK(!fail_worker);
    }
    CHECK(failed(denied.run(),Error::InvalidProgram));
}
