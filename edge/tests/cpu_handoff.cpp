#include "andormu/edge/cpu.hpp"
#include "check.hpp"
#include "fixtures.hpp"

#include <condition_variable>
#include <future>
#include <mutex>

using namespace andormu::edge;
using namespace std::chrono_literals;

int main() {
    constexpr unsigned lanes = 8, rounds = 64;
    const auto id = [](unsigned lane,unsigned tick) {
        return std::to_string(lane)+"/"+std::to_string(tick);
    };
    std::mutex barrier;
    std::condition_variable changed;
    unsigned entered = 0, alerts = 0, released = 0;
    Graph graph{"handoff",{}};
    CpuProgram program;
    for (unsigned lane=0; lane<lanes; ++lane) {
        auto name = std::to_string(lane);
        program.cpu_lanes.insert(name);
        for (unsigned tick=0; tick<rounds; ++tick) {
            auto task = fixtures::source(id(lane,tick),name,tick,5,10*tick+9);
            task.release = 10*tick;
            graph.tasks.push_back(task);
            program.callbacks[task.id] = [&,tick](const CpuCall& call) {
                std::unique_lock lock(barrier);
                CHECK(!call.epoch && call.slot.sequence==tick+1 && released==tick);
                ++entered;
                changed.notify_all();
                CHECK(changed.wait_for(lock,3s,[&]{return released>tick;}));
                return tick;
            };
        }
    }
    LocalScheduler scheduler(graph,std::get<Plan>(compile(graph)),std::move(program),CpuClock::Manual);
    CpuHooks hooks;
    hooks.timing = [&](const TimingEvent& e) {
        std::lock_guard lock(barrier);
        CHECK(e.constraint==TimingLimit::Budget && e.in_flight && e.output==TimingOutput::Pending);
        CHECK(e.limit==10*released+5 && e.observed==e.limit+1);
        ++alerts;
        changed.notify_all();
    };
    auto result = std::async(std::launch::async,[&]{return scheduler.run(hooks);});
    // Concurrent API waiters must not steal the dispatcher's completion wakeup.
    auto other = std::async(std::launch::async,[&] {
        for (unsigned i=0; i<rounds; ++i) CHECK(scheduler.wait_terminal(id(lanes-1,i),3s));
    });
    for (unsigned tick=0; tick<rounds; ++tick) {
        CHECK(scheduler.advance_to(10*tick));
        {
            std::unique_lock lock(barrier);
            CHECK(changed.wait_for(lock,3s,[&]{return entered==lanes*(tick+1);}));
            CHECK(scheduler.advance_to(10*tick+6));
            CHECK(changed.wait_for(lock,3s,[&]{return alerts==entered;}));
            ++released;
        }
        changed.notify_all();
        for (unsigned lane=0; lane<lanes; ++lane)
            CHECK(scheduler.wait_terminal(id(lane,tick),3s));
    }
    other.get();
    const auto report = std::get<CpuReport>(result.get());
    CHECK(report.records.size()==lanes*rounds);
    for (const auto& r : report.records) {
        CHECK(r.outcome==CpuOutcome::Completed && r.released==r.sequence && r.overrun);
        CHECK(r.started==r.planned && r.finished==r.planned+6);
        CHECK(std::any_cast<unsigned>(*r.output)==r.sequence-1);
    }
}
