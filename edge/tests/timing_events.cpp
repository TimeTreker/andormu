#include "andormu/edge/cpu.hpp"
#include "check.hpp"
#include "fixtures.hpp"

#include <future>

using namespace andormu::edge;
using namespace fixtures;
using namespace std::chrono_literals;

namespace {
void blocked(CpuClock clock) {
    // A worker cannot finish until the scheduler reports the hard deadline.
    // There are no other commands or completions to wake the dispatcher.
    Graph graph{"timer",{source("work","cpu",0,50000,100000)}};
    CpuProgram program;
    program.cpu_lanes.insert("cpu");
    std::promise<void> entered, release;
    auto started = entered.get_future();
    auto gate = release.get_future();
    program.callbacks["work"] = [&](const CpuCall&){
        entered.set_value();
        CHECK(gate.wait_for(3s)==std::future_status::ready);
        return 7;
    };
    LocalScheduler engine(graph,std::get<Plan>(compile(graph)),program,clock);
    std::vector<TimingEvent> events;
    CpuHooks hooks;
    hooks.timing = [&](const TimingEvent& e) {
        events.push_back(e);
        CHECK(e.task=="work" && e.lane=="cpu" && e.port.empty());
        CHECK(e.in_flight && e.observed>e.limit);
        CHECK(!engine.cancel("work")); // Observer is outside the scheduler lock.
        if (e.constraint==TimingLimit::Budget) {
            CHECK(e.limit==50000);
            if (clock==CpuClock::Manual) {
                CHECK(e.observed==50001 && e.output==TimingOutput::Pending);
                CHECK(engine.advance_to(100001));
            }
        } else {
            CHECK(e.constraint==TimingLimit::Deadline && e.limit==100000);
            CHECK(e.output==TimingOutput::Suppressed);
            release.set_value();
        }
    };
    auto result = std::async(std::launch::async,[&]{return engine.run(hooks);});
    CHECK(started.wait_for(2s)==std::future_status::ready);
    if (clock==CpuClock::Manual) CHECK(engine.advance_to(50001));
    auto report = std::get<CpuReport>(result.get());
    CHECK(events.size()==2 && events.front().constraint==TimingLimit::Budget);
    CHECK(report.records.front().outcome==CpuOutcome::Expired);
    CHECK(!report.records.front().output && report.records.front().overrun);
}

void cutoff(Time finish) {
    auto graph = timed();
    // Freeze later than the producer deadline so the test does not race a
    // still-active worker with a same-timestamp consumer.
    graph.tasks[1].release = 90;
    CpuProgram program;
    program.cpu_lanes = {"p","ctrl"};
    std::promise<void> entered, release;
    auto started = entered.get_future();
    auto gate = release.get_future();
    program.callbacks["plan"] = [&](const CpuCall&) {
        entered.set_value();
        CHECK(gate.wait_for(2s)==std::future_status::ready);
        return 21;
    };
    program.callbacks["control"] = [](const CpuCall&){return 42;};
    LocalScheduler engine(graph,std::get<Plan>(compile(graph)),program,CpuClock::Manual);
    std::vector<TimingEvent> events;
    CpuHooks hooks;
    hooks.timing = [&](const TimingEvent& e){events.push_back(e);};
    CHECK(engine.advance_to(40));
    auto run = std::async(std::launch::async,[&]{return engine.run(hooks);});
    CHECK(started.wait_for(2s)==std::future_status::ready);
    CHECK(engine.advance_to(finish));
    release.set_value();
    CHECK(engine.wait_terminal("plan",2s) && engine.advance_to(90));
    auto result = std::get<CpuReport>(run.get());
    CHECK(result.records[0].outcome==CpuOutcome::Completed);
    if (finish==72) {
        CHECK(events.empty() && result.records[1].output);
    } else {
        CHECK(events.size()==2 && !result.records[1].output);
        CHECK(events[0].constraint==TimingLimit::Budget && events[0].observed==finish);
        CHECK(events[1].constraint==TimingLimit::Cutoff && events[1].task=="control");
        CHECK(events[1].port=="in" && events[1].limit==75 && events[1].observed==finish+2);
        CHECK(events[1].output==TimingOutput::Suppressed);
    }
}
}  // namespace

int main() {
    blocked(CpuClock::Manual);
    blocked(CpuClock::Steady);
    cutoff(72);
    cutoff(73);
    cutoff(80); // Completion exactly at the deadline publishes, registration is late.
    Graph graph{"miss",{source("tick","lane",0,5,10)}};
    CpuProgram program;
    program.cpu_lanes.insert("lane");
    program.callbacks["tick"] = [](const CpuCall&){CHECK(false); return 0;};
    LocalScheduler engine(graph,std::get<Plan>(compile(graph)),program,CpuClock::Manual);
    CHECK(engine.advance_to(5));
    std::vector<TimingEvent> events;
    CpuHooks hooks;
    hooks.timing = [&](const TimingEvent& e){events.push_back(e);};
    auto report = std::get<CpuReport>(engine.run(hooks));
    CHECK(report.records.front().issue->code==Error::MissedSlot && events.size()==1);
    CHECK(events.front().constraint==TimingLimit::Start && !events.front().in_flight);
    CHECK(events.front().observed==5 && events.front().limit==5);
}
