#include "andormu/edge/cpu.hpp"
#include "andormu/edge/simulator.hpp"
#include "andormu/edge/validator.hpp"
#include <algorithm>
#include <limits>
#include "check.hpp"
#include "fixtures.hpp"

#include <future>

using namespace andormu::edge;
using namespace fixtures;
using namespace std::chrono_literals;

namespace {
void minimum_execution(Time at) {
    Graph graph{"entry",{source("work","lane",0,10,30)}};
    auto& task = graph.tasks.front();
    task.min_execution_us = 11;
    CHECK(failed(compile(graph),Error::InvalidTime));
    task.min_execution_us = 4;
    task.timeout[TimingLimit::Start] = TimeoutAction::Stop;
    CpuProgram program;
    program.cpu_lanes.insert("lane");
    program.callbacks["work"] = [&](const CpuCall& call) {
        CHECK(at==6 && call.started_us==6 && call.budget_at_start_us()==4);
        CHECK(!call.remaining_budget_us());
        return 7;
    };
    LocalScheduler engine(graph,std::get<Plan>(compile(graph)),program,CpuClock::Manual);
    CHECK(engine.advance_to(at));
    std::vector<TimingEvent> events;
    CpuHooks hooks;
    hooks.timing = [&](const TimingEvent& e){events.push_back(e);};
    const auto report = std::get<CpuReport>(engine.run(hooks));
    const auto& r = report.records.front();
    if (at==6) {
        CHECK(r.output && events.empty() && !report.timing_stopped);
    } else {
        CHECK(!r.dispatched && !r.output && r.issue->code==Error::MissedSlot);
        CHECK(report.timing_stopped && events.size()==1 && events[0].constraint==TimingLimit::Start);
        CHECK(events[0].limit==7 && events[0].observed==at && !events[0].in_flight);
    }
}

void policy(TimeoutAction action, bool observe) {
    Graph g{"policy",{source("work","worker",0,5,30),source("optional","stats",0,5,30),
                     source("required","main",0,5,30)}};
    g.tasks[0].timeout[TimingLimit::Budget] = action;
    g.tasks[1].timeout.skip_on_degrade = true;
    g.tasks[1].release = g.tasks[2].release = 10;
    const auto plan = std::get<Plan>(compile(g));
    CpuProgram program;
    program.cpu_lanes = {"worker","stats","main"};
    LocalScheduler* scheduler = nullptr;
    program.callbacks["work"] = [&](const CpuCall&) {
        CHECK(scheduler->advance_to(6));
        return 7;
    };
    program.callbacks["optional"] = program.callbacks["required"] = [](const CpuCall&){return 1;};
    LocalScheduler engine(g,plan,program,CpuClock::Manual);
    scheduler = &engine;
    CpuHooks hooks;
    std::vector<TimingEvent> events;
    if (observe) hooks.timing = [&](const TimingEvent& e){events.push_back(e);};
    hooks.terminal = [&](const CpuRecord& r) {
        if (r.task=="work" && action!=TimeoutAction::Stop) CHECK(engine.advance_to(10));
        return true;
    };
    const auto report = std::get<CpuReport>(engine.run(hooks));
    CHECK(report.degraded==(action==TimeoutAction::Degrade));
    CHECK(report.timing_stopped==(action==TimeoutAction::Stop));
    CHECK(!!report.records[0].output==(action==TimeoutAction::Warn));
    if (action!=TimeoutAction::Warn) CHECK(report.records[0].issue->code==Error::Budget);
    CHECK((report.records[1].outcome==CpuOutcome::Cancelled)==(report.degraded || report.timing_stopped));
    CHECK((report.records[2].outcome==CpuOutcome::Cancelled)==report.timing_stopped);
    CHECK(events.size()==(observe ? 1u : 0u));
    if (observe) {
        CHECK(events[0].action==action && events[0].constraint==TimingLimit::Budget);
        if (action!=TimeoutAction::Warn) CHECK(events[0].output==TimingOutput::Suppressed);
    }
    // A crossing at 6 must affect admission at 10 even with no finish until 20.
    const auto trace = std::get<Trace>(simulate(plan,{{"work",20}}));
    for (const auto& r : trace) {
        if (r.phase==Phase::Started) continue;
        if (r.task=="work") CHECK((r.phase==Phase::Completed)==(action==TimeoutAction::Warn));
        else CHECK((r.phase==Phase::Cancelled)==(report.timing_stopped ||
                                                (report.degraded && r.task=="optional")));
    }
}

void chain() {
    Graph graph{"chain",{source("sensor","a",0,2),after("process","sensor","b",0,2),
                          after("out","process","c",0,2),source("fast","d",0,1)}};
    auto& out = graph.tasks[2];
    graph.tasks.front().source->sampled = graph.tasks.front().release = 10;
    graph.tasks.back().source->sampled = graph.tasks.back().release = 12;
    out.inputs.push_back({"new","fast","data",0,{},{}});
    out.end_to_end_us = 7;
    const auto plan = std::get<Plan>(compile(graph));
    CHECK(!validate(graph,plan));
    auto slots = plan.slots();
    CHECK(slots.back().task.id=="out" && slots.back().end_to_end_deadline==17);
    const auto sensor = std::find_if(slots.begin(),slots.end(),
        [](const Slot& s){return s.task.id=="sensor";});
    CHECK(slots.back().latest_start==15 && sensor!=slots.end() && sensor->latest_start==11);
    slots.back().end_to_end_deadline = 19;
    CHECK(validate_slots(graph,plan.revision(),plan.boundary(),slots)->code==Error::PlanMismatch);
    auto run = [&](Time duration){ return std::get<Trace>(simulate(plan,{{"out",duration}})).back(); };
    CHECK(run(3).phase==Phase::Completed && run(4).issue->code==Error::EndToEnd);
    out.end_to_end_us = 5;
    CHECK(failed(compile(graph),Error::EndToEnd));
    out.end_to_end_us = 0;
    CHECK(failed(compile(graph),Error::InvalidTime));
    out.end_to_end_us = std::numeric_limits<Time>::max();
    CHECK(failed(compile(graph),Error::Overflow));
}

void blocked(CpuClock clock) {
    // A worker cannot finish until the scheduler reports the hard deadline.
    // There are no other commands or completions to wake the dispatcher.
    Graph graph{"timer",{source("work","cpu",0,50000,100000)}};
    graph.tasks.front().end_to_end_us = 75000;
    CpuProgram program;
    program.cpu_lanes.insert("cpu");
    std::promise<void> entered, release;
    auto started = entered.get_future();
    auto gate = release.get_future();
    program.callbacks["work"] = [&](const CpuCall& call){
        CHECK(call.budget_at_start_us()>0);
        if (clock==CpuClock::Steady) CHECK(call.remaining_budget_us().value()<=call.budget_at_start_us());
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
                CHECK(engine.advance_to(75001));
            }
        } else if (e.constraint==TimingLimit::EndToEnd) {
            CHECK(e.limit==75000 && e.output==TimingOutput::Suppressed);
            if (clock==CpuClock::Manual) CHECK(engine.advance_to(100001));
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
    CHECK(events.size()==3 && events.front().constraint==TimingLimit::Budget);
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
    chain();
    minimum_execution(6);
    minimum_execution(7);
    for (auto action : {TimeoutAction::Warn,TimeoutAction::Drop,TimeoutAction::Degrade,TimeoutAction::Stop})
        for (bool observe : {true,false}) policy(action,observe);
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
