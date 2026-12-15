#include "andormu/edge/cpu.hpp"
#include "andormu/edge/simulator.hpp"
#include "check.hpp"
#include "fixtures.hpp"

#include <future>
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
}
