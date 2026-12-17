#include "andormu/edge/rolling.hpp"
#include "check.hpp"
#include <limits>
#include <thread>
#include <stdexcept>

using namespace andormu::edge;
using namespace std::chrono_literals;
namespace {
using Clock = std::chrono::steady_clock;
constexpr Time span = 50000;
TemplateGraph sources() {
    return {"ticks",{{"sample","io",span,0,30000,45000,"reading",SourceClock{1,2},{}}}};
}
RollingHooks integers() {
    RollingHooks hooks;
    hooks.bind = [](const Task&){return [](const CpuCall& c){return c.slot.task.release;};};
    return hooks;
}

void lagged_history() {
    auto graph = sources();
    graph.tasks.push_back({"use","reader",span,0,30000,45000,"answer",{},
                           {{{"in","sample","reading",0,{},{}},2}},{},2});
    std::thread::id source;
    std::optional<Clock::time_point> first;
    std::weak_ptr<const std::any> old;
    Time retired = 0;
    auto hooks = integers();
    hooks.bind = [&](const Task& t) -> CpuCallback {
        if (t.lane=="reader") return [](const CpuCall& c) {
            CHECK(c.slot.task.release!=3*span);
            CHECK(c.snapshot.origin.sampled==c.slot.task.release-2*span);
            return std::any_cast<Time>(*c.inputs.at("in"));
        };
        return [&](const CpuCall& c)->std::any {
            if (!first) {
                first = c.epoch;
                source = std::this_thread::get_id();
            }
            CHECK(c.epoch==*first+std::chrono::microseconds(c.boundary_us));
            CHECK(source==std::this_thread::get_id());
            if (c.slot.task.id=="sample/1") return {};
            return c.slot.task.release;
        };
    };
    hooks.retired = [&](const Plan& plan,const CpuReport& report) {
        CHECK(plan.boundary().at==retired*span);
        for (const auto& r : report.records) {
            if (r.task=="sample/0") old = r.output;
            if (r.task=="use/3") {
                CHECK(!r.started && !r.output && r.issue && r.issue->code==Error::MissingInput);
            } else if (r.lane=="reader") {
                CHECK(r.output && std::any_cast<Time>(*r.output)==(retired-2)*span);
            }
        }
        if (retired==2) CHECK(!old.expired());
        if (retired==4) CHECK(old.expired());
        ++retired;
        return true;
    };
    hooks.stop = [&]{return retired==6;};
    auto summary = std::get<RollingReport>(run_rolling(graph,{span,0,2},hooks));
    CHECK(summary.requested_stop && summary.windows==6 && summary.tasks==10);
    CHECK(summary.peak_history==2 && summary.completed==8 && !summary.timing_pass());
    CHECK(failed(run_rolling(graph,{span,2,1},integers()),Error::Capacity));
}

void late_sink(TimeoutAction action) {
    auto graph = sources();
    graph.tasks[0].timeout[TimingLimit::Start] = action;
    graph.tasks.push_back({"extra","other",span,0,30000,45000,"other",SourceClock{1,2},{}});
    graph.tasks[1].timeout.skip_on_degrade = true;
    auto hooks = integers();
    bool missed = false;
    hooks.timing = [&](const TimingEvent& e) {
        if (e.task=="sample/1") missed = e.constraint==TimingLimit::Start;
    };
    hooks.retired = [&](const Plan& p,const CpuReport& r) {
        if (!p.boundary().at) std::this_thread::sleep_for(90ms);
        if (p.boundary().at==2*span) {
            CHECK(r.degraded && action==TimeoutAction::Degrade);
            CHECK(r.records[0].task=="extra/2" && r.records[0].outcome==CpuOutcome::Cancelled);
        }
        return true;
    };
    auto summary = std::get<RollingReport>(run_rolling(graph,{span,3},hooks));
    CHECK(missed && summary.missed_slots>=1 && !summary.timing_pass());
    CHECK(summary.windows==(action==TimeoutAction::Stop ? 2 : 3));
    CHECK(summary.timing_stopped==(action==TimeoutAction::Stop));
}

void late_producer() {
    // Compiling the successor uses nominal completion. Its actual freeze
    // must reject a producer that finished after the exclusive cutoff.
    auto graph = sources();
    graph.tasks[0].budget = 10000;
    graph.tasks.push_back({"use","reader",span,0,30000,45000,"answer",{},
                           {{{"in","sample","reading",0,Timing{15000,span,1},{}},0}},{},1});
    auto hooks = integers();
    hooks.bind = [](const Task& t) -> CpuCallback {
        if (t.lane=="reader") return [](const CpuCall&){CHECK(false); return 0;};
        return [](const CpuCall&){std::this_thread::sleep_for(20ms); return 1;};
    };
    bool cutoff = false;
    hooks.retired = [&](const Plan&,const CpuReport& report) {
        for (const auto& r : report.records)
            if (r.task=="use/1") cutoff = !r.output && r.issue && r.issue->code==Error::Cutoff;
        return true;
    };
    auto summary = std::get<RollingReport>(run_rolling(graph,{span,2},hooks));
    CHECK(cutoff && summary.overruns==2 && summary.completed==2);
}

void occupied_lane() {
    auto graph = sources();
    graph.tasks[0].relative_deadline = 80000;
    auto hooks = integers();
    hooks.bind = [](const Task&) -> CpuCallback {
        return [](const CpuCall& c) {
            CHECK(!c.boundary_us);
            std::this_thread::sleep_until(*c.epoch+55ms);
            return 1;
        };
    };
    hooks.retired = [](const Plan& plan,const CpuReport& report) {
        const auto& r = report.records.at(0);
        if (plan.boundary().at) CHECK(!r.started && r.issue && r.issue->code==Error::Blocked);
        return true;
    };
    auto summary = std::get<RollingReport>(run_rolling(graph,{span,2},hooks));
    CHECK(summary.overruns==1 && summary.completed==1);
}

void invalid() {
    auto graph = sources();
    CHECK(failed(run_rolling(graph,{0,1},integers()),Error::InvalidProgram));
    CHECK(failed(run_rolling(graph,{span,std::numeric_limits<Time>::max()},integers()),Error::InvalidProgram));
    CHECK(failed(run_rolling(graph,{span,1,0,0},integers()),Error::Capacity));
    CHECK(failed(run_rolling(graph,{20000,1},integers()),Error::InvalidBoundary));
    auto bad = integers();
    bad.bind = [](const Task&)->CpuCallback{throw std::runtime_error("bind failed");};
    CHECK(failed(run_rolling(graph,{span,2},bad),Error::CallbackFailed));
    bad = integers();
    bad.retired = [](const Plan&,const CpuReport&){return false;};
    CHECK(failed(run_rolling(graph,{span,2},bad),Error::CallbackFailed));
    bad = integers();
    bad.bind = [](const Task& t)->CpuCallback {
        if (t.release) return {};
        return [](const CpuCall&){return 1;};
    };
    CHECK(failed(run_rolling(graph,{span,2},bad),Error::InvalidProgram));
}
}  // namespace
int main() {
    invalid();
    lagged_history();
    late_sink(TimeoutAction::Stop);
    late_sink(TimeoutAction::Degrade);
    late_producer();
    occupied_lane();
}
