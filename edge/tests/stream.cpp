#include "andormu/edge/deployment.hpp"
#include "andormu/edge/mock.hpp"
#include "check.hpp"

#include <cerrno>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>

using namespace andormu::edge;
using namespace std::chrono_literals;
namespace {
constexpr Time step = 60000;
const Dag dag{{"lag@1",{
    {"sample","io",step,0,40000,50000,"Count",SourceClock{1,1},{}},
    {"read","cpu",step,0,40000,50000,"Result",{},
     {{{"in","sample","Count"},2}},{},2}}},
    {{"sample","source"},{"read","consumer"}},3*step};
const ProcessLayout layout{"lag@1",{{"io","a"},{"cpu","b"}},6,64};
enum class Fault { None, Drop, Lost, Late, Local };

class Test final : public StatefulOperator {
    int calls = 0;
    Fault fault;
    std::thread::id thread;
public:
    explicit Test(Fault f) : fault(f) {}
    std::any process(const CpuCall& c) override {
        if (!calls) thread = std::this_thread::get_id();
        CHECK(thread==std::this_thread::get_id());
        const auto tick = c.slot.task.release/step;
        ++calls;
        if (c.inputs.empty()) {
            if (fault!=Fault::Late) CHECK(calls==tick+1);
            if (fault==Fault::Drop && tick==2) return {};
            if (fault==Fault::Lost && tick==4) _exit(4);
            return MockData{{"n",tick+1},{"pid",getpid()}};
        }
        const auto& m = std::any_cast<const MockData&>(*c.inputs.at("in"));
        CHECK(m.at("n")==tick-1 && (m.at("pid")==getpid())==(fault==Fault::Local));
        CHECK(c.snapshot.origin.sampled==(tick-2)*step);
        return 1;
    }
};
OperatorRegistry registry(Fault f) {
    OperatorRegistry ops;
    auto factory = [f](const PeriodicTask&){return std::make_unique<Test>(f);};
    CHECK(!ops.add("source",{{},"Count"},factory));
    CHECK(!ops.add("consumer",{{{"in","Count"}},"Result"},factory));
    return ops;
}

void exercise(Fault f) {
    std::map<std::uint64_t,pid_t> workers;
    Time count = 0, origin = 0;
    StreamHooks hooks;
    hooks.audit_inputs = true;
    hooks.stop = [&] { return count==4; };
    hooks.retired = [&](Time i,const DeploymentReport& frame) {
        CHECK(i==count++);
        if (!i) {
            origin = frame.runtime.activation;
            workers = frame.children;
        }
        CHECK(frame.children==workers && frame.runtime.activation==origin+i*dag.window_us);
        CHECK(frame.remote_inputs.size()==(i ? 3u : 1u));
        for (const auto& link : frame.remote_inputs) {
            const auto tick = link.latest/step;
            CHECK(link.port=="in" && link.consumer=="read/"+std::to_string(tick));
            CHECK(link.producer=="sample/"+std::to_string(tick-2));
            if (f==Fault::Drop && tick==4) CHECK(!link.published && !link.late());
            else if (f!=Fault::Late) CHECK(link.published && !link.late());
        }
        for (const auto& [id,d] : frame.runtime.domains) {
            CHECK(d.stopped && d.drained && d.slice.run.version==static_cast<unsigned>(i)+1);
            if (i==1 && id==2 && f==Fault::Drop) {
                const auto& row = d.records.at("read/4");
                CHECK(!row.started && row.issue==Error::MissingInput);
                CHECK(d.records.at("read/5").outcome==CpuOutcome::Completed);
            }
            if (i==1 && id==1 && f==Fault::Late) {
                const auto& row = d.records.at("sample/3");
                CHECK(!row.started && row.issue==Error::MissedSlot);
            }
        }
        if (!i && f==Fault::Late) {
            // Hold the drain observer past the next reservation. A late
            // handoff cannot give the next window a fresh time origin.
            std::this_thread::sleep_until(std::chrono::steady_clock::time_point(
                std::chrono::microseconds(origin+dag.window_us+55000)));
        }
        return true;
    };
    auto processes = layout;
    if (f==Fault::Drop || f==Fault::Lost) processes.planner_spacing_us = dag.window_us/4;
    auto report = deploy_stream(dag,registry(f),processes,{100+static_cast<unsigned>(f),2,1,1},
                                0,mock_codec(),hooks,1s);
    CHECK(workers.size()==2);
    for (auto item : workers) CHECK(waitpid(item.second,nullptr,WNOHANG)==-1 && errno==ECHILD);
    if (f==Fault::Lost) {
        CHECK(count==1 && failed(report,Error::WorkerUnavailable));
        return;
    }
    const auto& r = std::get<StreamReport>(report);
    CHECK(r.windows==4 && r.tasks==22 && r.requested_stop && r.pool_slots==6);
    if (f==Fault::Late) CHECK(r.completed<22 && r.events && !r.timing_pass());
    else CHECK(r.completed==(f==Fault::Drop ? 20 : 22));
}
}  // namespace

int main() {
    RemoteInput input{"read/2","in","sample/0",42};
    CHECK(!input.published && !input.late());
    input.published = 42;
    CHECK(!input.late());
    input.published = 43;
    CHECK(input.late());
    // Same-process history uses the same backing pool without crossing IPC.
    auto local = layout;
    local.processes["cpu"] = "a";
    StreamHooks audit;
    audit.audit_inputs = true;
    audit.retired = [](Time,const DeploymentReport& frame) {
        CHECK(frame.remote_inputs.empty());
        return true;
    };
    CHECK(std::get<StreamReport>(deploy_stream(dag,registry(Fault::Local),local,
        {8,2,1,1},2,mock_codec(),audit)).timing_pass());
    auto small = layout;
    small.slots = 5;
    CHECK(failed(deploy_stream(dag,registry(Fault::None),small,{1,2,1,1},2,mock_codec()),Error::Capacity));
    CHECK(failed(deploy_stream(dag,registry(Fault::None),layout,{1,2,1,UINT64_MAX},2,mock_codec()),Error::InvalidProgram));
    exercise(Fault::Drop);
    exercise(Fault::Lost);
    exercise(Fault::Late);
    exercise(Fault::None);
}
