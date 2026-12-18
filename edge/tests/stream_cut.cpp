#include "andormu/edge/deployment.hpp"
#include "andormu/edge/mock.hpp"
#include "recovery_fixture.hpp"
#include <sys/prctl.h>

using namespace andormu::edge;
namespace {
constexpr Time step = 500000;
const Dag dag{{"counter@1",{
    {"a","writer",step,0,90000,150000,"Value",SourceClock{1,1},{}},
    {"b","reader",step,0,90000,150000,"Copy",{},
        {{{"in","a","Value"},1}},{},1}}},
    {{"a","source"},{"b","sink"}},2*step};
const ProcessLayout layout{"counter@1",{{"writer","one"},{"reader","two"}},4,64};
constexpr RunId first{1,10,7,1}, next{2,20,8,1};
enum class Mode { Normal, Lost, Oversize, Reject };

class Count final : public StatefulOperator, public Checkpointable {
    Mode mode;
    std::string log;
    std::uint8_t count = 0;
public:
    Count(Mode m,std::string path) : mode(m),log(std::move(path)) {}
    std::any process(const CpuCall& c) override {
        const auto tick = c.slot.task.release/step;
        ++count;
        if (c.inputs.empty()) {
            CHECK(count==tick+1);
            // Stand-in for a non-idempotent effect. Never append a tick twice.
            std::ofstream(log,std::ios::app) << tick << '\n';
            if (mode==Mode::Lost && tick==2) _exit(42);
            return MockData{{"n",count}};
        }
        const auto& value = std::any_cast<const MockData&>(*c.inputs.at("in"));
        CHECK(count==tick && value.at("n")==tick);
        CHECK(c.snapshot.origin.sampled==(tick-1)*step);
        return 1;
    }
    std::optional<Bytes> checkpoint() const override {
        if (mode==Mode::Oversize) return Bytes(ipc::max_packet);
        return Bytes{count};
    }
    bool restore(const Bytes& data) override {
        if (mode==Mode::Reject || data.size()!=1 || count) return false;
        count = data[0];
        return true;
    }
};

Result<StreamReport> launch(const Directory& dir,RunId run,Time windows,Mode mode,
                            StreamHooks hooks={},std::string revision="counter-v1",
                            const ProcessLayout& processes=layout) {
    OperatorRegistry registry;
    auto make = [&](const PeriodicTask&) {return std::make_unique<Count>(mode,dir.path+"/ticks");};
    CHECK(!registry.add("source",{{},"Value"},make));
    CHECK(!registry.add("sink",{{{"in","Value"}},"Copy"},make));
    hooks.checkpoint = StreamCheckpoint{dir.path,revision,run.epoch!=first.epoch};
    return deploy_stream(dag,registry,processes,run,windows,mock_codec(),std::move(hooks));
}

std::string ticks(const Directory& dir) {
    std::ifstream input(dir.path+"/ticks");
    return {std::istreambuf_iterator<char>(input),{}};
}

void takeover() {
    Directory dir;
    int ready[2], ack[2];
    CHECK(!pipe(ready) && !pipe(ack));
    auto pid = fork();
    CHECK(pid>=0);
    if (!pid) {
        close(ready[0]);
        close(ack[1]);
        StreamHooks hooks;
        hooks.retired = [&](Time index,const DeploymentReport& report) -> bool {
            CHECK(index==0);
            const auto t = report.runtime.activation;
            CHECK(write(ready[1],&t,sizeof(t))==sizeof(t));
            char go;
            CHECK(read(ack[0],&go,1)==1);
            _exit(23); // Master loss after the cut, before the next intent.
        };
        launch(dir,first,0,Mode::Normal,hooks);
        _exit(1);
    }
    close(ready[1]);
    close(ack[0]);
    Time origin = 0;
    CHECK(read(ready[0],&origin,sizeof(origin))==sizeof(origin));
    CHECK(failed(launch(dir,next,1,Mode::Normal),Error::InvalidBoundary));
    CHECK(write(ack[1],"!",1)==1);
    close(ready[0]);
    close(ack[1]);
    int status;
    CHECK(waitpid(pid,&status,0)==pid && WIFEXITED(status) && WEXITSTATUS(status)==23);
    while (waitpid(-1,&status,0)>0) {}
    CHECK(failed(launch(dir,next,1,Mode::Normal,{},"wrong-schema"),Error::InvalidBoundary));
    auto changed = layout;
    changed.planner_spacing_us = 1000;
    CHECK(failed(launch(dir,next,1,Mode::Normal,{},"counter-v1",changed),Error::InvalidBoundary));
    CHECK(failed(launch(dir,{1,20,8,1},1,Mode::Normal),Error::InvalidBoundary));
    CHECK(failed(launch(dir,{2,20,9,1},1,Mode::Normal),Error::InvalidBoundary));
    CHECK(failed(launch(dir,next,1,Mode::Reject),Error::CallbackFailed));
    StreamHooks hooks;
    hooks.retired = [&](Time index,const DeploymentReport& report) {
        CHECK(index==1 && report.runtime.activation==origin+dag.window_us);
        CHECK(report.runtime.domains.at(2).records.at("b/2").outcome==CpuOutcome::Completed);
        return true;
    };
    const auto result = launch(dir,next,1,Mode::Normal,hooks);
    if (const auto* d = std::get_if<Diagnostic>(&result)) std::cerr << d->detail << '\n';
    CHECK(std::get<StreamReport>(result).timing_pass());
    CHECK(ticks(dir)=="0\n1\n2\n3\n");
    dir.previous(prior_boot);
    CHECK(failed(launch(dir,{3,30,9,1},1,Mode::Normal),Error::InvalidBoundary));
}

void uncertain() {
    Directory dir;
    CHECK(failed(launch(dir,first,2,Mode::Lost),Error::WorkerUnavailable));
    CHECK(ticks(dir)=="0\n1\n2\n");
    CHECK(failed(launch(dir,next,1,Mode::Normal),Error::InvalidBoundary));
    CHECK(ticks(dir)=="0\n1\n2\n");
    Directory large;
    CHECK(failed(launch(large,first,1,Mode::Oversize),Error::CallbackFailed));
    CHECK(failed(launch(large,next,1,Mode::Normal),Error::InvalidBoundary));
}
}  // namespace

int main() {
    CHECK(!prctl(PR_SET_CHILD_SUBREAPER,1));
    takeover();
    uncertain();
}
