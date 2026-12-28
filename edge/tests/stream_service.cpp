#include "andormu/edge/stream_service.hpp"
#include <sys/prctl.h>
#include <csignal>
#include <cerrno>
#include "recovery_fixture.hpp"

#include <string_view>

using namespace andormu::edge;
namespace {
// SDK-only fixture. A consumer uses the preceding tick across both a process
// boundary and a durable window boundary. Each instance has its own state.
constexpr Time period = 300000;
const Dag dag{{"sequence@1",{
    {"produce","out",period,0,90000,150000,"Byte",SourceClock{1,1},{}},
    {"consume","in",period,0,90000,150000,"Byte",{},
        {{{"sample","produce","Byte"},1}},{},1}}},
    {{"produce","next"},{"consume","check"}},2*period};
const ProcessLayout layout{"sequence@1",{{"out","sender"},{"in","receiver"}},4,64};
constexpr RunId first{11,20,30,1}, second{12,21,31,1};
const PayloadCodec codec{
    [](const std::string& type,const std::any& data,void* p,std::size_t n)->std::size_t {
        if (type!="Byte" || !n) return 0;
        *static_cast<unsigned char*>(p) = std::any_cast<unsigned char>(data);
        return 1;
    },
    [](const std::string& type,const void* p,std::size_t n)->std::any {
        if (type!="Byte" || n!=1) return {};
        return *static_cast<const unsigned char*>(p);
    }};

struct Sequence final : StatefulOperator, Checkpointable {
    unsigned char count = 0;
    std::any process(const CpuCall& c) override {
        const auto tick = c.slot.task.release/period;
        ++count;
        if (c.inputs.empty()) {
            if (count!=tick+1) return {};
        } else if (count!=tick || std::any_cast<unsigned char>(*c.inputs.at("sample"))!=count ||
                   c.snapshot.origin.sampled!=(tick-1)*period) return {};
        return count;
    }
    std::optional<Bytes> checkpoint() const override { return Bytes{count}; }
    bool restore(const Bytes& b) override {
        if (count || b.size()!=1) return false;
        count = b.front();
        return true;
    }
};

OperatorRegistry registry() {
    OperatorRegistry r;
    auto make = [](const PeriodicTask&){return std::make_unique<Sequence>();};
    CHECK(!r.add("next",{{},"Byte"},make));
    CHECK(!r.add("check",{{{"sample","Byte"}},"Byte"},make));
    return r;
}

void expected(bool guarded) {
    Directory d;
    unsigned verified = 0;
    StreamHooks h;
    h.checkpoint = StreamCheckpoint{d.path,"sequence-v1"};
    auto& cp = *h.checkpoint;
    if (guarded) cp.reconcile = [&](const StreamRecoveryPoint&) { ++verified; return true; };
    auto launch = [&](RunId id) { return deploy_stream(dag,registry(),layout,id,1,codec,h); };
    cp.expected = StreamRecoveryPoint{cp.identity,first,1,dag.window_us,guarded};
    CHECK(failed(launch(first),Error::InvalidBoundary));
    cp.expected.reset();
    CHECK(std::get<StreamReport>(launch(first)).timing_pass());
    cp.resume = true;
    const auto point = inspect_stream_checkpoint(d.path);
    CHECK(point && point->previous==first && point->reconciliation_required==guarded);
    for (int field=0;field<8;++field) {
        cp.expected = point;
        auto& p = *cp.expected;
        switch (field) {
        case 0: ++p.previous.session; break;
        case 1: ++p.previous.master_boot; break;
        case 2: ++p.previous.epoch; break;
        case 3: ++p.previous.version; break;
        case 4: ++p.origin_us; break;
        case 5: ++p.next_begin_us; break;
        case 6: p.identity += "-other"; break;
        case 7: p.reconciliation_required = !guarded; break;
        }
        CHECK(failed(launch(second),Error::InvalidBoundary));
        CHECK(!verified && inspect_stream_checkpoint(d.path)==point);
    }
    cp.expected = point;
    CHECK(std::get<StreamReport>(launch(second)).timing_pass());
    CHECK(verified==unsigned(guarded));
    CHECK(failed(launch({13,22,32,1}),Error::InvalidBoundary));
    CHECK(verified==unsigned(guarded));
    const auto after = inspect_stream_checkpoint(d.path);
    CHECK(after && after->previous==second && after->next_begin_us==2*dag.window_us);
}
void service(bool shifted) {
    Directory d;
    auto processes = layout;
    if (shifted) processes.handoff_advance_us = 10000;
    StreamServiceOptions opts{{d.path,"sequence-v1"},2};
    opts.checkpoint.reconcile = [](const StreamRecoveryPoint& p) {
        return p.previous.epoch==30 || p.previous.epoch==31;
    };
    const auto log = d.path+"/windows";
    opts.retired = [&](Time index,const DeploymentReport& frame) {
        const auto id = frame.runtime.domains.begin()->second.slice.run;
        std::ofstream(log,std::ios::app) << index << ' ' << id.epoch << ' ' << id.version << '\n';
        if (index==0 || index==2) raise(SIGKILL);
        return true;
    };
    int before = 0, after = 0;
    CHECK(!prctl(PR_GET_CHILD_SUBREAPER,&before));
    auto result = supervise_stream(dag,registry(),processes,first,5,codec,opts);
    if (const auto* error = std::get_if<Diagnostic>(&result))
        std::cerr << error->task << " " << error->detail << '\n';
    CHECK(std::holds_alternative<StreamServiceReport>(result));
    auto& report = std::get<StreamServiceReport>(result);
    CHECK(report.windows==5 && report.restarts==2 && report.tasks==19 && !report.requested_stop);
    CHECK(report.last && report.last==inspect_stream_checkpoint(d.path));
    const RunId final{13,22,32,2};
    CHECK(report.last->previous==final && report.last->next_begin_us==5*dag.window_us);
    // Absolute window indices survive version resets in replacement Masters.
    std::ifstream records(log);
    std::string contents{std::istreambuf_iterator<char>(records),{}};
    CHECK(contents=="0 30 1\n1 31 1\n2 31 2\n3 32 1\n4 32 2\n");
    CHECK(!prctl(PR_GET_CHILD_SUBREAPER,&after) && before==after);
    int status;
    CHECK(waitpid(-1,&status,WNOHANG)==-1 && errno==ECHILD);
}
}  // namespace

int main(int argc,char** argv) {
    CHECK(argc==2);
    if (std::string_view(argv[1])=="--expected") {
        expected(false);
        expected(true);
    } else {
        CHECK(std::string_view(argv[1])=="--service");
        service(false);
        service(true);
    }
}
