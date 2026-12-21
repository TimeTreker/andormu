#include "andormu/edge/acceptance.hpp"
#include "recovery_fixture.hpp"
#include <poll.h>
#include <sstream>

using namespace andormu::edge;
using namespace andormu::edge::ipc;
using namespace std::chrono_literals;

namespace {
constexpr RunId run{101,102,7,41};
constexpr Owner owner{8,5};

// Inherit the graph rule for drop. The other cases override it on just
// the producer, leaving the downstream and unrelated lanes unchanged.
Graph example(const std::string& rule) {
    std::istringstream topology(R"(apiVersion: andormu.edge/v1
kind: DAG
name: probe
revision: 1
spec:
  timeout_policy: {budget: drop}
  nodes:
    job:
      operator: sample
      source: true
      period: 400000
      budget: 60000
      deadline: 180000
      output: Sample
)" + rule + R"(    use:
      operator: consume
      period: 400000
      phase: 210000
      budget: 80000
      deadline: 150000
      inputs: {in: {from: job, type: Sample, max_age: 350000}}
      output: Result
    optional:
      operator: stats
      source: true
      skip_on_degrade: true
      period: 400000
      phase: 210000
      budget: 80000
      deadline: 150000
      output: Count
    required:
      operator: tick
      source: true
      period: 400000
      phase: 210000
      budget: 80000
      deadline: 150000
      output: Count
)");
    std::istringstream deployment(R"(apiVersion: andormu.edge/v1
kind: Deployment
name: probe
revision: 1
spec:
  clock_epoch: 1
  calibration: 1
  window_us: 400000
  lanes: {job: input, use: reader, optional: stats, required: control}
)");
    auto loaded = load_dag(topology,deployment);
    CHECK(std::holds_alternative<Dag>(loaded));
    const auto& dag = std::get<Dag>(loaded);
    return std::get<Graph>(expand(dag.graph,{0,dag.window_us}));
}

void exercise(const std::string& rule,TimeoutAction action) {
    auto graph = example(rule);
    for (const auto& t : graph.tasks) {
        CHECK(t.timeout[TimingLimit::Budget]==(t.id=="job/0" ? action : TimeoutAction::Drop));
        CHECK(t.timeout.skip_on_degrade==(t.id=="optional/0"));
    }
    const auto plan = std::get<Plan>(compile(graph));
    const auto master = getpid();
    const bool warn = action==TimeoutAction::Warn;
    const bool degrade = action==TimeoutAction::Degrade;
    const bool stop = action==TimeoutAction::Stop;
    RuntimeMaster runtime(run);
    int notified[2];
    CHECK(pipe(notified)==0);
    auto [a,b] = Channel::pair();
    const auto child = fork();
    CHECK(child>=0);
    if (!child) {
        a.close();
        close(notified[1]);
        CpuProgram program;
        program.cpu_lanes = {"input","reader","stats","control"};
        program.callbacks["job/0"] = [&](const CpuCall&) {
            // No sleep-based race. The callback cannot publish before
            // the Master has authenticated the in-flight budget event.
            pollfd signal{notified[0],POLLIN,0};
            char ch;
            CHECK(poll(&signal,1,2000)>0 && read(notified[0],&ch,1)==1 && ch=='!');
            return 42;
        };
        program.callbacks["use/0"] = [&](const CpuCall& c) {
            CHECK(warn && std::any_cast<int>(*c.inputs.at("in"))==42);
            return 1;
        };
        program.callbacks["optional/0"] = [&](const CpuCall&){ CHECK(!degrade && !stop); return 2; };
        program.callbacks["required/0"] = [&](const CpuCall&){ CHECK(!stop); return 3; };
        auto local = serve_cpu(std::move(b),master,run,owner,graph,plan,program,3s);
        CHECK(local.execution && (local.status==Status::Ok)==!stop);
        const auto& r = std::get<CpuReport>(*local.execution);
        CHECK(r.records.size()==4 && r.degraded==degrade && r.timing_stopped==stop);
        for (const auto& record : r.records) {
            if (record.task=="job/0") {
                CHECK(record.overrun && bool(record.output)==warn);
                CHECK(record.outcome==(warn ? CpuOutcome::Completed : CpuOutcome::Expired));
                if (!warn) CHECK(record.issue && record.issue->code==Error::Budget);
            } else if (stop || (degrade && record.task=="optional/0")) {
                CHECK(record.outcome==CpuOutcome::Cancelled && !record.dispatched && !record.output);
            } else if (!warn && record.task=="use/0") {
                CHECK(record.outcome==CpuOutcome::Rejected && record.issue &&
                      record.issue->code==Error::MissingInput && !record.output);
            } else CHECK(record.outcome==CpuOutcome::Completed && record.output);
        }
        _exit(0);
    }
    b.close();
    close(notified[0]);
    const Slice expected{run,owner,fingerprint(plan)};
    std::vector<CpuDomain> domains;
    domains.push_back({owner,child,std::move(a),graph,plan});
    unsigned events = 0;
    auto report = runtime.run(std::move(domains),3s,80ms,{},
        [&](const Slice& slice,const TimingEvent& event) {
            CHECK(++events==1 && slice==expected && event.task=="job/0" && event.lane=="input");
            CHECK(event.in_flight && event.constraint==TimingLimit::Budget && event.action==action);
            CHECK(event.limit==60000 && event.observed>event.limit && event.observed<=180000);
            CHECK(event.output==(warn ? TimingOutput::Pending : TimingOutput::Suppressed));
            if (stop) CHECK(runtime.permit()->state()==PermitState::Revoked);
            CHECK(write(notified[1],"!",1)==1);
        });
    close(notified[1]);
    joined(child);
    const auto& d = report.domains.at(owner.domain);
    CHECK(events==1 && d.timing.size()==1 && d.timing.at("job/0").size()==1 && d.degraded==degrade);
    if (stop) {
        CHECK(report.status==Status::Timeout && report.fault==SupervisionFault::TimingStop);
        CHECK(report.failed_domain==owner.domain && !d.drained && d.records.empty());
        return;
    }
    CHECK(report.status==Status::Ok && d.drained && d.stopped && d.records.size()==4);
    CHECK(d.records.at("required/0").outcome==CpuOutcome::Completed);
    CHECK(d.records.at("optional/0").outcome==(degrade ? CpuOutcome::Cancelled : CpuOutcome::Completed));
    CHECK(d.records.at("job/0").outcome==(warn ? CpuOutcome::Completed : CpuOutcome::Expired));
    if (warn) CHECK(d.records.at("use/0").outcome==CpuOutcome::Completed);
    else CHECK(d.records.at("job/0").issue==Error::Budget && d.records.at("use/0").issue==Error::MissingInput);

    TimingAssessment score;
    score.observe(d);
    CHECK(score.actions.at(static_cast<std::size_t>(action))==1);
    const StreamReport totals{1,0,4,score.completed,1};
    CHECK(!score.passes({TimingLevel::Strict},totals,1));
    CHECK(score.passes({TimingLevel::Functional},totals,1)==warn);
    CHECK(score.passes({TimingLevel::Standard},totals,1)==warn);
}
}  // namespace

int main() {
    exercise("      timeout_policy: {budget: warn}\n",TimeoutAction::Warn);
    exercise("",TimeoutAction::Drop);
    exercise("      timeout_policy: {budget: degrade}\n",TimeoutAction::Degrade);
    exercise("      timeout_policy: {budget: stop}\n",TimeoutAction::Stop);
}
