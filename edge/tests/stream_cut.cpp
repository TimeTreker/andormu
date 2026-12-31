#include "andormu/edge/deployment.hpp"
#include "andormu/edge/mock.hpp"
#include "recovery_fixture.hpp"
#include "../src/durable.hpp"
#include "../src/stream_cut.hpp"
#include "thread_observation.hpp"
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <fcntl.h>
#include <sched.h>
#include <fstream>
#include <future>
#include <sys/prctl.h>
#include <sys/syscall.h>
#include <thread>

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
enum class Mode { Normal, Lost, Oversize, Reject, ColdOnly, Slow, CheckMask };

class Count final : public StatefulOperator, public Checkpointable {
    Mode mode;
    std::string log;
    std::uint8_t count = 0;
public:
    cpu_set_t inherited{};
    Count(Mode m,std::string path) : mode(m),log(std::move(path)) {
        if (mode==Mode::CheckMask) CHECK(!sched_getaffinity(0,sizeof(inherited),&inherited));
    }
    bool can_prebind() const override { return mode!=Mode::ColdOnly; }
    std::any process(const CpuCall& c) override {
        const auto tick = c.slot.task.release/step;
        ++count;
        if (c.inputs.empty()) {
            CHECK(count==tick+1);
            // Stand-in for a non-idempotent effect. Never append a tick twice.
            std::ofstream(log,std::ios::app) << tick << '\n';
            if (mode==Mode::Lost && tick==2) _exit(42);
            if (mode==Mode::Slow && tick==2)
                std::this_thread::sleep_for(std::chrono::milliseconds(120));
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
        if (mode==Mode::CheckMask) {
            cpu_set_t actual{};
            CHECK(!sched_getaffinity(0,sizeof(actual),&actual) && CPU_EQUAL(&actual,&inherited));
        }
        if (mode==Mode::Reject || data.size()!=1 || count) return false;
        count = data[0];
        return true;
    }
};

OperatorRegistry registry(Mode mode,const Directory& dir) {
    OperatorRegistry registry;
    auto make = [mode,path=dir.path](const PeriodicTask& task) {
        if (mode==Mode::CheckMask) std::ofstream(path+"/pid-"+task.path) << getpid() << '\n';
        return std::make_unique<Count>(mode,path+"/ticks");
    };
    CHECK(!registry.add("source",{{},"Value"},make));
    CHECK(!registry.add("sink",{{{"in","Value"}},"Copy"},make));
    return registry;
}

Result<StreamReport> launch(const Directory& dir,RunId run,Time windows,Mode mode,
                            StreamHooks hooks={},std::string revision="counter-v1",
                            const ProcessLayout& processes=layout) {
    if (!hooks.checkpoint) hooks.checkpoint = StreamCheckpoint{dir.path,revision,run.epoch!=first.epoch};
    return deploy_stream(dag,registry(mode,dir),processes,run,windows,mock_codec(),std::move(hooks));
}

const StreamReport& expect_report(const char* scenario,int line,const Result<StreamReport>& result) {
    if (const auto* d = std::get_if<Diagnostic>(&result)) {
        std::fprintf(stderr,"%s:%d unexpected stream diagnostic %d task=%s detail=%s\n",
                     scenario,line,static_cast<int>(d->code),d->task.c_str(),d->detail.c_str());
        std::abort();
    }
    return std::get<StreamReport>(result);
}

std::string ticks(const Directory& dir) {
    std::ifstream input(dir.path+"/ticks");
    return {std::istreambuf_iterator<char>(input),{}};
}

// The decision is per worker, including nodes that share a process. Track
// only bindings that actually ran, since a successor can already be bound.
class BindingProbe final : public Operator, public Checkpointable {
    bool opt_in, expected, renew, prebind;
    int worker_cpu;
    std::optional<std::weak_ptr<int>> planner;
    std::weak_ptr<int> lane;
    std::weak_ptr<int> last;
    Time boundary = -1;
public:
    BindingProbe(bool allow,bool retained,bool once=false,bool plan=false,int cpu=-1)
        : opt_in(allow),expected(retained),renew(once),prebind(plan),worker_cpu(cpu) {}
    bool can_prebind() const override { return prebind; }
    bool can_checkpoint_bound() const override { return opt_in; }
    CpuCallback bind(const Task& task) override {
        if (prebind && task.release>=200000) {
            thread_local auto owner = std::make_shared<int>();
            planner = owner;
        }
        return [this,token=std::make_shared<int>()](const CpuCall& call) {
            if (worker_cpu>=0) {
                cpu_set_t actual{};
                CHECK(sched_getaffinity(0,sizeof(actual),&actual)==0);
                CHECK(CPU_COUNT(&actual)==1 && CPU_ISSET(worker_cpu,&actual));
            }
            // Observe thread lifetime without relying on recycled TIDs.
            thread_local auto identity = std::make_shared<int>();
            if (call.boundary_us!=boundary) {
                CHECK(last.expired());
                if (boundary>=0) CHECK((lane.lock()==identity)!=renew);
            } else CHECK(lane.lock()==identity);
            lane = identity;
            boundary = call.boundary_us;
            last = token;
            return MockData{{"n",1}};
        };
    }
    std::optional<Bytes> checkpoint() const override {
        CHECK(boundary>=0 && last.expired()!=expected);
        CHECK(lane.expired()==renew);
        if (prebind) CHECK(planner && planner->expired());
        return Bytes{1};
    }
    bool restore(const Bytes&) override { return false; }
    void stop() noexcept override { CHECK(last.expired()); }
};

void snapshot_poll() {
    using namespace std::chrono;
    auto [tx,rx] = ipc::Channel::pair();
    auto now = [] { return duration_cast<microseconds>(steady_clock::now().time_since_epoch()).count(); };
    auto receive = [&](pid_t peer,Time at,Time budget,milliseconds timeout) {
        ipc::Packet command;
        const auto result = detail::receive_with_poll(rx,peer,command,steady_clock::now()+timeout,at,budget);
        if (result==ipc::Status::Ok) CHECK(command==ipc::Packet{3});
        else CHECK(command.empty());
        return result;
    };
    const auto self = getpid();
    CHECK(receive(self,now(),0,1ms)==ipc::Status::Invalid);
    CHECK(receive(self,now(),1001,1ms)==ipc::Status::Invalid);
    CHECK(receive(self,now()+1000000,500,2ms)==ipc::Status::Timeout);
    CHECK(receive(self,now(),500,2ms)==ipc::Status::Timeout);
    CHECK(tx.send_packet({3})==ipc::Status::Ok);
    CHECK(receive(self,now(),500,0ms)==ipc::Status::Timeout);
    CHECK(receive(self,now()+1000000,500,50ms)==ipc::Status::Ok);
    CHECK(tx.send_packet({3})==ipc::Status::Ok);
    CHECK(receive(self+1,now(),500,50ms)==ipc::Status::Stale);
    CHECK(tx.send_packet({3})==ipc::Status::Ok);
    CHECK(receive(self,0,500,50ms)==ipc::Status::Ok);
    tx.close();
    CHECK(receive(self,now()+1000000,500,50ms)==ipc::Status::Lost);
}

void snapshot_encoding() {
    class Variable final : public StatefulOperator, public Checkpointable {
    public:
        std::size_t n = 0;
        std::any process(const CpuCall&) override { return {}; }
        std::optional<Bytes> checkpoint() const override { return Bytes(n,0xa5); }
        bool restore(const Bytes&) override { return false; }
    } a,b;
    detail::StreamCut cut;
    auto [writer,reader] = ipc::Channel::pair();
    const OperatorRegistry::Nodes nodes{{"a",&a},{"b",&b}};
    auto expected = [&] {
        ipc::wire::Writer body,packet;
        for (const auto& [key,node] : nodes) {
            body.string(key);
            body.blob(*dynamic_cast<Checkpointable&>(*node).checkpoint());
        }
        detail::put_run(packet,first);
        packet.blob(body.bytes);
        return packet.bytes;
    };
    ipc::Packet bytes;
    CHECK(!cut.reply(writer,first,{}));
    const auto overhead = expected().size();
    for (std::size_t n : std::vector<std::size_t>{0,1,255,256,ipc::max_packet-overhead}) {
        a.n = n/2;
        b.n = n-a.n;
        CHECK(cut.reply(writer,first,nodes));
        CHECK(reader.receive_packet(getpid(),bytes,std::chrono::milliseconds(10))==ipc::Status::Ok);
        CHECK(bytes.size()==overhead+n && bytes==expected());

        ipc::wire::Reader r{bytes};
        CHECK(detail::get_run(r)==first);
        const auto body = r.blob_view(ipc::max_packet);
        CHECK(r.done());
        detail::RestoreFrame frame(first);
        CHECK(!frame.packet(first) && frame.fill(body,{"a","b"}));
        CHECK(!frame.packet(next) && *frame.packet(first)==bytes);
        CHECK(!frame.fill(body,{"a","b"}) && *frame.packet(first)==bytes);
        detail::RestoreFrame truncated(first),wrong(first),extra(first),oversized(first);
        CHECK(!truncated.fill({body.data,body.size-1},{"a","b"}) && !truncated.packet(first));
        CHECK(!wrong.fill(body,{"a","z"}) && !wrong.packet(first));
        CHECK(!extra.fill(body,{"a"}) && !extra.packet(first));
        ipc::Packet too_large(ipc::max_packet,1);
        CHECK(!oversized.fill({too_large.data(),too_large.size()},{"a","b"}));
        CHECK(!oversized.packet(first));
    }
    ++b.n;
    CHECK(!cut.reply(writer,first,nodes));
    CHECK(reader.receive_packet(getpid(),bytes,std::chrono::milliseconds(0))==ipc::Status::Timeout);
}

void pair_identity(bool timer) {
    Directory dir;
    Dag sources{{"pair@1",{
        {"left","io",100000,0,40000,60000,"Value",SourceClock{1,1},{}},
        {"right","imu",100000,0,40000,60000,"Value",SourceClock{1,1},{}}}},
        {{"left","source"},{"right","source"}},200000};
    ProcessLayout groups{"pair@1",{{"io","one"},{"imu","one"}},4,64};
    groups.stream_wake_pair = {"io","imu"};
    groups.deferred_pair = !timer;
    groups.timed_pair = timer;
    OperatorRegistry ops;
    CHECK(!ops.add("source",{{},"Value"},[](const PeriodicTask&) {
        return std::make_unique<BindingProbe>(true,true);
    }));
    StreamHooks hooks;
    hooks.checkpoint = StreamCheckpoint{dir.path,"pair-v1"};
    hooks.audit_dispatch = true;
    hooks.retired = [timer](Time index,const DeploymentReport& frame) {
        CHECK(!index && frame.handoffs.size()==4);
        for (auto tick : {"0","1"}) {
            const auto& a = frame.handoffs.at(std::string("left/")+tick);
            const auto& b = frame.handoffs.at(std::string("right/")+tick);
            if (timer) {
                for (const auto* t : {&a,&b}) {
                    CHECK(!t->deferred_wake && t->dispatched>=0);
                    if (t->notifying==-3) CHECK(*tick=='1' && t->notified==-3);
                    else CHECK(t->notifying>=t->dispatched && t->notified>=t->notifying);
                }
                continue;
            }
            CHECK(a.deferred_wake && !b.deferred_wake);
            CHECK(b.dispatched<=a.notifying && a.notified<=b.notifying);
        }
        return true;
    };
    auto report = deploy_stream(sources,ops,groups,first,1,mock_codec(),hooks);
    CHECK(expect_report(__func__,__LINE__,report).timing_pass());
    groups.deferred_pair = false;
    groups.timed_pair = false;
    hooks.checkpoint->resume = true;
    CHECK(failed(deploy_stream(sources,ops,groups,next,1,mock_codec(),hooks),Error::InvalidBoundary));
    groups.deferred_pair = timer;
    groups.timed_pair = !timer;
    CHECK(failed(deploy_stream(sources,ops,groups,next,1,mock_codec(),hooks),Error::InvalidBoundary));
    groups.deferred_pair = groups.timed_pair = true;
    CHECK(failed(deploy_stream(sources,ops,groups,next,1,mock_codec(),hooks),Error::InvalidProgram));
    CHECK(inspect_stream_checkpoint(dir.path));
}

void stage_cycle() {
    class Pulse final : public StatefulOperator, public Checkpointable {
        std::uint8_t count = 0;
    public:
        std::any process(const CpuCall& c) override {
            CHECK(c.slot.task.release==count*150000);
            return ++count;
        }
        std::optional<Bytes> checkpoint() const override { return Bytes{count}; }
        bool restore(const Bytes& b) override {
            if (b.size()!=1 || count) return false;
            count = b.front();
            return true;
        }
    };
    Directory dir;
    Dag graph{{"cycle@1",{
        {"pulse","io",150000,0,50000,80000,"Value",SourceClock{1,1},{}}}},
        {{"pulse","source"}},300000};
    ProcessLayout groups{"cycle@1",{{"io","source"}},4,64};
    groups.handoff_advance_us = 10000;
    groups.checkpoint_stage_cycle_us = {30000,80000};
    OperatorRegistry ops;
    CHECK(!ops.add("source",{{},"Value"},[](const PeriodicTask&) {return std::make_unique<Pulse>();}));
    StreamHooks hooks;
    CommitTrace trace;
    hooks.commit_trace = &trace;
    hooks.sample_stop_version = 2;
    CHECK(failed(deploy_stream(graph,ops,groups,first,1,mock_codec(),hooks),Error::InvalidProgram));
    hooks.checkpoint = StreamCheckpoint{dir.path,"cycle-v1"};
    Time observed = 0;
    hooks.stop = [&]{return observed==1;};
    hooks.retired = [&](Time index,const DeploymentReport& frame) {
        CHECK(index==observed++ && frame.begin_us==(index ? index*300000-10000 : 0));
        const auto& domain = frame.runtime.domains.at(1);
        const auto& stop = domain.worker_stop;
        CHECK(domain.drained_received_us<=domain.stop_sending_us);
        if (index==2) {
            CHECK(domain.slice.run.version==2 && domain.stop_sending_us<=stop.received_us);
            CHECK(stop.received_us<=domain.stopped_sent_us && domain.stopped_sent_us<=stop.returned_us);
            CHECK(stop.returned_us<=stop.closed_us && stop.closed_us<=stop.checkpoint_us);
            CHECK(domain.stopped_received_us<=trace.collecting && trace.collecting<=stop.checkpoint_us);
            CHECK(stop.checkpoint_us<=trace.saving);
        } else CHECK(!stop.received_us && !stop.returned_us && !stop.closed_us && !stop.checkpoint_us);
        if (index==3) CHECK(!trace.stage_started);
        else {
            CHECK(trace.stage_started>=frame.runtime.activation+(index%2 ? 80000 : 30000));
            CHECK(trace.stage_started<=trace.stage_finished && trace.stage_finished<=trace.collecting);
        }
        return true;
    };
    auto run = [&](RunId id,Time n){return deploy_stream(graph,ops,groups,id,n,mock_codec(),hooks);};
    auto report = run(first,0);
    CHECK(expect_report(__func__,__LINE__,report).requested_stop && observed==1);
    hooks.checkpoint->resume = true;
    hooks.stop = {};
    // A new epoch resets run.version, but not the phase of the restored graph.
    std::swap(groups.checkpoint_stage_cycle_us[0],groups.checkpoint_stage_cycle_us[1]);
    CHECK(failed(run(next,3),Error::InvalidBoundary));
    std::swap(groups.checkpoint_stage_cycle_us[0],groups.checkpoint_stage_cycle_us[1]);
    report = run(next,3);
    CHECK(expect_report(__func__,__LINE__,report).timing_pass() && observed==4);
    auto point = inspect_stream_checkpoint(dir.path);
    CHECK(point && point->next_begin_us==1200000);
}

void snapshot_lifetime(bool renew=false,bool planner=false) {
    const Time windows = planner ? 3 : 2;
    auto graph = dag;
    graph.window_us = 200000;
    for (auto& t : graph.graph.tasks) {
        t.period = 100000;
        t.budget = 15000;
        t.relative_deadline = 30000;
    }
    for (bool mixed : {false,true}) {
        Directory dir;
        auto groups = layout;
        if (mixed) groups.processes["reader"] = "one";
        OperatorRegistry ops;
        groups.checkpoint_lanes_per_window = renew;
        groups.checkpoint_worker_planner_per_window = planner;
        const int cpu = sched_getcpu();
        CHECK(cpu>=0);
        if (mixed) groups.process_cpus["one"] = {cpu};
        else groups.stream_lane_cpus["writer"] = {cpu};
        if (renew && planner) {
            groups.stream_master_only = true;
            groups.stream_master_cpus = {cpu};
        }
        auto factory = [mixed,renew,planner,cpu](const PeriodicTask& t) {
            return std::make_unique<BindingProbe>(!mixed || t.path=="a",!mixed,renew,planner,
                                                  (mixed || t.lane=="writer") ? cpu : -1);
        };
        CHECK(!ops.add("source",{{},"Value"},factory));
        CHECK(!ops.add("sink",{{{"in","Value"}},"Copy"},factory));
        StreamHooks hooks;
        hooks.checkpoint = StreamCheckpoint{dir.path,"probe-v1"};
        groups.checkpoint_stage_us = 40000;
        groups.checkpoint_reserve_us = 70000;
        groups.checkpoint_poll_us = mixed ? 0 : 700;
        if (planner) groups.checkpoint_reply_poll_us = mixed ? 80 : 0;
        groups.checkpoint_planner_per_window = !mixed;
        CommitTrace trace;
        hooks.commit_trace = &trace;
        bool checked = false;
        hooks.retired = [&](Time index,const DeploymentReport& frame) {
            const auto& exit = trace.planner_exit;
            // Persistent planners and an unstaged final window have no
            // per-window join. A preceding window's stamp must not leak.
            if (index) {
                CHECK(trace.intent_durable);
                const bool synchronous = !mixed && index+1==windows;
                CHECK(bool(trace.intent_queued)==!synchronous && bool(trace.ready)==!synchronous);
            }
            if (mixed || index+1==windows)
                CHECK(!exit.tid && !exit.returned && !exit.joining && !exit.joined && !exit.final_intent);
            else CHECK(exit.tid>0 && exit.returned>0 && exit.returned<=exit.joined &&
                       exit.joining>0 && exit.joining<=exit.joined && exit.joined<=trace.collecting &&
                       !exit.final_intent);
            if (index+1<windows) {
                CHECK(trace.successor_prepared && trace.successor_prepared<=trace.stage_started);
                CHECK(trace.stage_started>=frame.runtime.activation+groups.checkpoint_stage_us);
                CHECK(trace.stage_reserving>=frame.runtime.activation+groups.checkpoint_reserve_us);
                CHECK(trace.stage_started<=trace.stage_reserving && trace.stage_reserving<=trace.stage_finished);
                CHECK(trace.stage_finished<=trace.collecting);
                checked = true;
            } else CHECK(!trace.stage_started && !trace.stage_reserving && !trace.successor_prepared);
            return true;
        };
        auto result = deploy_stream(graph,ops,groups,first,windows,mock_codec(),hooks);
        CHECK(checked);
        CHECK(expect_report(__func__,__LINE__,result).timing_pass());
        const auto point = inspect_stream_checkpoint(dir.path);
        CHECK(point && point->previous.version==static_cast<std::uint64_t>(windows) &&
              point->next_begin_us==windows*graph.window_us);
    }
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
        CommitTrace commit;
        hooks.commit_trace = &commit;
        hooks.retired = [&](Time index,const DeploymentReport& report) -> bool {
            CHECK(index==0);
            const auto t = report.runtime.activation;
            CHECK(commit.collecting>=t && commit.saving>=commit.collecting && commit.durable>=commit.saving);
            CHECK(commit.file_sync_us+commit.directory_sync_us<=commit.durable-commit.saving);
            const auto& span = commit.checkpoint_sync;
            CHECK(commit.saving<=span.file_begin && span.file_begin<=span.file_end &&
                  span.file_end<=span.directory_begin && span.directory_begin<=span.directory_end &&
                  span.directory_end<=commit.durable);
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
    CHECK(!inspect_stream_checkpoint(dir.path));
    CHECK(failed(launch(dir,next,1,Mode::Normal),Error::InvalidBoundary));
    CHECK(write(ack[1],"!",1)==1);
    close(ready[0]);
    close(ack[1]);
    int status;
    CHECK(waitpid(pid,&status,0)==pid && WIFEXITED(status) && WEXITSTATUS(status)==23);
    while (waitpid(-1,&status,0)>0) {}
    const auto point = inspect_stream_checkpoint(dir.path);
    CHECK(point && !point->reconciliation_required && point->previous==first);
    CHECK(point->origin_us==origin && point->next_begin_us==dag.window_us);
    CHECK(failed(launch(dir,next,1,Mode::Normal,{},"wrong-schema"),Error::InvalidBoundary));
    auto changed = layout;
    changed.planner_spacing_us = 1000;
    CHECK(failed(launch(dir,next,1,Mode::Normal,{},"counter-v1",changed),Error::InvalidBoundary));
    changed = layout;
    changed.earliest_start_limit = true;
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
    CHECK(expect_report(__func__,__LINE__,result).timing_pass());
    CHECK(ticks(dir)=="0\n1\n2\n3\n");
    dir.previous(prior_boot);
    CHECK(!inspect_stream_checkpoint(dir.path));
    CHECK(failed(launch(dir,{3,30,9,1},1,Mode::Normal),Error::InvalidBoundary));
}

// Each negative matrix needs a fresh, real recovery boundary. Running
// both serially can spend most of the available interval on rejections.
enum class BoundaryChecks { Checkpoint, Dispatch };

template<class Run>
void reject_checkpoint_changes(const Directory& dir,const ProcessLayout& groups,bool guarded,
                               const Run& run_window) {
    const auto reserve = groups.checkpoint_reserve_bytes;
    const auto direct = groups.checkpoint_direct_4k;
    // A checksummed but malformed padded cut is not an activation grant.
    auto image = detail::DurableFile::open(dir.path,false);
    CHECK(image);
    ipc::wire::Writer valid;
    valid.bytes = image->load();
    const auto expected = reserve ? reserve-detail::DurableFile::envelope_bytes :
                                    detail::DurableFile::window_bytes;
    ipc::wire::Reader wire{valid.bytes};
    const auto tag = std::string(guarded ? "cpu-cut-reconciled-" : "cpu-cut-");
    const int probe = openat(image->directory_fd(),".",O_TMPFILE|O_WRONLY|O_CLOEXEC,0600);
    if (probe<0) {
        CHECK(errno==EOPNOTSUPP || errno==EINVAL || errno==EISDIR);
        CHECK(wire.string()==tag+"1");
    } else {
        CHECK(!close(probe));
        CHECK(valid.bytes.size()==expected && wire.string()==tag+(reserve ? "3" : "2"));
        CHECK(valid.bytes.back()==0);
        auto truncated = valid;
        truncated.bytes.pop_back();
        CHECK(image->save(truncated));
        image.reset();
        CHECK(failed(run_window(next,groups),Error::InvalidBoundary));
        image = detail::DurableFile::open(dir.path,false);
        CHECK(image);
        for (auto offset : {1u,256u,257u}) {
            auto invalid = valid;
            CHECK(invalid.bytes.at(expected-offset)==0);
            invalid.bytes.at(expected-offset) = 7;
            CHECK(image && image->save(invalid));
            image.reset();
            CHECK(failed(run_window(next,groups),Error::InvalidBoundary));
            image = detail::DurableFile::open(dir.path,false);
        }
        CHECK(image && image->save(valid));
    }
    image.reset();
    auto changed = groups;
    changed.handoff_advance_us = 0;
    CHECK(failed(run_window(next,changed),Error::InvalidBoundary));
    changed = groups;
    changed.unlock_intent_notify = true;
    CHECK(failed(run_window(next,changed),Error::InvalidBoundary));
    changed = groups;
    changed.pause_intent = true;
    CHECK(failed(run_window(next,changed),guarded ? Error::InvalidProgram : Error::InvalidBoundary));
    changed = groups;
    changed.hint_before_collect = true;
    CHECK(failed(run_window(next,changed),guarded ? Error::InvalidProgram : Error::InvalidBoundary));
    changed = groups;
    changed.intent_poll_us = guarded ? 100 : 0;
    CHECK(failed(run_window(next,changed),guarded ? Error::InvalidProgram : Error::InvalidBoundary));
    changed = groups;
    changed.checkpoint_worker_planner_per_window = !groups.checkpoint_worker_planner_per_window;
    CHECK(failed(run_window(next,changed),Error::InvalidBoundary));
    changed = groups;
    changed.checkpoint_lanes_per_window = !groups.checkpoint_lanes_per_window;
    CHECK(failed(run_window(next,changed),Error::InvalidBoundary));
    changed = groups;
    changed.checkpoint_planner_per_window = !groups.checkpoint_planner_per_window;
    changed.intent_poll_us = 0;
    CHECK(failed(run_window(next,changed),Error::InvalidBoundary));
    changed = groups;
    changed.restore_reply_poll_us = 1;
    CHECK(failed(run_window(next,changed),Error::InvalidBoundary));
    changed = groups;
    changed.restore_poll_us = 1;
    CHECK(failed(run_window(next,changed),Error::InvalidBoundary));
    changed = groups;
    changed.checkpoint_reply_poll_us = guarded ? 0 : 100;
    CHECK(failed(run_window(next,changed),Error::InvalidBoundary));
    changed = groups;
    changed.checkpoint_poll_us = 1;
    CHECK(failed(run_window(next,changed),Error::InvalidBoundary));
    changed = groups;
    changed.checkpoint_stage_us = 50000;
    CHECK(failed(run_window(next,changed),Error::InvalidBoundary));
    changed = groups;
    changed.checkpoint_reserve_us = 50000;
    CHECK(failed(run_window(next,changed),Error::InvalidBoundary));
    changed = groups;
    changed.standby_presync = !groups.standby_presync;
    CHECK(failed(run_window(next,changed),Error::InvalidBoundary));
    changed = groups;
    changed.checkpoint_precreate = !groups.checkpoint_precreate;
    CHECK(failed(run_window(next,changed),direct ? Error::InvalidProgram : Error::InvalidBoundary));
    changed = groups;
    if (reserve==4096) {
        changed.checkpoint_sealed_4k = true;
        CHECK(failed(run_window(next,changed),direct ? Error::InvalidProgram : Error::InvalidBoundary));
        changed = groups;
        changed.checkpoint_direct_4k = !direct;
        changed.checkpoint_precreate = false;
        CHECK(failed(run_window(next,changed),Error::InvalidBoundary));
        changed = groups;
        changed.checkpoint_direct_4k = false;
    }
    changed.checkpoint_reserve_bytes = reserve ? 0 : 4096;
    CHECK(failed(run_window(next,changed),Error::InvalidBoundary));
}

template<class Run>
void reject_dispatch_changes(const ProcessLayout& groups,bool guarded,const Run& run_window) {
    auto changed = groups;
    changed.stream_prepare_order = {"two","one"};
    CHECK(failed(run_window(next,changed),Error::InvalidBoundary));
    changed = groups;
    changed.stream_tiebreak_lanes = {"reader","writer"};
    CHECK(failed(run_window(next,changed),Error::InvalidBoundary));
    changed = groups;
    changed.interior_poll_lanes = {"reader"};
    CHECK(failed(run_window(next,changed),Error::InvalidBoundary));
    changed.interior_poll_lanes.clear();
    CHECK(failed(run_window(next,changed),Error::InvalidBoundary));
    changed = groups;
    changed.interior_poll_single = true;
    CHECK(failed(run_window(next,changed),Error::InvalidBoundary));
    changed = groups;
    changed.interior_poll_us = 1;
    CHECK(failed(run_window(next,changed),Error::InvalidBoundary));
    changed = groups;
    if (guarded) {
        changed.receipt_timer_lead_us = 0;
        changed.receipt_timer_spin_us = 40;
        CHECK(failed(run_window(next,changed),Error::InvalidBoundary));
        changed = groups;
        ++changed.receipt_timer_lead_us;
        CHECK(failed(run_window(next,changed),Error::InvalidBoundary));
        changed.receipt_timer_lead_us = 0;
    }
    changed.receipt_wake = ReceiptWake::Timer;
    CHECK(failed(run_window(next,changed),Error::InvalidBoundary));
    changed.receipt_wake = ReceiptWake::Unlocked;
    CHECK(failed(run_window(next,changed),Error::InvalidBoundary));
    changed = groups;
    changed.release_source_peers = true;
    CHECK(failed(run_window(next,changed),Error::InvalidBoundary));
    changed = groups;
    changed.release_mailbox_after_scheduler = true;
    if (guarded) {
        changed.release_only_on_timer = true;
        CHECK(failed(run_window(next,changed),Error::InvalidBoundary));
        changed.release_only_on_timer = false;
        changed.release_only_on_signal = true;
        CHECK(failed(run_window(next,changed),Error::InvalidBoundary));
        changed.release_only_on_signal = false;
    }
    CHECK(failed(run_window(next,changed),Error::InvalidBoundary));
    changed = groups;
    cpu_set_t permitted{};
    CHECK(sched_getaffinity(0,sizeof(permitted),&permitted)==0);
    if (CPU_COUNT(&permitted)>1) {
        changed.stream_master_cpu = sched_getcpu();
        CHECK(*changed.stream_master_cpu>=0 && failed(run_window(next,changed),Error::InvalidBoundary));
        changed.stream_master_cpus = {*changed.stream_master_cpu};
        changed.stream_master_cpu.reset();
        CHECK(failed(run_window(next,changed),Error::InvalidBoundary));
        changed.stream_share_master_cpus = true;
        CHECK(failed(run_window(next,changed),Error::InvalidBoundary));
        changed.stream_share_master_cpus = false;
        changed.stream_separate_dispatchers = {groups.processes.begin()->second};
        CHECK(failed(run_window(next,changed),Error::InvalidBoundary));
        changed = groups;
    }
    changed.stream_register_poll_us = 100;
    CHECK(failed(run_window(next,changed),Error::InvalidBoundary));
    changed = groups;
    changed.stream_ready_poll_us = 200;
    CHECK(failed(run_window(next,changed),Error::InvalidBoundary));
    changed.ready_poll_after_load = true;
    CHECK(failed(run_window(next,changed),Error::InvalidBoundary));
    changed = groups;
    changed.stream_stop_poll_us = 50;
    CHECK(failed(run_window(next,changed),Error::InvalidBoundary));
    changed = groups;
    changed.stream_start_on_dispatch = {groups.processes.begin()->second};
    CHECK(failed(run_window(next,changed),Error::InvalidBoundary));
    changed = groups;
    changed.stream_notify_after_ready = {groups.processes.begin()->second};
    CHECK(failed(run_window(next,changed),Error::InvalidBoundary));
    changed = groups;
    changed.stream_prepare_poll_us = 100;
    CHECK(failed(run_window(next,changed),Error::InvalidBoundary));
    changed = groups;
    changed.stream_load_poll_us = 100;
    CHECK(failed(run_window(next,changed),Error::InvalidBoundary));
    changed = groups;
    changed.receipt_post_spin_us = 8;
    CHECK(failed(run_window(next,changed),Error::InvalidBoundary));
    changed = groups;
    changed.poll_after_claim = true;
    CHECK(failed(run_window(next,changed),Error::InvalidBoundary));
    changed.poll_other_cpu = true;
    CHECK(failed(run_window(next,changed),Error::InvalidBoundary));
    changed = groups;
    changed.receipt_poll_us = 0;
    changed.receipt_park_spin_us = 8;
    CHECK(failed(run_window(next,changed),Error::InvalidBoundary));
    changed.receipt_park_spin_us = 0;
    CHECK(failed(run_window(next,changed),Error::InvalidBoundary));
    changed.stream_receipt_lane.clear();
    if (guarded) {
        CHECK(failed(run_window(next,changed),Error::InvalidProgram));
        changed.receipt_timer_lead_us = 0;
        changed.receipt_wake = ReceiptWake::Locked;
    }
    CHECK(failed(run_window(next,changed),Error::InvalidBoundary));
}

void advanced_boundary(std::size_t reserve=0,bool guarded=false,bool direct=false,
                       BoundaryChecks checks=BoundaryChecks::Checkpoint) {
    Directory dir;
    auto groups = layout;
    groups.handoff_advance_us = 150000;
    groups.earliest_start_limit = true;
    groups.stream_tiebreak_lanes = {"writer","reader"};
    groups.stream_receipt_lane = "writer";
    groups.receipt_poll_us = 40;
    if (guarded) {
        groups.receipt_wake = ReceiptWake::Timer;
        groups.receipt_timer_lead_us = 80;
    }
    groups.interior_poll_us = 80;
    groups.interior_poll_lanes = {"writer"};
    groups.checkpoint_reserve_bytes = reserve;
    groups.checkpoint_direct_4k = direct;
    groups.checkpoint_precreate = guarded && !direct;
    if (direct) {
        const int fd = open(dir.path.c_str(),O_TMPFILE|O_WRONLY|O_CLOEXEC|O_DIRECT,0600);
        if (fd<0) {
            CHECK(errno==EOPNOTSUPP || errno==EINVAL || errno==EISDIR);
            return;
        }
        CHECK(!close(fd));
    }
    if (guarded) groups.checkpoint_poll_us = 700;
    groups.checkpoint_planner_per_window = guarded;
    if (!guarded) groups.intent_poll_us = 300;
    ++groups.slots;
    const auto boundary = dag.window_us-groups.handoff_advance_us;
    auto run_window = [&](RunId id,const ProcessLayout& config,StreamHooks hooks={}) {
        if (guarded) hooks.checkpoint = StreamCheckpoint{dir.path,"counter-v1",!(id==first),
            [](const StreamRecoveryPoint& actual) { return actual.reconciliation_required; }};
        return launch(dir,id,id==first ? 0 : 1,Mode::Normal,hooks,"counter-v1",config);
    };
    StreamHooks stop;
    int retired = 0, offers = 0;
    stop.offer = [&](RunId run,const ipc::Packet& packet) {
        CHECK(run==first && !packet.empty() && !retired);
        ++offers;
    };
    stop.stop = [&] { return retired==1; };
    stop.retired = [&](Time index,const DeploymentReport& frame) {
        CHECK(!index && frame.begin_us==0 && frame.end_us==boundary);
        ++retired;
        return true;
    };
    auto initial = run_window(first,groups,stop);
    CHECK(expect_report(__func__,__LINE__,initial).requested_stop && offers==1);
    // A prepared successor is not a request to supersede the current cut.
    const auto point = inspect_stream_checkpoint(dir.path);
    CHECK(point && point->previous==first && point->next_begin_us==boundary && ticks(dir)=="0\n1\n");
    CHECK(point->reconciliation_required==guarded);
    auto margin = [&] {
        using namespace std::chrono;
        return point->origin_us+boundary-duration_cast<microseconds>(
            steady_clock::now().time_since_epoch()).count();
    };
    const auto before = margin();
    if (checks==BoundaryChecks::Checkpoint) reject_checkpoint_changes(dir,groups,guarded,run_window);
    else reject_dispatch_changes(groups,guarded,run_window);
    CHECK(inspect_stream_checkpoint(dir.path)==point);
    const auto after = margin();
    std::cerr << "matrix=" << (checks==BoundaryChecks::Checkpoint ? "checkpoint" : "dispatch")
              << " reserve=" << reserve << " guarded=" << guarded
              << " initial_margin_us=" << before << " remaining_us=" << after << '\n';
    // An expired checkpoint could make an invalid layout look rejected.
    // Both matrices must still complete a real resume on the original clock.
    CHECK(after>0);
    StreamHooks resume;
    resume.retired = [&](Time index,const DeploymentReport& frame) {
        CHECK(index==1 && frame.begin_us==boundary && frame.end_us==2*dag.window_us);
        CHECK(frame.runtime.activation==point->origin_us+boundary);
        return true;
    };
    // Spelling out the inherited reply budget must accept older cuts.
    auto explicit_poll = groups;
    explicit_poll.checkpoint_reply_poll_us = groups.checkpoint_poll_us;
    const auto result = run_window(next,explicit_poll,resume);
    CHECK(expect_report(__func__,__LINE__,result).timing_pass());
    const auto finite = inspect_stream_checkpoint(dir.path);
    CHECK(finite && finite->next_begin_us==2*dag.window_us && ticks(dir)=="0\n1\n2\n3\n");
    const RunId third{3,30,9,1};
    const auto last = run_window(third,groups);
    CHECK(expect_report(__func__,__LINE__,last).timing_pass());
    CHECK(ticks(dir)=="0\n1\n2\n3\n4\n5\n");
}

void hot_standby(Time restore_poll_us=0,std::optional<Time> reply={},bool concurrent=false,bool placed=false,bool rewrite=false) {
    Directory dir;
    auto groups = layout;
    if (placed) {
        const int cpu = sched_getcpu();
        CHECK(cpu>=0 && cpu<CPU_SETSIZE);
        groups.restore_wait_cpus.emplace("one",cpu);
    }
    groups.restore_poll_us = restore_poll_us;
    groups.restore_reply_poll_us = reply;
    groups.checkpoint_planner_per_window = restore_poll_us!=0;
    groups.standby_presync = restore_poll_us!=0;
    if (groups.standby_presync) {
        groups.standby_image_presync = true;
        groups.parallel_standby_sync = reply.has_value();
        groups.standby_sync_during_release = concurrent;
        groups.checkpoint_sealed_4k = true;
        groups.checkpoint_reserve_bytes = 4096;
    }
    if (rewrite) {
        groups.standby_rewrite_4k = true;
        groups.checkpoint_sealed_4k = true;
        groups.checkpoint_reserve_bytes = 4096;
    }
    groups.checkpoint_lanes_per_window = restore_poll_us!=0;
    groups.checkpoint_worker_planner_per_window = restore_poll_us!=0;
    auto [sender,receiver] = ipc::Channel::pair();
    const auto parent = getpid();
    const auto pid = fork();
    CHECK(pid>=0);
    if (!pid) {
        CHECK(!setpgid(0,0));
        receiver.close();
        StreamHooks primary;
        primary.checkpoint = StreamCheckpoint{dir.path,"counter-v1",false,
            [](const StreamRecoveryPoint&) { return false; }};
        primary.offer = [&](RunId run,const ipc::Packet& packet) {
            CHECK(run==first && sender.send_packet(packet)==ipc::Status::Ok);
        };
        if (groups.standby_presync) primary.commit_notices = &sender;
        primary.retired = [&](Time index,const DeploymentReport&) -> bool {
            ipc::Packet ack;
            CHECK(!index && sender.receive_packet(parent,ack,std::chrono::seconds(3))==ipc::Status::Ok);
            CHECK(ack==ipc::Packet{9});
            _exit(23);
        };
        launch(dir,first,0,Mode::Normal,primary,"counter-v1",groups);
        _exit(1);
    }
    sender.close();
    ipc::Packet packet;
    CHECK(receiver.receive_packet(pid,packet,std::chrono::seconds(3))==ipc::Status::Ok);
    StreamHooks hooks;
    int calls = 0;
    bool approve = false;
    Time origin = 0;
    hooks.checkpoint = StreamCheckpoint{dir.path,"counter-v1",true,[&](const StreamRecoveryPoint& actual) {
        ++calls;
        origin = actual.origin_us;
        CHECK(!inspect_stream_checkpoint(dir.path));
        return approve && actual.previous==first && ticks(dir)=="0\n1\n";
    }};
    hooks.standby = StreamStandby{first,packet,[]{return true;}};
    TakeoverTrace trace;
    hooks.takeover_trace = &trace;
    auto try_resume = [&](Mode mode=Mode::Normal) {
        return launch(dir,next,2,mode,hooks,"counter-v1",groups);
    };
    auto changed = groups;
    if (placed) {
        changed.restore_wait_cpus.clear();
        CHECK(failed(launch(dir,next,2,Mode::Normal,hooks,"counter-v1",changed),Error::InvalidBoundary));
        cpu_set_t allowed{};
        CHECK(!sched_getaffinity(0,sizeof(allowed),&allowed));
        for (int cpu=0; cpu<CPU_SETSIZE; ++cpu) if (!CPU_ISSET(cpu,&allowed)) {
            changed.restore_wait_cpus.emplace("one",cpu);
            CHECK(failed(launch(dir,next,2,Mode::Normal,hooks,"counter-v1",changed),Error::WorkerUnavailable));
            break;
        }
        changed = groups;
    }
    if (groups.standby_image_presync) {
        changed.standby_sync_during_release = false;
        if (concurrent)
            CHECK(failed(launch(dir,next,2,Mode::Normal,hooks,"counter-v1",changed),Error::InvalidBoundary));
        changed.parallel_standby_sync = !groups.parallel_standby_sync;
        CHECK(failed(launch(dir,next,2,Mode::Normal,hooks,"counter-v1",changed),Error::InvalidBoundary));
        changed.parallel_standby_sync = false;
        changed.standby_image_presync = false;
        CHECK(failed(launch(dir,next,2,Mode::Normal,hooks,"counter-v1",changed),Error::InvalidBoundary));
        changed = groups;
    }
    changed.restore_reply_poll_us = reply.value_or(restore_poll_us) ? 0 : 1000;
    CHECK(failed(launch(dir,next,2,Mode::Normal,hooks,"counter-v1",changed),Error::InvalidBoundary));
    changed = groups;
    if (!reply) groups.restore_reply_poll_us = restore_poll_us; // equivalent explicit value
    changed.restore_poll_us = restore_poll_us ? 0 : 1000;
    CHECK(failed(launch(dir,next,2,Mode::Normal,hooks,"counter-v1",changed),Error::InvalidBoundary));
    // A false release signal cannot displace the live group.
    CHECK(failed(try_resume(),Error::InvalidBoundary) && !calls);
    CHECK(trace.released && !trace.verified && !trace.restored && !trace.durable);
    CHECK(!trace.locked && !trace.syncing && !trace.synced && !trace.loaded);
    hooks.standby->previous.version++;
    CHECK(failed(try_resume(),Error::InvalidBoundary));
    hooks.standby->previous = first;
    CHECK(failed(try_resume(Mode::ColdOnly),Error::CallbackFailed));
    if (groups.standby_presync) {
        hooks.commit_notices = &receiver;
        CHECK(failed(try_resume(),Error::InvalidProgram)); // missing peer
        hooks.standby->primary = pid;
    }
    hooks.standby->await_release = [&] {
        CHECK(!inspect_stream_checkpoint(dir.path));
        CHECK(bool(trace.presync_queued)==concurrent && !trace.presync_joined);
        if (concurrent) CHECK(!trace.presync_end && !trace.locked);
        CHECK(receiver.send_packet({9})==ipc::Status::Ok);
        int status;
        CHECK(waitpid(pid,&status,0)==pid && WIFEXITED(status) && WEXITSTATUS(status)==23);
        while (waitpid(-pid,&status,0)>0) {}
        return true;
    };
    CHECK(failed(try_resume(),Error::InvalidBoundary) && calls==1);
    if (groups.standby_presync) {
        CHECK(trace.prepared && trace.prepared<=trace.presync_begin && trace.presync_begin<=trace.presync_end);
        CHECK(trace.presync_end<=trace.released && trace.reused_directory_sync);
        if (concurrent) CHECK(trace.prepared<=trace.presync_queued && trace.presync_queued<=trace.presync_begin &&
                              trace.presync_end<=trace.presync_joined && trace.presync_joined<=trace.released);
        CHECK(trace.presync_directory_begin>=trace.presync_begin && trace.presync_directory_begin<=trace.presync_end);
        CHECK(bool(trace.presync_image_end)==groups.standby_image_presync);
        CHECK(!trace.load_image_end && trace.presync_directory_begin<=trace.presync_directory_end);
        CHECK(trace.presync_begin==std::min(trace.presync_image_begin,trace.presync_directory_begin));
        CHECK(trace.presync_end==std::max(trace.presync_image_end,trace.presync_directory_end));
        CHECK(trace.presync_image_begin<=trace.presync_image_end);
        if (!groups.parallel_standby_sync) CHECK(trace.presync_image_end<=trace.presync_directory_begin);
        // Leave the channel at EOF. Retries must sync normally under lock.
    }
    CHECK(trace.locked>=trace.released && trace.syncing>=trace.locked &&
          trace.synced>=trace.syncing && trace.loaded>=trace.synced && !trace.verified);
    hooks.standby->await_release = []{return true;};
    approve = true;
    hooks.standby->preview.back() ^= 1; // Valid encoding, unequal retention limit.
    CHECK(failed(try_resume(),Error::InvalidBoundary) && calls==1);
    hooks.standby->preview = packet;
    CHECK(failed(try_resume(Mode::Reject),Error::CallbackFailed) && calls==2);
    CHECK(trace.verified>=trace.released && trace.released && !trace.restored && !trace.durable);
    CHECK(!trace.intent.closing && !trace.intent.directory_end);
    CHECK(trace.restore_sent.front()>=trace.verified && !trace.restore_acked.front());
    CHECK(!trace.guard_ready && !trace.first_check);
    CHECK(inspect_stream_checkpoint(dir.path) && ticks(dir)=="0\n1\n");
    hooks.retired = [&](Time index,const DeploymentReport& frame) {
        CHECK(frame.runtime.activation==origin+index*dag.window_us);
        CHECK(frame.runtime.first_recovery_check_us==(index==1 ? trace.first_check : 0));
        CHECK(trace.domain_count==frame.runtime.domains.size());
        for (const auto& [id,domain] : frame.runtime.domains) {
            const auto stamp = trace.domain_checks.at(id-1);
            CHECK(domain.recovery_check_us==(index==1 ? stamp : 0));
            CHECK(domain.activate_sending_us>=domain.ready_received_us);
            if (index==1) CHECK(domain.activate_sending_us==stamp);
            CHECK(stamp>=trace.first_check && stamp<origin+dag.window_us);
            if (id==1) CHECK(stamp==trace.first_check);
            else CHECK(stamp>=trace.domain_checks[id-2]);
        }
        CHECK(frame.remote_inputs.size()==2);
        for (const auto& link : frame.remote_inputs) CHECK(link.published && !link.late());
        return true;
    };
    hooks.audit_inputs = true;
    if (placed) hooks.standby->await_release = [&] {
        // Ready is sent just before entering the receive. Observe both live
        // dispatchers before allowing the Master to send either state.
        pid_t one = 0, two = 0;
        CHECK(std::ifstream(dir.path+"/pid-a") >> one);
        CHECK(std::ifstream(dir.path+"/pid-b") >> two);
        CHECK(one>0 && two>0 && one!=two);
        cpu_set_t expected{}, actual{}, inherited{};
        CPU_SET(groups.restore_wait_cpus.at("one"),&expected);
        CHECK(!sched_getaffinity(0,sizeof(inherited),&inherited));
        CHECK(!sched_getaffinity(two,sizeof(actual),&actual) && CPU_EQUAL(&actual,&inherited));
        const auto until = std::chrono::steady_clock::now()+std::chrono::milliseconds(200);
        do {
            CHECK(!sched_getaffinity(one,sizeof(actual),&actual));
            if (CPU_EQUAL(&actual,&expected)) return true;
            std::this_thread::sleep_for(std::chrono::microseconds(50));
        } while (std::chrono::steady_clock::now()<until);
        return false;
    };
    const auto result = try_resume(placed ? Mode::CheckMask : Mode::Normal);
    CHECK(expect_report(__func__,__LINE__,result).timing_pass() && calls==3);
    CHECK(!trace.presync_begin && !trace.reused_directory_sync);
    CHECK(!trace.presync_queued && !trace.presync_joined);
    CHECK(trace.released && trace.verified>=trace.released && trace.restored>=trace.verified &&
          trace.durable>=trace.restored && trace.durable<origin+dag.window_us);
    Time previous = trace.verified;
    for (const auto* stamps : {&trace.restore_sent,&trace.restore_acked}) {
        for (std::size_t i=0; i<stamps->size(); ++i) {
            const auto stamp = stamps->at(i);
            if (i>=trace.domain_count) CHECK(!stamp);
            else {
                CHECK(previous<=stamp && stamp<=trace.restored);
                previous = stamp;
            }
        }
    }
    CHECK(trace.durable<=trace.guard_ready && trace.guard_ready<=trace.first_check &&
          trace.first_check<origin+dag.window_us);
    const auto& marker = trace.intent;
    CHECK((!marker.file_begin && !marker.file_end) ||
          (marker.file_begin>=trace.restored && marker.file_end>=marker.file_begin));
    if (rewrite) {
        CHECK(marker.file_begin && marker.file_end<=marker.closing && marker.closing<=trace.durable);
        CHECK(!marker.renaming && !marker.renamed && !marker.directory_begin && !marker.directory_end);
    } else CHECK(marker.closing>=std::max(trace.restored,marker.file_end) &&
          marker.closing<=marker.renaming && marker.renaming<=marker.renamed &&
          marker.renamed<=marker.directory_begin && marker.directory_begin<=marker.directory_end &&
          marker.directory_end<=trace.durable);
    CHECK(trace.locked>=trace.released && trace.syncing>=trace.locked &&
          trace.synced>=trace.syncing && trace.loaded>=trace.synced && trace.verified>=trace.loaded);
    CHECK(ticks(dir)=="0\n1\n2\n3\n4\n5\n");
    const auto point = inspect_stream_checkpoint(dir.path);
    CHECK(point && point->previous.version==next.version+1 && point->next_begin_us==3*dag.window_us);
}

void dispatcher_preview(bool only=false) {
    using namespace std::chrono;
    Directory dir;
    auto selected = layout;
    selected.stream_master_cpus = {sched_getcpu()};
    CHECK(*selected.stream_master_cpus.begin()>=0);
    selected.stream_master_only = only;
    selected.stream_receipt_lane = "writer";
    selected.checkpoint_sealed_4k = true;
    selected.checkpoint_reserve_bytes = 4096;
    if (!only) {
        selected.stream_share_master_cpus = true;
        selected.stream_shared_dispatchers = {"one"};
        selected.stream_exclude_dispatcher_lanes = {"writer"};
    }
    selected.stream_load_poll_us = 200;
    selected.stream_load_poll_processes = {"two"};
    selected.stream_register_poll_us = 500;
    selected.register_poll_after_first = true;
    const auto codec = mock_codec();
    detail::Exchange pool({},selected,codec,next);
    detail::StreamCut primary;
    StreamCheckpoint options{dir.path,"placement",false};
    BoundaryState boundary;
    std::map<std::string,Time> expires;
    CHECK(primary.open(options,dag,selected,first,{},boundary,expires,pool,nullptr));
    const auto origin = duration_cast<microseconds>(steady_clock::now().time_since_epoch()).count();
    boundary.at = dag.window_us;
    StreamStandby hot{first,primary.preview(first,origin,boundary,expires),[]{return true;}};
    options.resume = true;
    auto accepts = [&](const ProcessLayout& candidate) {
        BoundaryState state;
        detail::StreamCut standby;
        return standby.open(options,dag,candidate,next,{},state,expires,pool,&hot);
    };
    auto changed = selected;
    changed.stream_receipt_lane.clear();
    changed.stream_receipt_lanes = {"writer"};
    CHECK(accepts(changed));
    changed.standby_rewrite_4k = true;
    CHECK(!accepts(changed));
    changed.standby_rewrite_4k = false;
    changed.direct_intent_prewrite = true;
    CHECK(!accepts(changed));
    changed.direct_intent_prewrite = false;
    changed.rewrite_primary_intent = true;
    CHECK(!accepts(changed));
    changed.rewrite_primary_intent = false;
    changed.stream_receipt_lanes.insert("reader");
    CHECK(!accepts(changed));
    changed = selected;
    if (only) {
        changed.process_cpus["one"] = selected.stream_master_cpus;
        CHECK(!accepts(changed));
        changed = selected;
        changed.stream_place_master_planner = true;
        CHECK(!accepts(changed));
        changed = selected;
        changed.stream_master_only = false;
        CHECK(!accepts(changed) && accepts(selected));
        return;
    }
    changed.register_poll_after_first = false;
    CHECK(!accepts(changed));
    changed = selected;
    changed.stream_load_poll_processes = {"one"};
    CHECK(!accepts(changed));
    changed.stream_load_poll_processes.clear();
    CHECK(!accepts(changed));
    changed = selected;
    changed.stream_lane_cpus["reader"] = selected.stream_master_cpus;
    CHECK(!accepts(changed));
    changed = selected;
    changed.stream_exclude_dispatcher_lanes.clear();
    CHECK(!accepts(changed));
    changed = selected;
    changed.stream_shared_dispatchers = {"two"};
    CHECK(!accepts(changed));
    changed.stream_shared_dispatchers.clear();
    CHECK(!accepts(changed));
    CHECK(accepts(selected));
}

void prepared_marker(bool paired,bool direct=false,bool reuse=false) {
    Directory dir;
    if (direct) {
        const int fd = open(dir.path.c_str(),O_TMPFILE|O_DIRECT|O_WRONLY|O_CLOEXEC,0600);
        if (fd<0) {
            CHECK(errno==EOPNOTSUPP || errno==EINVAL || errno==EISDIR);
            return;
        }
        CHECK(!close(fd));
    }
    auto groups = layout;
    groups.checkpoint_sealed_4k = true;
    groups.checkpoint_reserve_bytes = 4096;
    groups.paired_intent_prewrite = paired;
    groups.direct_intent_prewrite = direct;
    groups.rewrite_primary_intent = reuse;
    const auto codec = mock_codec();
    detail::Exchange pool({},groups,codec,first);
    detail::StreamCut primary;
    BoundaryState boundary;
    std::map<std::string,Time> expires;
    CHECK(primary.open({dir.path,"staged",false},dag,groups,first,{},boundary,expires,pool,nullptr));
    CHECK(primary.begin(first));
    auto run = first;
    for (int i=0;i<2;++i) {
        CHECK(primary.stage_next_intent(run,nullptr,i==0));
        CHECK(!primary.stage_next_intent(run,nullptr,false));
        CHECK(primary.reserve_window(run,nullptr));
        auto successor = run;
        ++successor.version;
        CHECK(!primary.begin(successor)); // staged but not sealed
        boundary.at += dag.window_us;
        CHECK(primary.commit({}, {},run,1,boundary,expires,pool,std::chrono::seconds(1),nullptr,{}));
        for (auto field : {&RunId::session,&RunId::master_boot,&RunId::epoch,&RunId::version}) {
            auto wrong = successor;
            ++(wrong.*field);
            CHECK(!primary.begin(wrong));
        }
        detail::SyncTimes times;
        CHECK(primary.begin(successor,&times));
        if (reuse) CHECK(times.file_span.begin && !times.directory_span.begin && !times.renaming);
        else CHECK(times.directory_span.begin && times.directory_span.end>=times.directory_span.begin);
        run = successor;
    }
}

void expired_promotion() {
    using namespace std::chrono;
    Directory dir;
    const auto codec = mock_codec();
    detail::Exchange pool({},layout,codec,next);
    detail::StreamCut standby;
    StreamHooks hooks;
    TakeoverTrace trace;
    hooks.takeover_trace = &trace;
    hooks.checkpoint = StreamCheckpoint{dir.path,"expiry",false};
    steady_clock::time_point deadline;
    {
        detail::StreamCut primary;
        BoundaryState boundary;
        std::map<std::string,Time> expires;
        CHECK(primary.open(*hooks.checkpoint,dag,layout,first,{},boundary,expires,pool,nullptr));
        CHECK(primary.begin(first)); // Valid envelope, not a restorable checkpoint.
        deadline = steady_clock::now()+150ms;
        boundary.at = dag.window_us;
        const auto origin = duration_cast<microseconds>(deadline.time_since_epoch()).count()-boundary.at;
        auto preview = primary.preview(first,origin,boundary,expires);
        hooks.checkpoint->resume = true;
        hooks.standby = StreamStandby{first,std::move(preview),[]{return true;}};
        CHECK(standby.open(*hooks.checkpoint,dag,layout,next,{},boundary,expires,pool,&*hooks.standby));
    }
    std::this_thread::sleep_until(deadline);
    CHECK(!standby.promote(hooks,dag,layout,next,{},pool));
    CHECK(trace.locked && trace.syncing>=trace.locked && trace.synced>=trace.syncing);
    CHECK(!trace.loaded && !trace.verified && standby.waiting());
}

void follow(bool replay) {
    Directory dir;
    auto [sender,receiver] = ipc::Channel::pair();
    const auto pid = fork();
    CHECK(pid>=0);
    if (!pid) {
        CHECK(!setpgid(0,0));
        receiver.close();
        StreamHooks active;
        active.offer = [&](RunId run,const ipc::Packet& packet) {
            CHECK(sender.send_packet(packet)==ipc::Status::Ok);
            if (replay && run==first) CHECK(sender.send_packet(packet)==ipc::Status::Ok);
        };
        active.retired = [&](Time index,const DeploymentReport&) {
            if (index==1 || replay) _exit(23);
            return true;
        };
        launch(dir,first,0,Mode::Normal,active);
        _exit(1);
    }
    sender.close();
    auto reap = [&] {
        int status;
        CHECK(waitpid(pid,&status,0)==pid && WIFEXITED(status) && WEXITSTATUS(status)==23);
        while (waitpid(-pid,&status,0)>0) {}
    };
    StreamHooks hooks;
    hooks.checkpoint = StreamCheckpoint{dir.path,"counter-v1",true};
    auto ready = first;
    int confirmations = 0;
    auto result = follow_stream(dag,registry(Mode::Normal,dir),layout,
        {std::move(receiver),pid,first,[&](RunId prior) {
            CHECK(!replay && prior.version==first.version+1 && !confirmations++);
            reap();
            return true;
        },[&](RunId prior) { CHECK(prior==ready); ++ready.version; }},1,mock_codec(),hooks);
    if (replay) {
        CHECK(!confirmations && failed(result,Error::InvalidBoundary));
        reap();
        CHECK(ticks(dir)=="0\n1\n");
    } else {
        CHECK(ready.version==first.version+2 && confirmations==1);
        CHECK(expect_report(__func__,__LINE__,result).timing_pass());
        CHECK(ticks(dir)=="0\n1\n2\n3\n4\n5\n");
    }
}

// A Ready echo and a committed notice grant no execution rights. A
// mismatched or repeated notice must be rejected even from the right pid.
enum class ReleaseTest { Normal, Refuse, Throw };
void invalid_notice(bool duplicate,bool direct=false,ReleaseTest test=ReleaseTest::Normal) {
    Directory dir;
    auto groups = layout;
    groups.standby_presync = true;
    groups.standby_sync_during_release = test!=ReleaseTest::Normal;
    auto [sender,receiver] = ipc::Channel::pair();
    const auto parent = getpid();
    const auto pid = fork();
    CHECK(pid>=0);
    if (!pid) {
        receiver.close();
        StreamHooks active;
        ipc::Packet preview;
        active.offer = [&](RunId run,const ipc::Packet& packet) {
            CHECK(run==first && sender.send_packet(packet)==ipc::Status::Ok);
            preview = packet;
        };
        active.retired = [&](Time,const DeploymentReport&) {
            if (!direct) {
                ipc::Packet echo;
                CHECK(sender.receive_packet(parent,echo,std::chrono::seconds(1))==ipc::Status::Ok);
                CHECK(echo==preview);
            }
            ipc::wire::Writer w;
            w.string("cpu-committed-1");
            detail::put_run(w,duplicate ? first : next);
            CHECK(sender.send_packet(w.bytes)==ipc::Status::Ok);
            if (duplicate && test==ReleaseTest::Normal) CHECK(sender.send_packet(w.bytes)==ipc::Status::Ok);
            return true;
        };
        auto result = launch(dir,first,1,Mode::Normal,active,"counter-v1",groups);
        CHECK(expect_report(__func__,__LINE__,result).timing_pass());
        _exit(0);
    }
    sender.close();
    StreamHooks hooks;
    TakeoverTrace trace;
    hooks.takeover_trace = &trace;
    hooks.checkpoint = StreamCheckpoint{dir.path,"counter-v1",true};
    bool confirmed = false;
    auto attempt = [&] {
        if (direct) {
            ipc::Packet preview;
            CHECK(receiver.receive_packet(pid,preview,std::chrono::seconds(1))==ipc::Status::Ok);
            hooks.commit_notices = &receiver;
            hooks.standby = StreamStandby{first,std::move(preview),[&] {
                joined(pid);
                confirmed = true;
                if (test==ReleaseTest::Throw) throw std::runtime_error("release failed");
                return test!=ReleaseTest::Refuse;
            },pid};
            return launch(dir,next,1,Mode::Normal,hooks,"counter-v1",groups);
        }
        return follow_stream(dag,registry(Mode::Normal,dir),groups,
            {std::move(receiver),pid,first,[&](RunId) { confirmed = true; return false; },{},true},
            1,mock_codec(),hooks);
    };
    auto result = attempt();
    if (!direct) joined(pid);
    const auto expected = test==ReleaseTest::Throw ? Error::WorkerUnavailable : Error::InvalidBoundary;
    CHECK(confirmed==direct && failed(result,expected) && !trace.released && !trace.locked);
    CHECK(bool(trace.presync_end)==(duplicate && test!=ReleaseTest::Throw) && !trace.reused_directory_sync);
    if (test==ReleaseTest::Refuse) CHECK(trace.presync_queued && trace.presync_joined>=trace.presync_end);
    CHECK(ticks(dir)=="0\n1\n");
}

void late_grant() {
    Directory dir;
    CHECK(expect_report(__func__,__LINE__,launch(dir,first,1,Mode::Normal)).timing_pass());
    const auto point = inspect_stream_checkpoint(dir.path);
    CHECK(point && point->previous==first);
    StreamHooks hooks;
    bool reached = false;
    hooks.offer = [&](RunId run,const ipc::Packet& preview) {
        // Stall after Ready and the durable intent, before Activate.
        CHECK(run==next && !preview.empty());
        reached = true;
        using namespace std::chrono;
        std::this_thread::sleep_until(steady_clock::time_point(
            microseconds(point->origin_us+point->next_begin_us)));
    };
    const auto result = launch(dir,next,1,Mode::Normal,hooks);
    CHECK(reached && failed(result,Error::InvalidBoundary));
    CHECK(std::get<Diagnostic>(result).detail=="recovery activation elapsed");
    CHECK(ticks(dir)=="0\n1\n" && !inspect_stream_checkpoint(dir.path));
    CHECK(failed(launch(dir,next,1,Mode::Normal),Error::InvalidBoundary));
}

void uncertain() {
    Directory dir;
    CHECK(failed(launch(dir,first,2,Mode::Lost),Error::WorkerUnavailable));
    CHECK(ticks(dir)=="0\n1\n2\n");
    CHECK(!inspect_stream_checkpoint(dir.path));
    CHECK(failed(launch(dir,next,1,Mode::Normal),Error::InvalidBoundary));
    CHECK(ticks(dir)=="0\n1\n2\n");
    Directory large;
    CommitTrace trace{1,1,1,1,1};
    StreamHooks hooks;
    std::optional<RuntimeReport> rejected{std::in_place};
    hooks.rejected_timing = &rejected;
    hooks.commit_trace = &trace;
    CHECK(failed(launch(large,first,1,Mode::Oversize,hooks),Error::CallbackFailed));
    CHECK(!rejected);
    CHECK(trace.collecting && !trace.saving && !trace.durable && !trace.file_sync_us && !trace.directory_sync_us);
    CHECK(trace.failure==CutFailure::Collection && trace.version==1 && !trace.events);
    CHECK(failed(launch(large,next,1,Mode::Normal),Error::InvalidBoundary));

    Directory slow;
    int offers = 0;
    hooks.offer = [&](RunId run,const ipc::Packet& preview) {
        ++offers;
        CHECK(run.version==std::uint64_t(offers) && !preview.empty());
        if (offers==2) {
            CHECK(trace.ready && trace.intent_durable && !trace.grant_slack_us);
            CHECK(trace.intent_started && trace.intent_started<=trace.intent_durable);
        }
    };
    auto warmed = layout;
    warmed.pause_intent = true;
    warmed.unlock_intent_notify = true;
    warmed.intent_poll_us = 1; // a late observer must still use ordinary queued publication
    warmed.hint_before_collect = true;
    hooks.retired = [](Time,const DeploymentReport&) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        return true;
    };
    CHECK(failed(launch(slow,first,2,Mode::Slow,hooks,"counter-v1",warmed),Error::CallbackFailed));
    CHECK(offers==2);
    CHECK(trace.failure==CutFailure::Timing && trace.version==2 && trace.events);
    CHECK(rejected && rejected->domains.size()==2);
    std::size_t events = 0;
    for (const auto& [id,domain] : rejected->domains) {
        CHECK(domain.drained && domain.stopped && domain.slice.run.version==2);
        for (const auto& [task,limits] : domain.timing) {
            CHECK(domain.records.count(task));
            events += limits.size();
        }
    }
    CHECK(events==trace.events);
    CHECK(trace.by_limit.at(static_cast<std::size_t>(TimingLimit::Budget))>0);
    std::uint64_t counted = 0;
    for (auto count : trace.by_limit) counted += count;
    CHECK(counted==trace.events && trace.missing_inputs+trace.missed_slots<=trace.incomplete);
    CHECK(trace.grant_slack_us && !trace.collecting && !trace.saving && !trace.durable);
    CHECK(trace.intent_started && trace.intent_durable>=trace.intent_started && trace.ready);
    CHECK(trace.preparing && trace.preparing<=trace.prepare_sent && trace.prepare_sent<=trace.intent_queued);
    CHECK(trace.intent_queued<=trace.intent_started && trace.intent_queued<=trace.ready);
    const auto& hint = trace.intent_hint;
    CHECK(hint.issued && hint.issued+1==hint.until && hint.until<=trace.intent_queued);
    CHECK(!hint.entered || (hint.issued<=hint.entered && hint.entered<=trace.intent_queued));
    CHECK(!hint.parked || (hint.entered && hint.parked>=std::max(hint.entered,hint.until) &&
                          hint.parked<=trace.intent_queued));
    CHECK(trace.intent_file_sync_us+trace.intent_directory_sync_us<=trace.intent_durable-trace.intent_started);
    CHECK(trace.intent_sync.directory_begin>=trace.intent_started &&
          trace.intent_sync.directory_begin<=trace.intent_sync.directory_end &&
          trace.intent_sync.directory_end<=trace.intent_durable);
    CHECK(!trace.checkpoint_sync.file_begin && !trace.checkpoint_sync.directory_begin);
    CHECK(!inspect_stream_checkpoint(slow.path));
    CHECK(failed(launch(slow,next,1,Mode::Normal,{},"counter-v1",warmed),Error::InvalidBoundary));
}

// A timing rejection bypasses storage_ready(). A planner waiting for the
// second prewrite must still stop before its offset, even without tracing.
void cancel_reservation(bool warmed) {
    using namespace std::chrono;
    Directory dir;
    auto groups = layout;
    groups.checkpoint_stage_us = 40000;
    groups.checkpoint_reserve_us = dag.window_us-1;
    if (warmed) groups.intent_poll_us = 1000;
    groups.pause_intent = warmed;
    groups.unlock_intent_notify = warmed;
    std::optional<RuntimeReport> rejected;
    StreamHooks hooks;
    hooks.rejected_timing = &rejected;
    CommitTrace trace;
    if (warmed) hooks.commit_trace = &trace;
    unsigned offers = 0;
    if (warmed) hooks.offer = [&](RunId run,const ipc::Packet& packet) {
        ++offers;
        CHECK(run.version==offers && !packet.empty());
        if (offers==2) {
            CHECK(trace.intent_queued && trace.intent_queued<=trace.intent_started);
            CHECK(trace.intent_wake!=CommitTrace::IntentWake::Locked);
            CHECK(trace.intent_started<=trace.intent_sync.directory_begin);
            CHECK(trace.intent_sync.directory_end>=trace.intent_sync.directory_begin);
            CHECK(trace.intent_sync.directory_end<=trace.intent_durable && !trace.grant_slack_us);
        }
    };
    const auto result = launch(dir,first,3,Mode::Slow,hooks,"counter-v1",groups);
    CHECK(offers==(warmed ? 2u : 0u));
    const auto returned = duration_cast<microseconds>(steady_clock::now().time_since_epoch()).count();
    CHECK(failed(result,Error::CallbackFailed) && rejected && rejected->activation);
    CHECK(returned<rejected->activation+groups.checkpoint_reserve_us);
    CHECK(rejected->domains.size()==2);
    for (const auto& item : rejected->domains) CHECK(item.second.slice.run.version==2);
    // The second window was in flight. Its predecessor cannot be replayed.
    CHECK(!inspect_stream_checkpoint(dir.path));
    CHECK(failed(launch(dir,next,1,Mode::Normal,{},"counter-v1",groups),Error::InvalidBoundary));
    CHECK(waitpid(-1,nullptr,WNOHANG)<0 && errno==ECHILD);
}

// An intent failure after the preceding cut must deny the second preview
// and every activation, even if the group has already reported Ready.
void intent_failure(bool final=false,bool preview=true) {
    Directory dir;
    int offers = 0;
    StreamHooks hooks;
    CommitTrace trace;
    hooks.commit_trace = &trace;
    if (preview) hooks.offer = [&](RunId run,const ipc::Packet&) {
        CHECK(run==first);
        ++offers;
    };
    hooks.retired = [&](Time index,const DeploymentReport&) {
        CHECK(!index && trace.durable);
        // Block both anonymous linkat and the ordinary O_EXCL path.
        return std::filesystem::create_directory(dir.path+"/pending");
    };
    auto groups = layout;
    if (final) groups.checkpoint_planner_per_window = preview;
    else if (preview) {
        groups.intent_poll_us = 1000;
        groups.unlock_intent_notify = true;
    }
    const auto result = launch(dir,first,final ? 2 : 3,Mode::Normal,hooks,"counter-v1",groups);
    CHECK(failed(result,Error::WorkerUnavailable) && offers==(preview ? 1 : 0));
    CHECK(trace.ready && trace.intent_started && !trace.intent_durable && !trace.grant_slack_us);
    CHECK(trace.intent_queued && trace.intent_queued<=trace.intent_started);
    CHECK(!trace.intent_file_sync_us && !trace.intent_directory_sync_us);
    CHECK(!trace.collecting && !trace.durable && ticks(dir)=="0\n1\n");
    const auto point = inspect_stream_checkpoint(dir.path);
    CHECK(point && point->previous==first);
    CHECK(waitpid(-1,nullptr,WNOHANG)<0 && errno==ECHILD);
}

// No preview consumer or standby. Each grant still needs both the
// authenticated Ready messages and this window's durable marker.
void plain_handoff() {
    Directory dir;
    StreamHooks hooks;
    CommitTrace trace;
    hooks.commit_trace = &trace;
    int count = 0;
    hooks.retired = [&](Time index,const DeploymentReport& report) {
        CHECK(index==count++ && trace.durable);
        if (!index) {
            CHECK(!trace.intent_queued);
            return true;
        }
        CHECK(trace.intent_queued && trace.intent_queued<=trace.intent_started);
        CHECK(trace.intent_started<=trace.intent_durable && trace.intent_queued<=trace.ready);
        for (const auto& [_,domain] : report.runtime.domains) {
            CHECK(domain.ready_received_us<=trace.ready && trace.ready<=domain.activate_sending_us);
            CHECK(trace.intent_durable<=domain.activate_sending_us);
        }
        return true;
    };
    const auto result = launch(dir,first,3,Mode::Normal,hooks);
    CHECK(expect_report(__func__,__LINE__,result).timing_pass() && count==3);
    CHECK(waitpid(-1,nullptr,WNOHANG)<0 && errno==ECHILD);
}

using test::ThreadObservation;
bool single_threaded(ThreadObservation* failure=nullptr,const CommitTrace* cut=nullptr,Time index=-1) {
    ThreadObservation observed{};
    if (test::observe_single_thread(observed)) return true;
    if (failure) *failure = observed;
    else {
        const auto& activity = observed.observer;
        std::fprintf(stderr,"Threads=%d samples=%d elapsed_us=%lld last_read_us=%lld "
                            "observer_cpu_ns=%lld voluntary=%lld involuntary=%lld\n",
                     observed.threads,observed.samples,static_cast<long long>(observed.elapsed_us),
                     static_cast<long long>(observed.last_read_us),static_cast<long long>(activity.cpu_ns),
                     static_cast<long long>(activity.voluntary),static_cast<long long>(activity.involuntary));
        if (cut) {
            const auto at = observed.started_us;
            std::fprintf(stderr,"window=%lld collecting_us=%lld durable_us=%lld observation_us=%lld\n",
                         static_cast<long long>(index),static_cast<long long>(cut->collecting),
                         static_cast<long long>(cut->durable),static_cast<long long>(at));
            const auto& exit = cut->planner_exit;
            std::fprintf(stderr,"planner_tid=%d returned_us=%lld joining_us=%lld joined_us=%lld final_intent=%d\n",
                         exit.tid,static_cast<long long>(exit.returned),static_cast<long long>(exit.joining),
                         static_cast<long long>(exit.joined),exit.final_intent);
        }
        for (auto& task : std::filesystem::directory_iterator("/proc/self/task")) {
            std::ifstream info(task.path()/"status");
            std::string line;
            while (std::getline(info,line) && line.rfind("State:",0)!=0) {}
            std::fprintf(stderr,"task %s %s\n",task.path().filename().c_str(),
                         line.rfind("State:",0)==0 ? line.c_str() : "unavailable");
        }
        if (cut && cut->planner_exit.tid>0) {
            const auto visibility = test::follow_task(cut->planner_exit.tid,observed);
            std::fprintf(stderr,"last_present_us=%lld first_absent_us=%lld lookup_error=%d\n",
                         static_cast<long long>(visibility.last_present_us),
                         static_cast<long long>(visibility.first_absent_us),visibility.error);
        }
    }
    return false;
}

void check_thread_observation() {
    using namespace std::chrono_literals;
    using test::Observation;
    static_assert(test::decide(2,1,377us)==Observation::Reread);
    static_assert(test::decide(2,2,500us)==Observation::Yield);
    static_assert(test::decide(2,1,2ms)==Observation::Timeout);
    static_assert(test::decide(1,2,2ms)==Observation::Accept);
    static_assert(test::decide(1,2,2ms+1ns)==Observation::Timeout);
    {
        Directory dir;
        const auto file = dir.path+"/status";
        auto write_status = [&](int length,const char* value) {
            std::ofstream out(file);
            out << std::string(length,'x') << "\nThreads:\t" << value;
            CHECK(out.good());
        };
        write_status(4090,"11\n");
        const int fd = open(file.c_str(),O_RDONLY|O_CLOEXEC);
        CHECK(fd>=0 && test::read_thread_count(fd)==11);
        write_status(4085,"123\n");
        CHECK(test::read_thread_count(fd)==123);
        for (auto bad : {"1","1x\n","0\n","-1\n","4294967296\n"}) {
            write_status(20,bad);
            CHECK(test::read_thread_count(fd)==0);
        }
        CHECK(close(fd)==0);
    }
    std::promise<void> release;
    auto done = release.get_future();
    std::promise<pid_t> started;
    std::thread held([&] {
        started.set_value(syscall(SYS_gettid));
        done.wait();
    });
    const auto tid = started.get_future().get();
    ThreadObservation missed;
    CHECK(!single_threaded(&missed));
    CHECK(missed.threads>=2 && missed.samples>0 && missed.elapsed_us>=2000);
    CHECK(missed.last_read_us>=0 && missed.last_read_us<=missed.elapsed_us);
    const auto& observer = missed.observer;
    if (observer.cpu_ns<0) CHECK(observer.voluntary<0 && observer.involuntary<0);
    else CHECK(observer.cpu_ns<(missed.elapsed_us+1)*1000 && observer.voluntary>=0 && observer.involuntary>=0);
    const auto live = test::follow_task(tid,missed);
    CHECK(!live.error && live.last_present_us>=missed.elapsed_us && live.first_absent_us<0);
    CHECK(test::follow_task(0,missed).error==EINVAL);
    release.set_value();
    held.join();
    CHECK(single_threaded());
    const auto gone = test::follow_task(tid,missed);
    CHECK(!gone.error && gone.first_absent_us>=live.last_present_us);
}

// Record ordering across two independent standby Masters. A deliberate
// primary stop must drain both groups without executing a fourth window.
void coverage_rotation(bool split,bool tracing=true) {
    Directory dir;
    auto groups = layout;
    const auto offset = dag.window_us-1;
    groups.standby_presync = split;
    groups.parallel_standby_sync = groups.standby_image_presync = split;
    groups.checkpoint_sealed_4k = split;
    if (split) groups.checkpoint_reserve_bytes = 4096;
    if (split) groups.checkpoint_reserve_us = offset;
    else groups.checkpoint_stage_us = offset;
    groups.checkpoint_planner_per_window = true;
    auto one = ipc::Channel::pair();
    auto two = ipc::Channel::pair();
    const auto parent = getpid();
    int events[2];
    CHECK(!pipe(events));
    auto spawn = [&](bool second) {
        const auto pid = fork();
        CHECK(pid>=0);
        if (pid) return pid;
        close(events[0]);
        one.first.close();
        two.first.close();
        (second ? one : two).second.close();
        auto prior = first;
        if (second) ++prior.version;
        StreamHooks hooks;
        hooks.checkpoint = StreamCheckpoint{dir.path,"counter-v1",true};
        auto mark = [&](char c) { CHECK(write(events[1],&c,1)==1); };
        const auto result = follow_stream(dag,registry(Mode::Normal,dir),groups,
            {std::move((second ? two : one).second),parent,prior,
             [&](RunId r) { CHECK(!second && r.version==3); return false; },
             [&](RunId r) { mark(static_cast<char>('0'+r.version)); },true,
             [&](RunId r) { mark(static_cast<char>('a'+r.version-1)); }},
            1,mock_codec(),hooks);
        CHECK(failed(result,second ? Error::WorkerUnavailable : Error::InvalidBoundary));
        CHECK(waitpid(-1,nullptr,WNOHANG)<0 && errno==ECHILD);
        _exit(0);
    };
    const auto a = spawn(false);
    const auto b = spawn(true);
    one.second.close();
    two.second.close();
    close(events[1]);
    StreamCoverage coverage{{{a,std::move(one.first)},{b,std::move(two.first)}}};
    StreamHooks hooks;
    hooks.coverage = &coverage;
    CommitTrace trace;
    if (tracing) hooks.commit_trace = &trace;
    hooks.retired = [&](Time index,const DeploymentReport& frame) {
        // No planning thread, including the final marker publisher,
        // may still be running in this single-threaded test Master.
        CHECK(single_threaded(nullptr,hooks.commit_trace,index));
        if (!tracing) return true;
        const auto& exit = trace.planner_exit;
        CHECK(exit.tid>0 && exit.tid!=getpid() && exit.returned>0 && exit.returned<=exit.joined);
        CHECK(exit.joining>0 && exit.joining<=exit.joined && exit.joined<=trace.collecting);
        CHECK(exit.final_intent==(index==2));
        if (index==2) {
            CHECK(trace.intent_durable && trace.intent_durable<=exit.returned);
            CHECK(exit.returned<=exit.joining);
            std::cout << "split=" << split << " final_return_to_join_start_us=" << exit.joining-exit.returned
                      << " join_us=" << exit.joined-exit.joining
                      << " joined_to_collection_us=" << trace.collecting-exit.joined << std::endl;
        }
        // The final task releases at half a window. An early drain must
        // interrupt the planner even when planner_delay_us is zero.
        if (index<2) {
            CHECK(trace.successor_prepared && trace.successor_prepared<=trace.stage_started);
            CHECK((split ? trace.stage_reserving : trace.stage_started)>=frame.runtime.activation+step);
            CHECK(trace.stage_started>=frame.runtime.activation);
            CHECK(trace.stage_started<=trace.stage_reserving && trace.stage_reserving<=trace.stage_finished);
            if (split) {
                const auto& spans = trace.checkpoint_sync;
                CHECK(spans.file_begin && spans.file_end<=spans.seal_begin && spans.seal_end<=trace.durable);
                CHECK(trace.saving<=spans.body_begin && spans.body_begin<=spans.body_end &&
                      spans.body_end<=spans.file_begin);
                CHECK(!spans.directory_begin && !trace.directory_sync_us && spans.seal_end>=spans.seal_begin);
            }
            CHECK(trace.stage_requested && trace.stage_requested<=trace.collecting);
            CHECK(trace.stage_finished<=trace.collecting);
            CHECK(trace.stage_intent_sync_us+trace.stage_window_sync_us<=trace.stage_finished-trace.stage_started);
        } else CHECK(!trace.stage_started && !trace.stage_reserving && !trace.stage_requested);
        if (index<2) CHECK(trace.durable && trace.durable<frame.runtime.activation+offset);
        return true;
    };
    const auto result = launch(dir,first,3,Mode::Normal,hooks,"counter-v1",groups);
    for (auto& peer : coverage.slots) peer.channel.close();
    joined(a);
    joined(b);
    CHECK(expect_report(__func__,__LINE__,result).timing_pass());
    char order[6]{};
    CHECK(read(events[0],order,sizeof(order))==5 && std::string(order)=="12a3b");
    close(events[0]);
    const auto point = inspect_stream_checkpoint(dir.path);
    CHECK(point && point->previous.version==3 && ticks(dir)=="0\n1\n2\n3\n4\n5\n");
}

enum class Ack { Missing, WrongPeer, Altered, Duplicate, Lost };
void coverage_failure(Ack fault) {
    using namespace std::chrono_literals;
    Directory dir;
    auto [a,b] = ipc::Channel::pair();
    auto [c,d] = ipc::Channel::pair();
    const auto parent = getpid();
    const auto pid = fork();
    CHECK(pid>=0);
    if (!pid) {
        a.close();
        c.close();
        d.close();
        ipc::Packet packet;
        CHECK(b.receive_packet(parent,packet,3s)==ipc::Status::Ok && !packet.empty());
        if (fault==Ack::Altered) packet.back() ^= 1;
        if (fault!=Ack::Missing) CHECK(b.send_packet(packet)==ipc::Status::Ok);
        if (fault==Ack::Duplicate) CHECK(b.send_packet(packet)==ipc::Status::Ok);
        if (fault!=Ack::Lost) CHECK(b.receive_packet(parent,packet,3s)==ipc::Status::Lost);
        _exit(0);
    }
    b.close();
    const auto other = getppid();
    StreamCoverage coverage{{{fault==Ack::WrongPeer ? other : pid,std::move(a)},
                             {fault==Ack::WrongPeer ? pid : other,std::move(c)}}};
    StreamHooks hooks;
    hooks.coverage = &coverage;
    CommitTrace trace;
    hooks.commit_trace = &trace;
    hooks.retired = [](Time,const DeploymentReport&) { CHECK(false); return false; };
    const auto result = launch(dir,first,1,Mode::Normal,hooks);
    coverage.slots[0].channel.close();
    joined(pid);
    CHECK(failed(result,Error::CallbackFailed));
    CHECK(std::get<Diagnostic>(result).detail=="standby coverage lost before cut");
    CHECK(trace.failure==CutFailure::Coverage && trace.version==1 && trace.grant_slack_us);
    CHECK(!trace.incomplete && !trace.events && !trace.collecting && !trace.durable);
    CHECK(ticks(dir)=="0\n1\n" && !inspect_stream_checkpoint(dir.path));
    CHECK(failed(launch(dir,next,1,Mode::Normal),Error::InvalidBoundary));
}

void reconcile() {
    Directory dir;
    int calls = 0;
    StreamHooks hooks;
    hooks.checkpoint = StreamCheckpoint{dir.path,"counter-v1",false,
        [&](const StreamRecoveryPoint&) { ++calls; return false; }};
    CHECK(expect_report(__func__,__LINE__,launch(dir,first,1,Mode::Normal,hooks)).timing_pass());
    auto point = inspect_stream_checkpoint(dir.path);
    CHECK(point && point->reconciliation_required && point->previous==first && !calls);
    CHECK(point->identity=="counter-v1" && point->next_begin_us==dag.window_us);
    // Removing the verifier must not convert an externally guarded cut to a plain one.
    CHECK(failed(launch(dir,next,1,Mode::Normal),Error::InvalidBoundary));
    hooks.checkpoint->resume = true;
    CHECK(failed(launch(dir,next,1,Mode::Normal,hooks),Error::InvalidBoundary));
    CHECK(calls==1 && ticks(dir)=="0\n1\n");
    hooks.checkpoint->reconcile = [](const StreamRecoveryPoint&) -> bool { throw 1; };
    CHECK(failed(launch(dir,next,1,Mode::Normal,hooks),Error::InvalidBoundary));
    hooks.checkpoint->reconcile = [&](const StreamRecoveryPoint& current) {
        ++calls;
        CHECK(!inspect_stream_checkpoint(dir.path)); // exclusive lease spans verification
        return current.previous==point->previous && current.origin_us==point->origin_us &&
               current.next_begin_us==point->next_begin_us && ticks(dir)=="0\n1\n";
    };
    CHECK(expect_report(__func__,__LINE__,launch(dir,next,1,Mode::Normal,hooks)).timing_pass());
    CHECK(calls==2 && ticks(dir)=="0\n1\n2\n3\n");
    const RunId third{3,30,9,1};
    // A verifier holding an older observation sees the latest cut and refuses.
    CHECK(failed(launch(dir,third,1,Mode::Normal,hooks),Error::InvalidBoundary));
    const auto current = inspect_stream_checkpoint(dir.path);
    CHECK(current && current->previous==next && current->next_begin_us==2*dag.window_us);
    CHECK(calls==3 && ticks(dir)=="0\n1\n2\n3\n");
    hooks.checkpoint->reconcile = [&](const StreamRecoveryPoint& actual) {
        ++calls;
        using namespace std::chrono;
        std::this_thread::sleep_until(steady_clock::time_point(
            microseconds(actual.origin_us+actual.next_begin_us)));
        return true;
    };
    CHECK(failed(launch(dir,third,1,Mode::Normal,hooks),Error::InvalidBoundary));
    CHECK(calls==4 && ticks(dir)=="0\n1\n2\n3\n");
    const auto expired = inspect_stream_checkpoint(dir.path);
    CHECK(expired && expired->previous==next);

    Directory dirty;
    hooks.checkpoint->directory = dirty.path;
    hooks.checkpoint->resume = false;
    CHECK(failed(launch(dirty,first,2,Mode::Lost,hooks),Error::WorkerUnavailable));
    hooks.checkpoint->resume = true;
    CHECK(failed(launch(dirty,next,1,Mode::Normal,hooks),Error::InvalidBoundary));
    CHECK(!inspect_stream_checkpoint(dirty.path) && calls==4 && ticks(dirty)=="0\n1\n2\n");
}
}  // namespace

// An early wake cannot commit an intent past a veto. Exercise
// the non-tracing path as well as the audited late-observer path above.
static void early_hint_veto(bool stop,bool seal=false,bool prelink=false,bool reuse=false) {
    Directory dir;
    auto groups = layout;
    groups.intent_poll_us = 1000;
    groups.hint_before_collect = !seal;
    if (seal) {
        groups.checkpoint_sealed_4k = true;
        groups.checkpoint_reserve_bytes = 4096;
        groups.hint_before_seal = true;
        groups.prelink_intent = prelink;
        groups.rewrite_primary_intent = reuse;
    }
    StreamHooks hooks;
    unsigned offered = 0, retired = 0;
    hooks.offer = [&](RunId run,const ipc::Packet& preview) {
        CHECK(run==first && !preview.empty());
        ++offered;
    };
    hooks.retired = [&](Time index,const DeploymentReport&) {
        CHECK(index==0);
        ++retired;
        return stop;
    };
    hooks.stop = [&] { return stop && retired!=0; };
    auto result = launch(dir,first,2,Mode::Normal,hooks,"counter-v1",groups);
    if (stop) CHECK(expect_report(__func__,__LINE__,result).requested_stop);
    else CHECK(failed(result,Error::CallbackFailed));
    CHECK(retired==1 && offered==1 && ticks(dir)=="0\n1\n");
    const auto point = inspect_stream_checkpoint(dir.path);
    CHECK(point && point->previous==first && point->next_begin_us==dag.window_us);
    if (reuse) {
        // A stopped or vetoed successor left the sealed cut authoritative.
        // Recover under a new lease and continue without replaying the first two ticks.
        const auto resumed = launch(dir,next,1,Mode::Normal,{},"counter-v1",groups);
        CHECK(expect_report(__func__,__LINE__,resumed).timing_pass());
        CHECK(ticks(dir)=="0\n1\n2\n3\n");
        return;
    }
    if (seal) {
        groups.hint_before_collect = true;
        CHECK(failed(launch(dir,next,1,Mode::Normal,{},"counter-v1",groups),Error::InvalidProgram));
        groups.hint_before_collect = false;
        groups.paired_intent_prewrite = true;
        CHECK(failed(launch(dir,next,1,Mode::Normal,{},"counter-v1",groups),Error::InvalidBoundary));
        groups.paired_intent_prewrite = false;
        groups.prelink_intent = !prelink;
        CHECK(failed(launch(dir,next,1,Mode::Normal,{},"counter-v1",groups),Error::InvalidBoundary));
        groups.prelink_intent = prelink;
        groups.hint_before_seal = false;
        CHECK(failed(launch(dir,next,1,Mode::Normal,{},"counter-v1",groups),Error::InvalidBoundary));
        CHECK(ticks(dir)=="0\n1\n");
    }
}

static void paired_prewrite(Time windows) {
    Directory dir;
    auto groups = layout;
    groups.checkpoint_sealed_4k = true;
    groups.checkpoint_reserve_bytes = 4096;
    groups.paired_intent_prewrite = true;
    StreamHooks hooks;
    CommitTrace trace;
    hooks.commit_trace = &trace;
    bool pending = false;
    Time observed = 0;
    hooks.retired = [&](Time index,const DeploymentReport&) {
        CHECK(index==observed++ && trace.durable && trace.reused_intent==pending);
        if (pending) CHECK(!trace.stage_intent_sync_us);
        pending = trace.following_sync_us>=0;
        if (pending) {
            CHECK(!trace.reused_intent && index+2<windows);
            CHECK(trace.following_sync_us<=trace.stage_intent_sync_us);
        }
        return true;
    };
    CHECK(expect_report(__func__,__LINE__,launch(dir,first,windows,Mode::Normal,hooks,"counter-v1",groups)).timing_pass());
    CHECK(!pending && observed==windows);
    const auto point = inspect_stream_checkpoint(dir.path);
    CHECK(point && point->previous.version==first.version+windows-1);
}

static void seal_hint_order(bool prelink) {
    Directory dir;
    auto groups = layout;
    groups.checkpoint_sealed_4k = true;
    groups.checkpoint_reserve_bytes = 4096;
    groups.hint_before_seal = true;
    groups.prelink_intent = prelink;
    groups.intent_poll_us = 1000;
    StreamHooks hooks;
    CommitTrace trace;
    hooks.commit_trace = &trace;
    hooks.offer = [](RunId,const ipc::Packet&) {};
    hooks.sample_hint_version = first.version;
    Time body = 0, sealing = 0, saved = 0, issued = 0;
    hooks.retired = [&](Time index,const DeploymentReport&) {
        if (!index) {
            body = trace.checkpoint_sync.file_end;
            sealing = trace.checkpoint_sync.seal_begin;
            saved = trace.durable;
            CHECK(body && trace.checkpoint_sync.seal_end<=saved && !trace.intent_hint.issued);
            issued = trace.retiring_hint.issued;
            CHECK(body<=issued && issued<=sealing && saved<=trace.hint_sampled);
            CHECK(trace.retiring_hint.parked<=trace.hint_sampled);
            CHECK(trace.retiring_hint.entered<=trace.hint_sampled);
        } else {
            const auto& hint = trace.intent_hint;
            CHECK(index==1 && body<=hint.issued && hint.issued<=sealing);
            CHECK(!trace.hint_sampled && !trace.retiring_hint.issued && issued==hint.issued);
            CHECK(hint.issued<hint.until && hint.until<=hint.issued+groups.intent_poll_us);
            CHECK(saved<=trace.intent_queued && trace.intent_queued<=trace.intent_started);
        }
        return true;
    };
    CHECK(expect_report(__func__,__LINE__,launch(dir,first,2,Mode::Normal,hooks,"counter-v1",groups)).timing_pass());
    CHECK(ticks(dir)=="0\n1\n2\n3\n");
}

int main(int argc,char** argv) {
    CHECK(!prctl(PR_SET_CHILD_SUBREAPER,1));
    if (argc==2 && std::string_view(argv[1])=="--seal") {
        early_hint_veto(false,true);
        early_hint_veto(true,true);
        early_hint_veto(false,true,true);
        early_hint_veto(true,true,true);
        early_hint_veto(false,true,false,true);
        early_hint_veto(true,true,false,true);
        seal_hint_order(false);
        seal_hint_order(true);
        invalid_notice(false,true);
        invalid_notice(true,true);
        snapshot_lifetime(true);
        snapshot_lifetime(true,true);
        snapshot_lifetime(false,true);
        paired_prewrite(2);
        paired_prewrite(4);
        return 0;
    }
    if (argc==2 && std::string_view(argv[1])=="--restore-reply") {
        hot_standby(0,{},false,false,true);
        hot_standby(0,1000);
        hot_standby(1000,0);
        return 0;
    }
    if (argc==2 && std::string_view(argv[1])=="--release-sync") {
        hot_standby(1000,{},true,true);
        hot_standby(0,0,false,true);
        invalid_notice(true,true,ReleaseTest::Refuse);
        invalid_notice(true,true,ReleaseTest::Throw);
        return 0;
    }
    if (argc==2 && std::string_view(argv[1])=="--dispatch-boundary") {
        constexpr auto checks = BoundaryChecks::Dispatch;
        advanced_boundary(0,false,false,checks);
        advanced_boundary(4096,false,false,checks);
        advanced_boundary(4096,true,true,checks);
        advanced_boundary(8192,true,false,checks);
        return 0;
    }
    if (argc==2 && std::string_view(argv[1])=="--planner-exit") {
        intent_failure(true);
        intent_failure(true,false);
        intent_failure(false,false);
        plain_handoff();
        coverage_rotation(false,false);
        return 0;
    }
    if (argc==2 && std::string_view(argv[1])=="--coverage") {
        check_thread_observation();
        stage_cycle();
        intent_failure();
        early_hint_veto(false);
        early_hint_veto(true);
        coverage_rotation(false);
        coverage_rotation(true);
        invalid_notice(false);
        invalid_notice(true);
        hot_standby(1000);
        advanced_boundary(4096);
        advanced_boundary(4096,true,true);
        advanced_boundary(8192,true);
        for (auto fault : {Ack::Missing,Ack::WrongPeer,Ack::Altered,Ack::Duplicate,Ack::Lost})
            coverage_failure(fault);
        return 0;
    }
    CHECK(argc==1);
    snapshot_poll();
    snapshot_encoding();
    snapshot_lifetime();
    pair_identity(false);
    pair_identity(true);
    takeover();
    hot_standby();
    dispatcher_preview();
    dispatcher_preview(true);
    prepared_marker(false);
    prepared_marker(false,true);
    prepared_marker(false,false,true);
    prepared_marker(true);
    expired_promotion();
    follow(false);
    follow(true);
    advanced_boundary();
    late_grant();
    uncertain();
    cancel_reservation(false);
    cancel_reservation(true);
    reconcile();
}
