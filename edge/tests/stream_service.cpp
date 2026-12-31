#include "andormu/edge/stream_service.hpp"
#include "check.hpp"

#include <algorithm>
#include <array>
#include <cerrno>
#include <charconv>
#include <csignal>
#include <cstring>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <future>
#include <new>
#include <sched.h>
#include <sstream>
#include <string_view>
#include <sys/mman.h>
#include <sys/prctl.h>
#include <sys/resource.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>

using namespace andormu::edge;
namespace {
// Keep this client buildable outside the source tree using installed headers.
struct Directory {
    std::string path;
    explicit Directory(const std::string& parent="/tmp") : path(parent+"/stream-service-XXXXXX") {
        CHECK(mkdtemp(path.data()));
    }
    Directory(const Directory&) = delete;
    ~Directory() { std::filesystem::remove_all(path); }
};

// SDK-only fixture. A consumer uses the preceding tick across both a process
// boundary and a durable window boundary. Each instance has its own state.
constexpr Time period = 300000;
const Dag dag{{"sequence@1",{
    {"produce","out",period,0,90000,150000,"Byte",SourceClock{1,1},{}},
    {"consume","in",period,0,90000,150000,"Byte",{},
        {{{"sample","produce","Byte",0,{},{}},1}},{},1}}},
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

enum class Interrupt { None, Worker, Master, Budget, FinalBudget };

struct Sequence final : StatefulOperator, Checkpointable {
    Interrupt interrupt;
    pid_t supervisor;
    Time interval;
    Sequence(Interrupt action,pid_t owner,Time spacing)
        : interrupt(action),supervisor(owner),interval(spacing) {}
    Time count = 0;
    std::any process(const CpuCall& c) override {
        const auto tick = c.slot.task.release/interval;
        ++count;
        if (c.inputs.empty()) {
            if (count!=tick+1) return {};
            if ((tick==2 && interrupt==Interrupt::Budget) || (tick==4 && interrupt==Interrupt::FinalBudget)) {
                std::this_thread::sleep_for(std::chrono::milliseconds(115));
            } else if (tick==2 && (interrupt==Interrupt::Worker || interrupt==Interrupt::Master)) {
                if (interrupt==Interrupt::Worker) {
                    raise(SIGKILL);
                    return {};
                }
                // Only the private test group's leader can be the Master.
                const auto master = getppid();
                CHECK(master>1 && master!=supervisor && master==getpgrp());
                CHECK(!kill(master,SIGKILL));
                for (;;) pause();
            }
        } else if (count!=tick || std::any_cast<unsigned char>(*c.inputs.at("sample"))!=
                   static_cast<unsigned char>(count) ||
                   c.snapshot.origin.sampled!=(tick-1)*interval) return {};
        return static_cast<unsigned char>(count);
    }
    // Keep the full cursor even when the wire payload wraps at 256.
    std::optional<Bytes> checkpoint() const override {
        Bytes bytes(sizeof(count));
        std::memcpy(bytes.data(),&count,sizeof(count));
        return bytes;
    }
    bool restore(const Bytes& b) override {
        if (count || b.size()!=sizeof(count)) return false;
        std::memcpy(&count,b.data(),sizeof(count));
        return count>=0 && count<INT64_MAX;
    }
};

constexpr std::uint64_t memory_cap = 1024ull*1024*1024;
bool bounded(bool memory) {
    rlimit files{}, space{};
    if (getrlimit(RLIMIT_NOFILE,&files) || files.rlim_cur!=128 || files.rlim_max!=128) return false;
    if (memory && (getrlimit(RLIMIT_AS,&space) || space.rlim_cur!=memory_cap ||
                   space.rlim_max!=memory_cap)) return false;
    // Linux rejects an allocation starting at or above the descriptor limit.
    return fcntl(STDERR_FILENO,F_DUPFD,128)==-1 && errno==EINVAL;
}

OperatorRegistry registry(Interrupt action = Interrupt::None,Time interval = period,
                          bool check_files = false,bool check_memory = false) {
    OperatorRegistry r;
    auto make = [action,owner=getpid(),interval,check_files,check_memory](const PeriodicTask&){
        if (check_files) CHECK(bounded(check_memory));
        return std::make_unique<Sequence>(action,owner,interval);
    };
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
void no_children() {
    int status;
    CHECK(waitpid(-1,&status,WNOHANG)==-1 && errno==ECHILD);
}

void timing_failure(bool guarded) {
    Directory state, ledger;
    StreamServiceOptions options{{state.path,"sequence-v1"},2};
    if (guarded) options.guard = StreamGuard{ledger.path};
    options.audit_dispatch = guarded;
    const auto result = supervise_stream(dag,registry(Interrupt::Budget),layout,first,3,codec,options);
    CHECK(failed(result,Error::CallbackFailed));
    const auto& issue = std::get<Diagnostic>(result);
    std::cerr << issue.task << ' ' << issue.detail << '\n';
    CHECK(issue.task=="produce/2");
    CHECK(issue.detail.find("window=1 epoch=30 version=2 begin_us=600000 ")!=std::string::npos);
    CHECK(issue.detail.find(" planned_us=600000 ")!=std::string::npos);
    auto stamp = [&](const char* field) {
        const auto pos = issue.detail.find(field);
        CHECK(pos!=std::string::npos);
        return std::stoll(issue.detail.substr(pos+std::string_view(field).size()));
    };
    CHECK(stamp(" previous_cut_us=")>=0 && stamp(" after_cut_us=")>=0);
    CHECK((issue.detail.find(" previous_collect_us=")!=std::string::npos)==guarded);
    if (guarded) {
        const auto save = stamp(" previous_save_us=");
        CHECK(stamp(" previous_collect_us=")+save<=stamp(" previous_cut_us="));
        CHECK(stamp(" previous_file_sync_us=")+stamp(" previous_dir_sync_us=")<=save);
        CHECK(!stamp(" previous_seal_sync_us="));
    }
    CHECK(stamp(" prepare_lead_us=")>=stamp(" ready_lead_us="));
    CHECK(stamp(" ready_lead_us=")>=stamp(" joined_lead_us="));
    CHECK(stamp(" joined_lead_us=")>=stamp(" activate_lead_us="));
    CHECK((issue.detail.find(" received_us=")!=std::string::npos)==guarded);
    CHECK((issue.detail.find(" checking_us=")!=std::string::npos)==guarded);
    if (guarded) {
        CHECK(stamp(" checking_us=")<=stamp(" checked_us="));
        CHECK(stamp(" checked_us=")<=stamp(" decision_us="));
        CHECK(stamp(" decision_us=")<=stamp(" dispatched_us="));
        CHECK(stamp(" dispatched_us=")<=stamp(" callback_begin_us="));
        CHECK(stamp(" callback_begin_us=")<=stamp(" callback_end_us="));
        CHECK(stamp(" callback_end_us=")<=stamp(" posting_us="));
        CHECK(stamp(" minor_faults=")>=0 && stamp(" major_faults=")>=0);
        CHECK(stamp(" callback_voluntary=")>=1);
    }
    CHECK(issue.detail.find(" missed_at=")==std::string::npos);
    CHECK(issue.detail.find(" constraint=budget limit_us=690000 observed_us=")!=std::string::npos);
    CHECK(!inspect_stream_checkpoint(state.path));
    if (guarded) {
        const auto closed = inspect_stream_reservation(ledger.path);
        CHECK(closed && closed->state==StreamReservation::State::Failed &&
              closed->windows==1 && closed->tasks==3 && !closed->restarts &&
              closed->point && closed->point->previous==first);
    }
    no_children();
}

void faults() {
    timing_failure(false);
    timing_failure(true);
    {
        Directory state, ledger;
        StreamServiceOptions options{{state.path,"sequence-v1"},0};
        options.guard = StreamGuard{ledger.path};
        options.audit_dispatch = true;
        // Three ticks per window puts produce/2 in the interior.
        auto graph = dag;
        graph.window_us = 3*period;
        auto groups = layout;
        groups.slots = 6; // cover both three-tick windows
        const auto result = supervise_stream(graph,registry(Interrupt::Budget),groups,first,1,codec,options);
        if (const auto* d = std::get_if<Diagnostic>(&result)) std::cerr << d->task << ' ' << d->detail << '\n';
        CHECK(failed(result,Error::CallbackFailed));
        const auto& issue = std::get<Diagnostic>(result);
        CHECK(issue.task=="produce/2" && issue.detail.find(" window=0 ")!=std::string::npos);
        CHECK(issue.detail.find(" wait=")!=std::string::npos);
        CHECK(issue.detail.find(" wait_return_us=")!=std::string::npos);
        CHECK(issue.detail.find(" wait_begin_cpu=")!=std::string::npos);
        CHECK(issue.detail.find(" wait_end_cpu=")!=std::string::npos);
        constexpr std::string_view field = " decision_us=";
        const auto pos = issue.detail.find(field);
        CHECK(pos!=std::string::npos && std::stoll(issue.detail.substr(pos+field.size()))>=2*period);
        CHECK(!inspect_stream_checkpoint(state.path));
        no_children();
    }
    {
        // The planner was joined in the second window. A synchronous
        // final marker must never report that earlier join's timestamp.
        Directory state;
        StreamServiceOptions options{{state.path,"sequence-v1"},0};
        auto groups = layout;
        groups.checkpoint_planner_per_window = true;
        const auto result = supervise_stream(dag,registry(Interrupt::FinalBudget),groups,first,3,codec,options);
        CHECK(failed(result,Error::CallbackFailed));
        const auto& issue = std::get<Diagnostic>(result);
        CHECK(issue.task=="produce/4" && issue.detail.find(" window=2 ")!=std::string::npos);
        CHECK(issue.detail.find(" activate_lead_us=")!=std::string::npos);
        CHECK(issue.detail.find(" joined_lead_us=")==std::string::npos);
        CHECK(!inspect_stream_checkpoint(state.path));
        no_children();
    }
    // Neither a worker loss nor a Master crash in window two permits
    // falling back to the first commit while the next intent is visible.
    for (auto action : {Interrupt::Worker,Interrupt::Master}) {
        Directory dir;
        StreamServiceOptions options{{dir.path,"sequence-v1"},2};
        auto result = supervise_stream(dag,registry(action),layout,first,3,codec,options);
        CHECK(failed(result,action==Interrupt::Worker ? Error::WorkerUnavailable : Error::InvalidBoundary));
        CHECK(!inspect_stream_checkpoint(dir.path));
        no_children();
    }
    {
        Directory dir;
        StreamServiceOptions options{{dir.path,"sequence-v1"},2};
        options.checkpoint.reconcile = [](const StreamRecoveryPoint&){ return false; };
        options.retired = [](Time,const DeploymentReport&){raise(SIGKILL); return true;};
        CHECK(failed(supervise_stream(dag,registry(),layout,first,3,codec,options),Error::InvalidBoundary));
        const auto point = inspect_stream_checkpoint(dir.path);
        CHECK(point && point->previous==first && point->reconciliation_required);
        no_children();
    }
    {
        Directory dir;
        StreamServiceOptions options{{dir.path,"sequence-v1"},2};
        options.retired = [](Time,const DeploymentReport&){ return false; };
        auto result = supervise_stream(dag,registry(),layout,first,2,codec,options);
        CHECK(failed(result,Error::CallbackFailed));
        CHECK(std::get<Diagnostic>(result).detail=="stream observer failed");
        no_children();
    }
    {
        Directory dir;
        StreamServiceOptions options{{dir.path,"sequence-v1"},2};
        options.progress_timeout = std::chrono::milliseconds(1000);
        options.retired = [](Time,const DeploymentReport&) -> bool { for (;;) pause(); };
        auto result = supervise_stream(dag,registry(),layout,first,2,codec,options);
        CHECK(failed(result,Error::WorkerUnavailable));
        CHECK(std::get<Diagnostic>(result).detail=="stream service progress timeout");
        const auto point = inspect_stream_checkpoint(dir.path);
        CHECK(point && point->previous==first);
        no_children();
    }
}

void limits() {
    Directory dir;
    StreamServiceOptions options{{dir.path,"sequence-v1"},1};
    for (RunId bad : {RunId{UINT64_MAX,1,1,1},RunId{1,UINT64_MAX,1,1},RunId{1,1,UINT64_MAX,1}})
        CHECK(failed(supervise_stream(dag,registry(),layout,bad,2,codec,options),Error::InvalidProgram));
    options.checkpoint.resume = true;
    CHECK(failed(supervise_stream(dag,registry(),layout,first,2,codec,options),Error::InvalidProgram));
    options.checkpoint.resume = false;
    CHECK(std::filesystem::is_empty(dir.path));
    options.retired = [](Time,const DeploymentReport&){ raise(SIGKILL); return true; };
    auto result = supervise_stream(dag,registry(),layout,first,4,codec,options);
    CHECK(failed(result,Error::WorkerUnavailable));
    CHECK(std::get<Diagnostic>(result).detail=="stream restart budget exhausted");
    const auto point = inspect_stream_checkpoint(dir.path);
    CHECK(point && point->previous==second && point->next_begin_us==2*dag.window_us);
    no_children();

    // Explicit adoption is a new service invocation. Only its own windows
    // count. Keep the original absolute timeline and exercise graceful stop.
    options.checkpoint.resume = true;
    options.checkpoint.expected = point;
    options.retired = [](Time index,const DeploymentReport&) { return index==2 || index==3; };
    options.stop = [n=0]() mutable { return ++n>2; };
    const RunId third{13,22,32,1};
    result = supervise_stream(dag,registry(),layout,third,0,codec,options);
    CHECK(std::holds_alternative<StreamServiceReport>(result));
    const auto& stopped = std::get<StreamServiceReport>(result);
    CHECK(stopped.requested_stop && stopped.windows==2 && stopped.tasks==8 && stopped.restarts==0);
    CHECK(stopped.last && stopped.last->next_begin_us==4*dag.window_us);
    no_children();

    Directory last;
    StreamServiceOptions final{{last.path,"sequence-v1"},1};
    final.retired = [](Time,const DeploymentReport&){ raise(SIGKILL); return true; };
    result = supervise_stream(dag,registry(),layout,first,1,codec,final);
    CHECK(failed(result,Error::WorkerUnavailable));
    CHECK(std::get<Diagnostic>(result).detail=="no confirmed intermediate stream commit");
    no_children();

    // The post-join diagnostics in the test suite must never relax the
    // single-threaded fork requirement in either service mode.
    Directory unused, ledger;
    StreamServiceOptions fresh{{unused.path,"sequence-v1"},0};
    std::promise<void> release;
    auto done = release.get_future();
    std::thread held([&] { done.wait(); });
    for (const bool guarded : {false,true}) {
        if (guarded) fresh.guard = StreamGuard{ledger.path};
        const auto denied = supervise_stream(dag,registry(),layout,first,1,codec,fresh);
        CHECK(failed(denied,Error::WorkerUnavailable));
        CHECK(std::get<Diagnostic>(denied).detail=="stream service needs a dedicated single-threaded supervisor");
        CHECK(std::filesystem::is_empty(unused.path) && std::filesystem::is_empty(ledger.path));
        no_children();
    }
    release.set_value();
    held.join();
}

void guarded() {
    Directory state, ledger;
    StreamServiceOptions opts{{state.path,"sequence-v1"},2};
    opts.guard = StreamGuard{ledger.path};
    opts.limits = {2,256,128};
    bool kill_second = false;
    const auto log = state.path+"/commits";
    opts.retired = [&](Time index,const DeploymentReport& frame) {
        const auto id = frame.runtime.domains.begin()->second.slice.run;
        std::ofstream(log,std::ios::app) << index << ' ' << id.epoch << ' ' << id.version << '\n';
        kill_second = id==second;
        return bounded(false);
    };
    opts.checkpoint.reconcile = [](const StreamRecoveryPoint& p) {
        return p.previous==first || p.previous==second;
    };
    // First lose the supervisor after relaying window zero. Then lose
    // the second Master between windows. Neither may refill the budget.
    opts.guard->confirmed = [&](const StreamRecoveryPoint& p) {
        CHECK(!inspect_stream_reservation(ledger.path));
        if (p.previous==first) raise(SIGKILL);
    };
    opts.stop = [&] {
        if (kill_second) raise(SIGKILL);
        return false;
    };
    auto launch = [&] {
        return supervise_stream(dag,registry(Interrupt::None,period,true),layout,first,4,codec,opts);
    };
    int before = 0, after = 0;
    CHECK(!prctl(PR_GET_CHILD_SUBREAPER,&before));
    auto result = launch();
    if (const auto* issue = std::get_if<Diagnostic>(&result)) std::cerr << issue->detail << '\n';
    CHECK(std::holds_alternative<StreamServiceReport>(result));
    const auto& report = std::get<StreamServiceReport>(result);
    CHECK(report.restarts==2 && report.supervisor_losses==1);
    CHECK(report.windows==4 && report.tasks==15 && !report.requested_stop);
    CHECK(report.last && report.last==inspect_stream_checkpoint(state.path));
    const RunId final{13,22,32,2};
    CHECK(report.last->previous==final && report.last->next_begin_us==4*dag.window_us);
    std::ifstream records(log);
    std::string contents{std::istreambuf_iterator<char>(records),{}};
    CHECK(contents=="0 30 1\n1 31 1\n2 32 1\n3 32 2\n");
    CHECK(!prctl(PR_GET_CHILD_SUBREAPER,&after) && before==after);
    const auto closed = inspect_stream_reservation(ledger.path);
    const RunId reserved{13,22,32,1};
    CHECK(closed && closed->state==StreamReservation::State::Completed &&
          closed->reserved==reserved && closed->point==report.last &&
          closed->checkpoint_directory==state.path && closed->identity=="sequence-v1" &&
          closed->requested_windows==4 && closed->windows==4 && closed->tasks==15 &&
          closed->max_restarts==2 && closed->restarts==2 && closed->supervisor_losses==1);
    CHECK(failed(launch(),Error::InvalidBoundary));
    no_children();
}

// Exercise the outer trust boundary too. The test parent holds the exact
// manager child until waitpid and adopts all descendants for cleanup.
void manager_loss() {
    no_children();
    int prior = 0;
    CHECK(!prctl(PR_GET_CHILD_SUBREAPER,&prior) && !prctl(PR_SET_CHILD_SUBREAPER,1));
    Directory state, ledger;
    StreamServiceOptions opts{{state.path,"sequence-v1"},1};
    opts.guard = StreamGuard{ledger.path};
    int ready[2];
    CHECK(!pipe(ready));
    const auto child = fork();
    CHECK(child>=0);
    if (!child) {
        close(ready[0]);
        opts.guard->confirmed = [&](const StreamRecoveryPoint&) {
            CHECK(write(ready[1],"x",1)==1);
            for (;;) pause();
        };
        supervise_stream(dag,registry(),layout,first,3,codec,opts);
        _exit(1);
    }
    close(ready[1]);
    char token = 0;
    CHECK(read(ready[0],&token,1)==1 && token=='x');
    close(ready[0]);
    CHECK(!kill(child,SIGKILL));
    int status = 0;
    CHECK(waitpid(child,&status,0)==child && WIFSIGNALED(status) && WTERMSIG(status)==SIGKILL);
    int reaped = 0;
    while (waitpid(-1,&status,0)>0) ++reaped;
    CHECK(errno==ECHILD && reaped==4); // supervisor, Master and two domains
    CHECK(!prctl(PR_SET_CHILD_SUBREAPER,prior));
    const auto reservation = inspect_stream_reservation(ledger.path);
    CHECK(reservation && reservation->state==StreamReservation::State::Active &&
          reservation->reserved==first && !reservation->restarts && !reservation->windows &&
          !reservation->point);
    const auto point = inspect_stream_checkpoint(state.path);
    CHECK(point && point->previous==first);
    CHECK(failed(supervise_stream(dag,registry(),layout,first,3,codec,opts),Error::InvalidBoundary));
    CHECK(inspect_stream_checkpoint(state.path)==point);
    no_children();
}

void guard_faults() {
    manager_loss();
    for (const auto fault : {"budget","ledger","last","veto","timeout","exit","midwindow","unapproved"}) {
        Directory state, ledger;
        StreamServiceOptions opts{{state.path,"sequence-v1"},1};
        const std::string_view test = fault;
        opts.guard = StreamGuard{ledger.path};
        if (test=="timeout") opts.progress_timeout = std::chrono::milliseconds(1000);
        if (test=="unapproved") opts.retired = [](Time index,const DeploymentReport&) {
            if (index==1) raise(SIGKILL);
            return true;
        };
        if (test=="veto") opts.retired = [](Time,const DeploymentReport&) { return false; };
        opts.guard->confirmed = [&](const StreamRecoveryPoint&) {
            if (test=="timeout") for (;;) pause();
            if (test=="exit") _exit(0); // no terminal message
            if (test=="midwindow" || test=="unapproved") return;
            if (test=="ledger") std::ofstream(ledger.path+"/image") << "damaged";
            raise(SIGKILL);
        };
        auto action = test=="midwindow" ? Interrupt::Master : Interrupt::None;
        auto result = supervise_stream(dag,registry(action),layout,first,test=="last" ? 1 : 3,codec,opts);
        const auto* issue = std::get_if<Diagnostic>(&result);
        CHECK(issue);
        const auto record = inspect_stream_reservation(ledger.path);
        if (test=="ledger") CHECK(!record);
        else CHECK(record && record->state==StreamReservation::State::Failed);
        if (test=="budget") {
            CHECK(record->restarts==1 && record->max_restarts==1 && record->supervisor_losses==2);
            CHECK(issue->detail=="stream restart budget exhausted");
            const auto point = inspect_stream_checkpoint(state.path);
            CHECK(point && point->previous==second && point->next_begin_us==2*dag.window_us);
        } else if (test=="ledger") {
            CHECK(issue->code==Error::InvalidBoundary && issue->detail=="stream reservation unavailable");
            CHECK(std::filesystem::file_size(ledger.path+"/image")==7);
        } else if (test=="last") CHECK(issue->detail=="no confirmed intermediate stream commit");
        else if (test=="veto") CHECK(issue->code==Error::CallbackFailed);
        else if (test=="timeout") CHECK(issue->detail=="stream supervisor progress timeout");
        else if (test=="exit") CHECK(issue->detail=="unexpected stream supervisor exit");
        else if (test=="unapproved") {
            const auto point = inspect_stream_checkpoint(state.path);
            CHECK(issue->code==Error::InvalidBoundary && point && point->previous.version==2);
            CHECK(record->point && record->point->previous.version==1);
        } else CHECK(issue->code==Error::InvalidBoundary && !inspect_stream_checkpoint(state.path));
        no_children();
    }
    // A busy manager must never reap an unrelated child, even a zombie.
    Directory state, ledger;
    StreamServiceOptions options{{state.path,"sequence-v1"},1};
    options.guard = StreamGuard{ledger.path};
    const auto child = fork();
    CHECK(child>=0);
    if (!child) _exit(7);
    CHECK(failed(supervise_stream(dag,registry(),layout,first,1,codec,options),Error::WorkerUnavailable));
    int status = 0;
    CHECK(waitpid(child,&status,0)==child && WIFEXITED(status) && WEXITSTATUS(status)==7);
    options.guard->directory = state.path+"/.";
    CHECK(failed(supervise_stream(dag,registry(),layout,first,1,codec,options),Error::InvalidBoundary));
    CHECK(std::filesystem::is_empty(ledger.path) && std::filesystem::is_empty(state.path));
    no_children();
}

void resources() {
    Directory dir;
    StreamServiceOptions options{{dir.path,"sequence-v1"},1};
    rlimit before{}, after{};
    CHECK(!getrlimit(RLIMIT_NOFILE,&before));
    auto launch = [&] {
        return supervise_stream(dag,registry(Interrupt::None,period,true),layout,first,2,codec,options);
    };
    for (auto limit : {StreamServiceLimits{1,256}, StreamServiceLimits{2,255},
                       StreamServiceLimits{2,256,1}, StreamServiceLimits{2,256,128,1},
                       StreamServiceLimits{2,256,128,0,1}}) {
        options.limits = limit;
        CHECK(failed(launch(),Error::Capacity));
        CHECK(std::filesystem::is_empty(dir.path));
        no_children();
    }
    // A higher requested budget may never raise an inherited soft limit.
    const auto child = fork();
    CHECK(child>=0);
    if (!child) {
        Directory other;
        options.checkpoint.directory = other.path;
        const rlimit lowered{128,before.rlim_max};
        CHECK(!setrlimit(RLIMIT_NOFILE,&lowered));
        options.limits = {2,256,256};
        CHECK(std::holds_alternative<StreamServiceReport>(launch()));
        CHECK(!getrlimit(RLIMIT_NOFILE,&after) && after.rlim_cur==128 &&
              after.rlim_max==before.rlim_max);
        std::filesystem::remove_all(other.path);
        _exit(0);
    }
    int status = 0;
    CHECK(waitpid(child,&status,0)==child && WIFEXITED(status) && !WEXITSTATUS(status));
    options.limits = {2,256,128};
    options.retired = [](Time index,const DeploymentReport&) {
        CHECK(bounded(false));
        if (!index) raise(SIGKILL);
        return true;
    };
    auto result = launch();
    CHECK(std::holds_alternative<StreamServiceReport>(result));
    CHECK(std::get<StreamServiceReport>(result).restarts==1);
    CHECK(!getrlimit(RLIMIT_NOFILE,&after));
    CHECK(before.rlim_cur==after.rlim_cur && before.rlim_max==after.rlim_max);
    no_children();
}

// One writer (the zero-restart Master). The parent reads only after the
// whole group has exited. No per-window log, allocation or percentile sort.
struct StartLatency {
    static constexpr Time budget = 18000;
    std::array<std::uint32_t,budget> opening{}, interior{};
    Time min_lead = INT64_MAX;
    Time cuts = 0, slow_cuts = 0, max_cut = 0;
    DeploymentReport::CheckpointTiming peak{};

    bool checkpoint(const DeploymentReport::CheckpointTiming& t) {
        if (t.collect_us<0 || t.save_us<0 || t.file_sync_us<0 || t.directory_sync_us<0 || t.seal_sync_us<0 ||
            t.file_sync_us+t.directory_sync_us+t.seal_sync_us>t.save_us) return false;
        ++cuts;
        const auto cut = t.collect_us+t.save_us;
        slow_cuts += cut>=10000;
        max_cut = std::max(max_cut,cut);
        peak.collect_us = std::max(peak.collect_us,t.collect_us);
        peak.save_us = std::max(peak.save_us,t.save_us);
        peak.file_sync_us = std::max(peak.file_sync_us,t.file_sync_us);
        peak.directory_sync_us = std::max(peak.directory_sync_us,t.directory_sync_us);
        peak.seal_sync_us = std::max(peak.seal_sync_us,t.seal_sync_us);
        return true;
    }

    bool observe(const DeploymentReport& frame) {
        for (const auto& [id,domain] : frame.runtime.domains) {
            min_lead = std::min(min_lead,frame.runtime.activation-domain.activate_sending_us);
            for (const auto& [task,r] : domain.records) {
                if (!r.started || *r.started<r.planned || *r.started-r.planned>=budget) return false;
                auto& bins = r.planned==frame.begin_us ? opening : interior;
                ++bins[*r.started-r.planned];
            }
        }
        return true;
    }

    void write(std::ostream& out,Time windows) const {
        auto row = [&](const char* name,const auto& bins,Time count) {
            out << name << ',' << count;
            Time total = 0, slow = 0;
            const int ranks[] = {500,950,990,999,1000};
            std::size_t next = 0;
            for (std::size_t us=0;us<bins.size();++us) {
                total += bins[us];
                if (us>=1000) slow += bins[us];
                while (next<std::size(ranks) && total*1000>=count*ranks[next]) {
                    out << ',' << us;
                    ++next;
                }
            }
            CHECK(total==count && next==std::size(ranks));
            out << ',' << slow << '\n';
        };
        out << "phase,count,p50_us,p95_us,p99_us,p999_us,max_us,ge_1ms\n";
        row("opening",opening,2*windows-1);
        row("interior",interior,2*windows);
        out << "min_activate_lead_us," << min_lead << '\n';
        if (cuts) {
            CHECK(cuts==windows);
            out << "checkpoint," << cuts << ',' << slow_cuts << ',' << max_cut << ','
                << peak.collect_us << ',' << peak.save_us << ',' << peak.file_sync_us << ','
                << peak.directory_sync_us << ',' << peak.seal_sync_us << '\n';
        }
    }
};

void check_latency() {
    StartLatency latency;
    CHECK(!latency.checkpoint({1,2,2,1,0}));
    CHECK(!latency.checkpoint({-1,2,0,0,0}));
    CHECK(latency.checkpoint({100,9900,2000,0,7000}));
    CHECK(latency.checkpoint({500,9000,100,8900,0}));
    CHECK(latency.cuts==2 && latency.slow_cuts==1 && latency.max_cut==10000);
    CHECK(latency.peak.collect_us==500 && latency.peak.save_us==9900 && latency.peak.seal_sync_us==7000);
    latency = {};
    DeploymentReport frame;
    frame.runtime.activation = 123;
    auto& domain = frame.runtime.domains[1];
    domain.activate_sending_us = 130;
    auto& r = domain.records["job"];
    r.planned = frame.begin_us = 29971200000;
    CHECK(!latency.observe(frame));
    r.started = r.planned-1;
    CHECK(!latency.observe(frame));
    r.started = r.planned+StartLatency::budget;
    CHECK(!latency.observe(frame));
    r.started = r.planned+17999;
    CHECK(latency.observe(frame));
    r.planned += 50000;
    r.started = r.planned+1000;
    CHECK(latency.observe(frame));
    latency.opening[0] = 1727998;
    latency.interior[999] = 863999;
    latency.interior[1000] += 864000;
    std::ostringstream out;
    latency.write(out,864000);
    CHECK(out.str()=="phase,count,p50_us,p95_us,p99_us,p999_us,max_us,ge_1ms\n"
                     "opening,1727999,0,0,0,0,17999,1\n"
                     "interior,1728000,1000,1000,1000,1000,1000,864001\n"
                     "min_activate_lead_us,-7\n");
}

// Optional wall-clock qualification. Keep its 100 ms contract independent
// of both the functional tests and any application deployment.
struct SteadySettings {
    int slice = 0, slack = 0;
    bool audit = false;
    int poll = 0, control = 0, lock_kib = 0, nice = 0;
    bool workers_on_control = false, rtkit_rr = false, sealed = false;
};

void campaign(const std::string& parent,std::string_view mode,Time minutes,SteadySettings settings={}) {
    const auto [slice,slack,audit,poll,control,lock_kib,nice,workers_on_control,rr,sealed] = settings;
    using namespace std::chrono;
    constexpr Time width = 100000, batch = 50;
    const bool guarded = mode=="--guard-soak" || minutes;
    const bool soak = guarded || mode=="--soak";
    const Time windows = minutes ? minutes*600 : guarded ? 1800 : soak ? 6000 : 600;
    const auto restarts = minutes ? 0 : static_cast<std::uint64_t>(windows/batch-1);
    Directory dir(parent);
    auto graph = dag;
    graph.window_us = width;
    if (slack) graph.graph.cpu.timer_slack_ns = slack;
    if (slice || nice || rr) {
        auto& dispatcher = graph.graph.cpu.dispatcher.emplace();
        if (rr) dispatcher = ThreadSchedule{{},CpuPolicy::RealtimeKitRoundRobin,1};
        if (slice) dispatcher.fair_slice_us = slice;
        if (nice) dispatcher.rtkit_nice = nice;
    }
    for (auto& t : graph.graph.tasks) {
        if (slice || nice || rr) graph.graph.cpu.workers[t.lane] = *graph.graph.cpu.dispatcher;
        t.period = width/2;
        t.budget = StartLatency::budget;
        t.relative_deadline = 32000;
    }
    const auto log = dir.path+"/commits";
    auto groups = layout;
    groups.interior_poll_us = poll;
    if (sealed) {
        groups.checkpoint_reserve_bytes = 4096;
        groups.checkpoint_sealed_4k = true;
        groups.rewrite_primary_intent = true;
    }
    if (control) {
        cpu_set_t allowed;
        CHECK(!sched_getaffinity(0,sizeof(allowed),&allowed) && CPU_COUNT(&allowed)==8);
        for (int cpu=CPU_SETSIZE-1;cpu>=0 && int(groups.stream_master_cpus.size())<control;--cpu)
            if (CPU_ISSET(static_cast<std::size_t>(cpu),&allowed)) groups.stream_master_cpus.insert(cpu);
        CHECK(int(groups.stream_master_cpus.size())==control);
        groups.stream_share_master_cpus = true;
        if (workers_on_control) {
            for (const auto& task : graph.graph.tasks)
                groups.stream_lane_cpus.emplace(task.lane,groups.stream_master_cpus);
        }
    }
    StreamServiceOptions options{{dir.path,"sequence-soak-v1"},restarts};
    options.audit_dispatch = audit;
    if (soak) options.limits = {2,256,128,memory_cap,static_cast<std::uint64_t>(lock_kib)*1024};
    bool terminate_master = false;
    std::optional<Directory> ledger;
    if (guarded) {
        options.guard = StreamGuard{ledger.emplace(parent).path};
        options.guard->confirmed = [minutes](const StreamRecoveryPoint& p) {
            if (!minutes && p.previous.version==batch && (p.previous.epoch-first.epoch)%2==0)
                raise(SIGKILL);
        };
        options.stop = [&] {
            if (terminate_master) raise(SIGKILL);
            return false;
        };
    }
    options.checkpoint.reconcile = [](const StreamRecoveryPoint& p) {
        return p.previous.version==batch && p.next_begin_us%(batch*width)==0;
    };
    StartLatency* latency = nullptr;
    if (minutes) {
        auto* memory = mmap(nullptr,sizeof(StartLatency),PROT_READ|PROT_WRITE,MAP_SHARED|MAP_ANONYMOUS,-1,0);
        CHECK(memory!=MAP_FAILED);
        latency = new(memory) StartLatency{};
    }
    Time observed_windows = 0, origin = 0;
    options.retired = [&](Time index,const DeploymentReport& frame) {
        if (soak && !bounded(true)) return false;
        const auto generation = minutes ? 0 : static_cast<std::uint64_t>(index/batch);
        const RunId expected{first.session+generation,first.master_boot+generation,
                             first.epoch+generation,1+static_cast<std::uint64_t>(minutes ? index : index%batch)};
        if (settings.control) {
            cpu_set_t actual;
            if (sched_getaffinity(0,sizeof(actual),&actual) || CPU_COUNT(&actual)!=settings.control) return false;
            for (int cpu : groups.stream_master_cpus)
                if (!CPU_ISSET(static_cast<std::size_t>(cpu),&actual)) return false;
            for (const auto& [id,h] : frame.handoffs) {
                if (h.wait.kind==OpeningHandoff::Wait::Kind::None) continue;
                if (!groups.stream_master_cpus.count(h.wait.begin_cpu) ||
                    !groups.stream_master_cpus.count(h.wait.end_cpu)) return false;
            }
        }
        if (settings.audit && (frame.openings.size()!=2 || frame.handoffs.size()!=std::size_t(index ? 4 : 3)))
            return false;
        Time last_grant = 0;
        for (const auto& [id,domain] : frame.runtime.domains) {
            if (!(domain.slice.run==expected) || !domain.drained || !domain.stopped ||
                domain.activate_sending_us<=0) return false;
            last_grant = std::max(last_grant,domain.activate_sending_us);
        }
        const auto now = duration_cast<microseconds>(steady_clock::now().time_since_epoch()).count();
        if (frame.runtime.domains.size()!=2 || frame.begin_us!=index*width ||
            frame.end_us!=frame.begin_us+width || last_grant>now) return false;
        // A single long-lived Master keeps a cursor and fixed histograms.
        if (minutes) {
            if (settings.audit && (!frame.checkpoint_timing || !latency->checkpoint(*frame.checkpoint_timing)))
                return false;
            if (!index) origin = frame.runtime.activation;
            return index==observed_windows++ && frame.runtime.activation==origin+index*width &&
                   latency->observe(frame);
        }
        std::ofstream out(log,std::ios::app);
        out << index << ' ' << frame.runtime.activation << ' ' << last_grant << ' ' << now << '\n';
        out.close();
        if (!out) return false;
        if ((index+1)%batch==0 && index+1<windows) {
            if (!guarded) raise(SIGKILL);
            terminate_master = generation%2==1;
        }
        return true;
    };
    const auto result = supervise_stream(graph,registry(Interrupt::None,width/2,soak,soak),groups,first,
                                         windows,codec,options);
    if (const auto* issue = std::get_if<Diagnostic>(&result)) {
        std::cerr << issue->task << " " << issue->detail << '\n';
        if (guarded) {
            const auto closed = inspect_stream_reservation(ledger->path);
            if (closed && closed->state==StreamReservation::State::Failed)
                std::cerr << "confirmed_windows=" << closed->windows << " confirmed_tasks=" << closed->tasks
                          << " restarts=" << closed->restarts << " supervisor_losses=" << closed->supervisor_losses << '\n';
        }
    }
    CHECK(std::holds_alternative<StreamServiceReport>(result));
    const auto& report = std::get<StreamServiceReport>(result);
    CHECK(report.restarts==restarts && report.windows==windows && report.tasks==4*windows-1);
    CHECK(report.supervisor_losses==(guarded ? (restarts+1)/2 : 0));
    CHECK(!report.requested_stop && report.last && report.last==inspect_stream_checkpoint(dir.path));
    CHECK(report.last->next_begin_us==windows*width);
    if (guarded) {
        const auto closed = inspect_stream_reservation(ledger->path);
        CHECK(closed && closed->state==StreamReservation::State::Completed &&
              closed->windows==windows && closed->tasks==report.tasks && closed->restarts==restarts &&
              closed->supervisor_losses==report.supervisor_losses && closed->point==report.last);
    }
    if (minutes) {
        CHECK(report.last->previous.version==static_cast<std::uint64_t>(windows));
        no_children();
        latency->write(std::cout,windows);
        latency->~StartLatency();
        CHECK(!munmap(latency,sizeof(StartLatency)));
        return;
    }
    std::cout << "window,commit_to_last_grant_us,grant_slack_us\n";
    std::ifstream in(log);
    Time previous = 0;
    for (Time i=0;i<windows;++i) {
        Time index,activation,last,observed;
        CHECK(in >> index >> activation >> last >> observed);
        CHECK(index==i && activation==report.last->origin_us+i*width);
        if (i && i%batch==0) {
            CHECK(previous<last && last<activation);
            std::cout << i << ',' << last-previous << ',' << activation-last << '\n';
        }
        previous = observed;
    }
    in >> std::ws;
    CHECK(in.eof());
    no_children();
}
}  // namespace

int main(int argc,char** argv) {
    if ((argc==4 || argc==6 || (argc>=8 && argc<=14)) && std::string_view(argv[1])=="--steady") {
        auto number = [](std::string_view value) {
            int n = 0;
            const auto end = value.data()+value.size();
            const auto parsed = std::from_chars(value.data(),end,n);
            CHECK(parsed.ec==std::errc{} && parsed.ptr==end);
            return n;
        };
        const int minutes = number(argv[3]);
        const int slice = argc>=6 ? number(argv[4]) : 0;
        const int slack = argc>=6 ? number(argv[5]) : 0;
        const int audit = argc>=8 ? number(argv[6]) : 0;
        const int poll = argc>=8 ? number(argv[7]) : 0;
        const int control = argc>=9 ? number(argv[8]) : 0;
        const int lock_kib = argc>=10 ? number(argv[9]) : 0;
        const int nice = argc>=11 ? number(argv[10]) : 0;
        const int shared = argc>=12 ? number(argv[11]) : 0;
        const int rr = argc>=13 ? number(argv[12]) : 0;
        const int sealed = argc==14 ? number(argv[13]) : 0;
        CHECK(!sealed || (sealed==1 && audit==1));
        CHECK(minutes>=1 && minutes<=1440);
        CHECK(!slice || (slice>=100 && slice<=100000));
        CHECK(slack>=0 && slack<=1000000);
        CHECK((audit==0 || audit==1) && poll>=0 && poll<=1000);
        CHECK(control>=0 && control<=4);
        CHECK(lock_kib>=0);
        CHECK(nice>=-20 && nice<=0);
        CHECK(!shared || (shared==1 && control));
        if (rr) {
            CHECK(rr==1 && !slice && !nice);
            // Only this test process and its descendants. Never raise an inherited cap.
            rlimit cap{};
            CHECK(!getrlimit(RLIMIT_RTTIME,&cap) && cap.rlim_cur>=20000 && cap.rlim_max>=20000);
            cap = {20000,20000};
            CHECK(!setrlimit(RLIMIT_RTTIME,&cap));
            CHECK(!getrlimit(RLIMIT_RTTIME,&cap) && cap.rlim_cur==20000 && cap.rlim_max==20000);
        }
        campaign(argv[2],"--steady",minutes,{slice,slack,audit!=0,poll,control,lock_kib,nice,shared!=0,rr!=0,sealed!=0});
        return 0;
    }
    if (argc==3) {
        const std::string_view mode = argv[1];
        CHECK(mode=="--campaign" || mode=="--soak" || mode=="--guard-soak");
        campaign(argv[2],mode,0);
        return 0;
    }
    CHECK(argc==2);
    if (std::string_view(argv[1])=="--expected") {
        expected(false);
        expected(true);
    } else if (std::string_view(argv[1])=="--faults") {
        faults();
    } else if (std::string_view(argv[1])=="--resources") {
        check_latency();
        resources();
    } else if (std::string_view(argv[1])=="--guard") {
        guarded();
    } else if (std::string_view(argv[1])=="--guard-faults") {
        guard_faults();
    } else if (std::string_view(argv[1])=="--limits") {
        limits();
    } else {
        CHECK(std::string_view(argv[1])=="--service");
        service(false);
        service(true);
    }
}
