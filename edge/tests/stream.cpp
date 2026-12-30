#include "andormu/edge/deployment.hpp"
#include "andormu/edge/mock.hpp"
#include "../src/exchange.hpp"
#include "../src/rolling_team.hpp"
#include "../src/receipt_park.hpp"
#include "../src/worker_window.hpp"
#include "check.hpp"

#include <atomic>
#include <cerrno>
#include <sched.h>
#include <future>
#include <filesystem>
#include <sys/wait.h>
#include <thread>
#include <string_view>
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
enum class Fault { None, Drop, Lost, Late, Local, LocalDrop, Bind };

class Test final : public Operator {
    int calls = 0;
    Fault fault;
    std::thread::id thread;
    const std::thread::id dispatcher = std::this_thread::get_id();
public:
    const std::optional<cpu_set_t> expected;
    explicit Test(Fault f,std::optional<cpu_set_t> mask={}) : fault(f),expected(mask) {}
    CpuCallback bind(const Task& task) override {
        if (fault==Fault::Bind && task.release>=dag.window_us) {
            CHECK(std::this_thread::get_id()!=dispatcher);
            return {}; // A prepared failure cannot invalidate the running slice.
        }
        if (fault==Fault::Local)
            CHECK((task.release<dag.window_us)==(std::this_thread::get_id()==dispatcher));
        return [this](const CpuCall& c){return process(c);};
    }
    std::any process(const CpuCall& c) {
        if (!calls) thread = std::this_thread::get_id();
        CHECK(thread==std::this_thread::get_id());
        if (expected) {
            cpu_set_t actual{};
            CHECK(sched_getaffinity(0,sizeof(actual),&actual)==0 && CPU_EQUAL(&actual,&*expected));
        }
        const auto tick = c.slot.task.release/step;
        ++calls;
        if (c.inputs.empty()) {
            if (fault!=Fault::Late) CHECK(calls==tick+1);
            if ((fault==Fault::Drop || fault==Fault::LocalDrop) && tick==2) return {};
            if (fault==Fault::Lost && tick==4) _exit(4);
            return MockData{{"n",tick+1},{"pid",getpid()}};
        }
        const auto& m = std::any_cast<const MockData&>(*c.inputs.at("in"));
        CHECK(m.at("n")==tick-1 && (m.at("pid")==getpid())==(fault==Fault::Local || fault==Fault::LocalDrop));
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

void handoff(bool priority,bool ranked=false,Time phase=0) {
    TemplateGraph sources{"burst@1",{
        {"a","one",500000,0,200000,250000,"Value",SourceClock{1,1},{}},
        {"b","two",500000,0,150000,250000,"Value",SourceClock{1,1},{}},
        {"c","three",500000,0,150000,250000,"Value",SourceClock{1,1},{}}}};
    for (auto& t : sources.tasks) t.phase = phase;
    auto graph = std::get<Graph>(expand(sources,{0,500000}));
    auto plan = std::get<Plan>(compile(graph));
    CpuProgram program;
    for (const auto& task : graph.tasks) {
        program.cpu_lanes.insert(task.lane);
        program.callbacks.emplace(task.id,[](const CpuCall&){return 1;});
    }
    detail::CpuRotation rotation;
    rotation.polling.earliest_start_limit = priority;
    OpeningHandoff traces[3];
    rotation.polling.handoffs = traces;
    rotation.polling.handoff_capacity = 3;
    rotation.polling.audit_dispatch = true;
    rotation.polling.interior_poll_us = 100;
    rotation.polling.interior_poll_lanes = {"one"};
    // Even the first-ranked lane cannot jump an earlier start limit.
    if (ranked) rotation.polling.tiebreak_ranks = {{"one",0},{"three",1}};
    CHECK(!rotation.team.start(sources));
    LocalScheduler scheduler(std::move(graph),std::move(plan),std::move(program));
    CpuHooks hooks;
    hooks.supervise = [] {
        // Make consecutive dispatch decisions distinguishable on a us clock.
        std::this_thread::sleep_for(1ms);
        return std::chrono::steady_clock::time_point::max();
    };
    unsigned completed = 0;
    hooks.terminal = [&](const CpuRecord& row) {
        CHECK(row.outcome==CpuOutcome::Completed);
        // Every lane posted its sole receipt. No worker needs the final
        // mailbox close in order to return to the persistent team.
        if (++completed==3) rotation.team.drain();
        return true;
    };
    CHECK(!detail::WindowTeam::prepare(scheduler,hooks,rotation.polling));
    auto report = std::get<CpuReport>(rotation.team.run(scheduler,hooks,{}));
    CHECK(completed==3);
    const auto& rows = report.records;
    CHECK(rows.size()==3 && rows[0].task=="a/0" && rows[1].task=="b/0" && rows[2].task=="c/0");
    for (const auto& row : rows)
        CHECK(row.planned==phase && row.dispatched && *row.dispatched>=phase &&
              row.outcome==CpuOutcome::Completed);
    // The selected lane can rank last. Only the first decision for that
    // release gets a floor, and no lead applies at the window boundary.
    for (const auto& trace : traces)
        CHECK(trace.interior_floor_us==(phase && trace.rank==0 ? 100 : 0));
    if (ranked) {
        CHECK(rows[2].dispatched<rows[1].dispatched);
        CHECK(rows[1].dispatched<rows[0].dispatched);
    } else {
        CHECK(rows[1].dispatched<rows[2].dispatched);
        if (priority) CHECK(rows[2].dispatched<rows[0].dispatched);
        else CHECK(rows[0].dispatched<rows[1].dispatched);
    }
}

enum class SecondPermit { Grant, Revoke, Stop };
enum class Wake { Paired, PriorityPair, Unlocked, Timer, Early, Deferred, Peers };
void wake_pair(SecondPermit permit,bool different_limit=false,Wake mode=Wake::Paired) {
    TemplateGraph sources{"pair@1",{
        {"fast","one",80000,0,40000,60000,"Value",SourceClock{1,1},{}},
        {"slow","two",160000,0,different_limit ? 50000 : 40000,60000,"Value",SourceClock{1,1},{}}}};
    auto graph = std::get<Graph>(expand(sources,{0,160000}));
    auto plan = std::get<Plan>(compile(graph));
    CpuProgram program;
    for (const auto& task : graph.tasks) {
        program.cpu_lanes.insert(task.lane);
        program.callbacks.emplace(task.id,[](const CpuCall&){return 1;});
    }
    detail::CpuRotation rotation;
    OpeningHandoff traces[3];
    if (mode==Wake::Paired || mode==Wake::PriorityPair || mode==Wake::Deferred)
        rotation.polling.wake_pair = {"two","one"};
    rotation.polling.deferred_pair = mode==Wake::Deferred;
    if (mode!=Wake::Paired) {
        if (mode==Wake::Unlocked) rotation.polling.receipt_wake = ReceiptWake::Unlocked;
        if (mode==Wake::Timer || mode==Wake::Early) rotation.polling.receipt_wake = ReceiptWake::Timer;
        if (mode==Wake::Early) rotation.polling.receipt_timer_lead_us = 1000;
        rotation.polling.receipt_lane = mode==Wake::Peers ? "two" : "one";
        rotation.polling.release_source_peers = mode==Wake::Peers;
        rotation.polling.receipt_poll_us = 40;
    }
    rotation.polling.handoffs = traces;
    rotation.polling.handoff_capacity = 3;
    rotation.polling.audit_dispatch = true;
    CHECK(!rotation.team.start(sources));
    LocalScheduler scheduler(std::move(graph),std::move(plan),std::move(program));
    CpuHooks hooks;
    hooks.arm = [] { return std::chrono::steady_clock::now()+30ms; };
    unsigned checks = 0;
    hooks.supervise = [&]() -> std::optional<std::chrono::steady_clock::time_point> {
        if (++checks==2) {
            // The grant cannot be recalled, even if a paired wake is pending.
            CHECK(!scheduler.cancel("fast/0"));
            if (permit==SecondPermit::Revoke) return {};
            // This callback must be unlocked, and stop must win even when
            // the supervisor returns a valid lease.
            if (permit==SecondPermit::Stop) scheduler.request_stop();
        }
        return std::chrono::steady_clock::time_point::max();
    };
    hooks.terminal = [](const CpuRecord&){return true;};
    CHECK(!detail::WindowTeam::prepare(scheduler,hooks,rotation.polling));
    auto report = std::get<CpuReport>(rotation.team.run(scheduler,hooks,{}));
    CHECK(checks>=2 && report.supervision_stopped==(permit==SecondPermit::Revoke));
    CHECK(report.records.size()==3 && report.records[0].outcome==CpuOutcome::Completed);
    CHECK(traces[0].unlocked_wake==(mode==Wake::Unlocked));
    CHECK(!traces[1].unlocked_wake);
    CHECK(traces[1].mailbox_releasing==-1);
    for (auto i : {0,2}) {
        const auto& h = traces[i];
        if (mode==Wake::Peers && h.dispatched>=0) {
            CHECK(h.dispatched<=h.mailbox_releasing && h.mailbox_releasing<=h.notifying);
            CHECK(report.records[i].started && *report.records[i].started>=h.mailbox_releasing);
        } else CHECK(h.mailbox_releasing==-1);
    }
    const bool deferred = mode==Wake::Deferred && !different_limit && permit==SecondPermit::Grant;
    CHECK(traces[0].deferred_wake==deferred && !traces[1].deferred_wake && !traces[2].deferred_wake);
    if (deferred) {
        CHECK(traces[0].dispatched<=traces[1].checking);
        CHECK(traces[1].dispatched<=traces[0].notifying);
        CHECK(traces[0].notifying<=traces[0].notified && traces[0].notified<=traces[1].notifying);
    }
    CHECK(traces[2].unlocked_wake==(mode==Wake::Unlocked && permit==SecondPermit::Grant));
    if (permit!=SecondPermit::Grant) {
        // Loss of the second permit must wake the already authorized first lane.
        CHECK(traces[0].notified>=traces[0].dispatched && traces[1].dispatched<0);
        CHECK(!report.records[1].started && !report.records[2].started);
    } else {
        CHECK(report.records[1].outcome==CpuOutcome::Completed);
        CHECK(report.records[2].outcome==CpuOutcome::Completed);
        CHECK(report.records[2].dispatched && *report.records[2].dispatched>=80000);
        CHECK(report.records[2].started && *report.records[2].started>=*report.records[2].dispatched);
        CHECK(traces[0].rank==0 && traces[1].rank==1 && traces[2].rank==2);
        CHECK((traces[0].notified==-2)==(!deferred && !different_limit && !rotation.polling.wake_pair.empty()));
        if (mode==Wake::Unlocked || mode==Wake::Timer || mode==Wake::Early) {
            CHECK(traces[0].notifying>=traces[0].dispatched);
            CHECK(traces[0].notified<=traces[1].checking);
        }
        CHECK(traces[1].notifying>=traces[1].dispatched);
        CHECK(traces[1].notified<=traces[2].checking);
        // A timer that has already expired must fall back to a real wake.
        if (traces[2].notifying==-3)
            CHECK((mode==Wake::Timer || mode==Wake::Early) && traces[2].notified==-3 && traces[2].notification.cpu_ns==-1);
        else CHECK(traces[2].notifying>=traces[2].dispatched);
    }
}

// A fast singleton interrupts the next pair's timer. A cancelled peer
// must neither claim its slot nor strand either worker on a stale hint.
void timed_sources(bool audit,bool different_limit,bool peer = false,Time park_us = 0,bool opening=false) {
    TemplateGraph sources{"timers@1",{
        {"fast","one",60000,0,30000,50000,"Value",SourceClock{1,1},{}},
        {"slow","two",120000,0,different_limit ? 40000 : 30000,50000,"Value",SourceClock{1,1},{}}}};
    if (opening) {
        sources.cpu.adaptive_wait = AdaptiveWait{10,100,1};
        sources.cpu.adaptive_wait->window_release_only = true;
    }
    auto graph = std::get<Graph>(expand(sources,{0,300000}));
    auto plan = std::get<Plan>(compile(graph));
    CpuProgram program;
    for (const auto& task : graph.tasks) {
        program.cpu_lanes.insert(task.lane);
        program.callbacks.emplace(task.id,[](const CpuCall& call){
            CHECK(call.started_us>=call.slot.start && call.slot.task.id!="slow/1");
            return 1;
        });
    }
    detail::CpuRotation rotation;
    if (peer) {
        rotation.polling.receipt_lane = "two";
        rotation.polling.receipt_wake = ReceiptWake::Timer;
        rotation.polling.peer_timer_lane = "one";
        rotation.polling.receipt_park_spin_us = park_us;
    } else {
        rotation.polling.wake_pair = {"two","one"};
        rotation.polling.timed_pair = true;
    }
    rotation.polling.interior_poll_us = 100;
    rotation.polling.interior_poll_single = true;
    rotation.polling.interior_poll_lanes = {"one"};
    OpeningHandoff traces[8];
    if (audit) {
        rotation.polling.handoffs = traces;
        rotation.polling.handoff_capacity = 8;
        rotation.polling.audit_dispatch = true;
    }
    CHECK(!rotation.team.start(sources));
    LocalScheduler scheduler(std::move(graph),std::move(plan),std::move(program));
    CpuHooks hooks;
    hooks.arm = [] { return std::chrono::steady_clock::now()+30ms; };
    hooks.supervise = [] { return std::chrono::steady_clock::time_point::max(); };
    hooks.terminal = [](const CpuRecord&){return true;};
    CHECK(!detail::WindowTeam::prepare(scheduler,hooks,rotation.polling));
    CHECK(scheduler.cancel("slow/1"));
    auto report = std::get<CpuReport>(rotation.team.run(scheduler,hooks,{}));
    CHECK(report.records.size()==8);
    for (std::size_t i=0; i<8; ++i) {
        const auto& r = report.records[i];
        if (audit) CHECK(traces[i].interior_floor_us==((i==2 || i==5) ? 100 : 0));
        if (i==4) {
            CHECK(r.outcome==CpuOutcome::Cancelled && !r.dispatched && !r.started);
            continue;
        }
        CHECK(r.outcome==CpuOutcome::Completed && r.dispatched && r.started && *r.started>=*r.dispatched);
        if (!audit) continue;
        const auto& t = traces[i];
        CHECK(!t.deferred_wake && t.dispatched>=0);
        if (t.notified==-3) {
            CHECK((peer || !different_limit) && (i==3 || i==6 || i==7) && t.notifying==-3);
        } else CHECK(t.notifying>=t.dispatched && t.notified>=t.notifying);
    }
}

void park_handshake() {
    using Clock = std::chrono::steady_clock;
    detail::ReceiptPark park;
    std::mutex scheduler;
    std::unique_lock lock(scheduler);
    CHECK(!park.interrupt());
    const auto epoch = Clock::now();
    OpeningHandoff::DispatchInterval::Park trace;
    CHECK(park.wait(lock,epoch,epoch+1ms,epoch,&trace));
    CHECK(trace.parking>=0 && trace.timeout && trace.relocking>=trace.parking &&
          trace.relocked>=trace.relocking && lock.owns_lock() && !park.interrupt());
    for (int round=0; round<32; ++round) {
        std::thread sender([&] {
            std::unique_lock post(scheduler);
            CHECK(park.interrupt());
            // Stop may notify under the scheduler mutex. A worker normally
            // signals outside it, possibly after the wake has been consumed.
            if (round%2) post.unlock();
            park.notify();
        });
        trace = {};
        const auto now = Clock::now();
        CHECK(!park.wait(lock,now+(round%4<2 ? 0us : 500us),now+1s,epoch,&trace));
        CHECK(lock.owns_lock() && !park.interrupt() && !trace.timeout);
        CHECK(trace.relocking>=0 && trace.relocked>=trace.relocking);
        sender.join();
    }
}

void cancel_early(bool opening=false) {
    TemplateGraph sources{"cancel@1",{
        {"pulse","io",80000,0,40000,60000,"Value",SourceClock{1,1},{}}}};
    if (opening) {
        sources.cpu.adaptive_wait = AdaptiveWait{10,100,1};
        sources.cpu.adaptive_wait->window_release_only = true;
    }
    auto graph = std::get<Graph>(expand(sources,{0,240000}));
    auto plan = std::get<Plan>(compile(graph));
    CpuProgram program;
    program.cpu_lanes.insert("io");
    std::vector<std::string> calls;
    for (const auto& task : graph.tasks)
        program.callbacks.emplace(task.id,[&](const CpuCall& call){
            CHECK(call.started_us>=call.slot.start);
            calls.push_back(call.slot.task.id);
            return 1;
        });
    detail::CpuRotation rotation;
    rotation.polling.receipt_lane = "io";
    rotation.polling.receipt_wake = ReceiptWake::Timer;
    rotation.polling.receipt_timer_lead_us = 1000;
    CHECK(!rotation.team.start(sources));
    LocalScheduler scheduler(std::move(graph),std::move(plan),std::move(program));
    CpuHooks hooks;
    hooks.arm = [] { return std::chrono::steady_clock::now()+30ms; };
    hooks.supervise = [] { return std::chrono::steady_clock::time_point::max(); };
    hooks.terminal = [](const CpuRecord&){return true;};
    CHECK(!detail::WindowTeam::prepare(scheduler,hooks,rotation.polling));
    CHECK(scheduler.cancel("pulse/1"));
    auto report = std::get<CpuReport>(rotation.team.run(scheduler,hooks,{}));
    CHECK(report.records.size()==3 && report.records[1].outcome==CpuOutcome::Cancelled);
    CHECK(!report.records[1].dispatched && !report.records[1].started);
    CHECK(calls==std::vector<std::string>({"pulse/0","pulse/2"}));
}

// Hold the unlocked control check after both handoffs so the two source
// receipts reach the same collection pass. Report order stays canonical.
void receipt_order(bool prioritize,bool fail_first,Time poll_us=0) {
    TemplateGraph sources{"order@1",{
        {"a","one",500000,0,200000,250000,"Value",SourceClock{1,1},{}},
        {"b","two",500000,0,200000,250000,"Value",SourceClock{1,1},{}}}};
    auto graph = std::get<Graph>(expand(sources,{0,500000}));
    auto plan = std::get<Plan>(compile(graph));
    std::promise<void> release,first,last;
    auto gate = release.get_future().share();
    auto returned = first.get_future();
    auto both = last.get_future();
    CpuProgram program;
    program.cpu_lanes = {"one","two"};
    program.callbacks["a/0"] = [&](const CpuCall&) -> std::any {
        gate.wait();
        first.set_value();
        return fail_first ? std::any{} : std::any{1};
    };
    program.callbacks["b/0"] = [&](const CpuCall&) {
        returned.wait();
        std::this_thread::sleep_for(5ms);
        last.set_value();
        return 2;
    };
    detail::CpuRotation rotation;
    if (prioritize) {
        rotation.polling.receipt_lane = "two";
        rotation.polling.receipt_poll_us = poll_us;
    }
    CHECK(!rotation.team.start(sources));
    LocalScheduler scheduler(std::move(graph),std::move(plan),std::move(program));
    CpuHooks hooks;
    hooks.arm = [] { return std::chrono::steady_clock::now()+30ms; };
    unsigned checks = 0;
    hooks.supervise = [&] {
        if (++checks==3) {
            release.set_value();
            CHECK(both.wait_for(100ms)==std::future_status::ready);
            std::this_thread::sleep_for(5ms);
        }
        return std::chrono::steady_clock::time_point::max();
    };
    std::string order;
    hooks.terminal = [&](const CpuRecord& row) { order+=row.task.front(); return true; };
    CHECK(!detail::WindowTeam::prepare(scheduler,hooks,rotation.polling));
    auto report = std::get<CpuReport>(rotation.team.run(scheduler,hooks,{}));
    CHECK(order==(prioritize && !fail_first ? "ba" : "ab"));
    CHECK(report.records[0].lane=="one" && report.records[1].lane=="two");
    CHECK(report.records[0].finished<=report.records[1].finished);
    CHECK(report.records[0].retired<=report.records[1].retired);
}

void capacity() {
    // Independently count ticks in half-open intervals over all relative
    // phases of the period and the window, including shifted restarts.
    for (Time w=1; w<=20; ++w) for (Time p=1; p<=w; ++p)
        for (Time a=0; a<w; ++a) for (Time phase=0; phase<p; ++phase) {
            auto before = [&](Time end) { return (end+p-1-phase)/p; };
            Time peak = 0;
            for (Time k=2; k<=p+1; ++k) {
                const auto begin = (k-1)*w;
                const auto end = k*w;
                peak = std::max({peak,before(end)-before(begin),
                    before(end-a)-before(begin),before(end-a)-before(begin-a),
                    before(end)-before(begin-a)});
            }
            CHECK(peak==detail::window_releases(w,a,p,phase));
        }
    CHECK(detail::window_releases(INT64_MAX-2,2,1,0)==INT64_MAX);
}

void exercise(Fault f,bool first_dispatch=false) {
    auto processes = layout;
    if (f==Fault::Drop) {
        processes.stream_receipt_lane = "io";
        processes.receipt_park_spin_us = 8;
        processes.stream_load_poll_us = 100;
        if (first_dispatch) processes.stream_load_poll_processes = {"a"};
        processes.stream_prepare_poll_us = 500;
        processes.stream_prepare_lead_us = first_dispatch ? 800 : 0;
        if (first_dispatch) processes.stream_prepare_poll_processes = {"b"};
        if (first_dispatch) processes.stream_start_on_dispatch = {"a","b"};
        else processes.stream_notify_after_ready = {"a","b"};
        processes.stream_stop_poll_us = 50;
        processes.stream_prepare_order = {"b","a"};
        processes.stream_register_poll_us = 100;
        processes.register_poll_after_first = first_dispatch;
        processes.stream_ready_poll_us = 200;
        processes.ready_poll_after_load = true;
    }
    if (f==Fault::Drop || f==Fault::Lost) {
        processes.planner_spacing_us = dag.window_us/4;
        processes.handoff_advance_us = 10000;
    }
    std::map<std::uint64_t,pid_t> workers;
    Time count = 0, origin = 0;
    StreamHooks hooks;
    Time previous_retiring = 0;
    std::map<std::uint64_t,Time> previous_stop;
    hooks.audit_locks = f==Fault::Drop;
    hooks.audit_master_queue = f==Fault::Drop;
    hooks.audit_worker_queue = f==Fault::Drop;
    hooks.audit_receipts = !hooks.audit_locks;
    hooks.audit_bindings = true;
    hooks.audit_dispatch = f==Fault::Drop;
    hooks.audit_activity = !hooks.audit_dispatch;
    hooks.stop = [&] { return count==4; };
    hooks.retired = [&](Time i,const DeploymentReport& frame) {
        CHECK(i==count++);
        if (!i) {
            origin = frame.runtime.activation;
            workers = frame.children;
        }
        CHECK(frame.begin_us==i*dag.window_us-(i ? processes.handoff_advance_us : 0));
        CHECK(frame.end_us==(i+1)*dag.window_us-processes.handoff_advance_us);
        CHECK(frame.children==workers && frame.runtime.activation==origin+frame.begin_us);
        const auto& stop = frame.runtime.stop_poll;
        if (stop.domain) {
            CHECK(f==Fault::Drop && (!stop.received || stop.attempts));
            const auto drained = frame.runtime.domains.at(stop.domain).drained_received_us;
            CHECK(stop.until_us==drained+50);
            for (const auto& [id,report] : frame.runtime.domains)
                CHECK(id==stop.domain || report.stopped_received_us<=drained);
        } else CHECK(!stop.attempts && !stop.until_us && !stop.received);
        const auto& poll = frame.runtime.ready_poll;
        Time first_register = INT64_MAX, last_register = 0;
        const auto& registration = frame.runtime.register_poll;
        std::uint64_t hits = 0, registrations = 0, final_batch = 0;
        for (const auto& [id,d] : frame.runtime.domains) {
            first_register = std::min(first_register,d.register_received_us);
            last_register = std::max(last_register,d.register_received_us);
            final_batch = std::max(final_batch,d.registration.batch);
            registrations += d.registration.nonblocking;
            if (registration.after_first && d.registration.batch==1) CHECK(!d.registration.nonblocking);
            else if (d.registration.wait.begin<registration.until_us) CHECK(d.registration.nonblocking);
        }
        for (const auto& [id,d] : frame.runtime.domains)
            if (d.readiness.batch>final_batch) hits += d.readiness.nonblocking;
        if (i && f==Fault::Drop) {
            CHECK(frame.transition.supervising<=registration.begin_us && registration.begin_us<=last_register);
            CHECK(registration.after_first==first_dispatch);
            if (first_dispatch) {
                CHECK(registration.begin_us==first_register);
                if (final_batch==1) CHECK(!registration.attempts);
            }
            CHECK(registration.until_us==registration.begin_us+100);
            CHECK(registration.received==registrations && (!registrations || registration.attempts));
        } else CHECK(!registration.after_first && !registration.begin_us && !registration.until_us && !registration.attempts &&
                     !registration.received && !registrations);
        if (i && f==Fault::Drop) {
            CHECK(poll.after_load && poll.until_us==last_register+200 && poll.received==hits);
            CHECK(bool(poll.attempts)==bool(poll.first_attempt_us));
            if (poll.attempts) {
                CHECK(poll.first_attempt_us<poll.until_us);
                for (const auto& [id,t] : frame.openings)
                    CHECK(poll.first_attempt_us>=t.load_received);
            }
            CHECK(!hits || poll.attempts);
        } else CHECK(!poll.after_load && !poll.until_us && !poll.first_attempt_us &&
                     !poll.attempts && !poll.received && !hits);
        CHECK(frame.openings.size()==workers.size());
        const auto& w = frame.transition;
        CHECK((!i && !w.previous_retired) || (i && w.previous_retired>=previous_retiring));
        CHECK(w.previous_retired<=w.preparing && w.preparing<=w.prepare_sent);
        const bool reversed = i && f==Fault::Drop;
        CHECK(w.prepare_order[0]==(reversed ? 2u : 1u));
        CHECK(w.prepare_order[1]==(reversed ? 1u : 2u));
        CHECK(frame.openings.at(w.prepare_order[0]).preparation.sending<=
              frame.openings.at(w.prepare_order[1]).preparation.sending);
        CHECK(w.prepare_sent<=w.plan_taken && w.plan_taken<=w.supervising);
        CHECK(w.supervising<=w.supervised && w.supervised<=w.retiring);
        previous_retiring = w.retiring;
        Time all_ready = 0;
        for (const auto& item : frame.runtime.domains)
            all_ready = std::max(all_ready,item.second.ready_received_us);
        Time previous_send = all_ready;
        std::size_t traced = 0;
        for (const auto& [id,t] : frame.openings) {
            CHECK(workers.count(id) && t.accepted && t.accepted<=t.opened);
            const auto& domain = frame.runtime.domains.at(id);
            const auto& prep = t.preparation;
            CHECK(i ? prep.previous_served>0 && prep.previous_served<=prep.waiting : !prep.previous_served);
            CHECK(prep.waiting<=t.prepare_received && w.preparing<=prep.sending && prep.sending<=w.prepare_sent);
            CHECK(prep.sending<=t.prepare_received && t.prepare_received<=prep.planned);
            CHECK(prep.planned<=domain.registered_us && domain.registered_us<=prep.register_sent);
            CHECK(prep.register_sent<=prep.load_waiting && prep.load_waiting<=t.load_received);
            const bool eligible = i && f==Fault::Drop && (!first_dispatch || frame.names.at(id)=="a");
            CHECK(prep.load_budget_us==(eligible ? 100 : 0));
            CHECK(eligible==bool(prep.load_first_poll || prep.load_fallback));
            const auto until = domain.registered_us+prep.load_budget_us;
            if (prep.load_first_poll)
                CHECK(prep.load_waiting<=prep.load_first_poll && prep.load_first_poll<until &&
                      prep.load_first_poll<=t.load_received);
            if (prep.load_fallback)
                CHECK(std::max(until,prep.load_waiting)<=prep.load_fallback && prep.load_fallback<=t.load_received);
            CHECK(domain.register_cpu>=-1 && domain.stopped_cpu>=-1);
            const auto& reg_rx = domain.registration;
            const auto& ready_rx = domain.readiness;
            CHECK(reg_rx.batch && reg_rx.batch<ready_rx.batch);
            CHECK(w.supervising<=reg_rx.wait.begin && domain.load_sending_us<=ready_rx.wait.begin);
            CHECK(reg_rx.work.end<=domain.register_received_us && ready_rx.work.end<=domain.ready_received_us);
            for (auto rx : {&reg_rx,&ready_rx}) {
                CHECK(rx->wait.begin<=rx->wait.end && rx->wait.end<=rx->work.begin);
                CHECK(rx->wait_queue_ns>=-1);
                if (rx->nonblocking || !hooks.audit_master_queue) CHECK(rx->wait_queue_ns==-1);
                CHECK(rx->work.begin<=rx->receiving_us && rx->receiving_us<=rx->work.end);
            }
            CHECK(domain.drained_received_us<=domain.stopped_sent_us && domain.stopped_sent_us<=domain.stopped_received_us);
            const auto& reg = prep.registration;
            CHECK(prep.planned<=reg.begin && reg.begin<=domain.registered_us);
            CHECK(prep.register_sent<=reg.end && reg.end<=prep.load_waiting);
            const auto& load = prep.load;
            CHECK(load.queue_ns>=-1 && reg.queue_ns>=-1);
            if (hooks.audit_worker_queue) {
                CHECK(reg.end<=load.begin && load.begin<=prep.load_waiting);
                CHECK(t.load_received<=load.end && load.end<=domain.ready_sent_us);
                CHECK(load.begin_cpu>=-1 && load.end_cpu>=-1);
                CHECK(load.end<=prep.setup.begin && prep.setup.begin<=prep.importing);
                CHECK(prep.importing<=prep.imported && prep.imported<=prep.submitting);
                CHECK(prep.submitting<=prep.submitted && prep.submitted<=prep.setup.end);
                CHECK(prep.setup.end<=prep.ready.begin && prep.ready.begin<=domain.ready_sent_us);
                CHECK(domain.ready_sent_us<=prep.ready_returned && prep.ready_returned<=prep.ready.end);
                CHECK(prep.ready.end<=prep.activate_waiting && prep.activate_waiting<=t.activate_received);
                CHECK(prep.setup.queue_ns>=-1 && prep.ready.queue_ns>=-1);
                CHECK(prep.ready.end<=prep.notification.begin && prep.notification.begin<=prep.notification.end);
                CHECK(prep.notification.end<=prep.activate_wait.begin);
                CHECK(prep.activate_wait.begin<=prep.activate_waiting);
                CHECK(prep.activate_waiting<=prep.activate_returned && prep.activate_returned<=prep.activate_wait.end);
                CHECK(domain.activate_sending_us<=prep.activate_returned && prep.activate_wait.end<=t.activate_received);
                CHECK(prep.notification.queue_ns>=-1 && prep.activate_wait.queue_ns>=-1);
                CHECK(prep.staged_receivers==(first_dispatch && i ? 1u : 0u));
                CHECK(prep.unused_receivers<=prep.staged_receivers);
                if (load.cpu_ns>=0) CHECK(load.cpu_ns<(load.end-load.begin+1)*1000);
            } else {
                CHECK(!load.begin && !load.end && load.queue_ns==-1 && reg.queue_ns==-1);
                CHECK(!prep.setup.begin && !prep.ready.begin && !prep.activate_waiting);
                CHECK(!prep.notification.begin && !prep.activate_wait.begin && !prep.activate_returned);
            }
            if (i) {
                CHECK(prep.previous_stop.begin<=previous_stop.at(id) && previous_stop.at(id)<=prep.previous_stop.end);
                CHECK(prep.previous_stop.end<=prep.previous_close.begin && prep.previous_close.end<=prep.previous_served);
            } else CHECK(!prep.previous_stop.begin && !prep.previous_close.begin);
            for (const auto& op : {reg,prep.previous_stop,prep.previous_close,prep.setup,prep.ready}) {
                CHECK(op.begin<=op.end && op.begin_cpu>=-1 && op.end_cpu>=-1);
                if (op.cpu_ns>=0) CHECK(op.cpu_ns<(op.end-op.begin+1)*1000 && op.voluntary>=0 && op.involuntary>=0);
                else CHECK(op.cpu_ns==-1 && op.voluntary==-1 && op.involuntary==-1);
            }
            previous_stop[id] = domain.stopped_sent_us;
            if (prep.cpu_ns>=0) {
                CHECK(i && prep.cpu_ns<(prep.waiting-prep.previous_served+1)*1000);
                CHECK(prep.voluntary>=0 && prep.involuntary>=0);
            } else CHECK(prep.voluntary==-1 && prep.involuntary==-1);
            CHECK(std::max(w.supervising,domain.registered_us)<=domain.register_received_us);
            CHECK(domain.register_received_us<=domain.load_sending_us && domain.load_sending_us<=t.load_received);
            CHECK(t.load_received<=domain.ready_sent_us && domain.ready_sent_us<=domain.ready_received_us);
            CHECK(previous_send<=domain.activate_sending_us && domain.activate_sending_us<=t.activate_received);
            CHECK(t.activate_received<=t.accepted && t.checked<=domain.drained_received_us);
            CHECK(domain.drained_received_us<=domain.stopped_received_us && domain.stopped_received_us<=w.supervised);
            CHECK(!domain.recovery_check_us && !frame.runtime.first_recovery_check_us);
            previous_send = domain.activate_sending_us;
            CHECK(t.opened>=frame.runtime.activation && t.checked>=t.opened);
            CHECK(bool(t.timer)==bool(t.returned));
            if (t.timer) CHECK(t.accepted<=t.timer && t.timer<=frame.runtime.activation &&
                               t.timer<=t.returned && t.returned<=t.opened);
            std::set<std::size_t> ranks;
            for (const auto& [name,r] : frame.runtime.domains.at(id).records) {
                if (r.started) CHECK(*r.started+origin>=t.checked);
                if (!hooks.audit_dispatch && r.planned!=frame.begin_us) continue;
                ++traced;
                const auto& h = frame.handoffs.at(name);
                CHECK(ranks.insert(h.rank).second);
                CHECK(h.decision>=r.planned-frame.begin_us);
                CHECK(h.checked>=t.checked-frame.runtime.activation && h.checked<=h.decision);
                CHECK(h.checking>=0 && h.checking<=h.checked);
                auto measured = [](OpeningHandoff::Activity a,Time duration) {
                    return a.cpu_ns>=0 && a.cpu_ns<(duration+1)*1000 && a.voluntary>=0 && a.involuntary>=0;
                };
                CHECK(measured(h.supervision,h.checked-h.checking));
                if (h.dispatched>=0) CHECK(measured(h.notification,h.notified-h.notifying));
                else CHECK(h.notification.cpu_ns==-1 && h.notification.voluntary==-1 &&
                           h.notification.involuntary==-1);
                if (h.dispatched<0) CHECK(!r.started && h.notifying==-1 && h.notified==-1);
                else {
                    CHECK(h.decision<=h.dispatched && h.dispatched<=h.notifying && h.notifying<=h.notified);
                    if (r.started) CHECK(h.dispatched<=*r.started-frame.begin_us);
                }
            }
            if (!ranks.empty()) CHECK(*ranks.rbegin()==ranks.size()-1);
        }
        CHECK(frame.handoffs.size()==traced);
        CHECK(frame.remote_inputs.size()==(i ? 3u : 1u));
        for (const auto& link : frame.remote_inputs) {
            const auto tick = link.latest/step;
            CHECK(link.port=="in" && link.consumer=="read/"+std::to_string(tick));
            CHECK(link.producer=="sample/"+std::to_string(tick-2));
            CHECK(bool(link.trace)==bool(link.published));
            CHECK(bool(link.receipt)==bool(link.published));
            if (link.trace) {
                const auto& trace = *link.trace;
                const auto& q = *link.receipt;
                CHECK(q.queued>=0 && q.queued<=q.acquired && q.acquired<=trace.retired);
                if (hooks.audit_locks) {
                    CHECK(q.posting>=0 && q.posting<=q.queued);
                    if (auto it = frame.handoffs.find(link.producer); it!=frame.handoffs.end()) {
                        const auto& h = it->second;
                        const auto& u = h.control_unlock;
                        if (q.activity==DispatcherActivity::Control) {
                            CHECK(u.begin>=0 && u.begin<=u.releasing && u.releasing<=u.released);
                            CHECK(u.released<=u.end && u.end+frame.begin_us<=trace.checking);
                            CHECK(u.releasing+frame.begin_us<=q.queued);
                        } else CHECK(u.begin==-1);
                        const auto& interval = h.dispatch_interval;
                        if (q.activity==DispatcherActivity::Timer || q.activity==DispatcherActivity::Observer) {
                            CHECK(interval.begin>=0 && interval.begin+frame.begin_us<=q.queued);
                            CHECK(interval.end+frame.begin_us>=q.queued && interval.end+frame.begin_us<=q.acquired);
                        } else CHECK(interval.begin==-1);
                        if (const auto& p = interval.park; p.budget_us) {
                            CHECK(q.activity==DispatcherActivity::Timer && p.budget_us==8);
                            CHECK(p.until<=interval.begin+p.budget_us);
                            CHECK(interval.begin<=p.relocking && p.relocking<=p.relocked && p.relocked<=interval.end);
                            if (p.parking>=0) CHECK(interval.begin<=p.parking && p.parking<=p.relocking);
                            else CHECK(!p.timeout);
                        }
                        if (q.first) {
                            CHECK(h.receipt_notifying>=q.queued-frame.begin_us);
                            CHECK(h.receipt_notified>=h.receipt_notifying);
                            CHECK(q.notifying<0 || q.notifying==frame.begin_us+h.receipt_notifying);
                        } else CHECK(h.receipt_notifying==-1 && h.receipt_notified==-1);
                    }
                }
                else CHECK(q.posting==-1);
                if (hooks.audit_locks && q.activity==DispatcherActivity::Control)
                    CHECK(trace.checked<=q.relocking && q.relocking<=q.acquired);
                else if (hooks.audit_locks && q.activity==DispatcherActivity::Observer) {
                    CHECK(q.relocking>=0 && q.relocking<=q.acquired);
                    CHECK(q.relock_cpu_ns==-1 && q.relock_voluntary==-1 && q.relock_involuntary==-1);
                }
                else CHECK(q.relocking==-1 && q.relock_cpu_ns==-1 &&
                           q.relock_voluntary==-1 && q.relock_involuntary==-1);
                CHECK(q.notifying==-1 || (q.first && q.queued<=q.notifying &&
                                           q.notifying<=trace.encoding));
                if (q.activity==DispatcherActivity::Control) CHECK(q.acquired>=trace.checked);
                else CHECK(q.acquired<=trace.checking);
                CHECK(trace.checking>=0 && trace.checking<=trace.checked &&
                      trace.checked<=trace.retired && trace.retired<=trace.encoding &&
                      trace.encoding<=*link.published);
            }
            if (f==Fault::Drop && tick==4) CHECK(!link.published && !link.late());
            else if (f!=Fault::Late) CHECK(link.published && !link.late());
        }
        for (const auto& [id,d] : frame.runtime.domains) {
            CHECK(d.stopped && d.drained && d.slice.run.version==static_cast<unsigned>(i)+1);
            if (i==1 && id==2 && f==Fault::Drop) {
                const auto& row = d.records.at("read/4");
                CHECK(!row.started && row.issue==Error::MissingInput);
                CHECK(row.missing_port=="in" && row.inputs.empty());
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
    auto report = deploy_stream(dag,registry(f),processes,{100+static_cast<unsigned>(f),2,1,1},
                                0,mock_codec(),hooks,1s);
    CHECK(workers.size()==2);
    for (auto item : workers) CHECK(waitpid(item.second,nullptr,WNOHANG)==-1 && errno==ECHILD);
    if (f==Fault::Lost || f==Fault::Bind) {
        CHECK(count==1 && failed(report,Error::WorkerUnavailable));
        return;
    }
    const auto& r = std::get<StreamReport>(report);
    CHECK(r.windows==4 && r.tasks==22 && r.requested_stop && r.pool_slots==processes.slots);
    if (f==Fault::Late) CHECK(r.completed<22 && r.events && !r.timing_pass());
    else CHECK(r.completed==(f==Fault::Drop ? 20 : 22));
}

void master_placement() {
    cpu_set_t inherited{};
    CHECK(sched_getaffinity(0,sizeof(inherited),&inherited)==0);
    const int cpu = sched_getcpu();
    CHECK(cpu>=0 && CPU_ISSET(cpu,&inherited));
    auto configured = layout;
    configured.stream_master_cpu = cpu;
    auto invoke = [&](StreamHooks hooks) {
        auto result = deploy_stream(dag,registry(Fault::None),configured,{1,2,1,1},2,mock_codec(),hooks);
        cpu_set_t after{};
        CHECK(sched_getaffinity(0,sizeof(after),&after)==0 && CPU_EQUAL(&inherited,&after));
        return result;
    };
    for (int n=0;n<CPU_SETSIZE;++n) if (!CPU_ISSET(n,&inherited)) {
        configured.stream_lane_cpus["io"] = {cpu,n};
        CHECK(failed(invoke({}),Error::WorkerUnavailable));
        configured.stream_lane_cpus.clear();
        break;
    }
    auto conflict = dag;
    conflict.graph.cpu.dispatcher = ThreadSchedule{};
    conflict.graph.cpu.dispatcher->cpu = cpu;
    CHECK(failed(deploy_stream(conflict,registry(Fault::None),configured,{1,2,1,1},2,mock_codec()),
                 Error::InvalidProgram));
    configured.stream_master_cpu = CPU_SETSIZE;
    CHECK(failed(invoke({}),Error::InvalidProgram));
    configured.stream_master_cpu = cpu;
    if (CPU_COUNT(&inherited)==1) {
        CHECK(failed(invoke({}),Error::WorkerUnavailable));
        return;
    }
    StreamHooks hooks;
    hooks.audit_openings = true;
    Time count = 0;
    hooks.retired = [&](Time i,const DeploymentReport& frame) {
        CHECK(i==count++ && sched_getcpu()==cpu && frame.runtime.domains.size()==2);
        for (const auto& [id,d] : frame.runtime.domains) {
            CHECK(d.register_cpu==cpu && d.stopped_cpu==cpu);
            const auto& p = frame.openings.at(id).preparation;
            auto separate = [&](const auto& op) {
                CHECK(op.begin_cpu>=0 && op.begin_cpu!=cpu && op.end_cpu>=0 && op.end_cpu!=cpu);
            };
            separate(p.registration);
            if (i) separate(p.previous_stop);
        }
        return true;
    };
    CHECK(std::holds_alternative<StreamReport>(invoke(hooks)) && count==2);
    hooks.retired = [](Time,const DeploymentReport&)->bool { throw 1; };
    CHECK(failed(invoke(hooks),Error::CallbackFailed));

    configured.stream_master_cpu.reset();
    for (int n=0;n<CPU_SETSIZE;++n)
        if (CPU_ISSET(n,&inherited)) configured.stream_master_cpus.insert(n);
    CHECK(failed(invoke({}),Error::WorkerUnavailable));
    configured.stream_share_master_cpus = true;
    CHECK(std::holds_alternative<StreamReport>(invoke({}))); // entire inherited mask is legal
    configured.stream_master_only = true;
    CHECK(failed(invoke({}),Error::InvalidProgram));
    configured.stream_share_master_cpus = false;
    CHECK(std::holds_alternative<StreamReport>(invoke({})));
    configured.stream_master_only = false;
    configured.stream_share_master_cpus = true;
    configured.stream_exclude_dispatcher_lanes = {"io"};
    CHECK(failed(invoke({}),Error::WorkerUnavailable));
    configured.stream_exclude_dispatcher_lanes.clear();
    configured.stream_master_cpus.clear();
    CHECK(failed(invoke({}),Error::InvalidProgram));
    configured.stream_master_cpus = {cpu};
    configured.stream_exclude_dispatcher_lanes = {"io"};
    configured.stream_shared_dispatchers = {"a"};
    auto pinned = dag;
    pinned.graph.cpu.workers["io"].cpu = cpu;
    CHECK(failed(deploy_stream(pinned,registry(Fault::None),configured,{1,2,1,1},2,mock_codec()),
                 Error::InvalidProgram));
    auto remaining = inherited;
    CPU_CLR(cpu,&remaining);
    OperatorRegistry checked;
    auto verify = [&](const PeriodicTask& task) {
        return std::make_unique<Test>(Fault::None,task.lane=="io" ? remaining : inherited);
    };
    CHECK(!checked.add("source",{{},"Count"},verify));
    CHECK(!checked.add("consumer",{{{"in","Count"}},"Result"},verify));
    const auto separated = deploy_stream(dag,checked,configured,{1,2,1,1},2,mock_codec());
    CHECK(std::get<StreamReport>(separated).completed==10);
    auto chosen = configured;
    for (int n=0;n<CPU_SETSIZE;++n)
        if (CPU_ISSET(n,&remaining)) chosen.stream_lane_cpus["io"].insert(n);
    CHECK(failed(deploy_stream(dag,checked,chosen,{1,2,1,1},2,mock_codec()),Error::InvalidProgram));
    chosen.stream_exclude_dispatcher_lanes.clear();
    CHECK(failed(deploy_stream(pinned,checked,chosen,{1,2,1,1},2,mock_codec()),Error::InvalidProgram));
    CHECK(std::get<StreamReport>(deploy_stream(dag,checked,chosen,{1,2,1,1},2,mock_codec())).completed==10);
    chosen.stream_lane_cpus.at("io").clear();
    CHECK(failed(deploy_stream(dag,checked,chosen,{1,2,1,1},2,mock_codec()),Error::InvalidProgram));
    configured.stream_exclude_dispatcher_lanes.clear();
    configured.stream_shared_dispatchers.clear();
    auto outside = conflict;
    outside.graph.cpu.dispatcher->cpu = (cpu+1)%CPU_SETSIZE;
    CHECK(failed(deploy_stream(outside,registry(Fault::None),configured,{1,2,1,1},2,mock_codec()),
                 Error::InvalidProgram));
    configured.stream_share_master_cpus = false;
    if (CPU_COUNT(&inherited)>2) for (int n=0;n<CPU_SETSIZE;++n)
        if (n!=cpu && CPU_ISSET(n,&inherited)) { configured.stream_master_cpus.insert(n); break; }
    CHECK(failed(deploy_stream(conflict,registry(Fault::None),configured,{1,2,1,1},2,mock_codec()),
                 Error::InvalidProgram));
    configured.stream_shared_dispatchers = {"b"};
    CHECK(failed(invoke({}),Error::InvalidProgram));
    configured.stream_share_master_cpus = true;
    configured.stream_separate_dispatchers = {"a"};
    CHECK(failed(invoke({}),Error::InvalidProgram));
    configured.stream_separate_dispatchers.clear();
    configured.stream_shared_dispatchers = {"unknown"};
    CHECK(failed(invoke({}),Error::InvalidProgram));
    for (bool shared : {false,true}) for (bool targeted : {false,true}) {
        configured.stream_share_master_cpus = shared;
        configured.stream_shared_dispatchers.clear();
        configured.stream_separate_dispatchers.clear();
        if (targeted) {
            auto& targets = shared ? configured.stream_shared_dispatchers : configured.stream_separate_dispatchers;
            targets.insert("b");
        }
        count = 0;
        hooks.retired = [&](Time i,const DeploymentReport& frame) {
            CHECK(i==count++);
            cpu_set_t actual{};
            CHECK(sched_getaffinity(0,sizeof(actual),&actual)==0);
            CHECK(static_cast<std::size_t>(CPU_COUNT(&actual))==configured.stream_master_cpus.size());
            for (int n : configured.stream_master_cpus) CHECK(CPU_ISSET(n,&actual));
            for (const auto& [id,d] : frame.runtime.domains) {
                CHECK(configured.stream_master_cpus.count(d.register_cpu));
                cpu_set_t child{};
                CHECK(sched_getaffinity(frame.children.at(id),sizeof(child),&child)==0);
                auto expected = inherited;
                if (shared && (!targeted || id==2)) {
                    expected = actual;
                    const auto& p = frame.openings.at(id).preparation;
                    CHECK(CPU_ISSET(p.registration.begin_cpu,&actual));
                    CHECK(CPU_ISSET(p.registration.end_cpu,&actual));
                } else if (!shared && (!targeted || id==2))
                    for (int n : configured.stream_master_cpus) CPU_CLR(n,&expected);
                CHECK(CPU_EQUAL(&expected,&child));
            }
            return true;
        };
        CHECK(std::holds_alternative<StreamReport>(invoke(hooks)) && count==2);
    }
    configured.stream_shared_dispatchers.clear();
    configured.stream_share_master_cpus = false;
    configured.stream_master_only = true;
    configured.stream_master_cpus = {cpu};
    hooks.retired = [&](Time,const DeploymentReport& frame) {
        cpu_set_t current{};
        CHECK(sched_getaffinity(0,sizeof(current),&current)==0 && CPU_COUNT(&current)==1);
        CHECK(CPU_ISSET(cpu,&current));
        bool found = false;
        for (const auto& task : std::filesystem::directory_iterator("/proc/self/task")) {
            const auto tid = std::stoi(task.path().filename());
            if (tid==getpid()) continue;
            cpu_set_t actual{};
            CHECK(!sched_getaffinity(tid,sizeof(actual),&actual));
            CHECK(CPU_EQUAL(&actual,configured.stream_place_master_planner ? &current : &inherited));
            found = true;
        }
        CHECK(found);
        for (const auto& [id,pid] : frame.children) {
            (void)id;
            CHECK(sched_getaffinity(pid,sizeof(current),&current)==0 && CPU_EQUAL(&current,&inherited));
        }
        return true;
    };
    CHECK(std::holds_alternative<StreamReport>(invoke(hooks)));
    configured.stream_place_master_planner = true;
    CHECK(std::holds_alternative<StreamReport>(invoke(hooks)));
    hooks.retired = [](Time,const DeploymentReport&)->bool { throw 1; };
    CHECK(failed(invoke(hooks),Error::CallbackFailed));
    configured.stream_master_only = false;
    CHECK(failed(invoke(hooks),Error::InvalidProgram));
}

void scoped_receivers() {
    auto sources = dag;
    sources.graph.tasks[1] = {"other","cpu",step,10000,30000,45000,"Count",SourceClock{1,1},{}};
    sources.operators = {{"sample","source"},{"other","source"}};
    sources.graph.cpu.adaptive_wait = AdaptiveWait{10,100,1};
    sources.graph.cpu.adaptive_wait->window_release_only = true;
    auto selected = layout;
    selected.stream_start_on_dispatch = {"a","b"};
    StreamHooks hooks;
    hooks.audit_worker_queue = true;
    hooks.retired = [&](Time index,const DeploymentReport& frame) {
        for (const auto& [id,domain] : frame.runtime.domains) {
            const auto& prep = frame.openings.at(id).preparation;
            const bool deferred = index && frame.names.at(id)=="b" && selected.stream_receipt_lane.empty();
            CHECK(prep.staged_receivers==(deferred ? 1u : 0u));
            CHECK(!prep.unused_receivers);
            for (const auto& [key,r] : domain.records)
                CHECK(r.started && *r.started>=r.planned);
        }
        return true;
    };
    for (bool timer : {false,true}) {
        if (timer) {
            selected.stream_receipt_lane = "cpu";
            selected.receipt_wake = ReceiptWake::Timer;
        }
        const auto result = deploy_stream(sources,registry(Fault::None),selected,{1,2,1,1},2,mock_codec(),hooks);
        CHECK(std::holds_alternative<StreamReport>(result));
        CHECK(std::get<StreamReport>(result).completed==12);
    }
}

void independent_receipts() {
    auto sources = dag;
    sources.graph.tasks[1] = {"other","cpu",step,0,40000,50000,"Count",SourceClock{1,1},{}};
    sources.operators = {{"sample","source"},{"other","source"}};
    sources.graph.cpu.adaptive_wait = AdaptiveWait{10,100,1};
    sources.graph.cpu.adaptive_wait->window_release_only = true;
    auto selected = layout;
    selected.stream_receipt_lanes = {"cpu","io"};
    selected.receipt_wake = ReceiptWake::Timer;
    selected.receipt_timer_spin_us = 60;
    StreamHooks hooks;
    hooks.audit_dispatch = true;
    hooks.audit_locks = true;
    hooks.retired = [&](Time,const DeploymentReport& frame) {
        CHECK(frame.handoffs.size()==6);
        for (const auto& [id,domain] : frame.runtime.domains) {
            CHECK(domain.records.size()==3);
            bool armed = false;
            for (const auto& [key,r] : domain.records) {
                const auto& sample = frame.handoffs.at(key);
                CHECK(sample.receipt_poll.selected && sample.receipt_timer.budget_us==60);
                CHECK(r.started && *r.started>=r.planned);
                if (sample.receipt_timer.armed>=0) {
                    CHECK(r.planned>frame.begin_us);
                    armed = true;
                }
            }
            CHECK(armed);
        }
        return true;
    };
    const auto result = deploy_stream(sources,registry(Fault::None),selected,{1,2,1,1},2,mock_codec(),hooks);
    CHECK(std::get<StreamReport>(result).completed==12);
    CHECK(failed(deploy_stream(dag,registry(Fault::None),selected,{1,2,1,1},2,mock_codec()),Error::InvalidProgram));
}

void stale_worker() {
    struct Pool : CpuExchange {
        std::optional<Time> published(const std::string&) const override { CHECK(false); return {}; }
        CpuValue view(const std::string&) const override { CHECK(false); return {}; }
        bool publish(const CpuRecord&,Time) override { CHECK(false); return false; }
    } pool;
    auto graph = std::get<Graph>(expand(dag.graph,{0,dag.window_us}));
    auto plan = std::get<Plan>(compile(graph));
    CpuProgram program;
    program.exchange = &pool;
    for (const auto& task : graph.tasks) {
        program.cpu_lanes.insert(task.lane);
        program.callbacks.emplace(task.id,[](const CpuCall&){ CHECK(false); return 1; });
    }
    const RunId run{1,2,3,4};
    const Owner owner{2,1};
    auto [a,b] = ipc::Channel::pair();
    detail::WorkerWindow window;
    detail::CpuRotation rotation;
    auto reject = [&](RunId id,Owner domain,Time at) {
        CHECK(window.serve(a.duplicate(),getpid(),id,domain,at,100ms,rotation).status==ipc::Status::Invalid);
        ipc::Packet packet;
        CHECK(b.receive_packet(getpid(),packet,0ms)==ipc::Status::Timeout);
    };
    CHECK(!window.prepare(run,owner,graph,plan,program,rotation.polling));
    CHECK(window.prepare(run,owner,graph,plan,program,rotation.polling));
    reject({1,2,3,5},owner,0);
    reject(run,owner,0); // Failed attempts consume the prepared window.
    CHECK(!window.prepare(run,owner,graph,plan,program,rotation.polling));
    reject(run,{1,1},0);
    CHECK(!window.prepare(run,owner,graph,plan,program,rotation.polling));
    reject(run,owner,1);
}
void workers() {
    {
        detail::WindowTeam team;
        CHECK(!team.start(dag.graph,true));
        std::atomic<int> ran{0};
        team.submit("io",[&] { ++ran; });
        CHECK(!team.notifications_pending());
        team.drain();
        for (bool failed_arm : {true,false}) {
            team.submit("io",[&] { ++ran; },true);
            team.submit("cpu",[&] { ++ran; },true);
            CHECK(team.notifications_pending());
            if (!failed_arm) team.notify_pending();
            CHECK(team.notifications_pending()==failed_arm);
            team.drain();
            CHECK(!team.notifications_pending());
        }
        CHECK(ran==5);
    }
    {
        detail::WindowTeam team;
        CHECK(team.start(dag.graph,true,true));
        CHECK(!team.start(dag.graph,false,true));
        detail::WindowTeam::Assignment first;
        std::atomic<int> ran{0};
        team.submit("io",[&] { ++ran; },false,&first);
        team.drain();
        CHECK(!first && ran==1);
        team.submit("io",[] { CHECK(false); },true,&first);
        CHECK(first && !team.notifications_pending());
        first.cancel();
        team.drain();
        CHECK(!first && ran==1);
        team.submit("io",[&] { ++ran; },true,&first);
        CHECK(first && ran==1);
        first.launch();
        first.launch(); // no second job on a repeated signal
        team.drain();
        CHECK(!first && ran==2);
    }
    master_placement();
    scoped_receivers();
    independent_receipts();
    stale_worker();
    capacity();
    handoff(false);
    handoff(true);
    handoff(true,true);
    handoff(true,true,20000);
    cancel_early();
    cancel_early(true);
    timed_sources(false,false);
    timed_sources(true,false);
    timed_sources(true,true);
    timed_sources(true,true,true);
    timed_sources(true,true,true,0,true);
    timed_sources(false,false,true);
    park_handshake();
    timed_sources(true,false,true,8);
    timed_sources(false,true,true,8);
    wake_pair(SecondPermit::Grant);
    wake_pair(SecondPermit::Revoke);
    wake_pair(SecondPermit::Grant,true);
    wake_pair(SecondPermit::Grant,true,Wake::Deferred);
    for (auto mode : {Wake::PriorityPair,Wake::Unlocked,Wake::Timer,Wake::Early,Wake::Deferred,Wake::Peers}) {
        wake_pair(SecondPermit::Stop,false,mode);
        wake_pair(SecondPermit::Revoke,false,mode);
        wake_pair(SecondPermit::Grant,false,mode);
    }
    receipt_order(false,false);
    receipt_order(true,false);
    receipt_order(true,true);
    receipt_order(true,false,40);
    receipt_order(true,true,40);
}

void windows() {
    RemoteInput input{"read/2","in","sample/0",42};
    CHECK(!input.published && !input.late());
    input.published = 42;
    CHECK(!input.late());
    input.published = 43;
    CHECK(input.late());
    // Same-process history uses the same backing pool without crossing IPC.
    auto local = layout;
    local.processes["cpu"] = "a";
    local.stream_wake_pair = {"io","cpu"}; // A consumer cannot join a source pair.
    CHECK(failed(deploy_stream(dag,registry(Fault::None),local,{1,2,1,1},2,mock_codec()),
                 Error::InvalidProgram));
    local.stream_wake_pair.clear();
    local.stream_receipt_lane = "cpu";
    CHECK(failed(deploy_stream(dag,registry(Fault::None),local,{1,2,1,1},2,mock_codec()),
                 Error::InvalidProgram));
    local.stream_receipt_lane = "io";
    local.receipt_poll_us = 40;
    local.stream_stop_poll_us = 50;
    StreamHooks audit;
    audit.audit_bindings = true;
    audit.retired = [](Time index,const DeploymentReport& frame) {
        const auto& stop = frame.runtime.stop_poll;
        if (!index) {
            CHECK(stop.domain==1 && stop.until_us==frame.runtime.domains.at(1).drained_received_us+50);
            CHECK(!stop.received || stop.attempts);
        } else CHECK(!stop.domain && !stop.attempts && !stop.until_us && !stop.received);
        CHECK(frame.remote_inputs.empty());
        CHECK(frame.local_inputs.size()==(index ? 3u : 1u));
        for (const auto& input : frame.local_inputs) {
            CHECK(input.port=="in");
            const auto tick = std::stoll(input.consumer.substr(5));
            CHECK(input.producer=="sample/"+std::to_string(tick-2));
            const auto& p = frame.runtime.domains.at(1).records.at(input.consumer);
            CHECK(p.missing_port.empty() && p.inputs.size()==1 && p.inputs[0].second==input.producer);
        }
        return true;
    };
    CHECK(std::get<StreamReport>(deploy_stream(dag,registry(Fault::Local),local,
        {8,2,1,1},2,mock_codec(),audit)).timing_pass());
    bool seen = false;
    audit.retired = [&](Time index,const DeploymentReport& frame) {
        if (index==1) {
            const auto& p = frame.runtime.domains.at(1).records.at("read/4");
            CHECK(p.issue==Error::MissingInput && p.missing_port=="in" && p.inputs.empty());
            for (const auto& link : frame.local_inputs)
                if (link.consumer=="read/4" && link.port=="in" && link.producer=="sample/2")
                    seen = true;
        }
        return true;
    };
    auto dropped = deploy_stream(dag,registry(Fault::LocalDrop),local,{8,3,1,1},2,mock_codec(),audit);
    CHECK(seen && std::get<StreamReport>(dropped).completed==8);
    auto bounded = layout;
    bounded.slots = 65536;
    bounded.slot_bytes = 896; // Exactly 64 MiB including the original pool allowance.
    StreamHooks detailed;
    detailed.audit_receipts = true;
    CHECK(failed(deploy_stream(dag,registry(Fault::None),bounded,{1,2,1,1},2,mock_codec(),detailed),
                 Error::Capacity));
    auto small = layout;
    small.slots = 5;
    CHECK(failed(deploy_stream(dag,registry(Fault::None),small,{1,2,1,1},2,mock_codec()),Error::Capacity));
    auto advanced = layout;
    auto longer = dag;
    longer.window_us = 4*step;
    longer.graph.tasks.at(1).end_to_end_us = 3*step;
    advanced.handoff_advance_us = step;
    advanced.slots = 7; // Five final releases plus three retained generations.
    CHECK(failed(deploy_stream(longer,registry(Fault::None),advanced,{1,2,1,1},2,mock_codec()),Error::Capacity));
    ++advanced.slots;
    StreamHooks extended;
    extended.audit_dispatch = true;
    extended.audit_locks = true;
    extended.audit_inputs = true;
    advanced.interior_poll_us = 1000;
    advanced.interior_poll_lanes = {"io"};
    advanced.stream_receipt_lane = "io";
    advanced.receipt_poll_us = 1000;
    advanced.receipt_wake = ReceiptWake::Unlocked;
    bool waited = false;
    extended.retired = [&](Time index,const DeploymentReport& frame) {
        // The last drain interval covers five releases per lane.
        CHECK(frame.handoffs.size()==(index ? 10u : 4u));
        CHECK(frame.end_to_end_origins.size()==(index ? 5u : 1u));
        for (const auto& link : frame.remote_inputs)
            CHECK(frame.end_to_end_origins.at(link.consumer)==link.latest-2*step);
        for (const auto& [domain,d] : frame.runtime.domains) {
            for (const auto& [name,r] : d.records) {
                const auto& sample = frame.handoffs.at(name);
                // The consumer's first_tick is 2, so its first local
                // command is read/2, even though its rank is zero.
                const auto first = !index && domain==2 ? 2*step : frame.begin_us;
                CHECK(sample.rank==static_cast<std::size_t>((r.planned-first)/step));
                CHECK(sample.decision>=r.planned-frame.begin_us);
                CHECK(sample.unlocked_wake==(domain==1 && advanced.receipt_wake==ReceiptWake::Unlocked));
                if (sample.notified==-3) {
                    CHECK(sample.notifying==-3 && advanced.receipt_wake==ReceiptWake::Timer);
                    CHECK(domain==1 && r.planned>frame.begin_us && sample.dispatched>=sample.decision);
                } else CHECK(sample.notifying>=sample.dispatched && sample.notified>=sample.notifying);
                CHECK(sample.interior_floor_us==(domain==1 && r.planned>frame.begin_us ? 1000 : 0));
                const auto& w = sample.wait;
                using Kind = OpeningHandoff::Wait::Kind;
                if (w.kind==Kind::None) {
                    CHECK(w.begin==-1 && w.until==-1 && w.returned==-1);
                    CHECK(w.begin_cpu==-1 && w.end_cpu==-1 && w.queue_ns==-1);
                } else {
                    CHECK(r.planned>frame.begin_us);
                    CHECK(0<=w.begin && w.begin<=w.until && w.until<=r.planned-frame.begin_us);
                    CHECK(w.begin<=w.returned && w.returned<=sample.checking);
                    CHECK(w.begin_cpu>=0 && w.end_cpu>=0);
                    if (w.kind==Kind::Poll || !extended.audit_worker_queue) CHECK(w.queue_ns==-1);
                    if (w.kind==Kind::Timeout) CHECK(w.until<=w.returned);
                    waited = true;
                }
                CHECK(r.started && sample.dispatched<=*r.started-frame.begin_us);
                const auto& e = sample.execution;
                CHECK(*r.started-frame.begin_us<=e.begin && e.begin<=e.end && e.end<=e.posting);
                CHECK(r.finished && e.posting<=*r.finished-frame.begin_us);
                const auto& a = e.activity;
                CHECK((a.cpu_ns==-1 && a.voluntary==-1 && a.involuntary==-1) ||
                      (a.cpu_ns>=0 && a.cpu_ns<(e.end-e.begin+1)*1000 &&
                       a.voluntary>=0 && a.involuntary>=0));
                const auto& p = sample.receipt_poll;
                CHECK(p.selected==(domain==1));
                if (p.selected && advanced.release_mailbox_after_scheduler &&
                    (!advanced.release_only_on_timer || sample.notified==-3) &&
                    (!advanced.release_only_on_signal || sample.notified>=0)) {
                    CHECK(sample.mailbox_releasing>=sample.dispatched);
                    CHECK(sample.mailbox_releasing<=*r.started-frame.begin_us);
                    CHECK(sample.notifying==-3 || sample.notifying>=sample.mailbox_releasing);
                } else CHECK(sample.mailbox_releasing==-1);
                CHECK(sample.start_limit>*r.started-frame.begin_us);
                const auto& timer = sample.receipt_timer;
                if (p.selected && advanced.receipt_wake==ReceiptWake::Timer &&
                    (!advanced.receipt_timer_lead_us || advanced.receipt_timer_spin_us)) {
                    CHECK(timer.lead_us==advanced.receipt_timer_lead_us);
                    CHECK(timer.budget_us==advanced.receipt_timer_spin_us);
                    if (sample.notified==-3) CHECK(timer.armed>=0);
                    if (timer.expired>=0) CHECK(timer.armed>=0 && timer.expired>=r.planned-frame.begin_us-timer.lead_us);
                    if (timer.until>=0) {
                        CHECK(timer.expired>=0 && timer.expired<timer.until && timer.until<=sample.start_limit);
                        CHECK(timer.until<=r.planned-frame.begin_us+timer.budget_us);
                        CHECK(timer.expired<=timer.relocking && timer.relocking<=timer.relocked);
                        CHECK(timer.relocked<=*r.started-frame.begin_us);
                    }
                } else CHECK(timer.budget_us==-1);
                const auto& post = sample.receipt_post;
                using Post = OpeningHandoff::ReceiptPost::Path;
                if (p.selected && advanced.receipt_post_spin_us) {
                    CHECK(post.path!=Post::Inactive && post.budget_us==advanced.receipt_post_spin_us);
                    CHECK(post.begin>=*r.started-frame.begin_us && post.until<=post.begin+post.budget_us);
                    CHECK(r.finished && post.begin<=*r.finished-frame.begin_us);
                    if (post.path==Post::Blocking) CHECK(*r.finished-frame.begin_us>=post.until);
                } else CHECK(post.path==Post::Inactive && post.begin==-1 && post.until==-1);
                if (!p.selected) {
                    CHECK(!p.count && !p.skipped && p.claim_cpu==-1 && p.dispatch_cpu==-1);
                    continue;
                }
                CHECK(p.after_claim==advanced.poll_after_claim && p.budget_us==1000);
                CHECK(!p.skipped || p.after_claim);
                CHECK(p.other_cpu==advanced.poll_other_cpu && (!p.cpu_skips || p.other_cpu));
                if (p.other_cpu && p.count)
                    CHECK(p.begin_cpu>=0 && p.claim_cpu>=0 && p.begin_cpu!=p.claim_cpu);
                using Exit = OpeningHandoff::ReceiptPoll::Exit;
                if (p.count) {
                    CHECK(p.exit!=Exit::None && p.begin>=sample.dispatched && p.begin<=p.until);
                    CHECK(p.until<=sample.dispatched+p.budget_us && p.end>=p.begin);
                    CHECK(p.exit==Exit::Interrupt || p.end>=p.until);
                    CHECK(!p.after_claim || p.begin>=*r.started-frame.begin_us);
                } else CHECK(p.exit==Exit::None && p.begin==-1 && p.until==-1 && p.end==-1);
            }
        }
        return true;
    };
    const auto final = std::get<StreamReport>(
        deploy_stream(longer,registry(Fault::None),advanced,{1,2,1,1},2,mock_codec(),extended));
    CHECK(waited && final.pool_slots==8 && final.tasks==14 && final.completed==14);
    advanced.receipt_wake = ReceiptWake::Timer;
    advanced.receipt_timer_lead_us = 80;
    advanced.poll_after_claim = true;
    auto polling = longer;
    polling.graph.cpu.adaptive_wait = AdaptiveWait{10,100,1};
    CHECK(failed(deploy_stream(polling,registry(Fault::None),advanced,{1,2,1,1},2,mock_codec()),
                 Error::InvalidProgram));
    const auto timed = std::get<StreamReport>(
        deploy_stream(longer,registry(Fault::None),advanced,{1,2,1,1},2,mock_codec(),extended));
    CHECK(timed.completed==14 && timed.timing_pass());
    advanced.release_only_on_timer = true;
    CHECK(failed(deploy_stream(longer,registry(Fault::None),advanced,{1,2,1,1},2,mock_codec()),
                 Error::InvalidProgram));
    advanced.release_mailbox_after_scheduler = true;
    const auto matched = std::get<StreamReport>(
        deploy_stream(longer,registry(Fault::None),advanced,{1,2,1,1},2,mock_codec(),extended));
    CHECK(matched.completed==14 && matched.timing_pass());
    advanced.release_only_on_signal = true;
    CHECK(failed(deploy_stream(longer,registry(Fault::None),advanced,{1,2,1,1},2,mock_codec()),
                 Error::InvalidProgram));
    advanced.release_only_on_timer = false;
    const auto fallback = std::get<StreamReport>(
        deploy_stream(longer,registry(Fault::None),advanced,{1,2,1,1},2,mock_codec(),extended));
    CHECK(fallback.completed==14 && fallback.timing_pass());
    advanced.release_only_on_signal = false;
    for (auto wake : {ReceiptWake::Locked,ReceiptWake::Timer}) {
        advanced.receipt_wake = wake;
        advanced.receipt_timer_lead_us = 0;
        const auto gated = std::get<StreamReport>(
            deploy_stream(longer,registry(Fault::None),advanced,{1,2,1,1},2,mock_codec(),extended));
        CHECK(gated.completed==14 && gated.timing_pass());
    }
    advanced.receipt_timer_spin_us = 1000;
    const auto spinning = std::get<StreamReport>(
        deploy_stream(longer,registry(Fault::None),advanced,{1,2,1,1},2,mock_codec(),extended));
    CHECK(spinning.completed==14 && spinning.timing_pass());
    polling.graph.cpu.adaptive_wait->window_release_only = true;
    bool armed = false;
    auto combined = extended;
    combined.retired = [&](Time index,const DeploymentReport& frame) {
        for (const auto& [name,sample] : frame.handoffs) {
            if (sample.receipt_timer.armed<0) continue;
            CHECK(frame.runtime.domains.at(1).records.at(name).planned>frame.begin_us);
            armed = true;
        }
        return extended.retired(index,frame);
    };
    const auto hybrid = std::get<StreamReport>(
        deploy_stream(polling,registry(Fault::None),advanced,{1,2,1,1},2,mock_codec(),combined));
    CHECK(armed && hybrid.completed==14 && hybrid.timing_pass());
    advanced.receipt_timer_spin_us = 200;
    advanced.receipt_timer_lead_us = 800;
    armed = false;
    const auto early_timer = std::get<StreamReport>(
        deploy_stream(polling,registry(Fault::None),advanced,{1,2,1,1},2,mock_codec(),combined));
    CHECK(armed && early_timer.completed==14 && early_timer.timing_pass());
    advanced.receipt_timer_lead_us = 0;
    advanced.receipt_timer_spin_us = 0;
    advanced.poll_other_cpu = true;
    advanced.receipt_post_spin_us = 8;
    const auto placed = std::get<StreamReport>(
        deploy_stream(longer,registry(Fault::None),advanced,{1,2,1,1},2,mock_codec(),extended));
    CHECK(placed.completed==14 && placed.timing_pass());
    advanced.poll_after_claim = false;
    CHECK(failed(deploy_stream(longer,registry(Fault::None),advanced,{1,2,1,1},2,mock_codec()),
                 Error::InvalidProgram));
    advanced.poll_other_cpu = false;
    advanced.receipt_post_spin_us = 0;
    advanced.release_mailbox_after_scheduler = false;
    advanced.receipt_poll_us = 0;
    advanced.interior_poll_us = 1001;
    CHECK(failed(deploy_stream(longer,registry(Fault::None),advanced,{1,2,1,1},2,mock_codec()),
                 Error::InvalidProgram));
    advanced.interior_poll_us = 0;
    CHECK(failed(deploy_stream(longer,registry(Fault::None),advanced,{1,2,1,1},2,mock_codec()),
                 Error::InvalidProgram));
    advanced.interior_poll_lanes.clear();
    advanced.handoff_advance_us = 20001; // Last reservation ends at 160000.
    CHECK(failed(deploy_stream(dag,registry(Fault::None),advanced,{1,2,1,1},2,mock_codec()),
                 Error::InvalidBoundary));
    CHECK(failed(deploy_stream(dag,registry(Fault::None),layout,{1,2,1,UINT64_MAX},2,mock_codec()),Error::InvalidProgram));
    exercise(Fault::Drop);
    exercise(Fault::Drop,true);
    exercise(Fault::Lost);
    exercise(Fault::Bind);
    exercise(Fault::Late);
    exercise(Fault::None);
}
}  // namespace

int main(int argc,char** argv) {
    if (argc==1) {
        workers();
        windows();
    } else if (argc==2 && std::string_view(argv[1])=="--workers") {
        workers();
    } else if (argc==2 && std::string_view(argv[1])=="--windows") {
        windows();
    } else return 1;
}
