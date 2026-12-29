#include "andormu/edge/reconciliation.hpp"
#include "fixtures.hpp"
#include "recovery_fixture.hpp"
#include "../src/receipts.hpp"
#include "../src/cpu_timing.hpp"
#include <poll.h>
#include <thread>

using namespace andormu::edge;
using namespace andormu::edge::ipc;
using namespace std::chrono;

namespace {
constexpr RunId run{35,2,7,5};
constexpr Owner owner{3,9};
Time now() { return duration_cast<microseconds>(steady_clock::now().time_since_epoch()).count(); }

// The worker cannot return until the Master has seen a live deadline. With
// stop, a second, otherwise healthy domain must also lose authorization.
void blocked(TimeoutAction action,TimingLimit constraint=TimingLimit::Deadline) {
    const bool stop = action==TimeoutAction::Stop;
    Directory activation,receipts;
    Graph g{"blocked",{fixtures::source("job","lane",0,50000,120000),
                       fixtures::source("optional","stats",0,80000,500000)}};
    if (constraint==TimingLimit::EndToEnd) {
        g.tasks[0].deadline = 1500000;
        g.tasks[0].end_to_end_us = 120000;
    }
    g.tasks[0].timeout[constraint] = action;
    g.tasks[1].timeout.skip_on_degrade = true;
    g.tasks[1].release = 250000;
    const auto plan = std::get<Plan>(compile(g));
    const auto master = getpid();
    RuntimeMaster runtime(run);
    auto watch = runtime.gpu_watch();
    CHECK(watch);
    int ready[2];
    CHECK(pipe(ready)==0);
    auto [a,b] = Channel::pair();
    const auto child = fork();
    CHECK(child>=0);
    if (!child) {
        close(ready[1]);
        a.close();
        CpuProgram p;
        p.cpu_lanes = {"lane","stats"};
        p.callbacks["job"] = [&](const CpuCall&) {
            pollfd signal{ready[0],POLLIN,0};
            char ch;
            CHECK(poll(&signal,1,2000)>0 && read(ready[0],&ch,1)==1);
            CHECK(ch=='!' && (!stop || watch->valid_until()==0));
            return 1;
        };
        p.callbacks["optional"] = [&](const CpuCall&){ CHECK(action==TimeoutAction::Drop); return 2; };
        auto local = serve_cpu(std::move(b),master,run,owner,g,plan,p,3s,receipts.path);
        CHECK(local.execution);
        const auto& result = std::get<CpuReport>(*local.execution);
        CHECK(result.timing_stopped==stop && result.degraded==(action==TimeoutAction::Degrade));
        CHECK(result.records.front().outcome==CpuOutcome::Expired && !result.records.front().output);
        CHECK((result.records.back().outcome==CpuOutcome::Completed)==(action==TimeoutAction::Drop));
        CHECK(stop ? local.status!=Status::Ok : local.status==Status::Ok);
        _exit(0);
    }
    close(ready[0]);
    b.close();
    std::vector<CpuDomain> domains;
    domains.push_back({owner,child,std::move(a),g,plan});
    pid_t second = 0;
    if (stop) {
        auto [c,d] = Channel::pair();
        Graph other{"peer",{fixtures::source("future","peer",0,50000,1500000)}};
        other.tasks[0].release = 1000000;
        auto schedule = std::get<Plan>(compile(other));
        const Owner worker{4,8};
        second = fork();
        CHECK(second>=0);
        if (!second) {
            domains.clear();
            c.close();
            close(ready[1]);
            CpuProgram p;
            p.cpu_lanes = {"peer"};
            p.callbacks["future"] = [](const CpuCall&){ CHECK(false); return 0; };
            auto local = serve_cpu(std::move(d),master,run,worker,other,schedule,p,3s);
            CHECK(local.status==Status::Lost && local.execution);
            const auto& result = std::get<CpuReport>(*local.execution);
            CHECK(result.supervision_stopped && result.records.front().outcome==CpuOutcome::Cancelled);
            _exit(0);
        }
        d.close();
        domains.push_back({worker,second,std::move(c),other,schedule});
    }
    unsigned count = 0;
    Time until = 0;
    const Slice expected{run,owner,fingerprint(plan)};
    auto report = runtime.run(std::move(domains),3s,80ms,activation.path,
        [&](const Slice& slice,const TimingEvent& e) {
            CHECK(slice==expected && e.task=="job" && e.in_flight);
            if (++count==1) {
                CHECK(e.constraint==TimingLimit::Budget && e.action==TimeoutAction::Warn);
                until = watch->valid_until();
                CHECK(until>now());
            } else {
                CHECK(count==2 && e.constraint==constraint && e.action==action);
                // Notifications did not push out the progress deadline.
                CHECK(watch->valid_until()==(stop ? 0 : until));
                CHECK(write(ready[1],"!",1)==1);
            }
        });
    close(ready[1]);
    joined(child);
    if (stop) joined(second);
    const auto& d = report.domains.at(owner.domain);
    CHECK(count==2 && d.timing.at("job").size()==2 && d.degraded==(action==TimeoutAction::Degrade));
    CHECK(runtime.permit()->state()==PermitState::Revoked);
    if (stop) {
        CHECK(report.status==Status::Timeout && report.fault==SupervisionFault::TimingStop);
        CHECK(report.failed_domain==owner.domain && d.records.empty() && d.released.empty());
        CHECK(!d.stopped && !d.drained && d.confirmed==2);
    } else {
        CHECK(report.status==Status::Ok && d.stopped && d.confirmed==6);
        CHECK(d.records.at("job").outcome==CpuOutcome::Expired && d.released.at("lane")==1);
        CHECK(d.records.at("job").issue==(constraint==TimingLimit::EndToEnd ?
                                         Error::EndToEnd : Error::Deadline));
        const auto saved = recover_runtime(activation.path,run,{{owner,g,plan,receipts.path,6}});
        CHECK(saved.status==Status::Ok && saved.domains.at(owner.domain).timing.empty());
    }
    auto snapshot = read_receipts(receipts.path);
    CHECK(snapshot && snapshot->packets.size()==(stop ? 3u : 4u));
    CHECK(decode(snapshot->packets.front())->seq==3);
    for (const auto& packet : snapshot->packets) CHECK(decode(packet)->kind!=Kind::Timing);
}

void late_input(bool drop) {
    Graph g{"port",{fixtures::source("sample","sensor",0,50000,350000),
                    fixtures::after("use","sample","reader",0,50000,500000)}};
    auto& input = g.tasks.back().inputs.front();
    input.timing = Timing{65000,80000,5000};
    input.transfer = 10000;
    g.tasks.back().release = 400000;
    g.tasks.back().timeout[TimingLimit::Cutoff] = TimeoutAction::Degrade;
    if (drop) g.tasks.front().timeout[TimingLimit::Budget] = TimeoutAction::Drop;
    const auto plan = std::get<Plan>(compile(g));
    const auto master = getpid();
    auto [a,b] = Channel::pair();
    const auto child = fork();
    CHECK(child>=0);
    if (!child) {
        a.close();
        CpuProgram p;
        p.cpu_lanes = {"sensor","reader"};
        p.callbacks["sample"] = [](const CpuCall&){std::this_thread::sleep_for(80ms); return 42;};
        p.callbacks["use"] = [](const CpuCall&){CHECK(false); return 1;};
        auto local = serve_cpu(std::move(b),master,run,owner,g,plan,p,3s);
        CHECK(local.status==Status::Ok);
        _exit(0);
    }
    b.close();
    std::vector<CpuDomain> domains;
    domains.push_back({owner,child,std::move(a),g,plan});
    auto report = RuntimeMaster(run).run(std::move(domains),3s);
    joined(child);
    CHECK(report.status==Status::Ok);
    const auto& d = report.domains.at(owner.domain);
    const auto& producer = d.records.at("sample");
    CHECK(d.timing.at("sample").size()==1 && d.degraded==!drop);
    if (drop) {
        CHECK(producer.outcome==CpuOutcome::Expired && producer.issue==Error::Budget);
        CHECK(d.records.at("use").issue==Error::MissingInput && d.timing.size()==1);
    } else {
        CHECK(producer.outcome==CpuOutcome::Completed && d.records.at("use").issue==Error::Cutoff);
        const auto& e = d.timing.at("use").front();
        CHECK(e.constraint==TimingLimit::Cutoff && e.port=="in" && e.limit==65000);
        CHECK(e.observed==*producer.finished+input.transfer && e.action==TimeoutAction::Degrade);
    }
}

enum class Fault { Replay, Conflict, Gap, Stale, WrongLimit, WrongAction, Future, Missing, Contradiction };
void inject(Fault fault, Status expected) {
    Graph g{"slice",{fixtures::source("task","cpu",0,10000,200000)}};
    const auto plan = std::get<Plan>(compile(g));
    const auto master = getpid();
    auto [a,b] = Channel::pair();
    const auto child = fork();
    CHECK(child>=0);
    if (!child) {
        a.close();
        Slice id{run,owner,fingerprint(plan)};
        Message m{};
        CHECK(b.send({id,Kind::Register,1,now()})==Status::Ok);
        CHECK(b.receive(master,m,2s)==Status::Ok && m.kind==Kind::Load);
        CHECK(b.send({id,Kind::Ready,2,now()})==Status::Ok);
        CHECK(b.receive(master,m,2s)==Status::Ok && m.kind==Kind::Activate);
        std::this_thread::sleep_until(steady_clock::time_point(microseconds(m.activate_at+30000)));
        Message event{id,Kind::Timing,1,now()};
        event.timing = TimingEvent{"task","cpu","",TimingLimit::Budget,10000,20000,true,
                                   TimingOutput::Pending,TimeoutAction::Warn};
        if (fault==Fault::Gap) ++event.seq;
        if (fault==Fault::Stale) ++event.slice.local.boot;
        if (fault==Fault::WrongLimit) --event.timing->limit;
        if (fault==Fault::WrongAction) {
            event.timing->action = TimeoutAction::Stop;
            event.timing->output = TimingOutput::Suppressed;
        }
        if (fault==Fault::Future) event.timing->observed = 190000;
        if (fault!=Fault::Missing) CHECK(b.send(event)==Status::Ok);
        if (fault==Fault::Replay || fault==Fault::Conflict) {
            CHECK(b.send(event)==Status::Ok);
            ++event.seq;
            if (fault==Fault::Conflict) ++event.timing->observed;
            CHECK(b.send(event)==Status::Ok);
        }
        if (fault==Fault::Replay || fault==Fault::Missing || fault==Fault::Contradiction) {
            Progress p{"task","cpu",1,0,1,25000,CpuOutcome::Completed,{}};
            if (fault==Fault::Contradiction) p.finished = 19000;
            CHECK(b.send({id,Kind::Progress,3,now(),0,p})==Status::Ok);
            if (fault==Fault::Replay) {
                CHECK(b.send({id,Kind::Drained,4,now()})==Status::Ok);
                CHECK(b.receive(master,m,2s)==Status::Ok && m.kind==Kind::Stop);
                CHECK(b.send({id,Kind::Stopped,5,now()})==Status::Ok);
            }
        }
        _exit(0);
    }
    b.close();
    std::vector<CpuDomain> domains;
    domains.push_back({owner,child,std::move(a),g,plan});
    unsigned seen = 0;
    auto result = RuntimeMaster(run).run(std::move(domains),2s,30ms,{},
        [&](const Slice&,const TimingEvent&){++seen;});
    joined(child);
    CHECK(result.status==expected);
    CHECK(seen==(fault==Fault::Replay || fault==Fault::Conflict || fault==Fault::Contradiction ? 1u : 0u));
    const auto& d = result.domains.at(owner.domain);
    if (expected==Status::Ok) CHECK(d.confirmed==5 && d.records.size()==1 && d.stopped);
    else CHECK(result.fault==SupervisionFault::Worker && d.confirmed==2 && d.released.empty());
}
}  // namespace

void delayed_rejection() {
    Graph g{"claim",{fixtures::source("job","lane",0,10,30)}};
    g.tasks.front().min_execution_us = 4;
    const auto plan = std::get<Plan>(compile(g));
    const auto& slot = plan.slots().front();
    const Slice id{run,owner,fingerprint(plan)};
    CpuRecord accepted;
    CHECK(detail::observe_claim(slot,accepted,6,12)==12 && accepted.started==6);
    const std::optional<Time> claims[] = {{},7,8,15};
    for (auto claim : claims) {
        CpuRecord r;
        r.task = "job"; r.lane = "lane";
        detail::TimingFlags sent;
        std::vector<TimingEvent> events;
        const Time observed = detail::observe_claim(slot,r,claim,12);
        detail::observe_timing(slot,r,{},sent,observed,true,events);
        CHECK(!r.started && events.size()==1 && events.front().in_flight);
        CHECK(events.front().constraint==TimingLimit::Start);
        const Time finished = claim.value_or(16);
        CHECK(events.front().observed==std::min<Time>(finished,12));
        r.finished = finished;
        r.issue = Diagnostic{Error::MissedSlot,r.task,{}};
        detail::observe_timing(slot,r,{},sent,20,false,events);
        CHECK(events.size()==1);
        DomainReport domain;
        domain.ready = true;
        detail::ReceiptState state(plan);
        Message alert{id,Kind::Timing,1,120};
        alert.timing = events.front();
        CHECK(state.observe(alert,100,domain)==Status::Ok);
        Progress p{"job","lane",1,0,{},finished,CpuOutcome::Rejected,{},Error::MissedSlot};
        CHECK(state.matches_timing(p,domain));
        domain.timing.at("job").front().observed = finished+1;
        CHECK(!state.matches_timing(p,domain));
    }
}

// Both paths can report the same missed entry with in_flight=false.
// Exercise the long-running service's logical offset through the real wire.
void late_dispatch(bool worker_claimed) {
    constexpr Time begin = 29971200000, at = begin+39866;
    Graph g{"late",{fixtures::source("job","lane",0,18000,begin+32000)}};
    g.tasks.front().release = begin;
    g.boundary = {begin,{},{{"lane",begin}},g.revision};
    const auto compiled = compile(g);
    CHECK(std::holds_alternative<Plan>(compiled));
    const auto& plan = std::get<Plan>(compiled);
    const auto& slot = plan.slots().front();
    CpuRecord r;
    r.task = "job";
    r.lane = "lane";
    r.decision = worker_claimed ? begin : at;
    if (worker_claimed) r.finished = at;
    r.issue = Diagnostic{Error::MissedSlot,r.task,{}};
    detail::TimingFlags sent;
    std::vector<TimingEvent> events;
    detail::observe_timing(slot,r,{},sent,at+100,false,events);
    CHECK(events.size()==1 && !events.front().in_flight);
    CHECK(events.front().constraint==TimingLimit::Start && events.front().limit==begin+18000);
    CHECK(events.front().observed==at && events.front().observed-events.front().limit==21866);

    const Slice id{run,owner,fingerprint(plan)};
    constexpr Time activation = 1000000;
    Message alert{id,Kind::Timing,1,activation+40000};
    alert.timing = events.front();
    const auto timing = decode(encode(alert));
    detail::ReceiptState state(plan);
    DomainReport domain;
    domain.ready = true;
    CHECK(timing && state.observe(*timing,activation,domain)==Status::Ok);
    Progress p{"job","lane",slot.sequence,begin,{},r.finished,CpuOutcome::Rejected,{},Error::MissedSlot};
    const auto receipt = decode(encode({id,Kind::Progress,1,activation+40000,0,p}));
    CHECK(receipt && receipt->progress && state.matches_timing(*receipt->progress,domain));
    CHECK(state.apply(*receipt,activation,domain)==Status::Ok);
    const auto& stored = domain.records.at("job");
    CHECK(!stored.started && stored.finished==r.finished && bool(stored.finished)==worker_claimed);
}

void entry_limit() {
    Graph g{"entry",{fixtures::source("job","lane",0,10,30)}};
    g.tasks.front().min_execution_us = 4;
    g.tasks.front().timeout[TimingLimit::Start] = TimeoutAction::Drop;
    const auto plan = std::get<Plan>(compile(g));
    andormu::edge::detail::ReceiptState state(plan);
    DomainReport domain;
    domain.ready = true;
    const Slice id{run,owner,fingerprint(plan)};
    Progress denied{"job","lane",1,0,{},{},CpuOutcome::Rejected,{},Error::Capacity};
    CHECK(state.apply({id,Kind::Progress,1,110,0,denied},100,domain)==Status::Invalid);
    Message m{id,Kind::Timing,1,110};
    m.timing = TimingEvent{"job","lane","",TimingLimit::Start,10,10,true,
                           TimingOutput::Suppressed,TimeoutAction::Drop};
    CHECK(state.observe(m,100,domain)==Status::Invalid);
    m.timing->limit = m.timing->observed = 7;
    CHECK(state.observe(m,100,domain)==Status::Ok);
    Progress p{"job","lane",1,0,7,7,CpuOutcome::Completed,{}};
    CHECK(state.apply({id,Kind::Progress,2,110,0,p},100,domain)==Status::Invalid);
    p = Progress{"job","lane",1,0,{},7,CpuOutcome::Rejected,{},Error::MissedSlot};
    CHECK(state.matches_timing(p,domain));
    CHECK(state.apply({id,Kind::Progress,2,110,0,p},100,domain)==Status::Ok);
}

int main() {
    delayed_rejection();
    late_dispatch(false);
    late_dispatch(true);
    entry_limit();
    late_input(false);
    late_input(true);
    blocked(TimeoutAction::Drop);
    blocked(TimeoutAction::Degrade);
    blocked(TimeoutAction::Stop);
    blocked(TimeoutAction::Drop,TimingLimit::EndToEnd);
    blocked(TimeoutAction::Stop,TimingLimit::EndToEnd);
    inject(Fault::Replay,Status::Ok);
    inject(Fault::Conflict,Status::Conflict);
    inject(Fault::Gap,Status::Gap);
    inject(Fault::Stale,Status::Stale);
    for (auto f : {Fault::WrongLimit,Fault::WrongAction,Fault::Future,Fault::Missing,Fault::Contradiction})
        inject(f,Status::Invalid);
}
