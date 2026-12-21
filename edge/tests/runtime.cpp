#include "andormu/edge/runtime.hpp"
#include "andormu/edge/simulator.hpp"
#include "check.hpp"
#include "fixtures.hpp"
#include "../src/master_window.hpp"
#include <sys/socket.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>

using namespace andormu::edge;
using namespace andormu::edge::ipc;
using namespace std::chrono_literals;

namespace {
constexpr RunId run{101,102,7,41};
constexpr Owner owner{8,5};
Graph example(std::string suffix) {
    return {"slice",{fixtures::source("read"+suffix,"a"+suffix,0,50000,100000),
        fixtures::after("scale"+suffix,"read"+suffix,"b"+suffix,0,50000,150000)}};
}
CpuProgram program(const Graph& g) {
    CpuProgram p;
    p.cpu_lanes = {g.tasks[0].lane,g.tasks[1].lane};
    p.callbacks[g.tasks[0].id] = [](const CpuCall&) { return 21; };
    p.callbacks[g.tasks[1].id] = [](const CpuCall& c) {
        return 2*std::any_cast<int>(*c.inputs.at("in"));
    };
    return p;
}
void join(pid_t pid) {
    int status = 0;
    CHECK(waitpid(pid,&status,0)==pid && WIFEXITED(status) && WEXITSTATUS(status)==0);
}

struct Exchange final : CpuExchange {
    mutable unsigned reads = 0;
    std::optional<Time> published(const std::string&) const override { ++reads; return {}; }
    CpuValue view(const std::string&) const override { ++reads; return {}; }
    bool publish(const CpuRecord&,Time) override { CHECK(false); return false; }
};

void prepared_window() {
    Exchange pool;
    // Consumer arrives first, with a current-window dependency on a derived
    // output in another domain. Both slices can be locally valid even if
    // their producer contracts disagree. No pool access during preparation.
    auto remote = [&](PriorOutput output,bool include_source=true) {
        auto read = fixtures::after("consume","derive","sink",0,1);
        read.inputs.front().type = output.type;
        Graph sink{"sink",{read}};
        sink.boundary.revision = sink.revision;
        sink.boundary.remote.emplace("derive",output);
        auto [a,b] = Channel::pair();
        auto [c,d] = Channel::pair();
        std::vector<CpuDomain> domains;
        domains.push_back({owner,getpid(),std::move(a),sink,std::get<Plan>(compile(sink)),&pool});
        if (include_source) {
            auto sample = fixtures::source("sample","device",0,2);
            sample.release = 1;
            sample.source = Stamp{1,1,1};
            Graph source{"source",{fixtures::after("derive","sample","worker",0,2),sample}};
            domains.push_back({{9,5},getpid()+1,std::move(c),source,
                               std::get<Plan>(compile(source)),&pool});
        }
        detail::StreamMaster candidate;
        const bool ok = candidate.prepare(run,std::move(domains));
        CHECK(!pool.reads);
        return ok;
    };
    CHECK(remote({"data",5,{1,1,1}}));
    CHECK(!remote({"data",5,{1,1,1}},false));
    CHECK(!remote({"other",5,{1,1,1}}));
    CHECK(!remote({"data",4,{1,1,1}}));
    CHECK(!remote({"data",5,{0,1,1}}));
    CHECK(!remote({"data",5,{1,2,1}}));
    CHECK(!remote({"data",5,{1,1,2}}));
    Graph graph{"prior",{fixtures::after("new","prev","cpu",0,3)},
                {10,{{"prev",{"data",7,{2,1,7}}}},{{"cpu",15}},"prior"}};
    graph.tasks.front().release = 10;
    const auto plan = std::get<Plan>(compile(graph));
    auto [a,b] = Channel::pair();
    auto input = [&] {
        std::vector<CpuDomain> domains;
        domains.push_back({owner,getpid(),a.duplicate(),graph,plan,&pool});
        return domains;
    };
    detail::StreamMaster pending;
    auto bad = input();
    bad.front().graph.tasks[0].release++;
    CHECK(!pending.prepare(run,std::move(bad)));
    bad = input();
    bad.front().exchange = nullptr;
    CHECK(!pending.prepare(run,std::move(bad)));
    bad = input();
    bad.push_back({{9,5},getpid()+1,a.duplicate(),graph,plan,&pool});
    CHECK(!pending.prepare(run,std::move(bad))); // repeated task or lane
    CHECK(pending.prepare(run,input()));
    CHECK(!pending.prepare(run,input()));
    Packet packet;
    CHECK(!pool.reads && b.receive_packet(getpid(),packet,0ms)==Status::Timeout);
    const auto child = fork();
    CHECK(child>=0);
    if (!child) {
        CHECK(pending.start(run,10,1,200ms,10ms,{}).status==Status::Invalid && !pool.reads);
        _exit(0);
    }
    join(child);
    auto wrong = run;
    ++wrong.version;
    CHECK(pending.start(wrong,10,1,200ms,10ms,{}).status==Status::Invalid);
    CHECK(pending.start(run,10,1,200ms,10ms,{}).status==Status::Invalid); // consumed
    CHECK(pending.prepare(run,input()));
    CHECK(pending.start(run,11,1,200ms,10ms,{}).status==Status::Invalid);
    CHECK(pending.prepare(run,input()));
    CHECK(pending.start(run,10,INT64_MAX,200ms,10ms,{}).status==Status::Invalid);
    CHECK(!pool.reads && b.receive_packet(getpid(),packet,0ms)==Status::Timeout);

    detail::LoadNotice hints[2];
    const detail::LoadNotices both{hints,2};
    CHECK(!both.complete(run.version));
    hints[0].version.store(run.version);
    hints[1].version.store(run.version-1);
    CHECK(!both.complete(run.version));
    hints[1].version.store(run.version+1);
    CHECK(!both.complete(run.version));
    hints[1].version.store(run.version);
    CHECK(both.complete(run.version));
    CHECK(pending.prepare(run,input()));
    CHECK(pending.start(run,10,1,200ms,10ms,{},0,false,200,both).status==Status::Invalid);
    CHECK(!pool.reads && b.receive_packet(getpid(),packet,0ms)==Status::Timeout);

    // The first frame also uses the stream wrapper. Holding its spent
    // receipt storage must not hold the connection open until destruction.
    auto first = example("first");
    auto first_plan = std::get<Plan>(compile(first));
    auto [sender,receiver] = Channel::pair();
    const auto parent = getpid();
    const auto pid = fork();
    CHECK(pid>=0);
    if (!pid) {
        sender.close();
        auto result = serve_cpu(receiver.duplicate(),parent,run,owner,first,first_plan,program(first),2s);
        CHECK(result.status==Status::Ok);
        CHECK(receiver.receive_packet(parent,packet,1s)==Status::Lost);
        _exit(0);
    }
    receiver.close();
    std::vector<CpuDomain> domains;
    domains.push_back({owner,pid,std::move(sender),first,first_plan,&pool});
    CHECK(pending.prepare(run,std::move(domains)));
    const auto result = pending.start(run,0,0,2s,20ms,{});
    CHECK(result.status==Status::Ok && result.domains.at(owner.domain).records.size()==2);
    CHECK(!pending.prepare(run,input()));
    join(pid);
}

void normal(int count) {
    std::vector<CpuDomain> domains;
    std::vector<pid_t> children;
    const auto parent = getpid();
    for (int i=0; i<count; ++i) {
        auto g = example(std::to_string(i));
        const auto plan = std::get<Plan>(compile(g));
        auto [a,b] = Channel::pair();
        Owner local{owner.domain+static_cast<unsigned>(i),owner.boot};
        const pid_t pid = fork();
        CHECK(pid >= 0);
        if (!pid) {
            domains.clear();
            a.close();
            auto result = serve_cpu(std::move(b),parent,run,local,g,plan,program(g),2s);
            CHECK(result.status==Status::Ok && result.execution);
            auto& records = std::get<CpuReport>(*result.execution).records;
            CHECK(records.size()==2 && records.back().output);
            CHECK(std::any_cast<int>(*records.back().output)==42);
            _exit(0);
        }
        children.push_back(pid);
        domains.push_back({local,pid,std::move(a),g,plan});
    }
    RuntimeMaster master(run);
    auto result = master.run(std::move(domains),2s);
    for (auto pid : children) join(pid);
    CHECK(result.status==Status::Ok && result.activation>0);
    for (const auto& [id,d] : result.domains) {
        CHECK(d.ready && d.drained && d.stopped && d.confirmed==6);
        CHECK(d.records.size()==2 && d.delivery_us.size()==2);
        auto g = example(std::to_string(id-owner.domain));
        const auto plan = std::get<Plan>(compile(g));
        const auto cpu = std::get<CpuReport>(LocalScheduler(g,plan,program(g)).run());
        const auto trace = std::get<Trace>(simulate(plan));
        std::size_t started = 0;
        for (const auto& ref : trace) {
            const auto& p = d.records.at(ref.task);
            if (ref.phase!=Phase::Started) {
                CHECK(ref.phase==Phase::Completed && p.outcome==CpuOutcome::Completed);
                continue;
            }
            const auto& r = cpu.records.at(started++);
            CHECK(p.outcome==r.outcome && p.task==r.task);
            CHECK(p.planned==r.planned && p.planned==ref.at && *p.started>=ref.at);
            CHECK(p.inputs.size()==ref.snapshot->inputs.size());
            for (std::size_t i=0; i<p.inputs.size(); ++i) {
                CHECK(p.inputs[i].second==ref.snapshot->inputs[i].producer);
                CHECK(p.inputs[i].second==r.snapshot->inputs[i].producer);
            }
            std::cout << p.task << " wake_us=" << *p.started-p.planned << '\n';
        }
        for (auto us : d.delivery_us) std::cout << "receipt_us=" << us << '\n';
    }
}

// A live child with a non-reading parent must retain a complete local report.
void backpressure() {
    auto [a,b] = Channel::pair();
    const int bytes = 4096;
    CHECK(setsockopt(b.fd(),SOL_SOCKET,SO_SNDBUF,&bytes,sizeof(bytes))==0);
    Graph graph{"pressure",{}};
    CpuProgram p;
    p.cpu_lanes = {"cpu"};
    for (unsigned i=0; i<128; ++i) {
        const auto id = std::to_string(i);
        graph.tasks.push_back(fixtures::source(id,"cpu",i,5000,1000000));
        p.callbacks[id] = [](const CpuCall&) { return 1; };
    }
    const auto plan = std::get<Plan>(compile(graph));
    const auto parent = getpid();
    auto pid = fork();
    CHECK(pid>=0);
    if (!pid) {
        a.close();
        auto result = serve_cpu(std::move(b),parent,run,owner,graph,plan,std::move(p),2s);
        CHECK(result.status==Status::Full && result.execution);
        const auto& records = std::get<CpuReport>(*result.execution).records;
        CHECK(records.size()==128 && records.back().outcome==CpuOutcome::Cancelled);
        CHECK(records.back().released==128);
        _exit(0);
    }
    b.close();
    Message m{};
    CHECK(a.receive(pid,m,2s)==Status::Ok && m.kind==Kind::Register);
    CHECK(a.send({m.slice,Kind::Load,1,0})==Status::Ok);
    CHECK(a.receive(pid,m,2s)==Status::Ok && m.kind==Kind::Ready);
    const auto now = std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::steady_clock::now().time_since_epoch()).count();
    CHECK(a.send({m.slice,Kind::Activate,2,now,now+50000})==Status::Ok);
    join(pid);
}

enum class Fault { WrongPlan, Gap, Duplicate, Disconnect, Stall, WrongInput, OldBoot, NoOutput, LateStop, MissingStop,
                   LateReady, StaleLoad, MissingReady, MissingRegister, StaleRegister };
void inject(Fault fault,Status expected,bool first=false) {
    auto g = example("");
    auto plan = std::get<Plan>(compile(g));
    auto [a,b] = Channel::pair();
    const auto parent = getpid();
    auto pid = fork();
    CHECK(pid>=0);
    if (!pid) {
        a.close();
        Slice s{run,owner,fingerprint(plan)};
        if (fault==Fault::MissingRegister) {
            Message denied{};
            CHECK(b.receive(parent,denied,2s)==Status::Lost);
            _exit(0);
        }
        if (fault==Fault::WrongPlan || fault==Fault::StaleRegister) ++s.run.version;
        if (fault==Fault::OldBoot) --s.local.boot;
        Message reg{s,Kind::Register,1,0};
        CHECK(b.send(reg)==Status::Ok);
        if (fault==Fault::WrongPlan || fault==Fault::OldBoot || fault==Fault::StaleRegister) _exit(0);
        Message m{};
        CHECK(b.receive(parent,m,2s)==Status::Ok && m.kind==Kind::Load);
        if (fault==Fault::Stall || fault==Fault::MissingReady) {
            CHECK(b.receive(parent,m,2s)==Status::Lost);
            _exit(0);
        }
        CHECK(b.send(reg)==Status::Ok);
        if (fault==Fault::LateReady || fault==Fault::StaleLoad) std::this_thread::sleep_for(5ms);
        CHECK(b.send({s,Kind::Ready,2,0})==Status::Ok);
        CHECK(b.receive(parent,m,2s)==Status::Ok && m.kind==Kind::Activate);
        if (fault==Fault::Disconnect) _exit(0);
        std::this_thread::sleep_until(std::chrono::steady_clock::time_point(
                                      std::chrono::microseconds(m.activate_at)));
        std::uint64_t seq = fault==Fault::Gap ? 4 : 3;
        for (const auto& slot : plan.slots()) {
            Progress p{slot.task.id,slot.task.lane,slot.sequence,slot.start,
                       slot.start,slot.finish,CpuOutcome::Completed,{}};
            if (slot.task.source && fault==Fault::NoOutput) {
                p.outcome = CpuOutcome::Failed;
                p.issue = Error::CallbackFailed;
            }
            if (!slot.task.source)
                p.inputs.emplace_back("in",fault==Fault::WrongInput ? "stale" : "read");
            const auto sent = m.activate_at+slot.finish;
            std::this_thread::sleep_until(std::chrono::steady_clock::time_point(
                                          std::chrono::microseconds(sent)));
            Message event{s,Kind::Progress,seq++,sent,0,p};
            CHECK(b.send(event)==Status::Ok);
            if (fault==Fault::Gap) _exit(0);
            if (fault==Fault::Duplicate) {
                CHECK(b.send(event)==Status::Ok);
                event.seq = seq++;
                CHECK(b.send(event)==Status::Ok);
            }
        }
        if (fault==Fault::WrongInput || fault==Fault::NoOutput) _exit(0);
        CHECK(b.send({s,Kind::Drained,seq++,m.activate_at})==Status::Ok);
        CHECK(b.receive(parent,m,2s)==Status::Ok && m.kind==Kind::Stop);
        if (fault==Fault::MissingStop) {
            CHECK(b.receive(parent,m,2s)==Status::Lost);
            _exit(0);
        }
        if (fault==Fault::LateStop) std::this_thread::sleep_for(5ms);
        CHECK(b.send({s,Kind::Stopped,seq,m.sent_at})==Status::Ok);
        _exit(0);
    }
    b.close();
    std::vector<CpuDomain> domains;
    domains.push_back({owner,pid,std::move(a),g,plan});
    RuntimeReport result;
    if (fault==Fault::MissingRegister || fault==Fault::StaleRegister) {
        Exchange pool;
        domains.front().exchange = &pool;
        detail::StreamMaster candidate;
        CHECK(candidate.prepare(run,std::move(domains)));
        // A current Load hint cannot bypass a missing or stale registration.
        detail::LoadNotice hint;
        hint.version.store(run.version);
        result = candidate.start(run,0,0,400ms,20ms,{},0,true,200,{&hint,1},{100,first});
        const auto& d = result.domains.at(owner.domain);
        CHECK(result.register_poll.after_first==first);
        if (first) {
            CHECK(!result.register_poll.begin_us && !result.register_poll.until_us);
            CHECK(!result.register_poll.attempts);
        } else CHECK(result.register_poll.begin_us && result.register_poll.until_us==result.register_poll.begin_us+100);
        CHECK(!result.register_poll.received && !result.ready_poll.until_us && !result.ready_poll.attempts);
        CHECK(!d.register_received_us && !d.load_sending_us && !d.confirmed && !result.activation);
        CHECK(result.failed_domain==owner.domain);
        CHECK(result.fault==(fault==Fault::MissingRegister ? SupervisionFault::ProgressTimeout :
                                                          SupervisionFault::Worker));
    } else if (fault==Fault::MissingReady || fault==Fault::LateReady || fault==Fault::StaleLoad) {
        Exchange pool;
        domains.front().exchange = &pool;
        detail::StreamMaster candidate;
        CHECK(candidate.prepare(run,std::move(domains)));
        detail::LoadNotice hint;
        // A stale hint only disables polling. Even a current hint cannot
        // substitute for an authenticated Ready from the worker.
        hint.version.store(fault==Fault::MissingReady ? run.version : run.version-1);
        const bool gated = fault!=Fault::LateReady;
        result = candidate.start(run,0,0,400ms,20ms,{},0,true,200,
                                 gated ? detail::LoadNotices{&hint,1} : detail::LoadNotices{},{100,first});
        CHECK(result.ready_poll.after_load==gated);
        const auto& d = result.domains.at(owner.domain);
        CHECK(result.register_poll.until_us==result.register_poll.begin_us+100);
        CHECK(result.register_poll.received==d.registration.nonblocking);
        CHECK(result.register_poll.after_first==first);
        if (first) {
            CHECK(result.register_poll.begin_us==d.register_received_us);
            CHECK(!result.register_poll.attempts && !d.registration.nonblocking);
        } else {
            CHECK(result.register_poll.begin_us<=d.registration.wait.begin);
            if (d.registration.wait.begin<result.register_poll.until_us) CHECK(d.registration.nonblocking);
        }
        CHECK(result.ready_poll.until_us==d.register_received_us+200);
        if (fault==Fault::MissingReady) {
            CHECK(!d.ready && !result.activation && result.fault==SupervisionFault::ProgressTimeout);
            CHECK(!result.ready_poll.received);
            CHECK(result.failed_domain==owner.domain);
        } else {
            CHECK(d.ready && d.ready_received_us>result.ready_poll.until_us);
            CHECK(result.activation && result.ready_poll.received==d.readiness.nonblocking);
            if (gated) CHECK(!d.readiness.nonblocking && !result.ready_poll.attempts);
            else if (d.readiness.wait.begin<result.ready_poll.until_us) CHECK(d.readiness.nonblocking);
        }
    } else if (fault==Fault::MissingStop || fault==Fault::LateStop) {
        Exchange pool;
        domains.front().exchange = &pool;
        detail::StreamMaster candidate;
        CHECK(candidate.prepare(run,std::move(domains)));
        result = candidate.start(run,0,0,400ms,20ms,{},50);
        const auto& d = result.domains.at(owner.domain);
        CHECK(d.drained && result.stop_poll.domain==owner.domain);
        CHECK(result.stop_poll.until_us==d.drained_received_us+50);
        if (fault==Fault::MissingStop) {
            CHECK(result.fault==SupervisionFault::ProgressTimeout && result.failed_domain==owner.domain);
            CHECK(!result.stop_poll.received && !d.stopped);
        } else CHECK(d.stopped && d.stopped_received_us>result.stop_poll.until_us);
    } else {
        result = RuntimeMaster(run).run(std::move(domains),fault==Fault::Stall ? 200ms : 2s);
        CHECK(!result.stop_poll.domain);
    }
    join(pid);
    CHECK(result.status==expected);
    const auto& d = result.domains.at(owner.domain);
    CHECK(d.stopped==(expected==Status::Ok));
    if (fault==Fault::Gap || fault==Fault::Disconnect)
        CHECK(!d.drained && d.records.empty() && d.confirmed==2);
    if (fault==Fault::Duplicate) CHECK(d.records.size()==2 && d.confirmed==8);
    if (fault==Fault::WrongInput) CHECK(d.records.size()==1);
    if (fault==Fault::NoOutput)
        CHECK(d.records.size()==1 && d.records.at("read").issue==Error::CallbackFailed);
    if (!d.ready) CHECK(!result.activation);
}
}  // namespace

int main() {
    prepared_window();
    auto g = example("");
    auto plan = std::get<Plan>(compile(g));
    CpuHooks hooks;
    hooks.arm = [] { return std::nullopt; };
    CHECK(failed(LocalScheduler(g,plan,program(g)).run(hooks),Error::InvalidProgram));
    hooks.arm = {};
    hooks.terminal = [](const CpuRecord&) { return false; };
    auto report = std::get<CpuReport>(LocalScheduler(g,plan,program(g)).run(hooks));
    CHECK(report.records.front().outcome==CpuOutcome::Completed);
    CHECK(report.records.back().outcome==CpuOutcome::Cancelled);
    normal(1);
    normal(2);
    backpressure();
    inject(Fault::WrongPlan,Status::Stale);
    inject(Fault::OldBoot,Status::Stale);
    inject(Fault::Stall,Status::Timeout);
    inject(Fault::Duplicate,Status::Ok);
    inject(Fault::Gap,Status::Gap);
    inject(Fault::Disconnect,Status::Lost);
    inject(Fault::WrongInput,Status::Invalid);
    inject(Fault::NoOutput,Status::Invalid);
    inject(Fault::LateReady,Status::Ok);
    inject(Fault::StaleLoad,Status::Ok);
    inject(Fault::MissingReady,Status::Timeout);
    inject(Fault::MissingRegister,Status::Timeout);
    inject(Fault::StaleRegister,Status::Stale);
    inject(Fault::MissingRegister,Status::Timeout,true);
    inject(Fault::StaleRegister,Status::Stale,true);
    inject(Fault::MissingReady,Status::Timeout,true);
    inject(Fault::LateStop,Status::Ok);
    inject(Fault::MissingStop,Status::Timeout);
}
