#include "andormu/edge/reconciliation.hpp"
#include "andormu/edge/storage.hpp"
#include "recovery_fixture.hpp"
#include "fixtures.hpp"
#include "../src/journal.hpp"

#include <csignal>
#include <thread>

using namespace andormu::edge;
using namespace andormu::edge::ipc;
using namespace std::chrono_literals;

namespace {
constexpr RunId run{10,3,7,41};
constexpr Owner owner{2,8};
const Graph graph{"cpu",{fixtures::source("a","lane",0,80000,160000),
                         fixtures::after("b","a","lane",1,80000,240000)}};
const auto plan = std::get<Plan>(compile(graph));
enum class Fault { None, WorkerExit, Storage };

CpuProgram program() {
    CpuProgram p;
    p.cpu_lanes = {"lane"};
    p.callbacks["a"] = [](const CpuCall&){return 5;};
    p.callbacks["b"] = [](const CpuCall& c){return 2*std::any_cast<int>(*c.inputs.at("in"));};
    return p;
}

void volume_binding() {
    auto start = [](std::string path,std::uint64_t volume) {
        auto pair = Channel::pair();
        return serve_cpu(std::move(pair.second),getpid(),run,owner,graph,plan,program(),1s,
                         path,volume).status;
    };
    CHECK(start("",1)==Status::Invalid);
    Directory dir(".");
    CHECK(start(dir.path,0)==Status::Invalid);
    const auto profile = inspect_storage(dir.path);
    if (profile.status!=StorageStatus::Ok) {
        CHECK(start(dir.path,1)==Status::Lost);
        return;
    }
    CHECK(start(dir.path,profile.volume==1 ? 2 : 1)==Status::Stale);
    for (auto downgrade : {Kind::Load,Kind::Activate}) {
        Directory receipts(".");
        auto [a,b] = Channel::pair();
        const auto parent = getpid();
        auto child = fork();
        CHECK(child>=0);
        if (!child) {
            a.close();
            auto p = program();
            p.callbacks["a"] = [](const CpuCall&){CHECK(false); return 1;};
            auto local = serve_cpu(std::move(b),parent,run,owner,graph,plan,std::move(p),3s,
                                   receipts.path,profile.volume);
            CHECK(local.status==Status::Stale);
            _exit(0);
        }
        b.close();
        Message m{};
        CHECK(a.receive(child,m,2s)==Status::Ok && m.kind==Kind::Register && m.volume==profile.volume);
        CHECK(a.send({m.slice,Kind::Load,1,0,0,{},downgrade==Kind::Load ? 0 : profile.volume})==Status::Ok);
        if (downgrade==Kind::Activate) {
            CHECK(a.receive(child,m,2s)==Status::Ok && m.kind==Kind::Ready && m.volume==profile.volume);
            CHECK(a.send({m.slice,Kind::Activate,2,0,1})==Status::Ok);
        }
        joined(child);
        CHECK(!std::filesystem::exists(receipts.path+"/image"));
    }
}

void exercise(Fault fault) {
    Directory activation,receipts;
    auto [a,b] = Channel::pair();
    auto parent = getpid();
    auto child = fork();
    CHECK(child>=0);
    if (!child) {
        a.close();
        auto p = program();
        if (fault==Fault::Storage) {
            p.callbacks["a"] = [&](const CpuCall&) {
                CHECK(std::filesystem::create_directory(receipts.path+"/pending"));
                return 5;
            };
        }
        if (fault==Fault::WorkerExit) p.callbacks["b"] = [](const CpuCall&) -> int { _exit(0); };
        auto result = serve_cpu(std::move(b),parent,run,owner,graph,plan,std::move(p),3s,receipts.path);
        CHECK(result.status==(fault==Fault::Storage ? Status::Lost : Status::Ok));
        _exit(0);
    }
    b.close();
    std::vector<CpuDomain> domains;
    domains.push_back({owner,child,std::move(a),graph,plan});
    auto live = RuntimeMaster(run).run(std::move(domains),3s,100ms,activation.path);
    joined(child);
    if (fault==Fault::Storage) CHECK(std::filesystem::remove(receipts.path+"/pending"));
    const RecoveryDomain d{owner,graph,plan,receipts.path};
    auto restored = recover_runtime(activation.path,run,{d});
    CHECK(restored.activation==live.activation && live.activation>0);
    const auto& report = restored.domains.at(owner.domain);
    CHECK(report.ready && report.delivery_us.empty());
    if (fault!=Fault::None) {
        CHECK(live.status==Status::Lost && restored.status==Status::Gap);
        CHECK(!report.stopped && !report.drained);
        CHECK(report.confirmed==(fault==Fault::WorkerExit ? 3 : 2));
        CHECK(report.records.size()==report.confirmed-2);
        return;
    }
    CHECK(live.status==Status::Ok && restored.status==Status::Ok);
    CHECK(report.confirmed==6 && report.stopped && report.drained);
    CHECK(report.released.at("lane")==2 && report.records.size()==2);
    CHECK(report.records.at("b").inputs==live.domains.at(owner.domain).records.at("b").inputs);
    auto other = d;
    ++other.owner.boot;
    CHECK(recover_runtime(activation.path,run,{other}).status==Status::Stale);
    ++other.owner.domain;
    CHECK(recover_runtime(activation.path,run,{d,other}).status==Status::Stale);
    other = d;
    other.min_confirmed = 7;
    auto stale = recover_runtime(activation.path,run,{other});
    CHECK(stale.status==Status::Stale && !stale.domains.at(owner.domain).drained);
    receipts.corrupt();
    auto damaged = recover_runtime(activation.path,run,{d});
    CHECK(damaged.status==Status::Lost && !damaged.domains.at(owner.domain).stopped);
    activation.corrupt();
    CHECK(recover_runtime(activation.path,run,{d}).status==Status::Lost);
}

void multiple_domains() {
    Directory activation,left,right;
    std::vector<CpuDomain> domains;
    std::vector<RecoveryDomain> expected;
    std::vector<pid_t> workers;
    const auto master = getpid();
    for (const auto* dir : {&left,&right}) {
        const auto name = std::to_string(workers.size());
        Graph g{"two",{fixtures::source(name,name,0,100000,200000)}};
        const auto p = std::get<Plan>(compile(g));
        const Owner local{owner.domain+workers.size(),owner.boot};
        auto [a,b] = Channel::pair();
        const auto worker = fork();
        CHECK(worker>=0);
        if (!worker) {
            domains.clear();
            a.close();
            CpuProgram task;
            task.cpu_lanes.insert(name);
            task.callbacks[name] = [](const CpuCall&){return 1;};
            CHECK(serve_cpu(std::move(b),master,run,local,g,p,std::move(task),3s,dir->path).status
                  ==Status::Ok);
            _exit(0);
        }
        b.close();
        workers.push_back(worker);
        domains.push_back({local,worker,std::move(a),g,p});
        expected.push_back({local,g,p,dir->path});
    }
    auto live = RuntimeMaster(run).run(std::move(domains),3s,100ms,activation.path);
    for (auto pid : workers) joined(pid);
    CHECK(live.status==Status::Ok && recover_runtime(activation.path,run,expected).status==Status::Ok);
    CHECK(recover_runtime(activation.path,run,{expected.front()}).status==Status::Stale);
    right.corrupt();
    auto partial = recover_runtime(activation.path,run,expected);
    CHECK(partial.status==Status::Lost && partial.domains.at(owner.domain).stopped);
    CHECK(!partial.domains.at(owner.domain+1).drained);
}

void cold_history() {
    Directory activation,receipts;
    const Time old_time = INT64_MAX/2; // deliberately ahead of this boot's uptime
    const Slice slice{run,owner,fingerprint(plan)};
    const RecoveryDomain d{owner,graph,plan,receipts.path};
    {
        auto manifest = detail::DurableFile::open(activation.path,true);
        RuntimeReport report;
        report.activation = old_time;
        report.domains[owner.domain].slice = slice;
        CHECK(manifest && manifest->save(detail::deployment(report)));
        detail::ReceiptJournal journal;
        CHECK(journal.provision(receipts.path,slice,plan)==Status::Ok);
        CHECK(journal.activate(slice,old_time));
        std::uint64_t seq = 3;
        for (const auto& slot : plan.slots()) {
            Progress p{slot.task.id,slot.task.lane,slot.sequence,slot.start,
                       slot.start,slot.finish,CpuOutcome::Completed,{}};
            if (!slot.task.source) p.inputs.emplace_back("in","a");
            CHECK(journal.append(encode({slice,Kind::Progress,seq++,old_time+slot.finish,0,p})));
        }
        CHECK(journal.append(encode({slice,Kind::Drained,seq,old_time+200000})));
    }
    CHECK(recover_runtime(activation.path,run,{d}).status==Status::Invalid);
    activation.previous();
    CHECK(recover_runtime(activation.path,run,{d},prior_boot).status==Status::Lost);
    receipts.previous();
    CHECK(!read_receipts(receipts.path));
    CHECK(recover_runtime(activation.path,run,{d}).status==Status::Lost);
    auto history = recover_runtime(activation.path,run,{d},prior_boot);
    CHECK(history.status==Status::Gap && history.historical_boot==prior_boot);
    CHECK(history.activation==old_time && history.domains.at(owner.domain).drained);
    CHECK(history.domains.at(owner.domain).confirmed==5 && !history.domains.at(owner.domain).stopped);
    auto newer = d;
    newer.min_confirmed = 6;
    CHECK(recover_runtime(activation.path,run,{newer},prior_boot).status==Status::Stale);
}

// Exit the real Master in the middle of a callback. The original worker
// must still journal its result, stop further dispatch, join and record drain.
void master_exit() {
    Directory activation,receipts;
    auto [a,b] = Channel::pair();
    auto parent = getpid();
    auto child = fork();
    CHECK(child>=0);
    if (!child) {
        b.close();
        CHECK(std::signal(SIGUSR1,[](int){_exit(0);})!=SIG_ERR);
        std::vector<CpuDomain> domains;
        domains.push_back({owner,parent,std::move(a),graph,plan});
        RuntimeMaster(run).run(std::move(domains),3s,100ms,activation.path);
        _exit(1);
    }
    a.close();
    auto p = program();
    p.callbacks["a"] = [child](const CpuCall&) {
        CHECK(kill(child,SIGUSR1)==0);
        joined(child);
        return 5;
    };
    p.callbacks["b"] = [](const CpuCall&){CHECK(false); return 0;};
    auto local = serve_cpu(std::move(b),child,run,owner,graph,plan,std::move(p),3s,receipts.path);
    CHECK(local.status==Status::Lost && local.execution);
    auto result = recover_runtime(activation.path,run,{{owner,graph,plan,receipts.path}});
    CHECK(result.status==Status::Gap);
    const auto& d = result.domains.at(owner.domain);
    CHECK(d.drained && !d.stopped && d.confirmed==5 && d.released.at("lane")==2);
    CHECK(d.records.at("a").outcome==CpuOutcome::Completed);
    CHECK(d.records.at("b").outcome==CpuOutcome::Cancelled);
    auto cut = read_receipts(receipts.path);
    CHECK(cut && cut->packets.size()==3 && cut->activation==result.activation);
}

// Loss during a quiet window must not wait for the next callback to publish.
void quiet_exit() {
    Directory receipts;
    Graph future{"quiet",{fixtures::source("later","lane",0,100000,4000000)}};
    future.tasks[0].release = 3000000;
    auto schedule = std::get<Plan>(compile(future));
    auto [a,b] = Channel::pair();
    const auto parent = getpid();
    auto child = fork();
    CHECK(child>=0);
    if (!child) {
        a.close();
        CpuProgram p;
        p.cpu_lanes.insert("lane");
        p.callbacks["later"] = [](const CpuCall&){ CHECK(false); return 1; };
        auto local = serve_cpu(std::move(b),parent,run,owner,future,schedule,p,5s,receipts.path);
        CHECK(local.status==Status::Lost && local.execution);
        const auto& result = std::get<CpuReport>(*local.execution);
        CHECK(result.supervision_stopped && result.records[0].outcome==CpuOutcome::Cancelled);
        CHECK(result.records[0].retired<1000000);
        _exit(0);
    }
    b.close();
    Message m{};
    CHECK(a.receive(child,m,2s)==Status::Ok && m.kind==Kind::Register);
    CHECK(a.send({m.slice,Kind::Load,1,0})==Status::Ok);
    CHECK(a.receive(child,m,2s)==Status::Ok && m.kind==Kind::Ready);
    using namespace std::chrono;
    const auto at = duration_cast<microseconds>(steady_clock::now().time_since_epoch()).count()+50000;
    CHECK(a.send({m.slice,Kind::Activate,2,0,at})==Status::Ok);
    std::this_thread::sleep_until(steady_clock::time_point(microseconds(at))+50ms);
    a.close();
    joined(child);
    auto cut = read_receipts(receipts.path);
    CHECK(cut && cut->packets.size()==2 && decode(cut->packets.back())->kind==Kind::Drained);
}
}  // namespace

int main() {
    volume_binding();
    exercise(Fault::None);
    exercise(Fault::WorkerExit);
    exercise(Fault::Storage);
    multiple_domains();
    cold_history();
    master_exit();
    quiet_exit();
}
