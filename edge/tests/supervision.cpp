#include "../src/admission.hpp"
#include "../src/storage.hpp"
#include "andormu/edge/reconciliation.hpp"
#include "fixtures.hpp"
#include "recovery_fixture.hpp"
#include <cstdio>
#include <future>
#include <thread>

using namespace andormu::edge;
using namespace andormu::edge::ipc;
using namespace std::chrono;

namespace {
constexpr RunId run{45,10,8,2};
constexpr Owner owner{3,7};
Time now() { return duration_cast<microseconds>(steady_clock::now().time_since_epoch()).count(); }
Graph delayed() {
    Graph g{"watch",{fixtures::source("later","lane",0,150000,1000000)}};
    g.tasks[0].release = 450000;
    return g;
}
const auto graph = delayed();
const auto plan = std::get<Plan>(compile(graph));
StartupPolicy policy(std::uint64_t volume) {
    return {{"0000:01:00.0",0x2b85,0x10de,0x2059,7},
            {prior_boot,volume,55,4,5,512},{{run,owner,fingerprint(plan)}},200ms};
}
void image(const Directory& trial,const StorageReceipt& receipt) {
    auto file = detail::DurableFile::open(trial.path,true);
    CHECK(file && file->save(detail::trial_record(receipt)));
    file.reset();
    trial.previous();
}

enum class Fault { None, Unhealthy, Silent, Replay, Last, WorkerStall };
// Do not let a diagnostic alternative throw bad_variant_access in a
// forked worker and mask the actual startup or lease failure.
const CpuReport& checked_cpu(const LocalReport& local,Fault mode) {
    const auto* cpu = local.execution ? std::get_if<CpuReport>(&*local.execution) : nullptr;
    if (!cpu || cpu->records.empty()) {
        const auto* issue = local.execution ? std::get_if<Diagnostic>(&*local.execution) : nullptr;
        std::fprintf(stderr,"worker mode=%d status=%d error=%d detail=%s\n",
                     static_cast<int>(mode),static_cast<int>(local.status),
                     issue ? static_cast<int>(issue->code) : -1,
                     issue ? issue->detail.c_str() : "no CPU records");
        CHECK(cpu && !cpu->records.empty());
    }
    return *cpu;
}

void monitor(Channel& server,pid_t master,const StartupPolicy& expected,Fault mode) {
    if (mode==Fault::Replay || mode==Fault::Silent) {
        Packet packet;
        CHECK(server.receive_packet(master,packet,3s)==Status::Ok && packet.size()>4);
        packet[4] = 2;
        CHECK(server.send_packet(packet)==Status::Ok);
        const auto renewal = server.receive_packet(master,packet,2s);
        if (renewal!=Status::Ok || packet.size()<=4 || packet[4]!=3)
            std::fprintf(stderr,"renewal mode=%d status=%d bytes=%zu\n",
                         static_cast<int>(mode),static_cast<int>(renewal),packet.size());
        CHECK(renewal==Status::Ok && packet.size()>4 && packet[4]==3);
        if (mode==Fault::Replay) {
            packet[4] = 4;
            CHECK(server.send_packet(packet)==Status::Ok);
            Packet next;
            CHECK(server.receive_packet(master,next,2s)==Status::Ok && next!=packet);
            CHECK(server.send_packet(packet)==Status::Ok);
        }
        CHECK(server.receive_packet(master,packet,2s)==Status::Lost);
        return;
    }
    unsigned checks = 0;
    auto status = detail::serve_monitor(server,master,expected,3s,[&](bool initial) {
        CHECK(initial==(checks==0));
        ++checks;
        return initial || (mode!=Fault::Unhealthy && mode!=Fault::Last);
    });
    if (mode==Fault::None) CHECK(status==Status::Ok && checks>=4);
    else if (mode==Fault::WorkerStall) CHECK(status==Status::Lost && checks>=2);
    else CHECK(status==Status::Lost && checks==2);
}

// Exercise the real request/response driver even on hosts with no NVMe.
void protocol() {
    const auto parent = getpid();
    auto expected = policy(9);
    expected.lease = 1s;
    for (bool gap : {false,true}) {
        auto [client,server] = Channel::pair();
        const auto child = fork();
        CHECK(child>=0);
        if (!child) {
            client.close();
            unsigned checks = 0;
            auto status = detail::serve_monitor(server,parent,expected,2s,[&](bool initial) {
                CHECK(initial==(checks==0));
                ++checks;
                return true;
            });
            CHECK(status==(gap ? Status::Conflict : Status::Ok));
            CHECK(checks==(gap ? 1u : 4u));
            _exit(0);
        }
        server.close();
        StartupGate gate{expected,"",child,std::move(client)};
        detail::Monitor watch;
        CHECK(detail::request_startup(gate,2s,&watch)==Status::Ok);
        if (gap) ++watch.sequence;
        CHECK(watch.send(gate)==Status::Ok);
        CHECK(watch.send(gate)==Status::Invalid);
        CHECK(watch.accept(gate,1s)==(gap ? Status::Lost : Status::Ok));
        if (!gap) {
            CHECK(watch.accept(gate,0ms)==Status::Conflict);
            CHECK(watch.send(gate)==Status::Ok);
            CHECK(watch.finish(gate)==Status::Ok);
        }
        joined(child);
    }
}

struct Device final : GpuBackend {
    unsigned submitted = 0;
    bool supports(const std::string&) const override { return true; }
    bool supports_pool(const BufferPool&) const override { return true; }
    bool enqueue(const GpuTicket&,const Snapshot&) override { ++submitted; return true; }
    DeviceSignal query(const GpuTicket&) override { CHECK(false); return DeviceSignal::Complete; }
};

// Drive an independent, scripted lane on its owning thread while the
// Master supervises CPU processes. No CUDA calls or real DMA are involved.
RuntimeReport with_pending(RuntimeMaster& runtime,std::vector<CpuDomain> domains,
                           milliseconds timeout,milliseconds lead,const std::string& activation) {
    auto permit = runtime.permit();
    CHECK(permit->state()==PermitState::Waiting);
    Graph g{"device",{fixtures::source("running","gpu",0,2),fixtures::source("queued","gpu",1,2),
                      fixtures::source("unused","other",0,2)}};
    auto p = std::get<Plan>(compile(g));
    const std::map<std::string,Lease> leases{{"running",{owner,50}},{"queued",{owner,50}},
                                            {"unused",{owner,50}}};
    using Authority = std::unique_ptr<GlobalScheduler>;
    auto global = std::get<Authority>(GlobalScheduler::create(run,g,p,leases,[]{return 0;},
                                                              StartMode::Active,permit));
    auto stale = run;
    ++stale.epoch;
    CHECK(failed(GlobalScheduler::create(stale,g,p,leases,[]{return 0;},StartMode::Active,permit),
                 Error::InvalidProgram));
    CHECK(failed(BufferPool::create({{stale,1,1},2,64,1},Storage::Host,StartMode::Active,permit),
                 Error::InvalidProgram));
    auto pool = std::get<std::unique_ptr<BufferPool>>(
        BufferPool::create({{run,1,1},3,64,1},Storage::External,StartMode::Active,permit));
    Device backend;
    RuntimeMaster other(run);
    auto wrong = std::get<std::unique_ptr<BufferPool>>(
        BufferPool::create({{run,2,1},1,64,1},Storage::Host,StartMode::Active,other.permit()));
    GpuExec mismatch(*global,owner,"gpu",backend,wrong.get());
    CHECK(!mismatch.bind_peer({42,1},backend) && !mismatch.seal());
    CHECK(mismatch.check_supervision()==PermitState::Revoked && !wrong->sealed());
    GpuExec exec(*global,owner,"gpu",backend,pool.get());
    GpuTicket a{global->lookup("running")->grant,1,1}, b{global->lookup("queued")->grant,1,2};
    const Layout layout{Element::U8,1,64,64};
    CHECK(global->consume(a.grant)==Decision::Blocked && exec.accept(a,{})==GpuStatus::Blocked);
    CHECK(!pool->acquire(owner,layout) && !pool->stats().available);
    auto live = std::async(std::launch::async,[&] {
        return runtime.run(std::move(domains),timeout,lead,activation);
    });
    const auto until = steady_clock::now()+2s;
    while (permit->state()==PermitState::Waiting && steady_clock::now()<until)
        std::this_thread::sleep_for(1ms);
    CHECK(permit->state()==PermitState::Active);
    a.buffers = {pool->acquire(owner,layout).value()};
    b.buffers = {pool->acquire(owner,layout).value()};
    const auto held = pool->acquire(owner,layout).value();
    CHECK(exec.accept(a,{})==GpuStatus::Accepted && exec.accept(b,{})==GpuStatus::Accepted);
    CHECK(exec.submit(a)==GpuStatus::Submitted);
    auto result = live.get();
    CHECK(permit->state()==PermitState::Revoked && pool->sealed());
    CHECK(!pool->publish(held,{{owner,1}}) && !pool->begin(held));
    CHECK(global->lookup("running")->stage==Stage::Unknown);
    CHECK(!global->complete(a.grant) && global->cancelled(b.grant));
    CHECK(global->lane("gpu")->isolated && !global->lane("gpu")->released);
    CHECK(global->lane("other")->isolated && global->lane("other")->released==1);
    CHECK(global->lookup("unused")->stage==Stage::Cancelled);
    CHECK(exec.poll(a)==GpuStatus::Unknown && exec.submit(b)==GpuStatus::Cancelled);
    CHECK(exec.check_supervision()==PermitState::Revoked && exec.seal());
    CHECK(!exec.receipt(a)->completed && backend.submitted==1);
    CHECK(pool->stats().device_uses==1 && pool->stats().quarantined==1);
    CHECK(pool->release(held) && pool->release(b.buffers[0]) && !pool->release(a.buffers[0]));
    CHECK(!pool->recover(a.buffers[0],true,false) && !pool->recover(a.buffers[0],false,true));
    return result;
}

void exercise(Fault mode,std::uint64_t volume) {
    Directory activation("."),receipts("."),trial(".");
    auto expected = policy(volume);
    if (mode==Fault::Last) expected.lease = 2s;
    image(trial,expected.witness);
    const auto parent = getpid();
    auto [client,server] = Channel::pair();
    const auto supervisor = fork();
    CHECK(supervisor>=0);
    if (!supervisor) {
        client.close();
        monitor(server,parent,expected,mode);
        _exit(0);
    }
    server.close();
    auto [a,b] = Channel::pair();
    const auto worker = fork();
    CHECK(worker>=0);
    const bool done = mode==Fault::None || mode==Fault::Last;
    if (!worker) {
        client.close();
        a.close();
        CpuProgram p;
        p.cpu_lanes = {"lane"};
        p.callbacks["later"] = [done](const CpuCall&) { CHECK(done); return 1; };
        auto local = serve_cpu(std::move(b),parent,run,owner,graph,plan,p,3s,receipts.path,
                               volume,expected.lease);
        const auto& cpu = checked_cpu(local,mode);
        CHECK(cpu.records.front().outcome==(done ? CpuOutcome::Completed : CpuOutcome::Cancelled));
        CHECK(done ? local.status==Status::Ok :
              (local.status==Status::Lost || local.status==Status::Timeout) && cpu.supervision_stopped);
        _exit(0);
    }
    b.close();
    std::vector<CpuDomain> domains;
    domains.push_back({owner,worker,std::move(a),graph,plan});
    RuntimeMaster runtime(run,{expected,trial.path,supervisor,std::move(client)});
    auto report = mode==Fault::Replay ? with_pending(runtime,std::move(domains),3s,50ms,activation.path)
        : runtime.run(std::move(domains),mode==Fault::WorkerStall ? 320ms : 3s,50ms,activation.path);
    CHECK(runtime.permit()->state()==PermitState::Revoked);
    joined(worker);
    joined(supervisor);
    CHECK(report.startup==StartupStage::Admitted && report.activation>0);
    CHECK(report.domains.at(owner.domain).stopped==done);
    if (mode==Fault::None) {
        CHECK(report.status==Status::Ok && report.renewals>=2 && report.fault==SupervisionFault::None);
    } else if (mode==Fault::WorkerStall) {
        CHECK(report.status==Status::Timeout && report.fault==SupervisionFault::ProgressTimeout);
        CHECK(report.failed_domain==owner.domain && report.renewals>=1);
    } else {
        CHECK(report.fault==SupervisionFault::Supervisor);
        CHECK(report.status==(mode==Fault::Silent ? Status::Timeout :
            mode==Fault::Replay ? Status::Conflict : Status::Lost));
    }
    auto recovered = recover_runtime(activation.path,run,{{owner,graph,plan,receipts.path}});
    CHECK(recovered.status==(done ? Status::Ok : Status::Gap));
    const auto& d = recovered.domains.at(owner.domain);
    CHECK(d.drained && d.stopped==done && d.records.size()==1);
    CHECK(d.records.at("later").outcome==(done ? CpuOutcome::Completed : CpuOutcome::Cancelled));
}

// Keep the descriptor open without renewing. No disconnect can help the
// worker enforce its own deadline. An identical replay cannot refresh it.
void stalled_master(std::uint64_t volume) {
    Directory receipts(".");
    const auto parent = getpid();
    auto [a,b] = Channel::pair();
    const auto worker = fork();
    CHECK(worker>=0);
    if (!worker) {
        a.close();
        CpuProgram p;
        p.cpu_lanes = {"lane"};
        p.callbacks["later"] = [](const CpuCall&) { CHECK(false); return 1; };
        auto local = serve_cpu(std::move(b),parent,run,owner,graph,plan,p,3s,receipts.path,volume);
        CHECK(local.status==Status::Timeout && local.execution);
        CHECK(checked_cpu(local,Fault::WorkerStall).records.front().outcome==CpuOutcome::Cancelled);
        _exit(0);
    }
    b.close();
    Message m{};
    CHECK(a.receive(worker,m,2s)==Status::Ok && m.kind==Kind::Register);
    CHECK(a.send({m.slice,Kind::Load,1,now(),0,{},volume})==Status::Ok);
    CHECK(a.receive(worker,m,2s)==Status::Ok && m.kind==Kind::Ready);
    const auto at = now();
    Message active{m.slice,Kind::Activate,2,at,at+50000,{},volume,at+200000};
    CHECK(a.send(active)==Status::Ok && a.send(active)==Status::Ok);
    joined(worker);
    CHECK(read_receipts(receipts.path)->packets.size()==2);
}

void independent_progress(bool stalled) {
    std::vector<CpuDomain> domains;
    const auto parent = getpid();
    RuntimeMaster runtime(run);
    auto watch = runtime.gpu_watch();
    CHECK(watch && runtime.gpu_watch()==watch && !watch->valid_until());
    CHECK(watch->matches(run,parent) && !watch->matches(run,parent+1));
    auto other = RuntimeMaster(run).gpu_watch();
    CHECK(other && watch->tag()!=other->tag());
    for (unsigned i=stalled ? 0 : 1; i<2; ++i) {
        const Owner who{i+1,6};
        const std::string id = i ? "busy" : "stuck";
        Graph g{id,{fixtures::source(id,id,0,50000,1000000)}};
        auto p = std::get<Plan>(compile(g));
        auto [a,b] = Channel::pair();
        const auto child = fork();
        CHECK(child>=0);
        if (!child) {
            domains.clear();
            a.close();
            CHECK(!runtime.gpu_watch() && runtime.permit()->state()==PermitState::Revoked);
            CHECK(!watch->valid_until());
            Slice slice{run,who,fingerprint(p)};
            CHECK(b.send({slice,Kind::Register,1,now()})==Status::Ok);
            Message m{};
            CHECK(b.receive(parent,m,1s)==Status::Ok && m.kind==Kind::Load);
            CHECK(b.send({slice,Kind::Ready,2,now()})==Status::Ok);
            CHECK(b.receive(parent,m,1s)==Status::Ok && m.kind==Kind::Activate);
            if (i) {
                std::this_thread::sleep_until(steady_clock::time_point(microseconds(m.activate_at))+150ms);
                const auto first = watch->valid_until();
                CHECK(first>now());
                Progress one{id,id,1,0,0,50000,CpuOutcome::Completed,{}};
                CHECK(b.send({slice,Kind::Progress,3,now(),0,one})==Status::Ok);
                if (!stalled) {
                    while (watch->valid_until()==first && now()<first)
                        std::this_thread::sleep_for(1ms);
                    CHECK(watch->valid_until()>first);
                    CHECK(b.send({slice,Kind::Drained,4,now()})==Status::Ok);
                    CHECK(b.receive(parent,m,1s)==Status::Ok && m.kind==Kind::Stop);
                    CHECK(b.send({slice,Kind::Stopped,5,now()})==Status::Ok);
                }
            }
            CHECK(b.receive(parent,m,2s)==Status::Lost);
            CHECK(!watch->valid_until());
            _exit(0);
        }
        b.close();
        domains.push_back({who,child,std::move(a),g,p});
    }
    auto a = domains.front().pid,b = domains.back().pid;
    auto report = stalled ? with_pending(runtime,std::move(domains),400ms,20ms,"")
                          : runtime.run(std::move(domains),1s);
    if (stalled) joined(a);
    joined(b);
    CHECK(!watch->valid_until() && !runtime.gpu_watch());
    CHECK(report.domains.at(2).records.size()==1);
    if (stalled) {
        CHECK(report.status==Status::Timeout && report.fault==SupervisionFault::ProgressTimeout);
        CHECK(report.failed_domain==1);
    } else CHECK(report.status==Status::Ok && report.domains.at(2).stopped);
}
}  // namespace

int main() {
    protocol();
    independent_progress(false);
    independent_progress(true);
    auto storage = inspect_storage(".");
    if (storage.status!=StorageStatus::Ok) {
        std::cout << "Live storage unavailable: " << describe(storage.status) << '\n';
        return 0;
    }
    stalled_master(storage.volume);
    for (auto mode : {Fault::None,Fault::Unhealthy,Fault::Silent,Fault::Replay,Fault::Last,Fault::WorkerStall})
        exercise(mode,storage.volume);
}
