#include "andormu/edge/gpu_ipc.hpp"
#include "andormu/edge/pci_reset.hpp"
#include "check.hpp"
#include "fixtures.hpp"

#include <sys/socket.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>

using namespace andormu::edge;
using namespace std::chrono;
using S = GpuStatus;
using ipc::Status;

namespace {
constexpr RunId run{1,2,7,41};
constexpr Owner worker{2,8};
constexpr PoolSpec spec{{run,55,6},1,64,1};
constexpr Layout layout{Element::I32,1,4,16};
Time now() { return duration_cast<microseconds>(steady_clock::now().time_since_epoch()).count(); }

struct Memory final : GpuExport {
    std::unique_ptr<BufferPool> pool = std::get<std::unique_ptr<BufferPool>>(
        BufferPool::create(spec,Storage::External));
    bool exposed = false;
    BufferPool& ledger() override { return *pool; }
    std::string pci_address() const override { return "0000:01:00.0"; }
    bool expose(Owner peer,GpuHandle& h) override {
        CHECK(peer==worker && !exposed);
        h[0] = 53;
        return exposed = true;
    }
    bool unmapped(Owner peer) override {
        CHECK(peer==worker && exposed && pool->stats().device_uses==0);
        exposed = false;
        return true;
    }
    bool discard_after_reset(Owner peer) override {
        CHECK(peer==worker && exposed && pool->sealed() && pool->stats().device_uses==1);
        exposed = false;
        return true;
    }
};

enum class Case { Normal, Crash, Expired, StaleBoot, WrongPlan, WrongReceipt, Failed,
                  Seal, LostAck, LostDone, ClockFailure, Unknown, UnmapFailure, BadProof, Idle,
                  Forced, ResetDenied, ResetStale, ResetCorrupt, WrongDevice, Unbound, InvalidInventory };
struct Device final : GpuBackend {
    Case mode;
    int gate, calls = 0, command = -1;
    bool opened = false;
    Device(Case c,int fd) : mode(c),gate(fd) {}
    bool supports(const std::string& task) const override { return task=="remote"; }
    bool open_import(const PoolSpec& s,const GpuHandle& h) override {
        CHECK(!opened && s.id==spec.id && h[0]==53);
        return opened = true;
    }
    bool close_import() override {
        CHECK(opened && calls==(mode==Case::Idle ? 0 : 1));
        if (mode==Case::UnmapFailure) return false;
        opened = false;
        return true;
    }
    bool enqueue(const GpuTicket& t,const Snapshot&) override {
        CHECK(opened && ++calls==1);
        CHECK(t.buffers.size()==1 && t.buffers.front().ref.layout==layout);
        CHECK(t.grant.owner==worker && t.dispatch==17 && t.attempt==1);
        if (mode==Case::LostAck) CHECK(shutdown(command,SHUT_WR)==0);
        return true;
    }
    DeviceSignal query(const GpuTicket&) override {
        char ch;
        CHECK(::read(gate,&ch,1)==1);
        if (mode==Case::Crash) _exit(0);
        if (mode==Case::Unknown) return DeviceSignal::Unknown;
        if (mode==Case::LostDone) CHECK(shutdown(command,SHUT_WR)==0);
        return mode==Case::Failed ? DeviceSignal::FailedAndDrained : DeviceSignal::Complete;
    }
};

void exercise(Case mode) {
    Graph graph{"ipc",{fixtures::source("remote","gpu",0,100000,3000000)}};
    auto plan = std::get<Plan>(compile(graph));
    auto origin = now();
    GpuPeer peer{{run,worker,fingerprint(plan)},"gpu",spec,origin,2s};
    if (mode==Case::Expired) peer.origin -= 4000000;
    // Deliberately skew the broker's clock in the expiry fault.
    auto global = std::get<std::unique_ptr<GlobalScheduler>>(GlobalScheduler::create(
        run,graph,plan,{{"remote",{worker,3000000}}},[&]{return now()-origin;}));
    GpuTicket ticket{global->lookup("remote")->grant,1,17};
    auto [a,b] = ipc::Channel::pair();
    const auto parent = getpid();
    int gate[2];
    CHECK(pipe(gate)==0);
    auto pid = fork();
    CHECK(pid>=0);
    if (!pid) {
        a.close();
        ::close(gate[1]);
        Device device(mode,gate[0]);
        if (mode==Case::WrongReceipt) {
            // A wrong exchange number after Ready must never count as Submitted.
            ipc::Packet packet;
            CHECK(b.receive_packet(parent,packet,2s)==Status::Ok);
            packet.resize(packet.size()-GpuHandle{}.size());
            packet[4] = 2;
            CHECK(b.send_packet(packet)==Status::Ok);
            CHECK(b.receive_packet(parent,packet,2s)==Status::Ok);
            packet[4] = 4;
            packet[12] = 3;
            CHECK(b.send_packet(packet)==Status::Ok);
            _exit(0);
        }
        if (mode==Case::StaleBoot) {
            ++peer.slice.local.boot;
            ++ticket.grant.owner.boot;
        }
        if (mode==Case::WrongPlan) ++peer.slice.digest;
        auto result = serve_gpu(std::move(b),parent,peer,plan,{ticket.grant},device);
        if (mode==Case::Expired || mode==Case::StaleBoot || mode==Case::WrongPlan) {
            CHECK(result==(mode==Case::WrongPlan ? Status::Invalid : Status::Stale));
            CHECK(device.calls==0);
        } else CHECK(result==Status::Ok && !device.opened && device.calls==1);
        _exit(0);
    }
    b.close();
    ::close(gate[0]);
    Memory memory;
    auto linked = RemoteGpu::connect(std::move(a),pid,peer,memory);
    CHECK(memory.ledger().exported());
    if (mode==Case::StaleBoot || mode==Case::WrongPlan) {
        CHECK(failed(linked,Error::WorkerUnavailable) && memory.exposed);
        CHECK(global->lookup("remote")->stage==Stage::Granted);
    } else {
        auto& remote = *std::get<std::unique_ptr<RemoteGpu>>(linked);
        auto& pool = memory.ledger();
        auto out = pool.acquire(worker,layout).value();
        ticket.buffers = {out};
        GpuExec gpu(*global,worker,"gpu",remote,&pool);
        auto unbound = ticket;
        unbound.buffers.clear();
        CHECK(gpu.accept(unbound,{})==S::Invalid);
        CHECK(gpu.accept(ticket,{})==S::Accepted);
        CHECK(!remote.close());
        auto state = gpu.submit(ticket);
        if (mode!=Case::Expired && mode!=Case::WrongReceipt) {
            CHECK(state==S::Submitted && gpu.submit(ticket)==S::Submitted);
            CHECK(gpu.poll(ticket)==S::Submitted && !remote.close());
            CHECK(!pool.release(out) && !pool.stats().available);
            CHECK(::write(gate[1],"g",1)==1);
            do {
                std::this_thread::sleep_for(100us);
                state = gpu.poll(ticket);
            } while (state==S::Submitted);
        }
        if (mode==Case::Normal || mode==Case::Failed) {
            CHECK(state==(mode==Case::Normal ? S::Completed : S::Failed));
            CHECK(global->lane("gpu")->released==1);
            CHECK(pool.release(out) && remote.close() && !memory.exposed);
            CHECK(pool.stats().available==1 && !pool.exported());
        } else {
            CHECK(state==S::Unknown && memory.exposed);
            CHECK(!remote.close() && global->lane("gpu")->isolated);
            CHECK(!global->lane("gpu")->released && global->lookup("remote")->stage==Stage::Unknown);
            CHECK(!pool.release(out) && pool.stats().quarantined==1 && pool.stats().device_uses==1);
        }
    }
    ::close(gate[1]);
    int status;
    CHECK(waitpid(pid,&status,0)==pid && WIFEXITED(status) && !WEXITSTATUS(status));
}

void recovery(Case mode) {
    Graph graph{"retire",{fixtures::source("remote","gpu",0,100000,3000000)}};
    const auto plan = std::get<Plan>(compile(graph));
    const auto origin = now();
    const GpuPeer peer{{run,worker,fingerprint(plan)},"gpu",spec,origin,2s,
                       mode==Case::Unbound ? "" : "0000:01:00.0"};
    bool clock_failed = false;
    auto global = std::get<std::unique_ptr<GlobalScheduler>>(GlobalScheduler::create(
        run,graph,plan,{{"remote",{worker,3000000}}},[&]{return clock_failed ? Time{-1} : now()-origin;}));
    GpuTicket t{global->lookup("remote")->grant,1,17};
    auto [a,b] = ipc::Channel::pair();
    auto [rx,tx] = ipc::Channel::pair();
    int gate[2];
    CHECK(pipe(gate)==0);
    const auto parent = getpid();
    auto pid = fork();
    CHECK(pid>=0);
    if (!pid) {
        a.close();
        rx.close();
        ::close(gate[1]);
        if (mode==Case::BadProof) {
            ipc::Packet p;
            CHECK(b.receive_packet(parent,p,2s)==Status::Ok);
            p.resize(p.size()-GpuHandle{}.size());
            p[4] = 2;
            CHECK(b.send_packet(p)==Status::Ok);
            CHECK(b.receive_packet(parent,p,2s)==Status::Ok);
            b.close();
            p[4] = 9; // Retired, correct identity and sequence, wrong delivery
            p.back() ^= 1;
            CHECK(tx.send_packet(p)==Status::Ok);
            _exit(0);
        }
        Device device(mode,gate[0]);
        device.command = b.fd();
        auto status = serve_gpu(std::move(b),parent,peer,plan,{t.grant},device,std::move(tx));
        CHECK(status==Status::Lost);
        CHECK(device.opened==(mode==Case::Unknown || mode==Case::UnmapFailure));
        _exit(0);
    }
    b.close();
    tx.close();
    ::close(gate[0]);
    Memory memory;
    const bool managed = mode==Case::Forced || mode==Case::ResetDenied ||
                         mode==Case::ResetStale || mode==Case::ResetCorrupt ||
                         mode==Case::WrongDevice || mode==Case::Unbound || mode==Case::InvalidInventory;
    auto linked = RemoteGpu::connect(std::move(a),pid,peer,memory,std::move(rx),
        managed ? WorkerControl::ManagedChild : WorkerControl::Cooperative);
    auto& remote = *std::get<std::unique_ptr<RemoteGpu>>(linked);
    auto& pool = memory.ledger();
    GpuExec gpu(*global,worker,"gpu",remote,&pool);
    auto stale = run;
    ++stale.epoch;
    auto other = std::get<std::unique_ptr<GlobalScheduler>>(GlobalScheduler::create(
        stale,graph,plan,{{"remote",{worker,3000000}}},[&]{return now()-origin;}));
    GpuExec wrong(*other,worker,"gpu",remote,&pool);
    CHECK(remote.reconcile(wrong,0ms)==Status::Stale);
    CHECK(remote.force_isolate(wrong,0ms)==(managed ? Status::Stale : Status::Invalid));
    CHECK(remote.force_isolate(gpu,-1ms)==Status::Invalid);
    if (!managed) CHECK(remote.force_isolate(gpu,0ms)==Status::Invalid);
    CHECK(!other->lane("gpu")->isolated && !pool.sealed());
    const auto out = pool.acquire(worker,layout).value();
    t.buffers = {out};
    CHECK(gpu.accept(t,{})==S::Accepted);
    if (mode!=Case::Idle) {
        const bool ack_lost = mode==Case::LostAck || mode==Case::BadProof;
        CHECK(gpu.submit(t)==(ack_lost ? S::Unknown : S::Submitted));
        if (managed) {
            CHECK(!remote.excluded());
            auto [control,service] = ipc::Channel::pair();
            CHECK(remote.confirm_reset(gpu,control,pid+1,0ms)==Status::Invalid);
            auto result = remote.force_isolate(gpu,0ms);
            CHECK(result==Status::Timeout || result==Status::Ok);
            CHECK(remote.force_isolate(gpu,2s)==Status::Ok && remote.excluded());
            int status;
            CHECK(waitpid(pid,&status,0)==pid && WIFSIGNALED(status) && WTERMSIG(status)==SIGKILL);
            CHECK(remote.force_isolate(gpu,0ms)==Status::Ok);
            CHECK(remote.reconcile(gpu,0ms)==Status::Lost);
            CHECK(global->lane("gpu")->isolated && global->lane("gpu")->released==0);
            CHECK(gpu.poll(t)==S::Unknown && gpu.submit(t)==S::Unknown);
            CHECK(pool.sealed() && pool.exported() && pool.stats().device_uses==1);
            CHECK(!pool.release(out) && !pool.publish(out,{{worker,1}}) && !remote.close());
            if (mode==Case::Unbound) {
                CHECK(remote.confirm_reset(gpu,control,pid+1,0ms)==Status::Invalid);
                CHECK(memory.exposed && pool.stats().device_uses==1);
                ::close(gate[1]);
                return;
            }
            const auto supervisor = fork();
            CHECK(supervisor>=0);
            if (!supervisor) {
                control.close();
                if (mode==Case::InvalidInventory) {
                    NvidiaReset missing({peer.reset_pci,0,0,0,0});
                    CHECK(missing.attest(service,parent,peer,pid,2s)==Status::Lost);
                    CHECK(missing.attest(service,parent,peer,pid,2s)==Status::Invalid);
                    _exit(0);
                }
                if (mode==Case::ResetCorrupt) {
                    ipc::Packet packet;
                    CHECK(service.receive_packet(parent,packet,2s)==Status::Ok);
                    packet[4] = 11;
                    packet.back() ^= 1;
                    CHECK(service.send_packet(packet)==Status::Ok);
                    _exit(0);
                }
                auto expected = peer;
                if (mode==Case::ResetStale) ++expected.pool.id.generation;
                if (mode==Case::WrongDevice) expected.reset_pci = "0000:02:00.0";
                const auto checked = attest_gpu_reset(service,parent,expected,pid,[&]{
                    CHECK(mode!=Case::ResetStale && mode!=Case::WrongDevice);
                    std::this_thread::sleep_for(10ms);
                    return mode==Case::Forced;
                },2s);
                CHECK(checked==((mode==Case::ResetStale || mode==Case::WrongDevice) ? Status::Conflict :
                               mode==Case::Forced ? Status::Ok : Status::Lost));
                _exit(0);
            }
            service.close();
            auto verified = remote.confirm_reset(gpu,control,supervisor,0ms);
            if (verified==Status::Timeout) {
                CHECK(memory.exposed && pool.stats().device_uses==1);
                CHECK(remote.confirm_reset(gpu,control,supervisor+1,0ms)==Status::Invalid);
                verified = remote.confirm_reset(gpu,control,supervisor,2s);
            }
            CHECK(waitpid(supervisor,&status,0)==supervisor && WIFEXITED(status) && !WEXITSTATUS(status));
            if (mode==Case::Forced) {
                CHECK(verified==Status::Ok && !memory.exposed && !pool.exported());
                CHECK(global->lane("gpu")->released==1 && global->lane("gpu")->isolated);
                CHECK(gpu.poll(t)==S::Drained && !gpu.receipt(t)->completed);
                CHECK(!pool.stats().holders && !pool.acquire(worker,layout));
                CHECK(remote.confirm_reset(gpu,control,supervisor,0ms)==Status::Invalid);
            } else {
                CHECK(verified==(mode==Case::ResetCorrupt ? Status::Conflict : Status::Lost));
                CHECK(memory.exposed && pool.exported() && pool.stats().device_uses==1);
                CHECK(!global->lane("gpu")->released && gpu.poll(t)==S::Unknown);
            }
            ::close(gate[1]);
            return;
        }
        if (mode!=Case::BadProof) {
            const bool poll_done = mode==Case::LostDone || mode==Case::ClockFailure;
            if (!poll_done) {
                CHECK(remote.reconcile(gpu,0ms)==Status::Timeout);
                CHECK(gpu.poll(t)==S::Unknown && !global->lane("gpu")->released);
                CHECK(memory.exposed && pool.sealed() && !pool.release(out));
                CHECK(pool.inventory().at(0).lost && pool.stats().device_uses==1);
            }
            CHECK(::write(gate[1],"g",1)==1);
            if (poll_done) {
                // A valid Done may still fail the scheduler's completion check.
                clock_failed = mode==Case::ClockFailure;
                while (gpu.poll(t)==S::Submitted) std::this_thread::sleep_for(100us);
                CHECK(gpu.poll(t)==S::Unknown && pool.stats().device_uses==1);
                CHECK(!global->lane("gpu")->released && !pool.release(out));
                if (mode==Case::LostDone) CHECK(pool.sealed());
                else CHECK(remote.status()==Status::Ok && !gpu.receipt(t)->completed);
            }
        }
    }
    const auto result = remote.reconcile(gpu,2s);
    CHECK(pool.sealed() && global->lane("gpu")->isolated && !pool.publish(out,{{worker,1}}));
    if (mode==Case::Crash || mode==Case::Unknown || mode==Case::UnmapFailure ||
        mode==Case::BadProof) {
        CHECK(result==(mode==Case::BadProof ? Status::Conflict : Status::Lost));
        CHECK(memory.exposed && pool.exported() && !pool.release(out) && pool.stats().device_uses==1);
        CHECK(!global->lane("gpu")->released && gpu.poll(t)==S::Unknown);
    } else {
        CHECK(result==Status::Ok && !memory.exposed && !pool.exported() && global->lane("gpu")->released==1);
        CHECK(remote.reconcile(gpu,0ms)==Status::Invalid);
        if (mode==Case::Idle) {
            CHECK(gpu.submit(t)==S::Cancelled && pool.stats().device_uses==0);
            CHECK(pool.recover(out,true,true)); // cancelled business hold, never on device
        } else {
            CHECK(gpu.submit(t)==S::Drained && !gpu.receipt(t)->completed);
            CHECK(global->lookup("remote")->stage==Stage::Drained);
            CHECK(!global->complete(t.grant) && !pool.release(out));
        }
        CHECK(pool.inventory().empty() && !pool.acquire(worker,layout));
    }
    ::close(gate[1]);
    int status;
    CHECK(waitpid(pid,&status,0)==pid && WIFEXITED(status) && !WEXITSTATUS(status));
}
}  // namespace
int main() {
    for (auto mode : {Case::Forced,Case::ResetDenied,Case::ResetStale,Case::ResetCorrupt,
                      Case::WrongDevice,Case::Unbound,Case::InvalidInventory})
        recovery(mode);
    for (auto mode : {Case::Normal,Case::Crash,Case::Expired,Case::StaleBoot,
                      Case::WrongPlan,Case::WrongReceipt,Case::Failed}) exercise(mode);
    for (auto mode : {Case::Seal,Case::LostAck,Case::LostDone,Case::ClockFailure,Case::Crash,
                      Case::Unknown,Case::UnmapFailure,Case::BadProof,Case::Idle}) recovery(mode);
}
