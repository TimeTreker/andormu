#include "andormu/edge/gpu_ipc.hpp"
#include "check.hpp"
#include "fixtures.hpp"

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
};

enum class Case { Normal, Crash, Expired, StaleBoot, WrongPlan, WrongReceipt, Failed };
struct Device final : GpuBackend {
    Case mode;
    int gate, calls = 0;
    bool opened = false;
    Device(Case c,int fd) : mode(c),gate(fd) {}
    bool supports(const std::string& task) const override { return task=="remote"; }
    bool open_import(const PoolSpec& s,const GpuHandle& h) override {
        CHECK(!opened && s.id==spec.id && h[0]==53);
        return opened = true;
    }
    bool close_import() override {
        CHECK(opened && calls==1);
        opened = false;
        return true;
    }
    bool enqueue(const GpuTicket& t,const Snapshot&) override {
        CHECK(opened && ++calls==1);
        CHECK(t.buffers.size()==1 && t.buffers.front().ref.layout==layout);
        CHECK(t.grant.owner==worker && t.dispatch==17 && t.attempt==1);
        return true;
    }
    DeviceSignal query(const GpuTicket&) override {
        char ch;
        CHECK(::read(gate,&ch,1)==1);
        if (mode==Case::Crash) _exit(0);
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
            CHECK(pool.stats().available==1);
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
}  // namespace
int main() {
    for (auto mode : {Case::Normal,Case::Crash,Case::Expired,Case::StaleBoot,
                      Case::WrongPlan,Case::WrongReceipt,Case::Failed}) exercise(mode);
}
