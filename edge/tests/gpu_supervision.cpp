#include "andormu/edge/gpu_ipc.hpp"
#include "andormu/edge/runtime.hpp"
#include "../src/wire.hpp"
#include "check.hpp"
#include "fixtures.hpp"
#include <future>
#include <sys/prctl.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>

using namespace andormu::edge;
using namespace andormu::edge::ipc;
using namespace std::chrono;

namespace {
constexpr RunId run{5,4,3,2};
constexpr Owner worker{8,7},cpu{1,2};
constexpr PoolSpec pool{{run,3,1},1,64,1};
Time now() { return duration_cast<microseconds>(steady_clock::now().time_since_epoch()).count(); }

enum class Case { Legacy, Tag, Early, Idle, Revoked, Disconnect, Extended, Expired, Renewed };

struct Device final : GpuBackend {
    unsigned opens = 0, closes = 0, calls = 0;
    bool supports(const std::string& id) const override { return id=="work"; }
    bool open_import(const PoolSpec& p,const GpuHandle& h) override {
        CHECK(p.id==pool.id && h[0]==17 && ++opens==1);
        return true;
    }
    bool close_import() override { CHECK(opens==1 && ++closes==1); return true; }
    bool enqueue(const GpuTicket& t,const Snapshot&) override {
        CHECK(++calls==1 && t.dispatch==7 && !closes);
        return true;
    }
    DeviceSignal query(const GpuTicket&) override { return DeviceSignal::Complete; }
};

// An independent sender keeps the command socket open across revocation.
// It can also send a delayed launch without the normal broker timing out.
wire::Writer frame(const GpuPeer& peer,unsigned op,unsigned seq,bool legacy=false) {
    wire::Writer w;
    w.put(legacy ? 0x47505501 : 0x47505502,4);
    w.put(op,1); w.put(seq);
    w.put(run.session); w.put(run.master_boot); w.put(run.epoch); w.put(run.version);
    w.put(worker.domain); w.put(worker.boot); w.put(peer.slice.digest); w.string(peer.lane);
    w.put(pool.id.allocation); w.put(pool.id.generation);
    w.put(pool.slots); w.put(pool.slot_bytes); w.put(pool.readers_per_slot);
    w.time(peer.origin);
    if (!legacy) for (auto byte : peer.watch->tag()) w.put(byte,1);
    return w;
}

Packet launch(const GpuPeer& peer,const Grant& g,Time until) {
    auto w = frame(peer,3,2);
    w.time(until);
    w.string(g.task); w.put(g.generation); w.put(1); w.put(7);
    w.time(g.earliest); w.time(g.latest); w.time(g.expires); w.time(g.tail);
    w.put(0,1); w.put(1,1); // source, one output
    w.put(0); w.put(1); w.put(0); w.put(4);
    w.put(static_cast<unsigned>(Element::I32),1);
    w.put(1); w.put(1); w.put(4); w.put(0);
    CHECK(w.valid);
    return w.bytes;
}

void exercise(Case mode) {
    RuntimeMaster master(run);
    Graph g{"test",{fixtures::source("work","gpu",0,10000,5000000)}};
    auto p = std::get<Plan>(compile(g));
    GpuPeer peer{{run,worker,fingerprint(p)},"gpu",pool,now(),4s,{},master.gpu_watch()};
    CHECK(peer.watch);
    auto global = std::get<std::unique_ptr<GlobalScheduler>>(GlobalScheduler::create(
        run,g,p,{{"work",{worker,5000000}}},[]{return 0;},StartMode::Active,master.permit()));
    const auto grant = global->lookup("work")->grant;
    auto [a,b] = Channel::pair();
    auto [rx,tx] = Channel::pair();
    const auto parent = getpid();
    const auto pid = fork();
    CHECK(pid>=0);
    if (!pid) {
        // Never strand a stopped fixture if the test runner fails.
        CHECK(prctl(PR_SET_PDEATHSIG,SIGKILL)==0 && getppid()==parent);
        a.close();
        rx.close();
        Device device;
        const auto status = serve_gpu(std::move(b),parent,peer,p,{grant},device,std::move(tx));
        if (mode==Case::Legacy || mode==Case::Tag || mode==Case::Early) {
            CHECK(!device.opens && status==(mode==Case::Early ? Status::Lost : Status::Stale));
        } else {
            CHECK(device.opens==1 && device.closes==1);
            CHECK(status==(mode==Case::Expired ? Status::Timeout :
                  mode==Case::Extended ? Status::Stale : mode==Case::Renewed ? Status::Ok : Status::Lost));
        }
        CHECK(device.calls==(mode==Case::Renewed ? 1u : 0u));
        _exit(0);
    }
    b.close();
    tx.close();
    // Drive one CPU domain over the real control channel from this test thread.
    Graph cg{"cpu",{fixtures::source("tick","cpu",0,10000,3000000)}};
    auto cp = std::get<Plan>(compile(cg));
    Slice slice{run,cpu,fingerprint(cp)};
    auto [server,client] = Channel::pair();
    std::vector<CpuDomain> domains;
    domains.push_back({cpu,parent,std::move(server),cg,cp});
    std::future<RuntimeReport> report;
    if (mode!=Case::Early) {
        report = std::async(std::launch::async,[&] { return master.run(std::move(domains),800ms); });
        Message m{};
        CHECK(client.send({slice,Kind::Register,1,now()})==Status::Ok);
        CHECK(client.receive(parent,m,1s)==Status::Ok && m.kind==Kind::Load);
        CHECK(client.send({slice,Kind::Ready,2,now()})==Status::Ok);
        CHECK(client.receive(parent,m,1s)==Status::Ok && m.kind==Kind::Activate);
        std::this_thread::sleep_until(steady_clock::time_point(microseconds(m.activate_at)));
    }
    auto revoke = [&] {
        client.close();
        const auto r = report.get();
        CHECK(r.fault==SupervisionFault::Worker && !peer.watch->valid_until());
    };
    const auto first = mode==Case::Early ? now()+300000 : peer.watch->valid_until();
    CHECK(first>now());
    auto open = frame(peer,1,1,mode==Case::Legacy);
    if (mode==Case::Tag) open.bytes.back()^=1;
    if (mode!=Case::Legacy) open.time(first);
    open.bytes.insert(open.bytes.end(),GpuHandle{}.size(),17);
    CHECK(a.send_packet(open.bytes)==Status::Ok);
    Packet packet;
    if (mode==Case::Legacy || mode==Case::Tag || mode==Case::Early) {
        CHECK(a.receive_packet(pid,packet,1s)==Status::Lost);
    } else {
        auto ready = frame(peer,2,1);
        ready.time(first);
        CHECK(a.receive_packet(pid,packet,1s)==Status::Ok && packet==ready.bytes);
        const bool pause = mode==Case::Revoked || mode==Case::Disconnect || mode==Case::Expired;
        if (pause) {
            CHECK(kill(pid,SIGSTOP)==0);
            int status;
            CHECK(waitpid(pid,&status,WUNTRACED)==pid && WIFSTOPPED(status));
        }
        auto expected = frame(peer,9,1).bytes;
        auto send = [&](Time until) {
            expected = launch(peer,grant,until);
            CHECK(a.send_packet(expected)==Status::Ok);
            expected[4] = 9; // Retired must echo the exact launch including its deadline
        };
        if (pause) send(first);
        if (mode==Case::Extended) send(first+1000000);
        if (mode==Case::Revoked || mode==Case::Idle) revoke();
        if (mode==Case::Disconnect) a.close();
        if (mode==Case::Expired || mode==Case::Renewed) {
            std::this_thread::sleep_for(350ms);
            Progress tick{"tick","cpu",1,0,0,10000,CpuOutcome::Completed,{}};
            CHECK(client.send({slice,Kind::Progress,3,now(),0,tick})==Status::Ok);
            std::this_thread::sleep_until(steady_clock::time_point(microseconds(first))+10ms);
            const auto next = peer.watch->valid_until();
            CHECK(next>now() && now()-peer.origin<grant.latest);
            if (mode==Case::Renewed) {
                send(next);
                for (unsigned op : {4u,5u}) {
                    auto ack = frame(peer,op,2);
                    ack.time(next); ack.string(grant.task); ack.put(1); ack.put(1); ack.put(7);
                    CHECK(a.receive_packet(pid,packet,1s)==Status::Ok && packet==ack.bytes);
                }
                CHECK(a.send_packet(frame(peer,7,3).bytes)==Status::Ok);
                CHECK(a.receive_packet(pid,packet,1s)==Status::Ok && packet==frame(peer,8,3).bytes);
            }
        }
        if (pause) CHECK(kill(pid,SIGCONT)==0);
        CHECK(rx.receive_packet(pid,packet,1s)==Status::Ok && packet==expected);
        CHECK(rx.receive_packet(pid,packet,1s)==Status::Lost);
    }
    int status;
    CHECK(waitpid(pid,&status,0)==pid && WIFEXITED(status) && WEXITSTATUS(status)==0);
    if (report.valid()) revoke();
}
} // namespace

int main() {
    for (auto mode : {Case::Legacy,Case::Tag,Case::Early,Case::Idle,Case::Revoked,Case::Disconnect,
                      Case::Extended,Case::Expired,Case::Renewed}) exercise(mode);
}
