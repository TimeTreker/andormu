#include "andormu/edge/gpu_witness.hpp"
#include "andormu/edge/runtime.hpp"
#include "andormu/edge/state.hpp"
#include "fixtures.hpp"
#include "recovery_fixture.hpp"
#include <future>
#include <thread>

using namespace andormu::edge;
using namespace andormu::edge::ipc;
using namespace std::chrono;

namespace {
constexpr RunId run{6,5,4,3};
constexpr Owner worker{8,7},cpu{1,2};
constexpr PoolSpec spec{{run,3,1},2,64,2};
constexpr Layout layout{Element::U8,1,64,64};
const std::vector<Reader> readers{{{3,4},1},{{5,6},2}};

Time now() { return duration_cast<microseconds>(steady_clock::now().time_since_epoch()).count(); }

struct Device final : GpuBackend {
    unsigned calls = 0;
    bool supports(const std::string&) const override { return true; }
    bool supports_pool(const BufferPool&) const override { return true; }
    bool enqueue(const GpuTicket&,const Snapshot&) override { ++calls; return true; }
    DeviceSignal query(const GpuTicket&) override { return DeviceSignal::Complete; }
};

enum class Reply { Ok, RejectCorrection, LoseCorrection, LoseOriginal };

struct Trial {
    Directory journal, witness;
    RuntimeMaster master{run};
    std::pair<Channel,Channel> channels = Channel::pair();
    std::future<RuntimeReport> result;
    std::unique_ptr<GpuWitnessLedger> ledger;
    std::uint64_t revoke_at = 0;
    Reply fault = Reply::Ok;
    std::unique_ptr<GlobalScheduler> global;
    std::unique_ptr<BufferPool> pool;
    Grant grant;

    explicit Trial(Storage storage=Storage::Host) {
        Graph cg{"cpu",{fixtures::source("tick","cpu",0,10000,3000000)}};
        auto cp = std::get<Plan>(compile(cg));
        Slice slice{run,cpu,fingerprint(cp)};
        std::vector<CpuDomain> domains;
        domains.push_back({cpu,getpid(),std::move(channels.first),cg,cp});
        result = std::async(std::launch::async,[this,d=std::move(domains)]() mutable {
            return master.run(std::move(d),3s);
        });
        auto& client = channels.second;
        Message m{};
        CHECK(client.send({slice,Kind::Register,1,now()})==Status::Ok);
        CHECK(client.receive(getpid(),m,1s)==Status::Ok && m.kind==Kind::Load);
        CHECK(client.send({slice,Kind::Ready,2,now()})==Status::Ok);
        CHECK(client.receive(getpid(),m,1s)==Status::Ok && m.kind==Kind::Activate);
        std::this_thread::sleep_until(steady_clock::time_point(microseconds(m.activate_at)));
        CHECK(master.permit()->state()==PermitState::Active);

        Graph g{"test",{fixtures::source("a","gpu",0,1)}};
        global = std::get<std::unique_ptr<GlobalScheduler>>(GlobalScheduler::create(
            run,g,std::get<Plan>(compile(g)),{{"a",{worker,50}}},[]{return 0;},
            StartMode::Active,master.permit()));
        grant = global->lookup("a")->grant;
        pool = std::get<std::unique_ptr<BufferPool>>(BufferPool::create(
            spec,storage,StartMode::Active,master.permit()));
        std::string boot;
        CHECK(std::ifstream("/proc/sys/kernel/random/boot_id")>>boot);
        ledger = GpuWitnessLedger::provision(witness.path,{spec.id,"gpu",grant.digest},boot);
        CHECK(ledger);
        CHECK(GpuRecovery::provision(journal.path,*global,"gpu",*pool,{},
            [this](const auto& receipt) { return acknowledge(receipt); }));
    }

    void arm(unsigned offset=1,Reply reply=Reply::Ok) {
        revoke_at = ledger->floor().value().revision+offset;
        fault = reply;
    }

    bool acknowledge(const GpuJournalReceipt& receipt) {
        const bool correcting = revoke_at && receipt.revision==revoke_at+1;
        if (correcting && fault==Reply::RejectCorrection) return false;
        CHECK(ledger->acknowledge(receipt));
        if (receipt.revision==revoke_at) {
            // Hold back the ACK until the independent Master has revoked the run.
            channels.second.close();
            CHECK(result.get().fault==SupervisionFault::Worker);
            CHECK(master.permit()->state()==PermitState::Revoked);
            return fault!=Reply::LoseOriginal;
        }
        return !correcting || fault!=Reply::LoseCorrection;
    }

    std::unique_ptr<GpuRecovery> reopen() {
        CHECK(!result.valid() && pool->sealed() && global->lane("gpu")->isolated);
        pool.reset();
        global.reset();
        auto recovered = GpuRecovery::recover(journal.path,spec,{grant},ledger->floor().value().revision,
            {},[this](const auto& r) { return ledger->acknowledge(r); });
        CHECK(recovered);
        auto floor = ledger->floor().value();
        CHECK(floor.revision==recovered->report().revision &&
              floor.image_digest==recovered->report().witnessed_digest);
        return recovered;
    }
};

void allocation(Reply reply) {
    Trial t;
    t.arm(1,reply);
    CHECK(!t.pool->acquire(worker,layout));
    CHECK(!t.pool->stats().holders && !t.pool->stats().available);
    CHECK(GpuRecovery::revision(*t.pool)==(reply==Reply::Ok ? t.revoke_at+1 : 0));
    CHECK(t.ledger->floor()->revision==t.revoke_at+(reply!=Reply::RejectCorrection));
    auto recovered = t.reopen();
    CHECK(recovered->report().revision==t.revoke_at+1 && recovered->report().drained());
}

void lost_pin_reply() {
    Trial t;
    const auto out = t.pool->acquire(worker,layout).value();
    t.arm(1,Reply::LoseOriginal);
    CHECK(!t.pool->begin(out));
    CHECK(!GpuRecovery::revision(*t.pool) && !t.pool->stats().device_uses);
    // The live writer never delivered the token. The replacement only
    // knows that the original pin reached disk and must require evidence.
    auto recovered = t.reopen();
    const auto& held = recovered->report().holds;
    CHECK(held.size()==1 && held.front().use==out && held.front().active && held.front().lost);
    CHECK(!recovered->release(out,[](const auto&){ return true; }));
    CHECK(!recovered->retire([](const auto&){ return false; }));
    CHECK(recovered->retire([](const auto&){ return true; }) && recovered->report().drained());
}

void pin() {
    Trial t;
    const auto out = t.pool->acquire(worker,layout).value();
    CHECK(t.pool->publish(out,readers));
    const BufferUse first{out.ref,readers.front()},second{out.ref,readers.back()};
    auto prior = t.pool->begin(first).value();
    t.arm();
    CHECK(!t.pool->begin(second));
    CHECK(t.pool->stats().device_uses==1 && t.pool->active(prior));
    CHECK(t.pool->end(prior,AccessEnd::Complete));
    CHECK(t.pool->release(first) && t.pool->release(second) && t.pool->release(out));
    CHECK(t.reopen()->report().drained());
}

void publication(bool linked) {
    Trial t;
    auto out = t.pool->acquire(worker,layout).value();
    if (linked) {
        Device device;
        GpuExec exec(*t.global,worker,"gpu",device,t.pool.get());
        Partition seq{{"v1",99,100,{8}},2,{"a"}};
        auto store = std::get<std::unique_ptr<StateStore>>(StateStore::create(exec,{{"p",seq}}));
        const auto before = store->checkpoint();
        GpuTicket ticket{t.grant,1,7,{out}};
        CHECK(exec.accept(ticket,{})==GpuStatus::Accepted);
        CHECK(exec.submit(ticket)==GpuStatus::Submitted && exec.poll(ticket)==GpuStatus::Completed);
        t.arm();
        CHECK(store->commit("p",100,99,ticket,{9},readers)==Publish::Closed);
        CHECK(!store->record("p",100) && store->checkpoint()==before);
    } else {
        t.arm();
        CHECK(!t.pool->publish(out,readers));
    }
    CHECK(t.pool->stats().holders==1 && !t.pool->inventory().front().published);
    CHECK(!t.pool->release({out.ref,readers.front()}));
    auto recovered = t.reopen();
    const auto& holds = recovered->report().holds;
    CHECK(holds.size()==1 && holds.front().use==out && !holds.front().published);
    CHECK(recovered->release(out,[](const auto&){ return true; }) && recovered->report().drained());
}
}  // namespace

int main() {
    for (auto reply : {Reply::Ok,Reply::RejectCorrection,Reply::LoseCorrection}) allocation(reply);
    lost_pin_reply();
    pin();
    publication(false);
    publication(true);
}
