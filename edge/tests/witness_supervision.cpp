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
    Time logical = 0;
    std::optional<Time> advance;
    std::unique_ptr<GlobalScheduler> global;
    std::unique_ptr<BufferPool> pool;
    Grant grant, next;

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

        Graph g{"test",{fixtures::source("a","gpu",0,1),fixtures::source("b","gpu",1,1)}};
        global = std::get<std::unique_ptr<GlobalScheduler>>(GlobalScheduler::create(
            run,g,std::get<Plan>(compile(g)),{{"a",{worker,50}},{"b",{worker,50}}},[this]{return logical;},
            StartMode::Active,master.permit()));
        grant = global->lookup("a")->grant;
        next = global->lookup("b")->grant;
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

    void revoke() {
        channels.second.close();
        CHECK(result.get().fault==SupervisionFault::Worker);
        CHECK(master.permit()->state()==PermitState::Revoked);
    }

    bool acknowledge(const GpuJournalReceipt& receipt) {
        const bool correcting = revoke_at && receipt.revision==revoke_at+1;
        if (correcting && fault==Reply::RejectCorrection) return false;
        CHECK(ledger->acknowledge(receipt));
        if (advance) {
            logical = *advance;
            advance.reset();
        }
        if (receipt.revision==revoke_at) {
            // Hold back the ACK until the independent Master has revoked the run.
            revoke();
            return fault!=Reply::LoseOriginal;
        }
        return !correcting || fault!=Reply::LoseCorrection;
    }

    std::unique_ptr<GpuRecovery> reopen() {
        CHECK(!result.valid() && pool->sealed() && global->lane("gpu")->isolated);
        pool.reset();
        global.reset();
        auto recovered = GpuRecovery::recover(journal.path,spec,{grant,next},ledger->floor().value().revision,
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

void publication(bool linked,std::optional<Time> at_reply={},Publish expected=Publish::Closed) {
    Trial t;
    auto out = t.pool->acquire(worker,layout).value();
    const bool published = expected==Publish::Committed;
    if (linked) {
        Device device;
        GpuExec exec(*t.global,worker,"gpu",device,t.pool.get());
        Partition seq{{"v1",99,100,{8}},2,{"a"}};
        auto store = std::get<std::unique_ptr<StateStore>>(StateStore::create(exec,{{"p",seq}}));
        const auto before = store->checkpoint();
        GpuTicket ticket{t.grant,1,7,{out}};
        CHECK(exec.accept(ticket,{})==GpuStatus::Accepted);
        CHECK(exec.submit(ticket)==GpuStatus::Submitted && exec.poll(ticket)==GpuStatus::Completed);
        if (at_reply) t.advance = at_reply;
        else t.arm();
        CHECK(store->commit("p",100,99,ticket,{9},readers)==expected);
        if (published) {
            const auto* record = store->record("p",100);
            CHECK(record && record->published==at_reply);
            const auto revision = GpuRecovery::revision(*t.pool);
            CHECK(store->commit("p",100,99,ticket,{9},readers)==Publish::Duplicate);
            CHECK(revision==GpuRecovery::revision(*t.pool));
            for (const auto& reader : readers) {
                CHECK(t.pool->read({out.ref,reader}) && t.pool->release({out.ref,reader}));
            }
        } else {
            CHECK(!store->record("p",100) && store->checkpoint()==before);
            CHECK(!t.pool->read({out.ref,readers.front()}));
        }
        if (at_reply) t.revoke();
    } else {
        t.arm();
        CHECK(!t.pool->publish(out,readers));
    }
    CHECK(t.pool->stats().holders==1 && t.pool->inventory().front().published==published);
    CHECK(!t.pool->release({out.ref,readers.front()}));
    auto recovered = t.reopen();
    const auto& holds = recovered->report().holds;
    CHECK(holds.size()==1 && holds.front().use==out && holds.front().published==published);
    CHECK(recovered->release(out,[](const auto&){ return true; }) && recovered->report().drained());
}

enum class Cut { Acceptance, Intent, Submission, Completion };

void command(Cut cut) {
    Trial t(Storage::External);
    Device device;
    const auto out = t.pool->acquire(worker,layout).value();
    const auto later = t.pool->acquire(worker,layout).value();
    const GpuTicket a{t.grant,1,7,{out}},b{t.next,1,8,{later}};
    const bool pending = cut==Cut::Intent || cut==Cut::Submission;
    const auto expected = pending ? GpuStatus::Unknown :
        cut==Cut::Acceptance ? GpuStatus::Cancelled : GpuStatus::Isolated;
    const auto stage = pending ? Stage::Unknown :
        cut==Cut::Acceptance ? Stage::Cancelled : Stage::Completed;
    {
        GpuExec exec(*t.global,worker,"gpu",device,t.pool.get());
        CHECK(exec.accept(b,{})==GpuStatus::Accepted);
        if (cut==Cut::Acceptance) {
            t.arm();
            CHECK(exec.accept(a,{})==expected);
        } else {
            CHECK(exec.accept(a,{})==GpuStatus::Accepted);
            if (cut==Cut::Completion) {
                CHECK(exec.submit(a)==GpuStatus::Submitted);
                t.arm();
                CHECK(exec.poll(a)==expected);
            } else {
                t.arm(cut==Cut::Intent ? 1 : 2);
                CHECK(exec.submit(a)==expected);
            }
        }
        // No extra event-loop iteration is needed to see the revoked run.
        CHECK(exec.receipt(a)->status==expected && exec.receipt(b)->status==GpuStatus::Cancelled);
        CHECK(t.global->lookup("a")->stage==stage && t.global->lookup("b")->stage==Stage::Cancelled);
        CHECK(t.global->lane("gpu")->released==(pending ? 0u : 2u));
        CHECK(t.pool->sealed() && t.pool->stats().device_uses==unsigned(pending));
        CHECK(t.pool->stats().quarantined==unsigned(pending) && !t.pool->publish(out,readers));
        CHECK(exec.accept(a,{})==expected && exec.submit(a)==expected && exec.poll(a)==expected);
        CHECK(device.calls==unsigned(cut==Cut::Submission || cut==Cut::Completion));
        CHECK(t.pool->release(later));
        if (pending) CHECK(!t.pool->release(out));
    }
    auto recovered = t.reopen();
    const auto& r = recovered->report();
    const auto& cmd = r.commands.front();
    CHECK(cmd.observed==expected && cmd.recovered()==stage && cmd.pins.size()==1);
    CHECK(cmd.consumed.has_value()==(cut!=Cut::Acceptance));
    CHECK(cmd.completed.has_value()==(cut==Cut::Completion));
    CHECK(r.commands.back().observed==GpuStatus::Cancelled);
    CHECK(r.holds.size()==1 && r.holds.front().use==out && !r.holds.front().published);
    CHECK(r.holds.front().active==(pending ? cmd.pins.front().serial : 0));
    if (pending) {
        CHECK(!recovered->release(out,[](const auto&){ return true; }));
        CHECK(recovered->retire([](const auto&){ return true; }));
    } else CHECK(recovered->release(out,[](const auto&){ return true; }));
    CHECK(recovered->report().drained());
}
}  // namespace

int main() {
    for (auto reply : {Reply::Ok,Reply::RejectCorrection,Reply::LoseCorrection}) allocation(reply);
    lost_pin_reply();
    pin();
    publication(false);
    publication(true);
    publication(true,51,Publish::Expired);
    publication(true,50,Publish::Committed);
    publication(true,-1,Publish::Closed);
    for (auto cut : {Cut::Acceptance,Cut::Intent,Cut::Submission,Cut::Completion}) command(cut);
}
