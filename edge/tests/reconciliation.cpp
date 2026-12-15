#include "andormu/edge/reconciliation.hpp"
#include "check.hpp"
#include "fixtures.hpp"

using namespace andormu::edge;
using namespace andormu::edge::ipc;
namespace {
constexpr Time activation = 100;
const Graph graph{"slice",{fixtures::source("A","a",0,5,20),
                           fixtures::after("B","A","b",0,5,30)}};
const auto plan = std::get<Plan>(compile(graph));
const Slice slice{{1,2,7,41},{3,4},fingerprint(plan)};
Message receipt(std::uint64_t seq,int index) {
    const auto& slot = plan.slots().at(index);
    Progress p{slot.task.id,slot.task.lane,slot.sequence,slot.start,
               slot.start,slot.finish,CpuOutcome::Completed,{}};
    if (index) p.inputs.emplace_back("in","A");
    return {slice,Kind::Progress,seq,activation+slot.finish,0,p};
}
auto create(std::size_t limit=64) {
    return RuntimeReconciler::create(slice,graph,plan,activation,limit);
}
}  // namespace

int main() {
    CHECK(!create(0) && !create(65));
    auto stale = slice;
    ++stale.local.boot;
    auto wrong = slice;
    ++wrong.digest;
    CHECK(!RuntimeReconciler::create(wrong,graph,plan,activation));
    const auto a = receipt(3,0), b = receipt(4,1);
    const Message drained{slice,Kind::Drained,5,150}, stopped{slice,Kind::Stopped,6,160};
    const ReceiptSnapshot snapshot{slice,activation,{encode(a),encode(b)}};
    {
        auto r = create();
        CHECK(r->install(snapshot)==Status::Ok && r->accept(drained)==Status::Ok);
        CHECK(r->accept(receipt(7,0))==Status::Gap);
        CHECK(r->accept(stopped)==Status::Invalid && !r->report().stopped);
    }
    {
        auto r = create();
        CHECK(r->accept(stopped)==Status::Gap);
        CHECK(r->accept(stopped)==Status::Duplicate);
        CHECK(r->accept(drained)==Status::Gap);
        CHECK(!r->report().drained && r->next()==3);
        CHECK(r->install(snapshot)==Status::Ok);
        CHECK(r->report().stopped && r->report().drained && r->report().confirmed==6);
        CHECK(r->report().records.size()==2 && r->report().delivery_us.empty());
        CHECK(r->report().released.at("a")==1 && r->report().released.at("b")==1);
        CHECK(r->install(snapshot)==Status::Stale);
        CHECK(r->accept(a)==Status::Duplicate);
        auto changed = a;
        ++changed.sent_at;
        CHECK(r->accept(changed)==Status::Conflict);
        changed.slice = stale;
        CHECK(r->accept(changed)==Status::Stale);
    }
    {
        // R1: a snapshot at 110, followed by 112, 111 and a semantic repeat at 113.
        auto r = create();
        ReceiptSnapshot cut{slice,activation,{}};
        for (int seq=3; seq<=110; ++seq) cut.packets.push_back(encode(receipt(seq,0)));
        CHECK(r->accept(receipt(112,0))==Status::Gap);
        CHECK(r->install(cut)==Status::Gap && r->next()==111);
        CHECK(r->report().records.size()==1 && !r->report().drained);
        CHECK(r->accept(receipt(111,1))==Status::Ok && r->next()==113);
        CHECK(r->accept(receipt(113,1))==Status::Duplicate);
        CHECK(r->report().confirmed==113 && r->report().records.size()==2);
        CHECK(r->report().released.at("b")==1);
        auto conflict = receipt(114,1);
        conflict.progress->outcome = CpuOutcome::Failed;
        conflict.progress->issue = Error::CallbackFailed;
        CHECK(r->accept(conflict)==Status::Conflict && r->next()==114);
    }
    {
        auto r = create(1);
        CHECK(r->accept(a)==Status::Ok);
        CHECK(r->accept(stopped)==Status::Gap);
        auto collision = stopped;
        ++collision.sent_at;
        CHECK(r->accept(collision)==Status::Conflict);
        CHECK(r->accept(drained)==Status::Full && r->needs_snapshot());
        CHECK(r->accept(b)==Status::Full && r->next()==4);
        CHECK(r->install(snapshot)==Status::Full);
        auto full = snapshot;
        full.packets.push_back(encode(drained));
        full.packets.push_back(encode(collision));
        CHECK(r->install(full)==Status::Conflict);
        CHECK(!r->report().drained && r->report().records.size()==1);
        full.packets.back() = encode(stopped);
        CHECK(r->install(full)==Status::Ok && !r->needs_snapshot() && r->report().stopped);
    }
    {
        auto r = create();
        auto bad = snapshot;
        bad.slice = stale;
        CHECK(r->install(bad)==Status::Stale);
        bad = snapshot;
        ++bad.activation;
        CHECK(r->install(bad)==Status::Stale);
        auto invalid = b;
        invalid.progress->inputs.front().second = "other";
        bad = snapshot;
        bad.packets.back() = encode(invalid);
        CHECK(r->install(bad)==Status::Invalid && r->report().records.empty());
        CHECK(r->accept(receipt(3,1))==Status::Invalid);
        CHECK(r->accept({slice,Kind::Drained,3,150})==Status::Invalid);
        CHECK(r->accept(a)==Status::Ok);
        bad = snapshot;
        bad.packets[0].back() ^= 1;
        CHECK(r->install(bad)==Status::Conflict && r->next()==4);
        bad = snapshot;
        bad.packets.back().pop_back();
        CHECK(r->install(bad)==Status::Invalid && r->next()==4);
        CHECK(r->install(snapshot)==Status::Ok && !r->report().drained);
    }
}
