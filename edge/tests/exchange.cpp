#include "../src/exchange.hpp"
#include "../src/wire.hpp"
#include "andormu/edge/mock.hpp"
#include "check.hpp"

#include <thread>
#include <unistd.h>

using namespace andormu::edge;
using namespace std::chrono_literals;
namespace {
const Dag graph{{"flow@1",{
    {"sensor","io",150000,0,50000,120000,"Reading",SourceClock{3,4},{}},
    {"compute","calc",150000,0,60000,145000,"Result",{},
     {{{"x","sensor","Reading"},0}}},
    {"copy","reader",150000,0,60000,145000,"Result",{},
     {{{"x","sensor","Reading"},0}}}}},
    {{"sensor","read"},{"compute","check"},{"copy","check"}},150000};
const ProcessLayout layout{"flow@1",{{"io","a"},{"calc","b"},{"reader","c"}},3,128};
enum Fault { Normal, Late, Lost, Drop, Oversize };
class Test final : public StatefulOperator {
    Fault fault;
public:
    explicit Test(Fault f) : fault(f) {}
    std::any process(const CpuCall& c) override {
        const auto time = c.slot.task.release;
        if (c.inputs.empty()) {
            if (!time && fault==Late) std::this_thread::sleep_for(70ms);
            if (!time && fault==Lost) _exit(4);
            if (!time && fault==Drop) return {};
            return MockData{{"tick",time},{"writer",getpid()}};
        }
        const auto& data = std::any_cast<const MockData&>(*c.inputs.at("x"));
        CHECK(data.at("tick")==time && data.at("writer")!=getpid());
        CHECK(c.snapshot.origin.sampled==time && c.snapshot.origin.calibration==4);
        CHECK(c.snapshot.inputs.at(0).registered>=time && c.snapshot.inputs.at(0).registered<=c.slot.start);
        return data;
    }
};

OperatorRegistry registry(Fault fault) {
    OperatorRegistry ops;
    auto factory = [fault](const PeriodicTask&){return std::make_unique<Test>(fault);};
    CHECK(!ops.add("read",{{},"Reading"},factory));
    CHECK(!ops.add("check",{{{"x","Reading"}},"Result"},factory));
    return ops;
}
void exercise(Fault fault,unsigned id) {
    auto config = layout;
    if (fault==Oversize) config.slot_bytes = 1;
    DispatchTrace trace;
    auto result = deploy(graph,registry(fault),config,{id,2,1,1},3,2s,mock_codec(),&trace);
    const auto& r = std::get<DeploymentReport>(result);
    if (fault==Lost || fault==Oversize) {
        CHECK(!r.clean_exit && r.runtime.status!=ipc::Status::Ok && trace.empty());
        return;
    }
    CHECK(r.clean_exit && r.runtime.status==ipc::Status::Ok && r.runtime.domains.size()==3);
    CHECK(trace.size()==9);
    for (const auto& [key,domain] : r.runtime.domains) {
        CHECK(domain.records.size()==3);
        for (const auto& [name,record] : domain.records) {
            const auto& phase = trace.at(name);
            CHECK(phase.decision>=record.planned && phase.retired>=phase.decision);
            CHECK(bool(phase.dispatched)==bool(record.started));
            CHECK(bool(phase.published)==(key==1 && record.outcome==CpuOutcome::Completed));
            if (phase.published) CHECK(*phase.published>=phase.retired);
            if (record.started) CHECK(*phase.dispatched<=*record.started && *record.finished<=phase.retired);
            if (name=="sensor/0" && fault==Drop) CHECK(record.outcome==CpuOutcome::Failed);
            else if (key!=1 && name.back()=='0' && fault!=Normal)
                CHECK(record.issue==Error::MissingInput && !record.started);
            else CHECK(record.outcome==CpuOutcome::Completed);
        }
    }
}

void permissions() {
    const auto codec = mock_codec();
    detail::Routes routes{{"sensor/0",{"a",{"b"},{"Reading",50000,{0,3,4}}}}};
    detail::Exchange reader(routes,layout,codec,{1,1,1,1});
    reader.restrict_to("b");
    CpuRecord r;
    r.task = "sensor/0";
    r.outcome = CpuOutcome::Completed;
    r.output = std::make_shared<const std::any>(MockData{{"tick",1}});
    r.snapshot = Snapshot{{0,3,4},{}};
    r.finished = 1;
    CHECK(!reader.publish(r,1) && !reader.view(r.task));
    detail::Exchange writer(routes,layout,codec,{2,1,1,1});
    CHECK(!writer.control_check() && !writer.receipt_trace());
    writer.audit_publications();
    *writer.control_check() = {3,4};
    r.retired = 5;
    writer.restrict_to("a");
    CHECK(writer.publish(r,1) && writer.published(r.task) && !writer.view(r.task));
    CHECK(writer.trace(r.task) && writer.trace(r.task)->checked==4 && writer.trace(r.task)->retired==5);
    CHECK(!writer.queued(r.task));
    CHECK(!writer.publish(r,1));
    detail::Rings ring{{"sensor",{"a",150000,150000,1}}};
    auto expected = routes.at(r.task).expected;
    writer.rotate(ring,{{r.task,expected}});
    // Two live generations cannot alias even if only one has been written.
    try {
        writer.prepare_next(ring,{{r.task,expected},{"sensor/1",expected}});
        CHECK(false);
    } catch (const std::runtime_error&) {}
    try {
        writer.activate_next();
        CHECK(false);
    } catch (const std::logic_error&) {}
    CHECK(writer.published(r.task));
    writer.prepare_next(ring,{{"sensor/1",expected}});
    CHECK(writer.published(r.task) && !writer.publish(r,1));
    writer.activate_next();
    r.task = "sensor/1";
    CHECK(!writer.trace(r.task));
    *writer.control_check() = {6,7};
    r.retired = 8;
    CHECK(!writer.published(r.task) && writer.publish(r,1) && !writer.view(r.task));
    CHECK(writer.trace(r.task)->checked==7 && writer.trace(r.task)->retired==8);
    r.task = "sensor/0";
    reader.rotate(ring,{{r.task,expected}});
    reader.prepare_next(ring,{{"sensor/1",expected}});
    reader.activate_next();
    r.task = "sensor/1";
    CHECK(!reader.publish(r,1));
    r.task = "sensor/0";
    reader.rotate(ring,{{r.task,expected}});
    CHECK(!reader.published(r.task));
    detail::Exchange next(routes,layout,codec,{3,1,1,1});
    next.restrict_to("b");
    CHECK(!next.view(r.task) && !next.published(r.task));

    detail::Exchange restore(routes,layout,codec,{4,1,1,1},true);
    ipc::wire::Writer w;
    const ipc::Packet payload{0,9,255};
    CHECK(!restore.append_checkpoint(w,r.task,101) && w.bytes.empty());
    ipc::wire::Writer encoded;
    encoded.blob({});
    encoded.blob(payload);
    auto truncated = encoded.bytes;
    truncated.pop_back();
    ipc::wire::Reader short_body{truncated};
    CHECK(!short_body.blob_view(0).size && short_body.valid);
    CHECK(!short_body.blob_view(payload.size()).data && !short_body.valid);
    ipc::wire::Reader limited{encoded.bytes};
    CHECK(!restore.seed(r.task,101,limited.blob_view(0)));
    CHECK(!limited.blob_view(payload.size()-1).data && !limited.valid);
    ipc::wire::Reader input{encoded.bytes};
    CHECK(input.blob(0).empty() && input.valid);
    const auto borrowed = input.blob_view(payload.size());
    CHECK(input.done() && borrowed.data==encoded.bytes.data()+16 && borrowed.size==payload.size());
    CHECK(!restore.seed(r.task,101,{nullptr,1}));
    CHECK(!restore.seed(r.task,101,{borrowed.data,layout.slot_bytes+1}));
    CHECK(restore.seed(r.task,101,borrowed) && !restore.seed(r.task,101,borrowed));
    encoded.bytes.back() = 0; // Recovery holds its own copy.
    CHECK(!restore.trace(r.task));
    CHECK(!restore.queued(r.task));
    CHECK(!restore.append_checkpoint(w,r.task,100) && w.bytes.empty());
    CHECK(restore.append_checkpoint(w,r.task,101));
    ipc::wire::Reader saved{w.bytes};
    CHECK(saved.time()==101 && saved.blob(layout.slot_bytes)==payload && saved.done());
    ipc::wire::Writer small(w.bytes.size()-1);
    CHECK(!restore.append_checkpoint(small,r.task,101) && !small.valid);
    restore.rotate(ring,{{"sensor/1",expected}});
    CHECK(!restore.append_checkpoint(w,"sensor/1",200));

    // A standby may seed only the exact carried generations, in wire
    // order. No worker or later bank rotation regains the Master's writer.
    routes.emplace("other/0",detail::Route{"c",{"b"},expected});
    ring.emplace("other",detail::Ring{"c",150000,150000,1});
    detail::Exchange hot(routes,layout,codec,{5,1,1,1});
    const detail::Outputs required{{"sensor/1",expected},{"other/0",expected}};
    hot.rotate(ring,required);
    CHECK(!hot.seal_restore() && !hot.prepare_restore({{"sensor/0",expected}}));
    auto changed = expected;
    ++changed.stamp.calibration;
    CHECK(!hot.prepare_restore({{"sensor/1",changed}}));
    CHECK(hot.prepare_restore({{"sensor/1",expected}}) && !hot.prepare_restore({}));
    CHECK(!hot.seed("other/0",101,borrowed) && !hot.seal_restore());
    try { hot.prepare_next(ring,required); CHECK(false); } catch (const std::logic_error&) {}
    try { hot.restrict_to("a"); CHECK(false); } catch (const std::logic_error&) {}
    r.task = "sensor/1";
    CHECK(!hot.publish(r,1) && !hot.seed(r.task,101,{nullptr,1}));
    CHECK(hot.seed(r.task,101,borrowed) && !hot.seed(r.task,101,borrowed));
    CHECK(hot.seal_restore() && !hot.seal_restore() && hot.published(r.task)==101);
    hot.rotate(ring,{{"sensor/2",expected},{"other/1",expected}});
    for (const auto* name : {"sensor/2","other/1"}) {
        r.task = name;
        CHECK(!hot.publish(r,1) && !hot.seed(name,102,borrowed));
    }
    detail::Exchange ordered(routes,layout,codec,{7,1,1,1});
    ordered.rotate(ring,required);
    CHECK(ordered.prepare_restore(required) && !ordered.seed("sensor/1",101,borrowed));
    CHECK(ordered.seed("other/0",101,borrowed) && !ordered.seal_restore());
    CHECK(!ordered.seed("other/0",101,borrowed) && ordered.seed("sensor/1",101,borrowed));
    CHECK(ordered.seal_restore() && ordered.published("other/0")==101);
    detail::Exchange empty(routes,layout,codec,{6,1,1,1});
    empty.rotate(ring,required);
    CHECK(empty.prepare_restore({}) && empty.seal_restore());
    CHECK(!empty.seed("sensor/1",101,borrowed));
}
}  // namespace
int main() {
    permissions();
    auto ops = registry(Normal);
    RunId run{5,1,1,1};
    CHECK(failed(deploy(graph,ops,layout,run,4,2s,mock_codec()),Error::Capacity));
    CHECK(failed(deploy(graph,ops,layout,run,3),Error::InvalidProgram));
    exercise(Normal,6);
    exercise(Drop,7);
    exercise(Late,8);
    exercise(Oversize,9);
    exercise(Lost,10);
    exercise(Normal,11);
}
