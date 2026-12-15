#include "andormu/edge/state.hpp"
#include "fixtures.hpp"
#include "check.hpp"

using namespace andormu::edge;
namespace {
constexpr RunId run{11,12,7,41};
constexpr Owner owner{2,5};
constexpr Layout layout{Element::U8,1,8,8};
constexpr Reader reader{{3,4},1};
struct Device : GpuBackend {
    bool supports(const std::string&) const override { return true; }
    bool supports_pool(const BufferPool&) const override { return true; }
    bool enqueue(const GpuTicket&,const Snapshot&) override { return true; }
    DeviceSignal query(const GpuTicket&) override { return DeviceSignal::Complete; }
};
}  // namespace

int main() {
    // Standby can load a plan and initial state, but cannot exercise either gate.
    {
        Graph g{"standby",{fixtures::source("s","gpu",0,1)}};
        auto global = std::get<std::unique_ptr<GlobalScheduler>>(GlobalScheduler::create(
            run,g,std::get<Plan>(compile(g)),{{"s",{owner,50}}},[]{return 0;},StartMode::Standby));
        auto pool = std::get<std::unique_ptr<BufferPool>>(BufferPool::create(
            {{run,1,1},1,64,1},Storage::Host,StartMode::Standby));
        Device device;
        GpuExec gpu(*global,owner,"gpu",device,pool.get());
        auto store = std::get<std::unique_ptr<StateStore>>(StateStore::create(gpu,{}));
        const auto grant = global->lookup("s")->grant;
        CHECK(!pool->acquire(owner,layout) && pool->stats().available==0);
        CHECK(gpu.accept({grant,1,1},{})==GpuStatus::Blocked);
        CHECK(global->consume(grant)==Decision::Blocked);
        CHECK(global->inventory("gpu")->state.standby);
        CHECK(global->lookup("s")->stage==Stage::Granted);
    }
    for (int fault=0; fault<4; ++fault) {
        Time now = 0;
        Graph graph{"seq",{fixtures::source("a","gpu",0,2,8),fixtures::source("b","gpu",1,2,20)}};
        graph.tasks[1].release = 10;
        auto global = std::get<std::unique_ptr<GlobalScheduler>>(GlobalScheduler::create(
            run,graph,std::get<Plan>(compile(graph)),{{"a",{owner,8}},{"b",{owner,20}}},[&]{return now;}));
        auto pool = std::get<std::unique_ptr<BufferPool>>(BufferPool::create({{run,1,1},2,64,1}));
        Device device;
        GpuExec gpu(*global,owner,"gpu",device,pool.get());
        Partition seq{{"v1",99,100,{8}},2,{"a","b"}};
        CHECK(failed(StateStore::create(gpu,{{"p",seq},{"q",seq}}),Error::InvalidProgram));
        auto bad = seq;
        bad.initial.version = UINT64_MAX;
        CHECK(failed(StateStore::create(gpu,{{"p",bad}}),Error::InvalidBoundary));
        bad = seq;
        bad.writers = {"b","a"};
        CHECK(failed(StateStore::create(gpu,{{"p",bad}}),Error::InvalidProgram));
        auto store = std::get<std::unique_ptr<StateStore>>(StateStore::create(gpu,{{"p",seq}}));
        CHECK(failed(StateStore::create(gpu,{}),Error::InvalidProgram));
        const auto original = store->checkpoint();
        GpuTicket a{global->lookup("a")->grant,1,17};
        CHECK(gpu.accept(a,{})==GpuStatus::Invalid);
        const auto out = pool->acquire(owner,layout).value();
        a.buffers = {out};
        GpuTicket b{global->lookup("b")->grant,1,18,{pool->acquire(owner,layout).value()}};
        CHECK(gpu.accept(a,{})==GpuStatus::Accepted && gpu.submit(a)==GpuStatus::Submitted);
        CHECK(store->commit("p",100,99,a,{9},{reader})==Publish::Invalid);
        now = 2;
        CHECK(gpu.poll(a)==GpuStatus::Completed);
        CHECK(!pool->publish(out,{reader}) && !pool->write(out) && !pool->begin(out));
        CHECK(gpu.accept(b,{})==GpuStatus::Blocked);
        auto stale = a;
        ++stale.attempt;
        CHECK(store->commit("p",100,99,stale,{9},{reader})==Publish::Invalid);
        CHECK(store->commit("p",100,98,a,{9},{reader})==Publish::Conflict);
        CHECK(store->commit("p",101,99,a,{9},{reader})==Publish::Conflict);
        CHECK(store->commit("p",100,99,a,{9},{reader,reader})==Publish::Invalid);
        CHECK(store->commit("p",100,99,a,{1,2,3},{reader})==Publish::Invalid);
        const BufferUse read{out.ref,reader};
        CHECK(store->checkpoint()==original && !store->record("p",100) && !pool->read(read));
        if (fault) {
            if (fault==1) now = 9;
            if (fault==2) CHECK(gpu.seal());
            if (fault==3) now = 1;
            const auto expected = fault==1 ? Publish::Expired : Publish::Closed;
            CHECK(store->commit("p",100,99,a,{9},{reader})==expected);
            CHECK(store->checkpoint()==original && !pool->read(read) && pool->release(out));
            continue;
        }
        now = 8;
        CHECK(store->commit("p",100,99,a,{9},{reader})==Publish::Committed);
        const auto* record = store->record("p",100);
        CHECK(record && record->published==8 && record->value.version==100);
        CHECK(pool->read(read) && pool->release(read) && pool->release(out));
        CHECK(gpu.accept(b,{})==GpuStatus::Accepted);
        now = 10;
        CHECK(gpu.submit(b)==GpuStatus::Submitted && gpu.poll(b)==GpuStatus::Completed);
        CHECK(store->commit("p",101,100,b,{10},{reader})==Publish::Committed);
        CHECK(store->commit("p",100,99,a,{9},{reader})==Publish::Duplicate);
        CHECK(store->commit("p",100,99,a,{10},{reader})==Publish::Conflict);
        CHECK(store->commit("p",100,99,stale,{9},{reader})==Publish::Conflict);
        CHECK(store->record("p",100)==record && !store->record("p",99));
        const StateValue latest{"v1",101,102,{10}};
        CHECK(store->checkpoint().at("p")==latest && pool->stats().holders==2);
        CHECK(pool->release(b.buffers.back()) && pool->release({b.buffers.back().ref,reader}));
    }
}
