#include "andormu/edge/gpu.hpp"
#include "check.hpp"
#include "fixtures.hpp"

using namespace andormu::edge;
using namespace fixtures;
using S = GpuStatus;

namespace {
constexpr Owner owner{5,6};
struct Device : GpuBackend {
    int calls = 0, queries = 0;
    bool recorded = true, throws = false;
    DeviceSignal signal = DeviceSignal::Pending;
    std::optional<GpuTicket> active;
    bool supports_pool(const BufferPool&) const override { return true; }
    bool supports(const std::string& id) const override { return id!="missing"; }
    bool enqueue(const GpuTicket& ticket,const Snapshot&) override {
        CHECK(!active);
        ++calls;
        active = ticket;
        if (throws) throw 1;
        return recorded;
    }
    DeviceSignal query(const GpuTicket& ticket) override {
        CHECK(recorded && active && *active==ticket);
        ++queries;
        if (signal==DeviceSignal::Complete || signal==DeviceSignal::FailedAndDrained)
            active.reset();
        return signal;
    }
};
using Authority = std::unique_ptr<GlobalScheduler>;
struct Fixture {
    Time now = 0;
    Device device;
    Authority scheduler;
    GpuExec gpu;
    GpuTicket a,b;
    Fixture() : scheduler(admit()), gpu(*scheduler,owner,"gpu",device),
                a{scheduler->lookup("A")->grant,1,17}, b{scheduler->lookup("B")->grant,1,18} {}
    Authority admit() {
        auto first = source("A","gpu",0,8,17);
        first.release = 3;
        auto second = after("B","A","gpu",1,5,40);
        second.release = 20;
        Graph g{"v1",{first,second}};
        return std::get<Authority>(GlobalScheduler::create({11,12,7,41},g,
            std::get<Plan>(compile(g)),{{"A",{owner,10}},{"B",{owner,40}}},[this]{return now;}));
    }
    void accept() {
        now = 8;
        CHECK(gpu.accept(a,{})==S::Accepted);
        CHECK(gpu.poll(a)==S::Accepted && device.queries==0);
    }
};
}  // namespace

int main() {
    {
        Graph g{"chain",{source("sensor","cpu",0,2),after("infer","sensor","gpu",0,3)}};
        g.tasks.back().end_to_end_us = 7;
        Time at = 2;
        auto global = std::get<Authority>(GlobalScheduler::create({11,12,7,41},g,
            std::get<Plan>(compile(g)),{{"infer",{owner,10}}},[&]{return at;}));
        Device device;
        GpuExec exec(*global,owner,"gpu",device);
        GpuTicket ticket{global->lookup("infer")->grant,1,1};
        CHECK(ticket.grant.latest==4);
        CHECK(exec.accept(ticket,{{"in","sensor",2,{1,1,1}}})==S::Invalid);
        CHECK(exec.accept(ticket,{{"in","sensor",2,{0,1,1}}})==S::Accepted);
        CHECK(exec.submit(ticket)==S::Submitted);
        at = 8;
        device.signal = DeviceSignal::Complete;
        CHECK(exec.poll(ticket)==S::Late);
    }
    // F2: seal the whole old lane and publication path. A different lane stays live.
    {
        Graph graph{"seal",{source("Z","gpu",0,2),source("A","gpu",1,2),
                            source("B","gpu",2,2),source("C","cpu",0,1)}};
        const RunId run{11,12,7,41};
        auto global = std::get<Authority>(GlobalScheduler::create(run,graph,
            std::get<Plan>(compile(graph)),{{"Z",{owner,50}},{"A",{owner,50}},
                                            {"B",{owner,50}},{"C",{owner,50}}},[]{return 0;}));
        Device device;
        auto pool = std::get<std::unique_ptr<BufferPool>>(
            BufferPool::create({{run,1,1},4,64,1}));
        GpuExec gpu(*global,owner,"gpu",device,pool.get());
        const Layout layout{Element::I32,1,1,4};
        const auto z = pool->acquire(owner,layout).value();
        const auto a = pool->acquire(owner,layout).value();
        const auto prior = pool->acquire(owner,layout).value();
        GpuTicket running{global->lookup("Z")->grant,1,1,{z}};
        GpuTicket queued{global->lookup("A")->grant,1,2,{a}};
        CHECK(gpu.accept(running,{})==S::Accepted && gpu.accept(queued,{})==S::Accepted);
        CHECK(gpu.submit(running)==S::Submitted && gpu.seal() && gpu.seal());
        auto report = global->inventory("gpu").value();
        CHECK(report.state.isolated && !report.state.released && report.reservations.size()==3);
        CHECK(report.reservations[0].stage==Stage::Submitted);
        CHECK(report.reservations[1].stage==Stage::Cancelled);
        CHECK(report.reservations[2].stage==Stage::Cancelled);
        CHECK(gpu.submit(queued)==S::Cancelled && device.calls==1);
        CHECK(global->consume(global->lookup("C")->grant)==Decision::Started);
        auto held = pool->inventory();
        CHECK(held.size()==3 && held[0].use==z && held[0].active && !held[0].lost);
        CHECK(!held[1].active && !held[2].published && pool->sealed());
        CHECK(!pool->publish(prior,{{owner,1}}) && !pool->write(prior) && !pool->begin(prior));
        CHECK(!pool->release(z) && pool->release(a) && pool->release(prior));
        device.signal = DeviceSignal::Complete;
        CHECK(gpu.poll(running)==S::Isolated && global->lane("gpu")->released==3);
        CHECK(!pool->publish(z,{{owner,1}}) && pool->release(z));
        CHECK(pool->inventory().empty() && !pool->stats().available && !pool->acquire(owner,layout));
    }
    // Teardown can close an unused grant, including a concurrent cancellation.
    // An unobserved device completion must instead leave the lane isolated.
    for (int mode=0; mode<3; ++mode) {
        Fixture f;
        auto pool = std::get<std::unique_ptr<BufferPool>>(
            BufferPool::create({{{11,12,7,41},1,1},1,64,1},Storage::External));
        auto writer = pool->acquire(owner,{Element::I32,1,1,4}).value();
        f.a.buffers = {writer};
        {
            GpuExec gpu(*f.scheduler,owner,"gpu",f.device,pool.get());
            CHECK(gpu.accept(f.a,{})==S::Accepted);
            if (mode==1) CHECK(f.scheduler->cancel(f.a.grant));
            if (mode==2) {
                f.now = 8;
                CHECK(gpu.submit(f.a)==S::Submitted);
            }
        }
        if (mode==2) {
            CHECK(f.scheduler->lookup("A")->stage==Stage::Unknown);
            CHECK(f.scheduler->lane("gpu")->isolated && !pool->release(writer));
            CHECK(pool->stats().quarantined==1 && pool->stats().device_uses==1);
        } else {
            CHECK(f.scheduler->cancelled(f.a.grant));
            CHECK(!pool->stats().device_uses && !pool->publish(writer,{{owner,1}}));
            CHECK(pool->release(writer));
        }
    }
    for (int mode=0; mode<5; ++mode) {
        auto pool = std::get<std::unique_ptr<BufferPool>>(
            BufferPool::create({{{11,12,7,41},1,1},2,64,1}));
        Fixture f;
        GpuExec gpu(*f.scheduler,owner,"gpu",f.device,pool.get());
        auto writer = pool->acquire(owner,{Element::I32,1,2,8}).value();
        f.a.buffers = {writer};
        f.now = 8;
        CHECK(gpu.accept(f.a,{})==S::Accepted && !pool->release(writer));
        auto conflict = f.a;
        conflict.buffers.clear();
        CHECK(gpu.accept(conflict,{})==S::Conflict);
        if (mode==0) {
            CHECK(gpu.cancel(f.a)==S::Cancelled);
        } else if (mode==1) {
            f.now = 10;
            CHECK(gpu.submit(f.a)==S::Expired);
        } else if (mode==2) {
            f.device.recorded = false;
            CHECK(gpu.submit(f.a)==S::Unknown);
            CHECK(pool->stats().quarantined==1 && !pool->release(writer));
            CHECK(pool->recover(writer,true,true));
            continue;
        } else {
            CHECK(gpu.submit(f.a)==S::Submitted && gpu.poll(f.a)==S::Submitted);
            CHECK(!pool->publish(writer,{{owner,2}}));
            f.now = mode==3 ? 18 : 16;
            f.device.signal = DeviceSignal::Complete;
            CHECK(gpu.poll(f.a)==(mode==3 ? S::Late : S::Completed));
            if (mode==4) {
                auto wrong = *pool->acquire(owner,writer.ref.layout);
                CHECK(pool->publish(wrong,{{owner,2}}) && pool->publish(writer,{{owner,2}}));
                f.b.buffers = {{wrong.ref,{owner,2}}};
                CHECK(gpu.accept(f.b,{{"in","A",16,{0,1,1}}})==S::Invalid);
                CHECK(pool->release(f.b.buffers[0]) && pool->release(wrong));
                f.b.buffers = {{writer.ref,{owner,2}}};
                CHECK(gpu.accept(f.b,{{"in","A",16,{0,1,1}}})==S::Accepted);
                pool->disconnect(owner);
                CHECK(gpu.submit(f.b)==S::Isolated && f.device.calls==1);
                CHECK(pool->recover(f.b.buffers[0],true,true) && pool->recover(writer,true,true));
                continue;
            }
        }
        CHECK(!pool->publish(writer,{{owner,2}}) && pool->release(writer));
    }
    {
        Fixture f;
        auto stale = f.a;
        ++stale.grant.owner.boot;
        CHECK(f.gpu.accept(stale,{})==S::Invalid);
        CHECK(f.gpu.accept(f.a,{})==S::Accepted);
        CHECK(f.gpu.submit(f.a)==S::Early);
        f.accept();
        auto conflict = f.a;
        ++conflict.dispatch;
        CHECK(f.gpu.accept(conflict,{})==S::Conflict);
        f.now = 9;
        CHECK(f.gpu.submit(f.a)==S::Submitted && f.gpu.submit(f.a)==S::Submitted);
        CHECK(f.gpu.cancel(f.a)==S::Submitted);
        f.now = 10;
        CHECK(f.gpu.poll(stale)==S::Invalid && f.device.queries==0);
        CHECK(f.gpu.poll(f.a)==S::Submitted && f.scheduler->lane("gpu")->released==0);
        f.device.signal = DeviceSignal::Complete;
        f.now = 17;
        CHECK(f.gpu.poll(f.a)==S::Completed && f.gpu.poll(f.a)==S::Completed);
        CHECK(f.device.queries==2 && f.device.calls==1);
        const auto r = f.gpu.receipt(f.a);
        CHECK(r && r->consumed==9 && r->completed==17 && !r->overrun);
        CHECK(f.gpu.accept(f.b,{})==S::Invalid);
        CHECK(f.gpu.accept(f.b,{{"in","A",16,{0,1,1}}})==S::Invalid);
        CHECK(f.gpu.accept(f.b,{{"in","A",17,{0,2,1}}})==S::Invalid);
        Arrival in{"in","A",17,{0,1,1}};
        conflict = f.b;
        conflict.dispatch = f.a.dispatch;
        CHECK(f.gpu.accept(conflict,{in})==S::Conflict);
        CHECK(f.gpu.accept(f.b,{in})==S::Accepted);
        ++in.registered;
        CHECK(f.gpu.accept(f.b,{in})==S::Conflict);
        f.now = 20;
        CHECK(f.gpu.submit(f.b)==S::Submitted);
        CHECK(f.gpu.poll(f.a)==S::Completed && f.scheduler->lane("gpu")->released==1);
        f.device.signal = DeviceSignal::FailedAndDrained;
        CHECK(f.gpu.poll(f.b)==S::Failed && f.scheduler->lane("gpu")->released==2);
    }
    {
        Fixture f;
        f.accept();
        f.now = 10;
        CHECK(f.gpu.submit(f.a)==S::Expired && f.device.calls==0);
        CHECK(f.scheduler->lane("gpu")->released==1);
    }
    {
        Fixture f;
        f.accept();
        CHECK(f.gpu.cancel(f.a)==S::Cancelled && f.gpu.submit(f.a)==S::Cancelled);
        CHECK(f.device.calls==0);
    }
    for (int fault=0; fault<3; ++fault) {
        Fixture f;
        f.accept();
        f.device.recorded = fault!=0;
        f.device.throws = fault==1;
        f.device.signal = DeviceSignal::Unknown;
        if (fault==2) CHECK(f.gpu.submit(f.a)==S::Submitted);
        else CHECK(f.gpu.submit(f.a)==S::Unknown);
        CHECK(f.gpu.poll(f.a)==S::Unknown && f.gpu.submit(f.a)==S::Unknown);
        CHECK(f.device.calls==1 && f.device.queries==(fault==2 ? 1 : 0));
        CHECK(f.scheduler->lane("gpu")->isolated && !f.scheduler->lane("gpu")->released);
        CHECK(f.scheduler->lookup("A")->stage==Stage::Unknown);
        CHECK(f.scheduler->consume(f.b.grant)==Decision::Isolated);
    }
    for (bool isolate : {false,true}) {
        Fixture f;
        f.accept();
        CHECK(f.gpu.submit(f.a)==S::Submitted);
        if (isolate) CHECK(f.scheduler->isolate("gpu"));
        f.device.signal = DeviceSignal::Complete;
        f.now = 23;
        CHECK(f.gpu.poll(f.a)==(isolate ? S::Isolated : S::Late));
        CHECK(f.gpu.receipt(f.a)->overrun && f.scheduler->lane("gpu")->released==1);
    }
}
