#include "andormu/edge/cpu.hpp"
#include "check.hpp"
#include "fixtures.hpp"
#include "../src/cpu_wait.hpp"

#include <atomic>
#include <future>
#include <limits>
#include <thread>

using namespace andormu::edge;
using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;

namespace {
void simultaneous(unsigned width,Time lead,std::optional<AdaptiveWait> wait = {}) {
    Graph graph{"groups",{}};
    graph.cpu.adaptive_wait = wait;
    CpuProgram program;
    program.wake_ahead_us = lead;
    std::atomic<unsigned> calls{0};
    std::promise<void> entered;
    auto barrier = entered.get_future().share();
    for (unsigned i=0; i<width; ++i) {
        const auto lane = std::to_string(i);
        program.cpu_lanes.insert(lane);
        auto first = fixtures::source("a"+lane,lane,0,40000,90000);
        first.release = 10000;
        auto second = fixtures::after("b"+lane,first.id,lane,1,50000,200000);
        second.release = 100000;
        graph.tasks.push_back(first);
        graph.tasks.push_back(second);
        program.callbacks[first.id] = [&,i](const CpuCall& call) {
            CHECK(call.epoch && Clock::now()>=*call.epoch+10ms && i!=0);
            if (++calls==width-1) entered.set_value();
            CHECK(barrier.wait_for(2s)==std::future_status::ready);
            return i;
        };
        program.callbacks[second.id] = [&,i](const CpuCall& call) {
            CHECK(call.epoch && Clock::now()>=*call.epoch+100ms && i!=0);
            CHECK(std::any_cast<unsigned>(*call.inputs.at("in"))==i);
            ++calls;
            return i;
        };
    }
    LocalScheduler scheduler(graph,std::get<Plan>(compile(graph)),program);
    CHECK(scheduler.cancel("a0"));
    const auto result = std::get<CpuReport>(scheduler.run());
    const auto& stats = result.waiting;
    CHECK(stats.increases+stats.decreases<=stats.samples);
    if (wait) {
        if (const auto& worker = wait->worker_lead) {
            CHECK(stats.worker_min_us>=worker->min_us && stats.worker_max_us==worker->max_us);
            CHECK(stats.dispatcher_min_us>=wait->min_us && stats.dispatcher_max_us==wait->max_us);
            CHECK(stats.min_lead_us==std::min(stats.worker_min_us,stats.dispatcher_min_us));
            CHECK(stats.max_lead_us==std::max(stats.worker_max_us,stats.dispatcher_max_us));
        } else CHECK(stats.min_lead_us>=wait->min_us && stats.max_lead_us<=wait->max_us);
        if (!wait->max_polling_workers) CHECK(!stats.worker_polls && !stats.worker_fallbacks);
    } else CHECK(!stats.samples && !stats.max_lead_us && !stats.worker_polls);
    CHECK(result.records.size()==width*2 && calls==2*(width-1));
    CHECK(result.receipts.inline_retired==2*(width-1));
    const bool sampling = wait && wait->pressure;
    CHECK(result.pressure.samples==(sampling ? result.receipts.inline_retired : 0));
    std::vector<bool> seen(result.pressure.samples+1);
    if (!wait || wait->max_polling_workers)
        CHECK(result.receipts.scheduler_syncs<=1);
    Time last = 0;
    for (const auto& r : result.records) {
        CHECK(bool(r.pressure_order)==(sampling && r.dispatched));
        CHECK(r.pressure_order<seen.size() && !seen[r.pressure_order]);
        if (r.pressure_order) seen[r.pressure_order] = true;
        CHECK(r.decision>=r.planned && r.decision>=last && r.sequence==r.released);
        last = r.decision;
        if (r.task=="a0") CHECK(r.outcome==CpuOutcome::Cancelled && !r.dispatched);
        else if (r.task=="b0") CHECK(!r.started && r.issue->code==Error::MissingInput);
        else CHECK(r.outcome==CpuOutcome::Completed && r.started && *r.started>=r.planned);
    }
}

// A worker can request stop before the last wake syscall of its own batch.
// All eight claims are irrevocable. A delayed wake must never authorize a
// later command on a reused mailbox.
void stop_from_batch(std::optional<AdaptiveWait> wait) {
    Graph g{"stop-from-batch",{}};
    g.cpu.adaptive_wait = wait;
    CpuProgram p;
    LocalScheduler* scheduler = nullptr;
    std::atomic<unsigned> calls{0};
    for (unsigned i=0; i<8; ++i) {
        const auto lane = std::to_string(i);
        auto first = fixtures::source("a"+lane,lane,0,200000,500000);
        first.release = 20000;
        auto later = fixtures::source("b"+lane,lane,1,200000,2000000);
        later.release = 1000000;
        g.tasks.push_back(first);
        g.tasks.push_back(later);
        p.cpu_lanes.insert(lane);
        p.callbacks[first.id] = [&,i](const CpuCall&) {
            if (++calls==1) scheduler->request_stop();
            return i;
        };
        p.callbacks[later.id] = [](const CpuCall&){ CHECK(false); return 0; };
    }
    LocalScheduler engine(g,std::get<Plan>(compile(g)),p);
    scheduler = &engine;
    const auto report = std::get<CpuReport>(engine.run());
    CHECK(calls==8 && report.records.size()==16);
    for (const auto& r : report.records) {
        if (r.sequence==1) {
            CHECK(r.dispatched && r.started && r.finished && r.retired>=*r.finished);
            CHECK(r.outcome==CpuOutcome::Completed && r.output);
            CHECK(std::to_string(std::any_cast<unsigned>(*r.output))==r.lane);
        } else {
            CHECK(!r.dispatched && !r.started && r.outcome==CpuOutcome::Cancelled);
        }
    }
}

void stop_waiters(std::optional<AdaptiveWait> wait = {}) {
    Graph g{"stop",{fixtures::source("a","A",0,10000,70000000),
                    fixtures::source("b","B",0,10000,70000000)}};
    g.tasks[0].release = g.tasks[1].release = 65000000;
    g.cpu.adaptive_wait = wait;
    CpuProgram p;
    p.cpu_lanes = {"A","B"};
    p.callbacks["a"] = p.callbacks["b"] = [](const CpuCall&){CHECK(false); return 0;};
    LocalScheduler scheduler(g,std::get<Plan>(compile(g)),p);
    std::promise<void> armed;
    CpuHooks hooks;
    hooks.arm = [&]{armed.set_value(); return Clock::now();};
    auto run = std::async(std::launch::async,[&]{return scheduler.run(hooks);});
    CHECK(armed.get_future().wait_for(2s)==std::future_status::ready);
    scheduler.request_stop();
    CHECK(run.wait_for(2s)==std::future_status::ready);
    const auto report = std::get<CpuReport>(run.get());
    for (const auto& r : report.records) CHECK(!r.dispatched && r.outcome==CpuOutcome::Cancelled);
}

void revoke(std::optional<AdaptiveWait> wait = {}) {
    Graph g{"lease",{fixtures::source("a","A",0,50000,100000),
                     fixtures::source("b","B",0,50000,100000)}};
    g.cpu.adaptive_wait = wait;
    CpuProgram p;
    p.cpu_lanes = {"A","B"};
    p.callbacks["a"] = [](const CpuCall&){return 1;};
    p.callbacks["b"] = [](const CpuCall&){CHECK(false); return 0;};
    unsigned checks = 0;
    LocalScheduler scheduler(g,std::get<Plan>(compile(g)),p);
    CpuHooks hooks;
    hooks.supervise = [&]() -> std::optional<Clock::time_point> {
        if (++checks==1) return Clock::now()+1s;
        // The hook must be outside the dispatcher lock. Even if the first
        // receipt raced this check, the first handoff is no longer revocable.
        CHECK(!scheduler.cancel("a"));
        return {};
    };
    const auto r = std::get<CpuReport>(scheduler.run(hooks));
    CHECK(checks==2);
    CHECK(r.supervision_stopped && r.records[0].outcome==CpuOutcome::Completed);
    CHECK(r.records[1].outcome==CpuOutcome::Cancelled && !r.records[1].dispatched);
}

void completion_burst(bool observed) {
    Graph g{"drain",{}};
    CpuProgram p;
    std::promise<void> ready, finish;
    auto barrier = ready.get_future().share();
    auto last = finish.get_future();
    std::atomic<unsigned> entered{0};
    for (unsigned i=0; i<8; ++i) {
        const auto id = std::to_string(i);
        g.tasks.push_back(fixtures::source(id,id,0,2000000,3000000));
        p.cpu_lanes.insert(id);
        p.callbacks[id] = [&,i](const CpuCall&) -> std::any {
            if (++entered==8) ready.set_value();
            CHECK(barrier.wait_for(2s)==std::future_status::ready);
            if (i==7) CHECK(last.wait_for(2s)==std::future_status::ready);
            if (i==3) return {};
            return i;
        };
    }
    LocalScheduler scheduler(g,std::get<Plan>(compile(g)),p);
    std::set<std::string> notified;
    auto run = std::async(std::launch::async,[&] {
        const auto dispatcher = std::this_thread::get_id();
        CpuHooks hooks;
        if (observed) hooks.terminal = [&](const CpuRecord& r) {
            CHECK(std::this_thread::get_id()==dispatcher);
            CHECK(notified.insert(r.task).second);
            return true;
        };
        return scheduler.run(hooks);
    });
    // The first seven join the terminal set while the eighth still owns
    // its lane. Stop cannot revoke that final handoff or lose the drain wake.
    for (unsigned i=0; i<7; ++i) CHECK(scheduler.wait_terminal(std::to_string(i),2s));
    CHECK(!scheduler.wait_terminal("7",0ms) && !scheduler.cancel("7"));
    scheduler.request_stop();
    finish.set_value();
    CHECK(run.wait_for(2s)==std::future_status::ready);
    const auto result = std::get<CpuReport>(run.get());
    CHECK(result.records.size()==8 && notified.size()==(observed ? 8u : 0u));
    CHECK(result.receipts.inline_retired==(observed ? 0u : 8u));
    if (observed) CHECK(result.receipts.scheduler_syncs==8);
    for (const auto& r : result.records) {
        CHECK(r.started && r.finished && r.retired>=*r.finished && r.released==1);
        if (r.task=="3") CHECK(r.outcome==CpuOutcome::Failed && !r.output);
        else CHECK(r.outcome==CpuOutcome::Completed &&
                   std::to_string(std::any_cast<unsigned>(*r.output))==r.task);
    }
}

// Wait on an intermediate terminal while the dispatcher has a distant
// timer. The final drain cannot supply the notification for these waiters.
void terminal_waiters() {
    Graph g{"waiters",{fixtures::source("a","L",0,150000,500000),
                        fixtures::source("b","R",0,150000,65000000)}};
    g.tasks[0].release = 20000;
    g.tasks[1].release = 60000000;
    CpuProgram p;
    p.cpu_lanes = {"L","R"};
    p.callbacks["a"] = [](const CpuCall&){return 7;};
    p.callbacks["b"] = [](const CpuCall&){CHECK(false); return 0;};
    LocalScheduler scheduler(g,std::get<Plan>(compile(g)),p);
    CHECK(!scheduler.wait_terminal("a",0ms));
    std::array<std::future<bool>,4> waiting;
    for (auto& waiter : waiting)
        waiter = std::async(std::launch::async,[&]{return scheduler.wait_terminal("a",2s);});
    auto result = std::async(std::launch::async,[&]{return scheduler.run();});
    for (auto& waiter : waiting) {
        CHECK(waiter.wait_for(1s)==std::future_status::ready);
        CHECK(waiter.get());
    }
    CHECK(!scheduler.cancel("a"));
    scheduler.request_stop();
    CHECK(result.wait_for(2s)==std::future_status::ready);
    const auto report = std::get<CpuReport>(result.get());
    CHECK(report.receipts.inline_retired==1 && report.receipts.scheduler_syncs<=1);
    CHECK(report.records[0].output && report.records[1].outcome==CpuOutcome::Cancelled);
}

void staggered(std::optional<AdaptiveWait> wait = {}) {
    Graph g{"staggered",{fixtures::source("cold","L",0,5000,10000),
                         fixtures::source("source","R",0,50000,130000),
                         fixtures::after("sink","source","L",1,50000,230000)}};
    g.tasks[1].release = 50000;
    g.tasks[2].release = 150000;
    CpuProgram p;
    g.cpu.adaptive_wait = wait;
    if (!wait) p.wake_ahead_us = 500;
    p.cpu_lanes = {"L","R"};
    std::atomic<int> calls{0};
    p.callbacks["cold"] = [](const CpuCall&){ CHECK(false); return 0; };
    p.callbacks["source"] = [&](const CpuCall& call) {
        CHECK(call.epoch && Clock::now()>=*call.epoch+50ms);
        CHECK(++calls==1);
        return 41;
    };
    p.callbacks["sink"] = [&](const CpuCall& call) {
        CHECK(call.epoch && Clock::now()>=*call.epoch+150ms);
        CHECK(++calls==2);
        return std::any_cast<int>(*call.inputs.at("in"))+1;
    };
    CpuHooks hooks;
    // Simulate a late activation. The expired release cannot authorize
    // execution or prevent either later singleton from making progress.
    hooks.arm = [] {return Clock::now()-20ms;};
    auto result = std::get<CpuReport>(LocalScheduler(g,std::get<Plan>(compile(g)),p).run(hooks));
    CHECK(calls==2 && result.records.size()==3);
    CHECK(!result.records[0].dispatched && result.records[0].issue->code==Error::MissedSlot);
    if (wait && wait->pressure) {
        CHECK(result.records[0].pressure_order==1 && result.pressure.samples==3);
        CHECK(result.pressure.late>=1 && result.records[2].pressure_order==3);
    }
    CHECK(result.records[1].outcome==CpuOutcome::Completed);
    CHECK(result.records[2].released==2 && result.records[2].outcome==CpuOutcome::Completed);
    CHECK(std::any_cast<int>(*result.records[2].output)==42);
}

void supervised_activation(bool permit) {
    Graph g{"activation",{fixtures::source("first","L",0,40000,90000),
                          fixtures::source("second","R",0,40000,90000)}};
    g.cpu.adaptive_wait = AdaptiveWait{500,500,1};
    CpuProgram p;
    p.cpu_lanes = {"L","R"};
    std::atomic<int> calls{0};
    Clock::time_point epoch;
    for (const auto& t : g.tasks) p.callbacks[t.id] = [&](const CpuCall& c) {
        CHECK(permit && c.epoch && *c.epoch==epoch && Clock::now()>=epoch);
        ++calls;
        return 1;
    };
    CpuHooks hooks;
    hooks.arm = [&]{ epoch = Clock::now()+30ms; return epoch; };
    hooks.supervise = [&]() -> std::optional<Clock::time_point> {
        CHECK(Clock::now()>=epoch);
        if (!permit) return {};
        return epoch+1s;
    };
    hooks.terminal = [](const CpuRecord&){ return true; };
    const auto result = std::get<CpuReport>(LocalScheduler(g,std::get<Plan>(compile(g)),p).run(hooks));
    CHECK(calls==(permit ? 2 : 0) && result.supervision_stopped==!permit);
    CHECK(result.records.size()==2 && result.records[0].poll_offer && result.records[1].poll_offer);
    CHECK(*result.records[0].poll_offer!=*result.records[1].poll_offer);
    CHECK(result.waiting.dispatcher_max_us==500 && result.waiting.worker_max_us<=500);
}

void release_scope(bool limited,bool window=false,Time start=0) {
    Graph g{"startup",{fixtures::source("a","left",0,20000,50000),
                       fixtures::source("b","right",0,20000,50000),
                       fixtures::source("c","left",1,20000,150000),
                       fixtures::source("d","right",1,20000,150000)}};
    g.tasks[2].release = g.tasks[3].release = 70000;
    g.cpu.adaptive_wait = AdaptiveWait{250,250,1};
    g.cpu.adaptive_wait->initial_release_only = limited;
    g.cpu.adaptive_wait->window_release_only = window;
    g.boundary.at = start;
    g.boundary.revision = g.revision;
    for (auto& t : g.tasks) {
        g.boundary.available[t.lane] = start;
        t.release += start;
        t.deadline += start;
        t.source->sampled += start;
    }
    CpuProgram p;
    p.cpu_lanes = {"left","right"};
    for (const auto& t : g.tasks) p.callbacks[t.id] = [start](const CpuCall& c) {
        CHECK(c.epoch && Clock::now()>=*c.epoch+std::chrono::microseconds(c.slot.start-start));
        return 1;
    };
    CpuHooks hooks;
    hooks.arm = []{return Clock::now()+20ms;};
    hooks.supervise = []{return Clock::now()+1s;};
    hooks.terminal = [](const CpuRecord&){return true;};
    const auto plan = compile(g);
    CHECK(std::holds_alternative<Plan>(plan));
    auto result = std::get<CpuReport>(LocalScheduler(g,std::get<Plan>(plan),p).run(hooks));
    CHECK(result.records.size()==4);
    for (const auto& r : result.records) {
        CHECK(r.outcome==CpuOutcome::Completed);
        CHECK(r.poll_offer.has_value()==(window ? r.planned==start : !limited || r.planned==0));
    }
}

void pressure_windows() {
    const WakePressure policy{4,200,3,1,300,250};
    const AdaptiveWait wait{100,500,2,WorkerLead{150,400},policy};
    CHECK(wait.valid());
    detail::PressureMonitor monitor;
    CpuPressureStats stats;
    detail::WaitWindow dispatcher,worker;
    dispatcher.configure(wait,false,&monitor);
    worker.configure(wait,true,&monitor);
    for (int i=0; i<100; ++i) dispatcher.observe(1);
    auto sample = [&](int delay) {
        const auto next = stats.samples+1;
        CHECK(monitor.observe(policy,delay,stats)==next);
    };
    auto block = [&](int late) {
        for (int i=0; i<4; ++i) sample(i<late ? 200 : 199);
    };
    block(4);
    block(2); // break the streak
    block(3);
    CHECK(!monitor.active && !stats.entries && stats.late==9);
    CHECK(dispatcher.lead(10)==100 && worker.lead(10)==400);
    block(3);
    CHECK(monitor.active && stats.entries==1 && !stats.active_samples);
    CHECK(dispatcher.lead(10)==100 && worker.lead(10)==400);
    CHECK(dispatcher.lead(20)==300 && worker.lead(20)==250);
    block(2); // keep the mode in the hysteresis band
    CHECK(monitor.active && !stats.exits);
    sample(0); sample(0); sample(0);
    CHECK(monitor.active && stats.active_samples==7);
    sample(200);
    CHECK(!monitor.active && stats.exits==1 && stats.active_samples==8);
    CHECK(dispatcher.lead(20)==300 && worker.lead(20)==250);
    CHECK(dispatcher.lead(30)==100 && worker.lead(30)==400);
    block(4);
    CHECK(!monitor.active);
    block(4);
    CHECK(monitor.active && stats.entries==2);
    worker.observe(0);
    dispatcher.observe(500);
    CHECK(dispatcher.lead(40)==500 && worker.lead(40)==250);
    CpuWaitStats merged;
    dispatcher.merge(merged);
    worker.merge(merged);
    CHECK(merged.pressure_selections==4 && merged.pressure_adjustments==3);
}

void pressure_quota() {
    const AdaptiveWait wait{200,500,4,{},WakePressure{1,300,1,0,300,55,2}};
    CHECK(wait.valid() && wait.normal_limit()==2);
    detail::PressureMonitor monitor;
    CpuPressureStats samples;
    detail::WaitWindow worker;
    worker.configure(wait,true,&monitor);
    CHECK(worker.lead(10,1)==500 && worker.limit==2 && !worker.extra);
    CHECK(worker.lead(20,2)==0);
    monitor.observe(*wait.pressure,300,samples);
    monitor.observe(*wait.pressure,300,samples);
    CHECK(worker.lead(20,2)==0 && worker.limit==2);
    CHECK(worker.lead(30,4)==0 && worker.limit==4);
    CHECK(worker.lead(40,0)==55 && !worker.extra);
    CHECK(worker.lead(50,3)==55 && worker.extra);
    monitor.observe(*wait.pressure,0,samples);
    CHECK(worker.lead(50,3)==55 && worker.limit==4 && worker.extra);
    CHECK(worker.lead(60,3)==0 && worker.limit==2 && !worker.extra);
    CHECK(worker.lead(70,0)==500);
    CpuWaitStats sum;
    worker.merge(sum);
    CHECK(sum.pressure_selections==2 && sum.pressure_adjustments==2);
    CHECK(sum.extra_selections==1 && !sum.extra_polls);
    CHECK(sum.min_lead_us==55 && sum.max_lead_us==500);
    detail::PollLimit pool;
    detail::PollPermit a(pool,2), b(pool,2), c(pool,4), d(pool,4);
    CHECK(a && b && c && d && !pool.acquire(4));
    a.release(); b.release();
    CHECK(!pool.acquire(2));
    c.release();
    detail::PollPermit e(pool,2);
    CHECK(e && !pool.acquire(2));
}

void light_load() {
    // Repeated bursts separated by quiet blocks must reproduce each
    // unmodified estimator choice, including timer spikes and interrupts.
    const AdaptiveWait normal{200,500,2};
    auto controlled = normal;
    controlled.pressure = WakePressure{64,300,6,1,300,300};
    for (bool mailbox : {false,true}) {
        detail::PressureMonitor monitor;
        CpuPressureStats samples;
        detail::WaitWindow reference, candidate;
        reference.configure(normal,mailbox);
        candidate.configure(controlled,mailbox,&monitor);
        for (Time i=0; i<1024; ++i) {
            const bool burst = i%128<6;
            monitor.observe(*controlled.pressure,burst ? 300 : 299,samples);
            CHECK(candidate.lead(i)==reference.lead(i));
            const Time late = i%89==0 ? 900 : i%160;
            candidate.observe(late);
            reference.observe(late);
            CHECK(candidate.lead(i)==reference.lead(i));
        }
        CHECK(samples.late==48 && !samples.entries && !samples.active_samples);
        CHECK(!candidate.stats.pressure_selections && !candidate.stats.pressure_adjustments);
    }
}

// Hold every granted permit until all simultaneous contenders have tried.
// A single failed compare-exchange can leave a usable permit vacant.
void poll_contention() {
    constexpr int width = 6;
    constexpr int rounds = 240;
    detail::PollLimit tokens;
    std::array<std::atomic<int>,rounds> grants;
    for (auto& grant : grants) grant.store(0);
    std::atomic<int> arrived{0}, attempted{0}, released{0};
    std::array<std::thread,width> threads;
    auto meet = [](std::atomic<int>& count,int goal) {
        ++count;
        while (count.load()<goal) std::this_thread::yield();
    };
    for (auto& thread : threads) thread = std::thread([&] {
        for (int i=0; i<rounds; ++i) {
            const auto goal = (i+1)*width;
            meet(arrived,goal);
            const bool held = tokens.acquire(i%width+1);
            if (held) ++grants[i];
            meet(attempted,goal);
            if (held) tokens.release();
            meet(released,goal);
        }
    });
    for (auto& thread : threads) thread.join();
    for (int i=0; i<rounds; ++i) CHECK(grants[i]==i%width+1);
    CHECK(tokens.acquire(1));
    tokens.release();
}

void polling_lifetime() {
    detail::PollLimit pool;
    {
        detail::PollPermit leader(pool,1);
        CHECK(leader);
        {
            detail::PollPermit fallback(pool,1);
            CHECK(!fallback);
        }
        CHECK(!pool.acquire(1));
        // An adjacent timer can use the permit while dispatch is still
        // running. Cleanup must not give that same permit away twice.
        leader.release();
        CHECK(!leader && pool.acquire(1));
    }
    CHECK(!pool.acquire(1));
    pool.release();
    {
        detail::PollPermit peer(pool,1);
        CHECK(peer && !pool.acquire(1));
    }
    CHECK(pool.acquire(1));
    pool.release();

    constexpr auto end = std::numeric_limits<Time>::max();
    Slot slot{fixtures::source("a","A",0,100,end),end-100,end,end-100,1};
    CHECK(detail::poll_grace(500,slot)==50);
    CHECK(detail::poll_grace(20,slot)==20);
    slot.task.min_execution_us = 94;
    CHECK(detail::poll_grace(500,slot)==7);
    slot.task.min_execution_us = 100;
    CHECK(detail::poll_grace(500,slot)==1);
    CHECK(detail::poll_grace(0,slot)==0);
}

void rotation(PollPolicy policy) {
    std::array<detail::PollAccount,5> accounts{};
    std::array<std::size_t,5> offered{};
    for (std::size_t tick=1; tick<=100; ++tick) {
        std::array<std::optional<bool>,5> offers{};
        std::vector<detail::PollTurn> burst;
        for (std::size_t j=0;j<accounts.size();++j)
            burst.push_back({&accounts[j],j==4 ? 10 : 20,&offers[j]});
        detail::assign_timers(burst,2,tick,policy);
        for (std::size_t j=0; j<burst.size(); ++j)
            CHECK(burst[j].account->rank==j && *burst[j].offer==(j<2));
        if (tick==1) CHECK(offers[4]==true && offers[0]==true);
        CHECK(std::count(offers.begin(),offers.end(),true)==2);
        for (std::size_t j=0;j<accounts.size();++j) {
            CHECK(offers[j].has_value());
            if (*offers[j]) ++offered[j];
            CHECK(tick-accounts[j].last<=2);
        }
    }
    if (policy==PollPolicy::Oldest)
        CHECK((offered==std::array<std::size_t,5>{50,34,33,33,50}));
    else
        for (auto n : offered) CHECK(n==40);
}

void multi_rate_timers() {
    // Two regular lanes and two alternating lanes compete for one timer.
    // Every lane should receive one third of its own opportunities.
    std::array<detail::PollAccount,4> accounts{};
    std::array<int,4> offered{};
    for (std::size_t tick=1; tick<=600; ++tick) {
        std::array<std::optional<bool>,4> offers{};
        std::vector<detail::PollTurn> burst;
        for (const auto j : {0u,1u,2u+static_cast<unsigned>(tick%2)})
            burst.push_back({&accounts[j],100,&offers[j]});
        detail::assign_timers(burst,1,tick,PollPolicy::FairShare);
        CHECK(std::count(offers.begin(),offers.end(),true)==1);
        CHECK(!offers[2+(tick+1)%2].has_value());
        for (std::size_t j=0; j<offers.size(); ++j) offered[j] += offers[j].value_or(false);
    }
    CHECK((offered==std::array<int,4>{200,200,100,100}));
    std::optional<bool> sole;
    std::vector<detail::PollTurn> burst{{&accounts[0],100,&sole}};
    const auto before = accounts[0];
    detail::assign_timers(burst,1,601,PollPolicy::FairShare);
    CHECK(!sole && accounts[0].credit==before.credit && accounts[0].last==before.last);
}

void adaptive() {
    rotation(PollPolicy::Oldest);
    rotation(PollPolicy::FairShare);
    multi_rate_timers();
    detail::WaitWindow w;
    w.configure({80,500,1});
    CHECK(w.lead(10)==500);
    w.observe(-1);
    w.observe(0);
    CHECK(w.stats.samples==1 && w.lead(10)==500 && w.lead(11)==484);
    for (int i=0; i<100; ++i) w.observe(2);
    CHECK(w.lead(12)==80);
    w.observe(200);
    CHECK(w.lead(13)==250);
    w.observe(100000);
    CHECK(w.lead(14)==500 && w.stats.increases==2);
    const AdaptiveWait separate{300,500,2,WorkerLead{100,200}};
    detail::WaitWindow dispatch, worker;
    dispatch.configure(separate);
    worker.configure(separate,true);
    CHECK(dispatch.lead(5000)==500 && worker.lead(5000)==200);
    for (int i=0; i<100; ++i) {
        dispatch.observe(1);
        worker.observe(1);
    }
    CHECK(worker.lead(5000)==200 && worker.lead(6000)==100 && dispatch.lead(6000)==300);
    worker.observe(900);
    CHECK(worker.lead(7000)==200 && dispatch.lead(7000)==300);
    detail::PollLimit tokens;
    CHECK(!tokens.acquire(0) && tokens.acquire(1) && !tokens.acquire(1));
    tokens.release();
    CHECK(tokens.acquire(1));
    tokens.release();

    Graph g{"single",{fixtures::source("a","A",0,30000,60000),
                      fixtures::source("b","A",1,30000,120000)}};
    g.tasks[0].release = 10000;
    g.tasks[1].release = 70000;
    g.cpu.adaptive_wait = AdaptiveWait{80,500,0};
    CpuProgram p;
    p.cpu_lanes = {"A"};
    p.callbacks["a"] = p.callbacks["b"] = [](const CpuCall&){return 1;};
    auto plan = std::get<Plan>(compile(g));
    CHECK(failed(LocalScheduler(g,plan,p,CpuClock::Manual).run(),Error::InvalidProgram));
    p.wake_ahead_us = 1;
    CHECK(failed(LocalScheduler(g,plan,p).run(),Error::InvalidProgram));
    p.wake_ahead_us = 0;
    auto report = std::get<CpuReport>(LocalScheduler(g,plan,p).run());
    CHECK(!report.receipts.inline_retired && report.receipts.scheduler_syncs==2);
    CHECK(report.waiting.max_lead_us==500 && !report.waiting.worker_polls);
    for (const auto& r : report.records)
        CHECK(r.outcome==CpuOutcome::Completed && r.started && *r.started>=r.planned);
    g.cpu.adaptive_wait = separate;
    plan = std::get<Plan>(compile(g));
    report = std::get<CpuReport>(LocalScheduler(g,plan,p).run());
    CHECK(report.waiting.dispatcher_max_us==500 && !report.waiting.worker_max_us);
    g.cpu.adaptive_wait = AdaptiveWait{80,500,0,{},WakePressure{1,1,1,0,300,200}};
    plan = std::get<Plan>(compile(g));
    report = std::get<CpuReport>(LocalScheduler(g,plan,p).run());
    CHECK(report.pressure.samples==2 && !report.waiting.worker_max_us);
    CHECK(report.records[0].pressure_order==1 && report.records[1].pressure_order==2);
    g.cpu.adaptive_wait = separate;
    g.cpu.adaptive_wait->max_polling_workers = 0;
    CHECK(failed(compile(g),Error::InvalidGraph));
    g.cpu.adaptive_wait = separate;
    g.cpu.adaptive_wait->max_us = 1001;
    CHECK(failed(compile(g),Error::InvalidGraph));
}
}  // namespace

int main() {
    terminal_waiters();
    completion_burst(false);
    completion_burst(true);
    stop_from_batch({});
    stop_from_batch(AdaptiveWait{80,500,2});
    stop_from_batch(AdaptiveWait{80,500,0});
    staggered();
    staggered(AdaptiveWait{100,500,1});
    staggered(AdaptiveWait{80,250,0});
    staggered(AdaptiveWait{200,500,2,{},WakePressure{1,10000,1,0,300,300}});
    simultaneous(8,0);
    simultaneous(8,500);
    simultaneous(9,0);
    stop_waiters();
    revoke();
    adaptive();
    poll_contention();
    polling_lifetime();
    pressure_windows();
    supervised_activation(true);
    supervised_activation(false);
    release_scope(true);
    release_scope(false);
    release_scope(true,false,100000);
    release_scope(false,true,100000);
    pressure_quota();
    simultaneous(8,0,AdaptiveWait{100,500,5,{},WakePressure{1,1,1,0,300,100,2},PollPolicy::FairShare});
    light_load();
    simultaneous(8,0,AdaptiveWait{100,500,2,{},WakePressure{1,1,1,0,300,250}});
    const AdaptiveWait wait{80,500,1};
    simultaneous(8,0,wait);
    simultaneous(8,0,AdaptiveWait{80,500,2,{},{},PollPolicy::FairShare});
    simultaneous(8,0,AdaptiveWait{80,500,0});
    stop_waiters(wait);
    stop_waiters(AdaptiveWait{80,250,0});
    revoke(wait);
    const AdaptiveWait separate{300,500,2,WorkerLead{100,200}};
    simultaneous(8,0,separate);
    simultaneous(8,0,AdaptiveWait{30,80,1,WorkerLead{250,250}});
    stop_from_batch(separate);
    stop_waiters(separate);
    revoke(separate);
}
