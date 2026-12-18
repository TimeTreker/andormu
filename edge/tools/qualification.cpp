#include "qualification.hpp"
#include "continuous.hpp"
#include "workload.hpp"
#include "andormu/edge/identity.hpp"
#include "andormu/edge/mock.hpp"

#include <algorithm>
#include <atomic>
#include <charconv>
#include <condition_variable>
#include <fstream>
#include <iostream>
#include <limits>
#include <mutex>
#include <sstream>
#include <thread>
#ifdef __linux__
#include "andormu/edge/runtime.hpp"
#include <cerrno>
#include <time.h>
#include <sys/random.h>
#include <sys/wait.h>
#include <unistd.h>
#endif

using namespace andormu::edge;

namespace {
// Opt-in CLI instrumentation. Each instance owns one sample. No table lookups
// on worker threads, and the reader only runs after all workers have joined.
struct WorkerTime {
    Time entered = -1, returned = -1, cpu_ns = -1;
};
using WorkerTimes = std::map<std::string,WorkerTime>;

#ifdef __linux__
Time thread_ns() {
    timespec ts{};
    if (clock_gettime(CLOCK_THREAD_CPUTIME_ID,&ts)) return -1;
    return static_cast<Time>(ts.tv_sec)*1000000000+ts.tv_nsec;
}

struct MeasureCall {
    WorkerTime& sample;
    const CpuCall& call;
    Time begin;

    Time now() const {
        return call.boundary_us+std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now()-*call.epoch).count();
    }
    MeasureCall(WorkerTime& s,const CpuCall& c) : sample(s),call(c) {
        sample.entered = now();
        begin = thread_ns();
    }
    ~MeasureCall() {
        const auto end = thread_ns();
        sample.returned = now();
        if (begin>=0 && end>=begin) sample.cpu_ns = end-begin;
    }
};
#endif

void emit_timing(const TimingEvent& e, const std::string& origin) {
    std::ostringstream line;
    const bool exclusive = e.constraint==TimingLimit::Start || e.constraint==TimingLimit::Cutoff;
    line << "{\"kind\":\"timing\"" << origin << ",\"severity\":\""
         << (e.action==TimeoutAction::Warn ? "warning" : "error")
         << "\",\"action\":\"" << action_names.at(static_cast<std::size_t>(e.action))
         << "\",\"constraint\":\"" << timing_names.at(static_cast<std::size_t>(e.constraint))
         << "\",\"task\":\"" << e.task
         << "\",\"lane\":\"" << e.lane << "\",\"port\":\"" << e.port
         << "\",\"limit_us\":" << e.limit << ",\"observed_us\":" << e.observed
         << ",\"excess_us\":" << e.observed-e.limit
         << ",\"exclusive\":" << (exclusive ? "true" : "false")
         << ",\"in_flight\":" << (e.in_flight ? "true" : "false")
         << ",\"output\":\"" << (e.output==TimingOutput::Pending ? "pending" :
             e.output==TimingOutput::Published ? "published" : "suppressed") << "\"}\n";
    std::cerr << line.str();
}

// Only enabled on request. The dispatcher publishes a single consistent pair
// of counters. Formatting and any blocking terminal writes stay off its path.
class Progress {
    std::mutex mutex_;
    std::condition_variable changed_;
    bool done_ = false;
    std::atomic<std::uint64_t> counts_{0};
    std::thread observer_;
    std::vector<TimingEvent> pending_;
public:
    void observe(CpuHooks& hooks, std::size_t total, bool progress, bool events,
                 const std::string& origin = {}) {
        if (progress) hooks.terminal = [this](const CpuRecord& r) {
            const bool affected = r.outcome!=CpuOutcome::Completed || r.overrun;
            counts_.fetch_add((std::uint64_t{1}<<32)+affected,std::memory_order_relaxed);
            return true;
        };
        if (events) hooks.timing = [this](const TimingEvent& e) {
            {
                std::lock_guard<std::mutex> lock(mutex_);
                pending_.push_back(e);
            }
            changed_.notify_one();
        };
        observer_ = std::thread([this,total,progress,events,origin]{
            using Clock = std::chrono::steady_clock;
            auto next = Clock::now()+std::chrono::seconds(1);
            std::vector<TimingEvent> batch;
            std::unique_lock<std::mutex> lock(mutex_);
            for (;;) {
                const auto ready = [this]{return done_ || !pending_.empty();};
                if (progress) changed_.wait_until(lock,next,ready);
                else changed_.wait(lock,ready);
                const bool last = done_;
                batch.swap(pending_);
                lock.unlock();
                for (const auto& e : batch) emit_timing(e,origin);
                batch.clear();
                if (progress && (last || Clock::now()>=next)) {
                    const auto counts = counts_.load(std::memory_order_relaxed);
                    if (events)
                        std::cerr << "{\"kind\":\"progress\",\"retired\":" << (counts>>32)
                                  << ",\"total\":" << total << ",\"affected\":"
                                  << static_cast<std::uint32_t>(counts) << "}\n";
                    else
                        std::cerr << "steady mock retired=" << (counts>>32) << '/' << total
                                  << " affected=" << static_cast<std::uint32_t>(counts) << '\n';
                    next = Clock::now()+std::chrono::seconds(1);
                }
                if (last) break;
                lock.lock();
            }
        });
    }
    ~Progress() {
        if (!observer_.joinable()) return;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            done_ = true;
        }
        changed_.notify_one();
        observer_.join();
    }
};

int reject(const Diagnostic& d) {
    std::cerr << "Qualification stopped at " << d.task << ": " << d.detail << '\n';
    return 1;
}

const char* outcome(CpuOutcome state) {
    switch (state) {
    case CpuOutcome::Completed: return "completed";
    case CpuOutcome::Failed: return "failed";
    case CpuOutcome::Expired: return "expired";
    case CpuOutcome::Cancelled: return "cancelled";
    case CpuOutcome::Rejected: return "rejected";
    }
    return "unknown";
}

const char* issue(Error code) {
    switch (code) {
    case Error::MissedSlot: return "missed_slot";
    case Error::MissingInput: return "missing_input";
    case Error::Blocked: return "blocked";
    case Error::Capacity: return "capacity";
    case Error::Deadline: return "deadline";
    case Error::EndToEnd: return "end_to_end";
    case Error::Budget: return "budget";
    case Error::CallbackFailed: return "callback_failed";
    case Error::Age: return "age";
    case Error::NotVisible: return "not_visible";
    case Error::Cutoff: return "cutoff";
    case Error::Skew: return "skew";
    case Error::ClockEpoch: return "clock_epoch";
    case Error::Calibration: return "calibration";
    default: return "other";
    }
}

std::string timestamp(std::optional<Time> value) {
    return value ? std::to_string(*value) : "null";
}

// All names come from the restricted YAML identifier alphabet. Emit after join
// so a pipe, logger or slow filesystem cannot occupy the dispatch thread.
void receipt(const CpuRecord& r, const Slot& slot, const trial::Work& work,const WorkerTime* times) {
    std::cout << "{\"kind\":\"receipt\",\"task\":\"" << r.task
              << "\",\"lane\":\"" << r.lane << "\",\"release_us\":" << slot.task.release
              << ",\"planned_us\":" << r.planned << ",\"slot_end_us\":" << slot.finish
              << ",\"min_execution_us\":" << slot.task.min_execution_us
              << ",\"cpu_start_limit_us\":" << slot.cpu_start_limit()
              << ",\"deadline_us\":" << slot.task.deadline << ",\"decision_us\":" << r.decision
              << ",\"origin_us\":" << (r.snapshot ? std::to_string(r.snapshot->origin.sampled) : "null")
              << ",\"end_to_end_us\":" << timestamp(slot.task.end_to_end_us)
              << ",\"end_to_end_deadline_us\":" << timestamp(slot.end_to_end_deadline)
              << ",\"dispatched_us\":" << timestamp(r.dispatched)
              << ",\"started_us\":" << timestamp(r.started)
              << ",\"finished_us\":" << timestamp(r.finished)
              << ",\"retired_us\":" << r.retired << ",\"outcome\":\"" << outcome(r.outcome)
              << "\",\"issue\":";
    if (r.issue) std::cout << '"' << issue(r.issue->code) << '"';
    else std::cout << "null";
    if (r.pressure_order) std::cout << ",\"pressure_order\":" << r.pressure_order;
    if (r.poll_offer) std::cout << ",\"poll_offer\":" << (*r.poll_offer ? "true" : "false");
    std::cout << ",\"overrun\":" << (r.started && r.overrun ? "true" : "false")
              << ",\"bindings\":{";
    const char* sep = "";
    for (const auto& b : slot.task.inputs) {
        std::cout << sep << '"' << b.port << "\":\"" << b.producer << '"';
        sep = ",";
    }
    std::cout << "},\"output\":";
    if (r.output) {
        std::cout << '{';
        sep = "";
        for (const auto& [key,value] : std::any_cast<const MockData&>(*r.output)) {
            std::cout << sep << '"' << key << "\":" << value;
            sep = ",";
        }
        std::cout << '}';
    } else std::cout << "null";
    work.write_event(std::cout,r.task);
    if (times)
        std::cout << ",\"worker_time\":{\"entered_us\":" << times->entered
                  << ",\"returned_us\":" << times->returned << ",\"cpu_ns\":" << times->cpu_ns << '}';
    std::cout << "}\n";
}

int report(const Plan& plan, const CpuReport& run, Time horizon, trial::Work& work,
           Time lead, bool monitor, bool events, const WorkerTimes& samples, const std::string& origin = {}) {
    if (work.gpu && !work.gpu->close())
        return reject({Error::Invariant,{},"unresolved GPU reservations"});
    std::map<std::string,const Slot*> slots;
    for (const auto& slot : plan.slots()) slots.emplace(slot.task.id,&slot);
    std::size_t completed = 0, overruns = 0, missed = 0, missing = 0, late = 0;
    std::size_t stale = 0, capacity = 0, dispatch_misses = 0;
    Time last = 0;
    for (const auto& r : run.records) {
        auto it = slots.find(r.task);
        if (it==slots.end()) return reject({Error::Invariant,r.task,"unexpected receipt"});
        const auto& slot = *it->second;
        const auto* times = r.started && !samples.empty() ? &samples.at(r.task) : nullptr;
        if (times && (times->cpu_ns<0 || times->entered<*r.started ||
                      times->returned<times->entered || !r.finished || times->returned>*r.finished))
            return reject({Error::Invariant,r.task,"invalid worker time sample"});
        receipt(r,slot,work,times);
        last = std::max(last,r.retired);
        if (r.outcome==CpuOutcome::Completed) ++completed;
        if (r.started && r.overrun) ++overruns;
        if (r.started && r.finished && *r.finished>slot.task.deadline) ++late;
        if (r.started && r.finished && slot.end_to_end_deadline &&
            *r.finished>*slot.end_to_end_deadline) ++stale;
        if (r.issue && r.issue->code==Error::MissedSlot) {
            ++missed;
            if (!r.dispatched && r.pressure_order) ++dispatch_misses;
        }
        if (r.issue && r.issue->code==Error::Capacity) ++capacity;
        if (r.issue && r.issue->code==Error::MissingInput) ++missing;
        slots.erase(it);
    }
    if (!slots.empty()) return reject({Error::Invariant,slots.begin()->first,"missing receipt"});
    const bool pass = completed==run.records.size() && !overruns;
    const auto injected = std::count_if(work.events.begin(),work.events.end(),
        [](const auto& entry){ return entry.second.applied; });
    std::cout << "{\"kind\":\"summary\",\"clock\":\"steady\",\"mock\":true,\"revision\":\""
              << run.revision << "\",\"plan\":\"" << fingerprint(plan)
              << "\",\"wake_ahead_us\":" << lead << ",\"progress\":" << (monitor ? "true" : "false")
              << ",\"events\":" << (events ? "true" : "false")
              << ",\"worker_time\":" << (samples.empty() ? "false" : "true")
              << ",\"supervised\":" << (origin.empty() ? "false" : "true") << origin
              << ",\"degraded\":" << (run.degraded ? "true" : "false")
              << ",\"timing_stopped\":" << (run.timing_stopped ? "true" : "false")
              << ",\"horizon_us\":" << horizon << ",\"last_retired_us\":" << last
              << ",\"tasks\":" << run.records.size() << ",\"completed\":" << completed
              << ",\"missed_slots\":" << missed << ",\"overruns\":" << overruns
              << ",\"deadline_misses\":" << late << ",\"missing_inputs\":" << missing
              << ",\"end_to_end_misses\":" << stale
              << ",\"capacity_rejections\":" << capacity
              << ",\"receipts\":{\"inline_retired\":" << run.receipts.inline_retired
              << ",\"scheduler_syncs\":" << run.receipts.scheduler_syncs << '}'
              << ",\"fault_events\":" << work.events.size() << ",\"applied_events\":" << injected
              << ",\"timing_pass\":" << (pass ? "true" : "false");
    const auto& cpu = plan.cpu();
    if (!cpu.empty()) {
        auto describe = [](const ThreadSchedule& thread) {
            std::cout << "{\"policy\":\"" << cpu_policy_names[static_cast<unsigned>(thread.policy)]
                      << "\",\"priority\":" << thread.priority;
            if (thread.cpu) std::cout << ",\"cpu\":" << *thread.cpu;
            std::cout << '}';
        };
        std::cout << ",\"cpu\":{\"workers\":{";
        bool first = true;
        for (const auto& [lane,thread] : cpu.workers) {
            if (!first) std::cout << ',';
            first = false;
            std::cout << '"' << lane << "\":";
            describe(thread);
        }
        std::cout << '}';
        if (cpu.timer_slack_ns) std::cout << ",\"timer_slack_ns\":" << *cpu.timer_slack_ns;
        if (const auto& cap = cpu.admission)
            std::cout << ",\"admission\":{\"max_in_flight\":" << cap->max_in_flight
                      << ",\"reserve_cpus\":" << cap->reserve_cpus
                      << ",\"peak_in_flight\":" << run.peak_in_flight << '}';
        if (const auto& wait = cpu.adaptive_wait) {
            const auto& stats = run.waiting;
            std::cout << ",\"adaptive_wait\":{\"min_us\":" << wait->min_us
                      << ",\"max_us\":" << wait->max_us
                      << ",\"max_polling_workers\":" << wait->max_polling_workers
                      << ",\"poll_policy\":\"" << poll_policy_names.at(static_cast<std::size_t>(wait->poll_policy)) << '"'
                      << ",\"samples\":" << stats.samples
                      << ",\"increases\":" << stats.increases
                      << ",\"decreases\":" << stats.decreases
                      << ",\"worker_polls\":" << stats.worker_polls
                      << ",\"worker_fallbacks\":" << stats.worker_fallbacks
                      << ",\"min_lead_us\":" << stats.min_lead_us
                      << ",\"max_lead_us\":" << stats.max_lead_us;
            if (!origin.empty()) std::cout << ",\"activation_polling\":true";
            if (wait->initial_release_only) std::cout << ",\"initial_release_only\":true";
            if (wait->window_release_only) std::cout << ",\"window_release_only\":true";
            if (const auto& worker = wait->worker_lead)
                std::cout << ",\"worker_lead\":{\"min_us\":" << worker->min_us
                          << ",\"max_us\":" << worker->max_us << '}';
            if (const auto& p = wait->pressure) {
                const auto& observed = run.pressure;
                std::cout << ",\"pressure\":{\"window\":" << p->window
                          << ",\"late_us\":" << p->late_us
                          << ",\"enter\":" << p->enter << ",\"exit\":" << p->exit
                          << ",\"dispatcher_min_us\":" << p->dispatcher_min_us
                          << ",\"worker_max_us\":" << p->worker_max_us
                          << ",\"dispatch_misses\":" << dispatch_misses
                          << ",\"samples\":" << observed.samples << ",\"late\":" << observed.late
                          << ",\"active_samples\":" << observed.active_samples
                          << ",\"entries\":" << observed.entries << ",\"exits\":" << observed.exits
                          << ",\"selections\":" << stats.pressure_selections
                          << ",\"adjustments\":" << stats.pressure_adjustments;
                if (p->normal_polling_workers)
                    std::cout << ",\"normal_polling_workers\":" << *p->normal_polling_workers
                              << ",\"extra_selections\":" << stats.extra_selections
                              << ",\"extra_polls\":" << stats.extra_polls;
                std::cout << '}';
            }
            if (wait->worker_lead || wait->pressure) {
                std::cout << ",\"dispatcher_min_us\":" << stats.dispatcher_min_us
                          << ",\"dispatcher_max_us\":" << stats.dispatcher_max_us
                          << ",\"worker_min_us\":" << stats.worker_min_us
                          << ",\"worker_max_us\":" << stats.worker_max_us;
            }
            std::cout << '}';
        }
        if (cpu.dispatcher) { std::cout << ",\"dispatcher\":"; describe(*cpu.dispatcher); }
        std::cout << '}';
    }
    work.write_loads(std::cout);
    std::cout << "}\n";
    if (!std::cout.flush()) return reject({Error::InvalidProgram,{},"trace write failed"});
    if (!pass && !events)
        std::cerr << "Timing check failed: missed_slots=" << missed << " overruns=" << overruns
                  << " deadline_misses=" << late << " missing_inputs=" << missing
                  << " capacity_rejections=" << capacity << '\n';
    if (events && !std::cerr) return reject({Error::InvalidProgram,{},"event write failed"});
    return pass ? 0 : 3;
}

CpuProgram bind_program(const Graph& graph,const MockOperators& mocks,trial::Work& work,Time lead,
                        WorkerTimes* samples) {
    CpuProgram program;
    program.wake_ahead_us = lead;
#ifndef __linux__
    (void)samples;
#endif
    for (const auto& t : graph.tasks) {
        program.cpu_lanes.insert(t.lane);
        const auto node = t.id.substr(0,t.id.find('/'));
        auto callback = work.bind(node,t.id,bind_mock(mocks,t.id));
#ifdef __linux__
        if (samples) {
            auto* sample = &(*samples)[t.id];
            callback = [sample,inner=std::move(callback)](const CpuCall& call) {
                MeasureCall measured(*sample,call);
                return inner(call);
            };
        }
#endif
        program.callbacks.emplace(t.id,std::move(callback));
    }
    return program;
}

#ifdef __linux__
// One complete YAML slice per worker. Fork before starting any observer or
// loading a CUDA context. Only the worker ever owns the mock payloads.
int supervised(Graph graph,const Plan& plan,const MockOperators& mocks,const TrialProfile& profile,
               Time horizon,Time lead,bool events,bool worker_time) {
    using namespace std::chrono_literals;
    constexpr auto timeout = 10s;
    std::uint64_t ids[3]{};
    if (getrandom(ids,sizeof(ids),0)!=sizeof(ids) || !ids[0] || !ids[1] || !ids[2])
        return reject({Error::WorkerUnavailable,{},"cannot allocate runtime identities"});
    const RunId run{ids[0],ids[1],1,1};
    const Owner owner{1,ids[2]};
    RuntimeMaster runtime(run);
    Watch watch;
    if (!profile.gpu_lanes.empty()) {
        watch = runtime.gpu_watch();
        if (!watch) return reject({Error::WorkerUnavailable,{},"GPU supervision unavailable"});
    }
    const auto origin = ",\"domain\":" + std::to_string(owner.domain) +
        ",\"boot\":\"" + std::to_string(owner.boot) + "\",\"session\":\"" +
        std::to_string(run.session) + "\"";
    auto [parent,worker] = ipc::Channel::pair();
    // A separate, single-use acknowledgement gates the trace. A worker
    // cannot print a passing summary if its Master rejected the final packet.
    auto [verdict,approval] = ipc::Channel::pair();
    const auto master = getpid();
    const auto pid = fork();
    if (pid<0) return reject({Error::WorkerUnavailable,{},"fork failed"});
    if (!pid) {
        parent.close();
        verdict.close();
        auto execute = [&](ipc::Channel channel,const ipc::Channel& gate) -> int {
            trial::Work work;
            if (auto d = work.prepare(profile,graph,plan,run,owner,watch)) return reject(*d);
            WorkerTimes samples;
            auto program = bind_program(graph,mocks,work,lead,worker_time ? &samples : nullptr);
            auto local = serve_cpu(std::move(channel),master,run,owner,std::move(graph),plan,
                                   std::move(program),timeout);
            if (!local.execution) return 1;
            if (auto* d = std::get_if<Diagnostic>(&*local.execution)) return reject(*d);
            const auto& result = std::get<CpuReport>(*local.execution);
            ipc::Packet ack;
            if (gate.receive_packet(master,ack,timeout)!=ipc::Status::Ok ||
                ack!=ipc::Packet{static_cast<std::uint8_t>(result.timing_stopped)} ||
                (!result.timing_stopped && local.status!=ipc::Status::Ok)) return 1;
            return report(plan,result,horizon,work,lead,false,events,samples,origin);
        };
        _exit(execute(std::move(worker),approval));
    }
    worker.close();
    approval.close();
    bool accepted = false;
    try {
        std::vector<CpuDomain> domains;
        domains.push_back({owner,pid,std::move(parent),std::move(graph),plan});
        Progress progress;
        CpuHooks hooks;
        TimingObserver notify;
        if (events) {
            progress.observe(hooks,plan.slots().size(),false,true,origin);
            notify = [&](const ipc::Slice&,const TimingEvent& e){hooks.timing(e);};
        }
        const auto result = runtime.run(std::move(domains),timeout,50ms,{},notify);
        const bool stop = result.fault==SupervisionFault::TimingStop;
        if (result.status==ipc::Status::Ok || stop)
            accepted = verdict.send_packet({static_cast<std::uint8_t>(stop)})==ipc::Status::Ok;
        else
            std::cerr << "Master rejected worker, status=" << static_cast<int>(result.status)
                      << " fault=" << static_cast<int>(result.fault) << '\n';
    } catch (const std::system_error& e) {
        std::cerr << "Supervisor unavailable: " << e.what() << '\n';
    }
    verdict.close();
    int status = 0;
    pid_t joined;
    do { joined = waitpid(pid,&status,0); } while (joined<0 && errno==EINTR);
    if (!accepted || joined!=pid || !WIFEXITED(status) || (events && !std::cerr)) return 1;
    return WEXITSTATUS(status);
}
#endif
}  // namespace

void rolling_receipt(const CpuRecord& r,const Slot& slot) {
    receipt(r,slot,trial::Work{},nullptr);
}

int qualify(const Dag& dag, int argc, char** argv) {
    bool monitor = false, events = false, supervisor = false, worker_time = false;
    while (argc>7) {
        const std::string arg = argv[argc-1];
        if (arg=="--progress" && !monitor) monitor = true;
        else if (arg=="--events" && !events) events = true;
        else if (arg=="--worker-time" && !worker_time) worker_time = true;
        else if (arg=="--supervised" && !supervisor) supervisor = true;
        else break;
        --argc;
    }
    Time lead = 0;
    if (argc>=9 && std::string(argv[argc-2])=="--wake-ahead-us") {
        const std::string value = argv[argc-1];
        const auto end = value.data()+value.size();
        auto parsed = std::from_chars(value.data(),end,lead);
        if (parsed.ec!=std::errc{} || parsed.ptr!=end || lead<0 || lead>1000) {
            std::cerr << "Expected --wake-ahead-us in 0..1000\n";
            return 2;
        }
        argc-=2;
    }
    if ((monitor && supervisor) || (argc!=7 && !(argc==9 && std::string(argv[7])=="--profile")) ||
        std::string(argv[5])!="--windows") {
        std::cerr << "Qualification requires --windows N [--profile TRIAL.yaml] [--wake-ahead-us N] [--worker-time] [--events] [--progress|--supervised]\n";
        return 2;
    }
#ifndef __linux__
    if (worker_time) return reject({Error::WorkerUnavailable,{},"--worker-time requires Linux"});
#endif
    Time windows = 0;
    const std::string count = argv[6];
    const auto end = count.data()+count.size();
    const auto parsed = std::from_chars(count.data(),end,windows);
    if (parsed.ec!=std::errc{} || parsed.ptr!=end || windows<=0 ||
        windows>std::numeric_limits<Time>::max()/dag.window_us) {
        std::cerr << "Invalid qualification horizon\n";
        return 2;
    }
    std::ifstream profile(argv[4]);
    if (!profile) return reject({Error::InvalidProgram,argv[4],"cannot open mock profile"});
    auto mocks = load_mocks(dag,profile);
    if (const auto* d = std::get_if<Diagnostic>(&mocks)) return reject(*d);

    // A single bounded expansion preserves the absolute epoch, lane occupancy
    // and actual outputs across all requested windows, even after a failed slot.
    const Time horizon = windows*dag.window_us;
    auto expanded = expand(dag.graph,{0,horizon});
    if (const auto* d = std::get_if<Diagnostic>(&expanded)) return reject(*d);
    auto& graph = std::get<Graph>(expanded);
    auto compiled = compile(graph);
    if (const auto* d = std::get_if<Diagnostic>(&compiled)) return reject(*d);
    const auto& plan = std::get<Plan>(compiled);
    TrialProfile settings;
    if (argc==9) {
        std::ifstream file(argv[8]);
        if (!file) return reject({Error::InvalidProgram,argv[8],"cannot open trial profile"});
        auto trial = load_trial(dag,graph,file);
        if (const auto* d = std::get_if<Diagnostic>(&trial)) return reject(*d);
        settings = std::get<TrialProfile>(std::move(trial));
    }
    if (supervisor) {
#ifdef __linux__
        try {
            return supervised(std::move(graph),plan,std::get<MockOperators>(mocks),settings,horizon,lead,events,worker_time);
        } catch (const std::system_error& e) {
            return reject({Error::WorkerUnavailable,{},e.what()});
        }
#else
        return reject({Error::WorkerUnavailable,{},"--supervised requires Linux"});
#endif
    }
    trial::Work work;
    // Standalone qualification owns no external resources or reusable grants.
    const auto session = static_cast<std::uint64_t>(std::chrono::steady_clock::now().time_since_epoch().count());
    if (auto d = work.prepare(settings,graph,plan,{session,1,1,1},{1,1})) return reject(*d);
    WorkerTimes samples;
    auto program = bind_program(graph,std::get<MockOperators>(mocks),work,lead,worker_time ? &samples : nullptr);
    LocalScheduler engine(std::move(graph),plan,std::move(program),CpuClock::Steady);
    auto execute = [&]() -> Result<CpuReport> {
        if (!monitor && !events) return engine.run();
        Progress progress;
        CpuHooks hooks;
        try {
            progress.observe(hooks,plan.slots().size(),monitor,events);
        } catch (const std::system_error&) {
            return Diagnostic{Error::WorkerUnavailable,{},"progress observer unavailable"};
        }
        return engine.run(hooks);
    };
    auto run = execute();
    if (const auto* d = std::get_if<Diagnostic>(&run)) return reject(*d);
    return report(plan,std::get<CpuReport>(run),horizon,work,lead,monitor,events,samples);
}
