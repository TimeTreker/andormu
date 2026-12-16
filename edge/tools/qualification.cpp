#include "qualification.hpp"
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

using namespace andormu::edge;

namespace {
const char* constraint(TimingLimit kind) {
    switch (kind) {
    case TimingLimit::Start: return "missed_slot";
    case TimingLimit::Budget: return "budget";
    case TimingLimit::Deadline: return "deadline";
    case TimingLimit::Cutoff: return "cutoff";
    case TimingLimit::Visibility: return "visibility";
    case TimingLimit::Age: return "age";
    case TimingLimit::Skew: return "skew";
    }
    return "unknown";
}

void emit_timing(const TimingEvent& e) {
    std::ostringstream line;
    const bool exclusive = e.constraint==TimingLimit::Start || e.constraint==TimingLimit::Cutoff;
    line << "{\"kind\":\"timing\",\"severity\":\""
         << (e.constraint==TimingLimit::Budget ? "warning" : "error")
         << "\",\"constraint\":\"" << constraint(e.constraint) << "\",\"task\":\"" << e.task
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
    void observe(CpuHooks& hooks, std::size_t total, bool progress, bool events) {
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
        observer_ = std::thread([this,total,progress,events]{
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
                for (const auto& e : batch) emit_timing(e);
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
    case Error::Deadline: return "deadline";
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
void receipt(const CpuRecord& r, const Slot& slot, const trial::Work& work) {
    std::cout << "{\"kind\":\"receipt\",\"task\":\"" << r.task
              << "\",\"lane\":\"" << r.lane << "\",\"release_us\":" << slot.task.release
              << ",\"planned_us\":" << r.planned << ",\"slot_end_us\":" << slot.finish
              << ",\"deadline_us\":" << slot.task.deadline << ",\"decision_us\":" << r.decision
              << ",\"dispatched_us\":" << timestamp(r.dispatched)
              << ",\"started_us\":" << timestamp(r.started)
              << ",\"finished_us\":" << timestamp(r.finished)
              << ",\"retired_us\":" << r.retired << ",\"outcome\":\"" << outcome(r.outcome)
              << "\",\"issue\":";
    if (r.issue) std::cout << '"' << issue(r.issue->code) << '"';
    else std::cout << "null";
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
    std::cout << "}\n";
}

int report(const Plan& plan, const CpuReport& run, Time horizon, const trial::Work& work,
           Time lead, bool monitor, bool events) {
    std::map<std::string,const Slot*> slots;
    for (const auto& slot : plan.slots()) slots.emplace(slot.task.id,&slot);
    std::size_t completed = 0, overruns = 0, missed = 0, missing = 0, late = 0;
    Time last = 0;
    for (const auto& r : run.records) {
        auto it = slots.find(r.task);
        if (it==slots.end()) return reject({Error::Invariant,r.task,"unexpected receipt"});
        const auto& slot = *it->second;
        receipt(r,slot,work);
        last = std::max(last,r.retired);
        if (r.outcome==CpuOutcome::Completed) ++completed;
        if (r.started && r.overrun) ++overruns;
        if (r.started && r.finished && *r.finished>slot.task.deadline) ++late;
        if (r.issue && r.issue->code==Error::MissedSlot) ++missed;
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
              << ",\"horizon_us\":" << horizon << ",\"last_retired_us\":" << last
              << ",\"tasks\":" << run.records.size() << ",\"completed\":" << completed
              << ",\"missed_slots\":" << missed << ",\"overruns\":" << overruns
              << ",\"deadline_misses\":" << late << ",\"missing_inputs\":" << missing
              << ",\"fault_events\":" << work.events.size() << ",\"applied_events\":" << injected
              << ",\"timing_pass\":" << (pass ? "true" : "false");
    work.write_loads(std::cout);
    std::cout << "}\n";
    if (!std::cout.flush()) return reject({Error::InvalidProgram,{},"trace write failed"});
    if (!pass && !events)
        std::cerr << "Timing check failed: missed_slots=" << missed << " overruns=" << overruns
                  << " deadline_misses=" << late << " missing_inputs=" << missing << '\n';
    if (events && !std::cerr) return reject({Error::InvalidProgram,{},"event write failed"});
    return pass ? 0 : 3;
}
}  // namespace

int qualify(const Dag& dag, int argc, char** argv) {
    bool monitor = false, events = false;
    while (argc>7) {
        const std::string arg = argv[argc-1];
        if (arg=="--progress" && !monitor) monitor = true;
        else if (arg=="--events" && !events) events = true;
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
    if ((argc!=7 && !(argc==9 && std::string(argv[7])=="--profile")) ||
        std::string(argv[5])!="--windows") {
        std::cerr << "Qualification requires --windows N [--profile TRIAL.yaml] [--wake-ahead-us N] [--events] [--progress]\n";
        return 2;
    }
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
    trial::Work work;
    if (argc==9) {
        std::ifstream file(argv[8]);
        if (!file) return reject({Error::InvalidProgram,argv[8],"cannot open trial profile"});
        auto trial = load_trial(dag,graph,file);
        if (const auto* d = std::get_if<Diagnostic>(&trial)) return reject(*d);
        if (auto d = work.prepare(std::get<TrialProfile>(trial))) return reject(*d);
    }
    CpuProgram program;
    program.wake_ahead_us = lead;
    for (const auto& t : graph.tasks) {
        program.cpu_lanes.insert(t.lane);
        const auto node = t.id.substr(0,t.id.find('/'));
        const auto& op = std::get<MockOperators>(mocks).at(node);
        program.callbacks.emplace(t.id,work.bind(node,t.id,op));
    }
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
    return report(plan,std::get<CpuReport>(run),horizon,work,lead,monitor,events);
}
