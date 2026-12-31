#include "rolling_team.hpp"
#include "cpu_schedule.hpp"
#include "freeze.hpp"

#include <algorithm>
#include <future>
#include <limits>

namespace andormu::edge {
namespace detail {
void WindowTeam::Worker::work(bool once) {
    std::unique_lock lock(mutex);
    for (;;) {
        changed.wait(lock,[&]{return closing || job;});
        if (!job) return;
        lock.unlock();
        job();
        lock.lock();
        job = {};
        changed.notify_all();
        if (once) return;
    }
}

WindowTeam::Worker::~Worker() {
    if (!thread.joinable()) return;
    {
        std::lock_guard lock(mutex);
        closing = true;
    }
    changed.notify_all();
    thread.join();
}

void WindowTeam::Worker::install(std::function<void()>&& next) {
    std::lock_guard lock(mutex);
    job = std::move(next);
}

void WindowTeam::Assignment::launch() {
    if (!worker) return;
    auto* target = worker;
    target->install(std::move(job));
    worker = nullptr;
    target->changed.notify_one();
}

std::optional<Diagnostic> WindowTeam::start(const TemplateGraph& graph,bool notify_after_ready,
                                             bool on_dispatch,bool once) {
    if (notify_after_ready && on_dispatch)
        return Diagnostic{Error::InvalidProgram,{},"conflicting team wake policies"};
    start_on_dispatch = on_dispatch;
    for (const auto& task : graph.tasks) {
        auto [it,first] = workers.try_emplace(task.lane);
        if (!first) continue;
        auto& worker = it->second;
        free_at.emplace(task.lane,0);
        estimates.emplace(task.lane,0);
        const auto config = graph.cpu.workers.find(task.lane);
        if (config!=graph.cpu.workers.end() && config->second.configure_on_self()) {
            if (auto d = start_configured_worker(worker.thread,config->second,task.lane,
                                             [&worker,once]{worker.work(once);})) return d;
        } else {
            worker.thread = std::thread(&Worker::work,&worker,once);
            if (config!=graph.cpu.workers.end())
                if (auto d = configure_thread(config->second,task.lane,&worker.thread)) return d;
        }
    }
    defer_notifications = notify_after_ready;
    if (defer_notifications) pending.reserve(workers.size());
    return configure_dispatcher(graph.cpu);
}

void WindowTeam::retire() {
    // A lane without an assignment can still be asleep. Its destructor
    // signals close and joins, just as for any partially started team.
    workers.clear();
    warmed = false;
}

std::optional<Diagnostic> WindowTeam::place_worker(const std::string& lane,const std::set<int>& cpus,
                                                   CpuMask mode) {
#ifdef __linux__
    auto target = workers.at(lane).thread.native_handle();
    cpu_set_t allowed{}, applied{};
    if (pthread_getaffinity_np(target,sizeof(allowed),&allowed))
        return Diagnostic{Error::WorkerUnavailable,lane,"cannot read worker CPU set"};
    auto wanted = allowed;
    if (mode==CpuMask::Include) CPU_ZERO(&wanted);
    for (int cpu : cpus) {
        if (cpu<0 || cpu>=CPU_SETSIZE)
            return Diagnostic{Error::InvalidProgram,lane,"invalid worker CPU"};
        if (mode==CpuMask::Exclude) CPU_CLR(cpu,&wanted);
        else if (CPU_ISSET(cpu,&allowed)) CPU_SET(cpu,&wanted);
        else return Diagnostic{Error::WorkerUnavailable,lane,"worker CPU outside inherited set"};
    }
    if (!CPU_COUNT(&wanted) || pthread_setaffinity_np(target,sizeof(wanted),&wanted) ||
        pthread_getaffinity_np(target,sizeof(applied),&applied) || !CPU_EQUAL(&wanted,&applied))
        return Diagnostic{Error::WorkerUnavailable,lane,"cannot install exact worker CPU set"};
    return {};
#else
    (void)cpus;
    (void)mode;
    return Diagnostic{Error::WorkerUnavailable,lane,"worker CPU placement requires Linux"};
#endif
}

void WindowTeam::submit(const std::string& lane,std::function<void()> job,bool prepared,Assignment* first) {
    auto& worker = workers.at(lane);
    if (prepared && first && start_on_dispatch) {
        first->worker = &worker;
        first->job = std::move(job);
        return;
    }
    const bool defer = prepared && defer_notifications;
    // Reserve the wake before publishing the job. Spurious wakes remain
    // harmless: receive() still needs an authenticated dispatcher grant.
    if (defer) pending.push_back(&worker);
    worker.install(std::move(job));
    if (!defer) worker.changed.notify_one();
}

void WindowTeam::notify_pending() noexcept {
    for (auto* worker : pending) worker->changed.notify_one();
    pending.clear();
}

void WindowTeam::drain() {
    // Arm can fail or throw before Ready. Never wait on a parked worker
    // whose assignment has been published without a notification.
    if (notifications_pending()) notify_pending();
    for (auto& item : workers) {
        auto& worker = item.second;
        std::unique_lock lock(worker.mutex);
        worker.changed.wait(lock,[&]{return !worker.job;});
    }
}
}  // namespace detail

namespace {
using namespace std::chrono;
using Clock = steady_clock;
using detail::WindowTeam;
constexpr Time limit = std::numeric_limits<Time>::max();

struct Prepared {
    std::unique_ptr<LocalScheduler> local;
    detail::Imports incoming, outgoing;
    std::size_t retained = 0;
};

// The producer prepares exactly one successor. Only immutable nominal
// metadata is read by the planner. Transfer cells have a single reader and
// writer on the dispatcher, separated by complete window retirement.
class Planner {
    const TemplateGraph& graph;
    RollingOptions options;
    const RollingHooks& hooks;
    BoundaryState boundary;
    detail::Rotation rotation;
    std::map<std::string,Time> retention, expires;
    detail::Imports history;
    std::mutex mutex;
    std::condition_variable changed;
    std::optional<Result<Prepared>> pending;
    std::exception_ptr error;
    bool closed = false;
    std::thread thread;

    Result<Prepared> prepare() {
        const Time begin = boundary.at;
        if (begin>limit-options.window_us) return Diagnostic{Error::Overflow,{},"rolling end"};
        const Time end = begin+options.window_us;
        auto expanded = expand(graph,{begin,end,options.max_tasks},boundary);
        if (auto* d = std::get_if<Diagnostic>(&expanded)) return *d;
        auto& part = std::get<Graph>(expanded);
        auto compiled = compile(part);
        if (auto* d = std::get_if<Diagnostic>(&compiled)) return *d;
        auto& plan = std::get<Plan>(compiled);

        Prepared next;
        for (const auto& [id,prior] : part.boundary.outputs)
            next.incoming.emplace(id,history.at(id));
        for (auto it=expires.begin(); it!=expires.end();) {
            if (it->second>end) { ++it; continue; }
            boundary.outputs.erase(it->first);
            history.erase(it->first);
            it = expires.erase(it);
        }
        auto nominal = part.boundary.outputs;
        CpuProgram program;
        program.max_tasks = options.max_tasks;
        program.max_workers = options.max_workers;
        for (const auto& slot : plan.slots()) {
            const auto& t = slot.task;
            if (slot.finish>end)
                return Diagnostic{Error::InvalidBoundary,t.id,"reservation crosses rolling window"};
            auto resolved = detail::freeze(slot,nominal);
            if (auto* d = std::get_if<Diagnostic>(&resolved)) return *d;
            const PriorOutput prior{t.output_type,slot.finish,std::get<Snapshot>(resolved).origin};
            nominal.emplace(t.id,prior);
            const auto keep = retention.at(t.id.substr(0,t.id.rfind('/')));
            const auto until = t.release>limit-keep ? limit : t.release+keep;
            if (until>end) {
                if (history.size()>=options.max_history)
                    return Diagnostic{Error::Capacity,t.id,"rolling history limit"};
                boundary.outputs.emplace(t.id,prior);
                expires.emplace(t.id,until);
                auto value = std::make_shared<detail::Transfer>();
                history.emplace(t.id,value);
                next.outgoing.emplace(t.id,std::move(value));
            }
            program.cpu_lanes.insert(t.lane);
            auto callback = hooks.bind(t);
            if (!callback) return Diagnostic{Error::InvalidProgram,t.id,"unbound rolling operator"};
            program.callbacks.emplace(t.id,std::move(callback));
        }
        next.retained = history.size();
        boundary.at = end;
        boundary.revision = graph.revision;
        for (const auto& t : graph.tasks) boundary.available[t.lane] = end;
        next.local = std::make_unique<LocalScheduler>(std::move(part),std::move(plan),std::move(program));
        CpuHooks cpu;
        // Preparation only needs to know whether inline receipts are legal.
        if (hooks.timing) cpu.timing = [](const TimingEvent&){};
        if (auto d = WindowTeam::prepare(*next.local,cpu,rotation)) return *d;
        return next;
    }

    void produce() {
        try {
            for (Time i=0; !options.windows || i<options.windows; ++i) {
                std::unique_lock lock(mutex);
                changed.wait(lock,[&]{return closed || !pending;});
                if (closed) return;
                lock.unlock();
                auto item = prepare();
                const bool failed = std::holds_alternative<Diagnostic>(item);
                lock.lock();
                pending.emplace(std::move(item));
                changed.notify_one();
                if (failed) return;
            }
        } catch (...) {
            std::lock_guard lock(mutex);
            error = std::current_exception();
            changed.notify_one();
        }
    }

public:
    Planner(const TemplateGraph& g,RollingOptions o,const RollingHooks& h)
        : graph(g),options(o),hooks(h) {}

    std::optional<Diagnostic> start() {
        std::map<std::string,Time> periods;
        std::set<std::string> lanes;
        for (const auto& t : graph.tasks) {
            if (t.period<=0) return Diagnostic{Error::InvalidTime,t.path,"period"};
            periods[t.path] = t.period;
            retention[t.path] = 0;
            lanes.insert(t.lane);
        }
        if (lanes.size()>options.max_workers)
            return Diagnostic{Error::Capacity,{},"rolling lane count"};
        for (const auto& t : graph.tasks) for (const auto& input : t.inputs) {
            const auto& b = input.edge;
            if (!periods.count(b.producer)) return Diagnostic{Error::UnknownProducer,t.path,b.producer};
            const auto period = periods.at(b.producer);
            const Time offset = b.timing ? b.timing->visible : 0;
            // A release r can only be selected for consumer releases below
            // r + visible + (lag+1)*period, even on nonharmonic graphs.
            if (offset<0 || input.lag<0 || input.lag>=(limit-offset)/period)
                return Diagnostic{Error::InvalidTime,t.path,"rolling retention horizon"};
            auto& duration = retention.at(b.producer);
            duration = std::max(duration,offset+(input.lag+1)*period);
        }
        thread = std::thread(&Planner::produce,this);
        return {};
    }

    Result<Prepared> take() {
        std::unique_lock lock(mutex);
        changed.wait(lock,[&]{return pending || error;});
        if (error) std::rethrow_exception(error);
        auto value = std::move(*pending);
        pending.reset();
        changed.notify_one();
        return value;
    }

    ~Planner() {
        if (!thread.joinable()) return;
        {
            std::lock_guard lock(mutex);
            closed = true;
        }
        changed.notify_one();
        thread.join();
    }
};

Result<RollingReport> run(const TemplateGraph& graph,RollingOptions options,const RollingHooks& hooks) {
    if (!hooks.bind || options.window_us<=0 || options.windows<0 ||
        options.windows>limit/options.window_us || !options.max_tasks || options.max_tasks>100000)
        return Diagnostic{Error::InvalidProgram,{},"rolling options or binder"};
    RollingReport total;
    WindowTeam team;
    Planner planner(graph,options,hooks);
    if (auto d = planner.start()) return *d;
    Clock::time_point origin{};
    CpuHooks cpu;
    cpu.timing = hooks.timing;
    while (!options.windows || total.windows<options.windows) {
        if (hooks.stop && hooks.stop()) { total.requested_stop = true; break; }
        auto item = planner.take();
        if (hooks.stop && hooks.stop()) { total.requested_stop = true; break; }
        if (auto* d = std::get_if<Diagnostic>(&item)) return *d;
        auto& current = std::get<Prepared>(item);
        const auto& plan = WindowTeam::plan(*current.local);
        if (!total.windows)
            if (auto d = team.start(graph)) return *d;
        const auto at = plan.boundary().at;
        cpu.arm = [&]() -> std::optional<Clock::time_point> {
            if (!at) origin = Clock::now();
            const auto room = duration_cast<microseconds>(Clock::time_point::max()-origin).count();
            if (at>room-options.window_us) return {};
            return origin+microseconds(at);
        };
        auto result = team.run(*current.local,cpu,current.incoming);
        if (auto* d = std::get_if<Diagnostic>(&result)) return *d;
        const auto& report = std::get<CpuReport>(result);
        ++total.windows;
        total.peak_history = std::max(total.peak_history,current.retained);
        for (const auto& r : report.records) {
            ++total.tasks;
            total.missed_slots += r.issue && r.issue->code==Error::MissedSlot;
            total.overruns += r.started && r.overrun;
            if (r.outcome!=CpuOutcome::Completed) continue;
            ++total.completed;
            const auto it = current.outgoing.find(r.task);
            if (it!=current.outgoing.end())
                *it->second = detail::Transfer{r.output,*r.finished,r.snapshot->origin};
        }
        total.degraded = report.degraded;
        total.timing_stopped = report.timing_stopped;
        if (hooks.retired && !hooks.retired(plan,report))
            return Diagnostic{Error::CallbackFailed,{},"rolling receipt sink"};
        if (total.timing_stopped) break;
    }
    return total;
}
}  // namespace

Result<RollingReport> run_rolling(const TemplateGraph& graph,RollingOptions options,RollingHooks hooks) {
    try {
        // Caller affinity, priority and timer slack are never modified.
        return std::async(std::launch::async,[&]{return run(graph,options,hooks);}).get();
    } catch (const std::system_error& e) {
        return Diagnostic{Error::WorkerUnavailable,{},e.what()};
    } catch (const std::exception& e) {
        return Diagnostic{Error::CallbackFailed,{},e.what()};
    } catch (...) {
        return Diagnostic{Error::CallbackFailed,{},"rolling hook failed"};
    }
}
}  // namespace andormu::edge
