#include "andormu/edge/cpu.hpp"
#include "andormu/edge/timeline.hpp"
#include "andormu/edge/validator.hpp"
#include "freeze.hpp"
#include "cpu_timing.hpp"
#include "cpu_schedule.hpp"
#include "cpu_admission.hpp"
#include "cpu_wait.hpp"
#include "receipt_park.hpp"
#include "rolling_team.hpp"
#include "thread_reading.hpp"

#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <limits>
#include <mutex>
#include <numeric>
#include <string_view>
#include <system_error>
#include <thread>
#include <tuple>
#ifdef __linux__
#include <sched.h>
#endif

namespace andormu::edge {
namespace {
using Steady = std::chrono::steady_clock;
using Micros = std::chrono::microseconds;
using Lock = std::unique_lock<std::mutex>;
enum class State { Pending, Cancelled, HandedOff, Terminal };

using detail::pause_worker;

int current_cpu() {
#ifdef __linux__
    return sched_getcpu();
#else
    return -1;
#endif
}

struct Lane;
struct Port {
    const PriorOutput* metadata;
    const CpuValue* published;
    CpuValue* input;
};

struct Command {
    const Slot* slot;
    CpuRecord* record;
    const CpuCallback* callback;
    State* state;
    Lane* lane;
    PriorOutput* metadata;
    CpuValues inputs{};
    std::vector<Port> ports{};
    std::vector<Arrival> arrivals{};
    std::shared_ptr<std::any> storage{};
    detail::TimingFlags sent{};
    std::size_t batch = 1;
    std::size_t group = SIZE_MAX;
    std::size_t poll_rank = 0;
    std::string_view issue_detail{};
    bool pair_next = false;
    bool pair_timer = false;
    bool poll_release = false;

    // Only borrow literals, slot fields or record fields. They outlive
    // all workers. Never borrow the text of a temporary resolver error.
    void reject(Error code,std::string_view detail) {
        record->issue = Diagnostic{code,{},{}};
        issue_detail = detail;
    }

    void complete_issue() {
        if (!issue_detail.data()) return;
        record->issue->task = record->task;
        record->issue->detail = issue_detail;
        issue_detail = {};
    }

    bool freeze() {
        const auto& task = slot->task;
        for (std::size_t i=0; i<ports.size(); ++i) {
            const auto& port = ports[i];
            const auto& binding = task.inputs[i];
            // Only a successful receipt can publish a value. Metadata slots
            // exist before activation, even for producers that never run.
            if (!*port.published) {
                reject(Error::MissingInput,binding.port);
                return false;
            }
            if (!detail::register_input(arrivals[i],binding,*port.metadata)) {
                reject(Error::Overflow,binding.port);
                return false;
            }
            *port.input = *port.published;
        }
        auto frozen = resolve(task,slot->start,std::move(arrivals));
        if (auto* error = std::get_if<Diagnostic>(&frozen)) {
            record->issue = std::move(*error);
            return false;
        }
        record->snapshot = std::get<Snapshot>(std::move(frozen));
        return true;
    }
};
struct Receipt {
    const Command* command;
    std::optional<Time> started;
    Time finished;
    CpuValue output;
};
struct Lane {
    std::optional<std::size_t> pin;
    explicit Lane(std::size_t count) : timeline(count) {}
    Timeline timeline;
    Time free_at = 0;
    std::thread worker;
    // Local execution protects these with the commit lock. Observed paths
    // retain the scheduler lock through receipt collection.
    Command* active = nullptr;
    std::optional<Receipt> receipt;

    // Only handoff needs this mutex. When both locks are required, acquire
    // the scheduler mutex first. Workers never hold both at once.
    std::mutex inbox;
    std::condition_variable ready;
    // Paired blocking workers share only the wait mutex and condition.
    // Each still owns a distinct pending command and claim.
    Lane* wake_gate = nullptr;
    std::mutex& mailbox() { return wake_gate ? wake_gate->inbox : inbox; }
    detail::WindowTeam::Assignment first;
    void signal() {
        // The inbox already contains the grant. A staged receiver has
        // never been installed on its worker, even after a spurious wake.
        if (first) first.launch();
        else if (wake_gate) wake_gate->ready.notify_all();
        else ready.notify_one();
    }
    Command* pending = nullptr;
    const Command* timed_wait = nullptr; // protected by mailbox, never a grant
    bool has_pair_timer = false;
    std::optional<Time> claimed;
    bool closed = false;
    // Immutable assignment order for worker setup and wake hints.
    // Presence here never authorizes execution.
    std::vector<Command*> slots;
    std::vector<std::size_t> simultaneous;
    bool armed = false;
    std::atomic<std::size_t> decided{0};
    detail::WaitWindow waiting;
    detail::PollAccount polling;
};
}  // namespace

struct LocalScheduler::Impl {
    Graph graph;
    Plan plan;
    CpuProgram program;
    const CpuClock clock;
    std::atomic<Time> manual;
    Steady::time_point epoch{};
    std::mutex mutex;
    // Local dispatch takes mutex, the lane inbox, then commit. Never wait
    // for a mailbox or notify a worker while holding commit. Returning
    // workers only need commit to publish their result and close the slot.
    std::mutex commit;
    std::size_t terminal_waiters = 0;
    bool draining = false; // under commit, once dispatch has reached the end
    std::condition_variable changed;
    std::condition_variable terminal_changed;
    bool used = false, stopping = false, shutdown = false;
    std::atomic<bool> interrupt_poll{false};
    detail::WaitWindow dispatch_wait;
    Time interior_poll_us = 0;
    Lane* receipt_lane = nullptr;
    Time receipt_poll_us = 0;
    Time receipt_post_spin_us = 0;
    Time receipt_park_spin_us = 0;
    std::unique_ptr<detail::ReceiptPark> park;
    const Command* parked = nullptr; // at most once per selected command
    bool defer_timed_mailbox = false;
    bool defer_signaled_mailbox = false;
    bool release_source_peers = false;
    OpeningHandoff::DispatchInterval dispatch_interval{};
    bool poll_after_claim = false;
    bool poll_other_cpu = false;
    // Single selected worker. Published by receipt_claim, unchanged until
    // the dispatcher collects that command and authorizes another one.
    int receipt_claim_cpu = -1;
    // A hint, never authorization. Commands are stable and unique per run.
    std::atomic<const Command*> receipt_claim{nullptr};
    ReceiptWake receipt_wake = ReceiptWake::Locked;
    Time receipt_timer_lead_us = 0; // selected worker only, before an interior release
    Time receipt_timer_spin_us = 0;
    const AdaptiveWait* waiting = nullptr; // immutable plan storage, selected during prepare()
    detail::PressureMonitor pressure;
    detail::PollLimit polling;
    bool monitor_policy = false;
    bool inline_receipts = false;
    // A single local source lane can wait on the release itself. Reservation
    // assignment is revocable until dispatch, under the scheduler mutex.
    bool direct = false;
    Command* reservation = nullptr;
    std::exception_ptr dispatch_error;
    std::optional<Diagnostic> dispatch_issue;
    std::map<std::string,State> states;
    std::map<std::string,Lane> lanes;
    std::vector<Command> commands;
    CpuReport report;
    detail::Outputs outputs;
    std::vector<CpuValue> discarded;
    std::vector<Command*> notifications;
    std::vector<Lane*> receipts;
    struct ReceiptSample {
        ReceiptTrace trace;
        // The dispatcher may take the receipt before the worker notifies.
        // Keep the stamp per immutable command until the team has drained.
        std::atomic<Time> notifying{-1};
        Time notified = -1; // worker only, read after drain
        OpeningHandoff::ReceiptTimer timer{};
        int claim_cpu = -1;
    };
    std::unique_ptr<ReceiptSample[]> samples;
    ReceiptTrace* receipt_trace = nullptr;
    OpeningTrace* opening = nullptr;
    OpeningHandoff* handoffs = nullptr;
    Time last_checked = -1, last_checking = -1;
    bool audit_activity = false, audit_dispatch = false, audit_locks = false;
    OpeningHandoff::Activity last_supervision{};
    OpeningHandoff::Wait prior_wait{};
    std::function<Time()> queue_sample;
    DispatcherActivity activity = DispatcherActivity::Handoff;
    ReceiptSample& sample_for(const Command& cmd) { return samples[&cmd-commands.data()]; }
    std::vector<TimingEvent> events;
    std::atomic<std::size_t> in_flight{0};
    std::bitset<1024> busy_cpus;
    std::size_t ready_workers = 0;
    std::size_t next = 0; // Ordered dispatch cursor, protected by mutex.
    Command* deferred = nullptr; // dispatcher only, at most one adjacent decision
    OpeningHandoff* deferred_sample = nullptr;

    Impl(Graph g, Plan p, CpuProgram registry, CpuClock mode)
        : graph(std::move(g)), plan(std::move(p)), program(std::move(registry)),
          clock(mode), manual(plan.boundary().at) {
        for (const auto& s : plan.slots()) states.emplace(s.task.id,State::Pending);
    }

    Time now() const {
        if (clock == CpuClock::Manual) return manual.load(std::memory_order_relaxed);
        const auto delta = std::chrono::duration_cast<Micros>(Steady::now()-epoch).count();
        const Time start = plan.boundary().at;
        if (delta <= 0) return start;
        constexpr auto limit = std::numeric_limits<Time>::max();
        return delta > limit-start ? limit : start+delta;
    }

    // Keep all timed waits on the plan's original epoch. Reconstructing a
    // deadline from two clock reads adds any preemption between the reads.
    Steady::time_point release_time(Time at,Steady::time_point wall) const {
        const Time offset = at-plan.boundary().at;
        const auto cap = wall+std::chrono::seconds(60);
        if (offset>std::chrono::duration_cast<Micros>(cap-epoch).count()) return cap;
        return epoch+Micros(offset);
    }

    bool early() const { return program.wake_ahead_us || waiting; }

    bool worker_hints() const {
        return waiting ? waiting->max_polling_workers>0 : program.wake_ahead_us!=0;
    }

    bool interior_timers_allowed() const {
        return !worker_hints() || (waiting && waiting->window_release_only);
    }

    bool timer_enabled(Time at) const {
        if (!waiting) return true;
        if (waiting->window_release_only) return at==plan.boundary().at;
        return !waiting->initial_release_only || at==0;
    }

    Time lead_for(detail::WaitWindow& wait,Time at) const {
        if (!timer_enabled(at)) return 0;
        return waiting ? wait.lead(at) : program.wake_ahead_us;
    }

    void sample(detail::WaitWindow& wait,Steady::time_point wake) const {
        if (waiting)
            wait.observe(std::chrono::duration_cast<Micros>(Steady::now()-wake).count());
    }

    static Time timestamp(Steady::time_point at=Steady::now()) {
        return std::chrono::duration_cast<Micros>(at.time_since_epoch()).count();
    }

    void wait_release(Lock& lock,Time at,Steady::time_point check_at,detail::WaitWindow& wait,
                      Time floor=0,OpeningTrace* trace=nullptr) {
        const auto wall = Steady::now();
        const auto due = release_time(at,wall);
        // A supervised stream may bring only its dispatcher back early.
        // Do not move the release, arm another worker or extend check_at.
        const bool interior = &wait==&dispatch_wait && at>plan.boundary().at;
        using Kind = OpeningHandoff::Wait::Kind;
        const bool trace_wait = interior && audit_dispatch;
        const int before_cpu = trace_wait ? current_cpu() : -1;
        auto record_wait = [&](Kind kind,Steady::time_point until,Time queued=-1) {
            if (!trace_wait) return;
            prior_wait = {kind,std::chrono::duration_cast<Micros>(wall-epoch).count(),
                          std::chrono::duration_cast<Micros>(until-epoch).count(),
                          std::chrono::duration_cast<Micros>(Steady::now()-epoch).count(),
                          before_cpu,current_cpu()};
            if (queued>=0) {
                const auto after = queue_sample();
                if (after>=queued) prior_wait.queue_ns = after-queued;
            }
        };
        const auto target = due-Micros(std::max(floor,lead_for(wait,at)));
        const auto wake = std::min(target,check_at);
        if (wall<wake) {
            if (samples) activity = DispatcherActivity::Timer;
            bool timeout;
            // No procfs reads in a spin interval or outside an explicit
            // queue audit. Keep the deadline fixed before taking samples.
            const auto queued = trace_wait && queue_sample ? queue_sample() : -1;
            const bool audit = audit_locks && audit_dispatch && handoffs && in_flight;
            auto sleep = [&] {
                if (audit) dispatch_interval.park = {};
                const auto* active = park && interior ? receipt_lane->active : nullptr;
                if (active && active!=parked) {
                    parked = active;
                    // Charge from the original wait decision. Never poll past
                    // the selected slot, next release or supervision check.
                    const auto until = std::min({wall+Micros(receipt_park_spin_us),wake,
                                                 release_time(active->slot->finish,wall)});
                    auto* sample = audit ? &dispatch_interval.park : nullptr;
                    if (sample) sample->budget_us = receipt_park_spin_us;
                    timeout = park->wait(lock,until,wake,epoch,sample);
                } else timeout = changed.wait_until(lock,wake)==std::cv_status::timeout;
            };
            if (audit)
                measure_opening(dispatch_interval.begin,dispatch_interval.end,dispatch_interval.activity,sleep);
            else sleep();
            record_wait(timeout ? Kind::Timeout : Kind::Wake,wake,queued);
            if (timeout && wake==target) {
                if (trace) {
                    trace->timer = timestamp(wake);
                    trace->returned = timestamp();
                }
                if (timer_enabled(at)) sample(wait,wake);
            }
            return;
        }
        const auto until = std::min(due,check_at);
        if (wall>=until) return;
        // Every interrupt is published under mutex. No work is authorized
        // here. Recheck receipts, timing and supervision on reacquisition.
        interrupt_poll.store(false,std::memory_order_relaxed);
        if (samples) activity = DispatcherActivity::Poll;
        lock.unlock();
        while (!interrupt_poll.load(std::memory_order_relaxed) && Steady::now()<until)
            pause_worker();
        lock.lock();
        record_wait(Kind::Poll,until);
    }

    struct Observers {
        bool remote, any;
        static Observers from(const CpuHooks& hooks) {
            return {hooks.supervise && hooks.terminal,hooks.supervise || hooks.timing || hooks.terminal};
        }
    };
    std::optional<Diagnostic> prepare(Observers observers,detail::Rotation* rotation=nullptr) {
        if (!plan.cpu().empty() && clock!=CpuClock::Steady)
            return Diagnostic{Error::InvalidProgram,{},"CPU schedule requires steady clock"};
        if (program.wake_ahead_us<0 || program.wake_ahead_us>1000 ||
            (program.wake_ahead_us && clock!=CpuClock::Steady))
            return Diagnostic{Error::InvalidProgram,{},"worker wake-ahead needs steady clock and 0..1000 us"};
        if (plan.slots().size() > program.max_tasks)
            return Diagnostic{Error::Capacity,{},"task capacity"};
        if (auto error = validate(graph,plan)) return error;
        if (const auto& limits = plan.cpu().admission)
            if (auto error = detail::check_cpu_headroom(*limits)) return error;
        if (const auto& config = plan.cpu().adaptive_wait) {
            if (program.wake_ahead_us)
                return Diagnostic{Error::InvalidProgram,{},"choose adaptive or fixed wake-ahead"};
            const bool scoped = config->initial_release_only || config->window_release_only;
            if (!scoped || (observers.remote && (config->window_release_only || plan.boundary().at==0))) {
                waiting = &*config;
                dispatch_wait.configure(*waiting,false,&pressure);
            }
        }
        std::map<std::string,std::size_t> counts;
        std::vector<const Slot*> ordered;
        for (const auto& s : plan.slots()) {
            const auto& t = s.task;
            if (!(t.timeout==TimeoutPolicy{})) monitor_policy = true;
            const auto callback = program.callbacks.find(t.id);
            if (!program.cpu_lanes.count(t.lane))
                return Diagnostic{Error::InvalidProgram,t.id,"undeclared CPU lane"};
            if (callback == program.callbacks.end() || !callback->second)
                return Diagnostic{Error::InvalidProgram,t.id,"missing callback"};
            ++counts[t.lane];
            ordered.push_back(&s);
        }
        if (counts.size() > program.max_workers)
            return Diagnostic{Error::Capacity,{},"worker capacity"};
        if (program.callbacks.size() != ordered.size())
            return Diagnostic{Error::InvalidProgram,{},"unused callback"};
        outputs = plan.boundary().outputs;
        std::map<std::string,const CpuValue*> publications;
        for (const auto& [id,prior] : outputs) {
            // The planner can predict bindings, never publication. Reserve
            // stable cells and populate them only after predecessor drain.
            if (rotation) program.imports.try_emplace(id);
            const auto it = program.imports.find(id);
            if (it == program.imports.end() || (!rotation && (!it->second || !it->second->has_value())))
                return Diagnostic{Error::InvalidProgram,id,"missing imported value"};
            publications.emplace(id,&it->second);
        }
        if (program.imports.size() != outputs.size())
            return Diagnostic{Error::InvalidProgram,{},"unused import"};
        if (!plan.boundary().remote.empty() && (!observers.remote || !program.exchange))
            return Diagnostic{Error::InvalidProgram,{},"remote inputs need supervised exchange"};
        for (const auto& [id,v] : plan.boundary().remote) {
            outputs.emplace(id,v);
            publications.emplace(id,&program.imports[id]);
        }
        const bool local = clock==CpuClock::Steady && !plan.cpu().has_thread_settings() &&
                           !observers.any && !monitor_policy;
        direct = local && counts.size()==1 &&
                 std::all_of(ordered.begin(),ordered.end(),[](auto* s){return s->task.source.has_value();});
        inline_receipts = local && !direct;
        for (const auto& [name,count] : counts) {
            auto& lane = lanes.try_emplace(name,count).first->second;
            if (rotation) lane.polling = rotation->lanes[name];
            if (plan.cpu().admission) lane.pin = detail::pinned_cpu(plan.cpu(),name);
            // A direct lane owns the dispatch timer and never waits on a mailbox.
            if (waiting) lane.waiting.configure(*waiting,!direct,&pressure);
            lane.slots.reserve(count);
        }
        std::sort(ordered.begin(),ordered.end(),[](const Slot* a,const Slot* b) {
            return std::tie(a->start,a->task.id) < std::tie(b->start,b->task.id);
        });
        report.revision = plan.revision();
        report.records.resize(ordered.size());
        commands.reserve(ordered.size());
        discarded.reserve(ordered.size());
        notifications.reserve(lanes.size()+1);
        receipts.reserve(lanes.size());
        if (rotation && observers.remote) {
            opening = rotation->opening;
            handoffs = rotation->handoffs;
            interior_poll_us = rotation->interior_poll_us;
            if (!rotation->receipt_lane.empty()) {
                auto lane = lanes.find(rotation->receipt_lane);
                if (lane!=lanes.end()) {
                    receipt_lane = &lane->second;
                    receipt_poll_us = rotation->receipt_poll_us;
                    receipt_post_spin_us = rotation->receipt_post_spin_us;
                    receipt_park_spin_us = rotation->receipt_park_spin_us;
                    if (receipt_park_spin_us) park = std::make_unique<detail::ReceiptPark>();
                    defer_timed_mailbox = rotation->defer_timed_mailbox;
                    defer_signaled_mailbox = rotation->defer_signaled_mailbox;
                    release_source_peers = rotation->release_source_peers;
                    poll_after_claim = rotation->poll_after_claim;
                    poll_other_cpu = rotation->poll_other_cpu;
                    receipt_wake = rotation->receipt_wake;
                    receipt_timer_lead_us = rotation->receipt_timer_lead_us;
                    receipt_timer_spin_us = rotation->receipt_timer_spin_us;
                }
            }
            audit_dispatch = rotation->audit_dispatch;
            if (audit_dispatch) queue_sample = rotation->queue_sample;
            audit_activity = rotation->audit_activity || audit_dispatch;
            if (handoffs && ordered.size()>rotation->handoff_capacity &&
                (audit_dispatch || ordered[rotation->handoff_capacity]->start==plan.boundary().at))
                return Diagnostic{Error::Invariant,{},"opening handoff capacity"};
        }
        if (rotation && rotation->receipt_trace && observers.remote) {
            receipt_trace = rotation->receipt_trace;
            audit_locks = rotation->audit_locks;
            samples = std::make_unique<ReceiptSample[]>(ordered.size());
        }
        // Keep the report and its storage cells in canonical order. Only
        // change the handoff order of independent, simultaneous reservations.
        std::vector<std::size_t> order;
        if (rotation && rotation->earliest_start_limit) {
            order.resize(ordered.size());
            std::iota(order.begin(),order.end(),std::size_t{0});
            const auto& ranks = rotation->tiebreak_ranks;
            const auto rank = [&](const Slot& slot) {
                const auto it = ranks.find(slot.task.lane);
                return it==ranks.end() ? ranks.size() : it->second;
            };
            std::sort(order.begin(),order.end(),[&](auto i,auto j) {
                const auto& a = *ordered[i];
                const auto& b = *ordered[j];
                if (a.start!=b.start) return a.start<b.start;
                if (a.cpu_start_limit()!=b.cpu_start_limit())
                    return a.cpu_start_limit()<b.cpu_start_limit();
                if (!ranks.empty()) {
                    const auto ra = rank(a), rb = rank(b);
                    if (ra!=rb) return ra<rb;
                }
                return i<j;
            });
        }
        for (std::size_t i=0; i<ordered.size(); ++i) {
            const auto index = order.empty() ? i : order[i];
            const Slot* slot = ordered[index];
            auto& r = report.records[index];
            r.task = slot->task.id;
            r.lane = slot->task.lane;
            r.sequence = slot->sequence;
            r.planned = slot->start;
            auto& metadata = outputs[r.task];
            metadata.type = slot->task.output_type;
            publications.emplace(r.task,&r.output);
            commands.push_back({slot,&r,&program.callbacks.at(r.task),&states.at(r.task),
                                &lanes.at(r.lane),&metadata});
            commands.back().lane->slots.push_back(&commands.back());
            if (rotation) commands.back().storage = std::make_shared<std::any>();
        }
        if (rotation && interior_poll_us) {
            // Only the first decision waits for a release. A selected peer
            // may be later in the same burst after start-limit ordering.
            std::size_t first = 0;
            const auto& selected = rotation->interior_poll_lanes;
            for (std::size_t i=0; i<commands.size(); ++i) {
                const auto& slot = *commands[i].slot;
                if (slot.start!=commands[first].slot->start) first = i;
                // Decide from the immutable plan, even if a peer is later cancelled.
                if (rotation->interior_poll_single &&
                    (i!=first || (i+1<commands.size() && commands[i+1].slot->start==slot.start))) continue;
                if (slot.start>plan.boundary().at && (selected.empty() || selected.count(slot.task.lane)))
                    commands[first].poll_release = true;
            }
        }
        if (receipt_lane && receipt_wake==ReceiptWake::Timer && !rotation->peer_timer_lane.empty() &&
            interior_timers_allowed()) {
            // Merge the two lane schedules once. Equal start limits and adjacency
            // are unnecessary: the timers never share a grant or a mailbox.
            auto peer = lanes.find(rotation->peer_timer_lane);
            if (peer!=lanes.end()) {
                const auto& slots = receipt_lane->slots;
                auto next = slots.begin();
                for (auto* cmd : peer->second.slots) {
                    const auto at = cmd->slot->start;
                    if (at<=plan.boundary().at) continue;
                    while (next!=slots.end() && (*next)->slot->start<at) ++next;
                    if (next==slots.end()) break;
                    if ((*next)->slot->start==at) {
                        cmd->pair_timer = true;
                        peer->second.has_pair_timer = true;
                    }
                }
            }
        }
        if (rotation && observers.remote && rotation->wake_pair.size()==2 && !worker_hints()) {
            auto a = lanes.find(rotation->wake_pair[0]), b = lanes.find(rotation->wake_pair[1]);
            if (a!=lanes.end() && b!=lanes.end() && a!=b) {
                for (std::size_t i=1; i<commands.size(); ++i) {
                    auto& first = commands[i-1];
                    auto& second = commands[i];
                    if (!((first.lane==&a->second && second.lane==&b->second) ||
                          (first.lane==&b->second && second.lane==&a->second))) continue;
                    if (first.slot->start!=second.slot->start ||
                        first.slot->cpu_start_limit()!=second.slot->cpu_start_limit() ||
                        !first.slot->task.source || !second.slot->task.source) continue;
                    if (rotation->timed_pair) {
                        // Independent mailboxes. A singleton on either lane must
                        // keep its ordinary signal, even between two pairs.
                        if (first.slot->start>plan.boundary().at) {
                            first.pair_timer = second.pair_timer = true;
                            first.lane->has_pair_timer = second.lane->has_pair_timer = true;
                        }
                        continue;
                    }
                    first.pair_next = true;
                    if (!rotation->deferred_pair)
                        a->second.wake_gate = b->second.wake_gate = &a->second;
                }
            }
        }
        const auto offset = rotation ? rotation->ticket : 0;
        if (commands.size()>SIZE_MAX-offset) return Diagnostic{Error::Overflow,{},"poll ticket"};
        if (const auto* wait = waiting; wait && worker_hints() &&
            static_cast<std::size_t>(wait->normal_limit())<lanes.size()) {
            const auto limit = static_cast<std::size_t>(wait->normal_limit());
            std::vector<detail::PollTurn> burst;
            burst.reserve(lanes.size());
            for (std::size_t i=0; i<commands.size();) {
                const auto at = commands[i].slot->start;
                burst.clear();
                while (i<commands.size() && commands[i].slot->start==at) {
                    auto& cmd = commands[i++];
                    burst.push_back({&cmd.lane->polling,cmd.slot->cpu_start_limit(),&cmd.record->poll_offer});
                }
                // A supervised activation can arm the first burst in advance.
                if (timer_enabled(at) && (observers.remote || at>(rotation ? 0 : plan.boundary().at)) &&
                    burst.size()>limit) {
                    detail::assign_timers(burst,limit,offset+i,wait->poll_policy);
                    for (auto j=i-burst.size(); j<i; ++j)
                        commands[j].poll_rank = commands[j].lane->polling.rank;
                }
            }
        }
        if (rotation) {
            rotation->ticket += commands.size();
            for (const auto& [id,lane] : lanes) rotation->lanes[id] = lane.polling;
        }
        if (inline_receipts) {
            // Bound work under one lock. Large releases retain individual
            // decisions, as do supervised or observed plans.
            for (std::size_t i=0; i<commands.size();) {
                const Time start = commands[i].slot->start;
                auto end = i+1;
                while (end<commands.size() && commands[end].slot->start==start) ++end;
                // Only add timers for simultaneous releases. A worker
                // already waiting early can also cover a singleton if
                // the dispatcher is preempted at the release boundary.
                if (end-i<=8 && (end-i>1 || worker_hints())) {
                    commands[i].batch = end-i;
                    if (!early() && start>plan.boundary().at)
                        for (auto j=i; j<end; ++j) commands[j].lane->simultaneous.push_back(i);
                    if (worker_hints())
                        for (auto j=i; j<end; ++j) commands[j].group = i;
                }
                i = end;
            }
        }
        // No record or map node moves between binding and worker join.
        for (auto& cmd : commands) {
            const auto& inputs = cmd.slot->task.inputs;
            cmd.ports.reserve(inputs.size());
            cmd.arrivals.reserve(inputs.size());
            for (const auto& b : inputs) {
                cmd.ports.push_back({&outputs.at(b.producer),publications.at(b.producer),
                                     &cmd.inputs[b.port]});
                cmd.arrivals.push_back({b.port,b.producer,0,{}});
            }
        }
        return {};
    }

    // Called without the inbox lock, only for prevalidated local releases.
    // The cursor prevents duplicate claims. The mailbox is still mandatory.
    void assist(std::size_t first,detail::PollPermit* permit=nullptr) {
        Lock schedule_lock(mutex,std::try_to_lock);
        if (!schedule_lock || shutdown || stopping || next!=first || in_flight ||
            !notifications.empty() || dispatch_error || dispatch_issue ||
            now()<commands[first].slot->start) return;
        if (permit) permit->release();
        try {
            dispatch_due(schedule_lock,Steady::time_point::max());
        } catch (...) {
            dispatch_error = std::current_exception();
        }
        if (dispatch_error || dispatch_issue) changed.notify_one();
    }

    bool timer_lane(const Lane& lane) const {
        return lane.has_pair_timer ||
               (receipt_wake==ReceiptWake::Timer && &lane==receipt_lane && interior_timers_allowed() && !lane.wake_gate);
    }

    // An opening-only hint has no work on a lane first used later in
    // the window. Such a receiver needs only its first grant, unless
    // another timer explicitly uses the epoch (including a peer timer).
    bool needs_arm(const Lane& lane) const {
        return !lane.simultaneous.empty() || timer_lane(lane) ||
               (worker_hints() && !lane.slots.empty() && timer_enabled(lane.slots.front()->slot->start));
    }

    void await_command(Lane& lane,Lock& lock,std::size_t& hint) {
        const auto ready = [&]{return lane.pending || lane.closed;};
        const auto* config = waiting;
        if (!lane.armed && needs_arm(lane))
            lane.ready.wait(lock,[&]{return lane.armed || lane.closed;});
        auto await_interior = [&] {
            const Time lead = lane.has_pair_timer ? 0 : receipt_timer_lead_us;
            while (!ready() && hint<lane.slots.size()) {
                const auto* cmd = lane.slots[hint];
                if (lane.has_pair_timer && !cmd->pair_timer) {
                    ++hint;
                    continue;
                }
                const auto at = cmd->slot->start;
                const auto wall = Steady::now();
                const auto due = release_time(at,wall);
                // A cap is only an intermediate clock check. A lead
                // without a spin budget is still just a hint.
                const auto wake = lead && due-wall<std::chrono::seconds(60)
                                  ? std::max(epoch,due-Micros(lead)) : due;
                if (at==plan.boundary().at || wall>=wake) {
                    ++hint;
                    continue;
                }
                // Set and clear under the same lock as pending. The waiter
                // must recheck pending before parking again, even on timeout.
                const bool selected = &lane==receipt_lane && (!lead || receipt_timer_spin_us);
                auto* trace = selected && audit_locks && audit_dispatch && handoffs
                              ? &sample_for(*cmd).timer : nullptr;
                if (trace) trace->armed = std::max<Time>(0,std::chrono::duration_cast<Micros>(wall-epoch).count());
                lane.timed_wait = cmd;
                const bool signaled = lane.ready.wait_until(lock,wake,ready);
                if (selected && !signaled && (trace || receipt_timer_spin_us)) {
                    const auto expired = now();
                    if (expired>=at-lead) {
                        if (trace) trace->expired = expired-plan.boundary().at;
                        // Keep this exact waiter registered while unlocked.
                        // Poll only after the preceding decision, never past
                        // the original release budget or the start limit.
                        // The early interval gives no execution permission.
                        // A delayed wake never slides the stop time.
                        const auto limit = at+std::min(receipt_timer_spin_us,cmd->slot->cpu_start_limit()-at);
                        if (expired<limit && lane.decided.load(std::memory_order_relaxed)==hint) {
                            if (trace) trace->until = limit-plan.boundary().at;
                            const auto until = release_time(limit,Steady::now());
                            lock.unlock();
                            while (lane.decided.load(std::memory_order_relaxed)==hint && Steady::now()<until)
                                pause_worker();
                            if (trace) trace->relocking = now()-plan.boundary().at;
                            lock.lock();
                            if (trace) trace->relocked = now()-plan.boundary().at;
                        }
                    }
                }
                lane.timed_wait = nullptr;
                // An earlier grant can interrupt this wait. Keep the hint
                // until the target is reached, including waits capped at 60s.
            }
        };
        // With opening-only polling, leave the first slot to the adaptive
        // path below. Both paths advance the same cursor under the mailbox lock.
        if (!worker_hints() && timer_lane(lane)) await_interior();
        while (!ready() && hint<lane.simultaneous.size()) {
            const auto first = lane.simultaneous[hint];
            const auto wall = Steady::now();
            const auto due = release_time(commands[first].slot->start,wall);
            if (wall<due) {
                lane.ready.wait_until(lock,due,ready);
                continue;
            }
            ++hint;
            lock.unlock();
            assist(first);
            lock.lock();
        }
        while (worker_hints() && !ready() && hint<lane.slots.size()) {
            const auto decided = lane.decided.load(std::memory_order_relaxed);
            if (hint<decided) {
                hint = decided;
                continue;
            }
            const auto* cmd = lane.slots[hint];
            const auto at = cmd->slot->start;
            if (!timer_enabled(at)) {
                if (timer_lane(lane)) await_interior();
                break; // a timer never authorizes execution
            }
            const auto lead = config ? lane.waiting.lead(at,cmd->poll_rank) : program.wake_ahead_us;
            const auto wall = Steady::now();
            const auto due = release_time(at,wall);
            const auto wake = due-Micros(lead);
            if (wall<wake) {
                if (!lane.ready.wait_until(lock,wake,ready) && lead)
                    sample(lane.waiting,wake);
                continue;
            }
            ++hint;
            const auto grace = config ? detail::poll_grace(lead,*cmd->slot) :
                               cmd->group!=SIZE_MAX ? std::min<Time>(lead,50) : lead;
            const auto until = due+Micros(grace);
            if (!lead) ++lane.waiting.stats.worker_fallbacks;
            if (wall>=until) {
                // A late timer can still assist, but never spin again.
                if (cmd->group!=SIZE_MAX) {
                    lock.unlock();
                    assist(cmd->group);
                    lock.lock();
                }
                continue;
            }
            detail::PollPermit permit(polling,lane.waiting.limit);
            if (config) {
                if (!permit) {
                    ++lane.waiting.stats.worker_fallbacks;
                    if (wall<due) lane.ready.wait_until(lock,due,ready);
                    if (!ready() && cmd->group!=SIZE_MAX) {
                        lock.unlock();
                        assist(cmd->group);
                        lock.lock();
                    }
                    continue;
                }
                ++lane.waiting.stats.worker_polls;
                lane.waiting.stats.extra_polls += lane.waiting.extra;
            }
            lock.unlock();
            if (cmd->group!=SIZE_MAX) {
                while (lane.decided.load(std::memory_order_relaxed)<hint && Steady::now()<due)
                    pause_worker();
                if (lane.decided.load(std::memory_order_relaxed)<hint) assist(cmd->group,&permit);
            }
            // A peer may already be dispatching the group. Keep the same
            // permit briefly to avoid parking just before its handoff.
            if (!config || permit) {
                while (lane.decided.load(std::memory_order_relaxed)<hint && Steady::now()<until)
                    pause_worker();
                permit.release();
            }
            lock.lock();
            // The dispatcher can be suspended beyond the hint. Block for a
            // command instead of polling again for this same reservation.
        }
        (lane.wake_gate ? lane.wake_gate->ready : lane.ready).wait(lock,ready);
    }

    Command* await_reservation(Lane& lane,Lock& lock,std::size_t previous) {
        // After posting a receipt, park directly for the earliest possible
        // successor. No need to be woken just to set a timer. If the caller
        // is still retiring the receipt on wake we must await its decision.
        if (previous && previous<lane.slots.size() && !reservation && !stopping && !shutdown) {
            const auto wall = Steady::now();
            const auto at = lane.slots[previous]->slot->start;
            const auto wake = release_time(at,wall)-Micros(lead_for(lane.waiting,at));
            if (wall<wake && changed.wait_until(lock,wake)==std::cv_status::timeout)
                sample(lane.waiting,wake);
        }
        for (;;) {
            lane.ready.wait(lock,[&]{return reservation || shutdown;});
            if (shutdown) return nullptr;
            const auto at = reservation->slot->start;
            while (!stopping && !shutdown && now()<at)
                wait_release(lock,at,Steady::time_point::max(),lane.waiting);
            if (shutdown) return nullptr;
            auto* cmd = reservation;
            if (!dispatch(lock,*cmd,Steady::time_point::max())) return nullptr;
            reservation = nullptr;
            if (lane.active) return cmd;
            changed.notify_one(); // Rejected or cancelled, no receipt will follow.
        }
    }

    void execute(Lane& lane,bool pooled=false) {
        // Prepare the owners on the threads that fill them. This also keeps
        // first use of a per-thread allocator outside the activation window.
        try {
            for (auto* cmd : lane.slots)
                if (!cmd->storage) cmd->storage = std::make_shared<std::any>();
        } catch (...) {
            Lock lock(mutex);
            dispatch_error = std::current_exception();
            changed.notify_one();
            return;
        }
        {
            Lock lock(mutex);
            ++ready_workers;
            changed.notify_one();
        }
        receive(lane,pooled);
    }

    void receive(Lane& lane,bool pooled) {
        std::size_t hint = 0;
        for (;;) {
            Lock lock(direct ? mutex : lane.mailbox());
            Command* cmd = nullptr;
            if (direct) {
                try {
                    cmd = await_reservation(lane,lock,hint);
                } catch (...) {
                    dispatch_error = std::current_exception();
                }
                if (!cmd) {
                    if (!shutdown) {
                        reservation = nullptr;
                        changed.notify_one();
                    }
                    return;
                }
                hint = cmd->slot->sequence;
            } else {
                await_command(lane,lock,hint);
                if (!lane.pending) return;
                cmd = lane.pending;
                lane.pending = nullptr;
            }
            // Publish both successful and rejected claims under the inbox
            // lock, before contending for the receipt lock.
            const Time start = now();
            lane.claimed = start;
            if (&lane==receipt_lane) {
                const bool trace = audit_locks && audit_dispatch && handoffs;
                const int cpu = poll_other_cpu || trace ? current_cpu() : -1;
                if (trace) sample_for(*cmd).claim_cpu = cpu;
                if (poll_after_claim && start<cmd->slot->cpu_start_limit()) {
                    if (poll_other_cpu) receipt_claim_cpu = cpu;
                    receipt_claim.store(cmd,std::memory_order_release);
                }
            }
            Receipt receipt{cmd,{},start,{}};
            if (start < cmd->slot->cpu_start_limit()) receipt.started = start;
            lock.unlock();
            OpeningHandoff::WorkerExecution* execution = nullptr;
            auto invoke = [&] {
                try {
                    CpuCall call{*cmd->slot,*cmd->record->snapshot,cmd->inputs};
                    call.started_us = start;
                    call.boundary_us = plan.boundary().at;
                    if (clock==CpuClock::Steady) call.epoch = epoch;
                    auto value = (*cmd->callback)(call);
                    if (value.has_value()) {
                        *cmd->storage = std::move(value);
                        receipt.output = std::move(cmd->storage);
                    }
                } catch (...) {
                    // Exceptions and empty outputs both close the slot without publication.
                }
            };
            if (receipt.started) {
                if (audit_locks && audit_dispatch && handoffs) {
                    execution = &handoffs[cmd->record-report.records.data()].execution;
                    measure_opening(execution->begin,execution->end,execution->activity,invoke);
                } else invoke();
            }
            bool wake = false, parked_wait = false;
            {
                const Time posting = audit_locks ? now() : -1;
                if (execution) execution->posting = posting-plan.boundary().at;
                Lock post(inline_receipts ? commit : mutex,std::defer_lock);
                if (receipt_post_spin_us && &lane==receipt_lane && receipt.started) {
                    // Only retry acquisition. Completion is still measured
                    // under the original mutex, including any blocking wait.
                    using Path = OpeningHandoff::ReceiptPost::Path;
                    const auto wall = Steady::now();
                    const auto until = std::min(wall+Micros(receipt_post_spin_us),
                                                release_time(cmd->slot->finish,wall));
                    auto path = Path::Immediate;
                    if (!post.try_lock()) {
                        path = Path::Retry;
                        while (Steady::now()<until) {
                            if (post.try_lock()) break;
                            pause_worker();
                        }
                        if (!post) {
                            path = Path::Blocking;
                            post.lock();
                        }
                    }
                    if (audit_locks && audit_dispatch && handoffs) {
                        auto& sample = handoffs[cmd->record-report.records.data()].receipt_post;
                        sample = {path,receipt_post_spin_us,
                                  std::chrono::duration_cast<Micros>(wall-epoch).count(),
                                  std::chrono::duration_cast<Micros>(until-epoch).count()};
                    }
                } else post.lock();
                if (receipt.started) receipt.finished = now();
                lane.receipt.emplace(std::move(receipt));
                if (inline_receipts) {
                    bool ok = false;
                    std::exception_ptr error;
                    try {
                        ok = collect(lane);
                    } catch (...) {
                        error = std::current_exception();
                    }
                    // A future release already has a timer. Only a drain,
                    // an explicit waiter or the sole adaptive timer needs
                    // a handshake when the last active callback returns.
                    if (ok) ++report.receipts.inline_retired;
                    const bool observed = terminal_waiters!=0;
                    const bool sole_timer = early() && !worker_hints();
                    if (ok && !observed && (in_flight || (!draining && !sole_timer))) continue;
                    post.unlock();
                    Lock control(mutex);
                    ++report.receipts.scheduler_syncs;
                    if (error) dispatch_error = error;
                    else if (!ok) dispatch_issue = Diagnostic{Error::Invariant,{},"unmatched CPU receipt"};
                    if (observed) terminal_changed.notify_all();
                    wake = (!in_flight && (next==commands.size() || sole_timer)) ||
                           dispatch_issue || dispatch_error;
                } else {
                    ++report.receipts.scheduler_syncs;
                    wake = receipts.empty();
                    receipts.push_back(&lane);
                    if (samples) {
                        auto& trace = sample_for(*cmd).trace;
                        trace.posting = posting;
                        trace.first = wake;
                        trace.activity = activity;
                        trace.queued = now();
                    }
                    if (wake && park) parked_wait = park->interrupt();
                }
                if (wake && (early() || interior_poll_us || receipt_poll_us))
                    interrupt_poll.store(true,std::memory_order_relaxed);
            }
            if (wake) {
                if (samples) sample_for(*cmd).notifying.store(now(),std::memory_order_relaxed);
                if (parked_wait) park->notify();
                else changed.notify_one();
                if (audit_locks && audit_dispatch && handoffs) sample_for(*cmd).notified = now();
            }
            // Once the last immutable assignment has posted its receipt,
            // this mailbox cannot receive another handoff. Return to the
            // persistent team now, without a second wakeup at global drain.
            // The dispatcher still owns collection and joins every job.
            if (pooled && !inline_receipts && !direct && cmd==lane.slots.back()) return;
        }
    }

    void terminal(Command& cmd, Lane& lane) {
        auto& r = *cmd.record;
        // Queued receipts can be consumed by timing and terminal hooks
        // before join. Only unobserved local receipts may postpone copies.
        if (!inline_receipts) cmd.complete_issue();
        r.retired = now();
        r.released = lane.timeline.released();
        *cmd.state = State::Terminal;
        if (!inline_receipts) notifications.push_back(&cmd);
        if (!inline_receipts || !r.dispatched) terminal_changed.notify_all();
    }

    bool collect(Lane& lane) {
        const auto& ack = *lane.receipt;
        // Commands are stable and never reused within this single-use plan.
        if (!lane.active || ack.command != lane.active) return false;
        auto& r = *lane.active->record;
        const Slot& s = *lane.active->slot;
        if (*lane.active->state != State::HandedOff || !lane.timeline.complete(s.sequence))
            return false;
        r.started = ack.started;
        if (const auto* wait = waiting; wait && wait->pressure && timer_enabled(s.start)) {
            // A worker that missed entry records its claim in finished.
            const auto claim = ack.started.value_or(ack.finished);
            r.pressure_order = pressure.observe(*wait->pressure,claim-s.start,report.pressure);
        }
        r.finished = ack.finished;
        r.overrun = ack.finished > s.finish;
        if (!ack.started) {
            r.outcome = CpuOutcome::Rejected;
            lane.active->reject(Error::MissedSlot,"worker missed reservation");
        } else if (!ack.output) {
            r.outcome = CpuOutcome::Failed;
            lane.active->reject(Error::CallbackFailed,"exception or empty output");
        } else if (auto expired = s.expiry(ack.finished)) {
            // Never destroy a user payload under the scheduler mutex.
            discarded.push_back(ack.output);
            r.outcome = CpuOutcome::Expired;
            lane.active->reject(*expired,"late output");
        } else {
            r.outcome = CpuOutcome::Completed;
            r.output = ack.output;
            lane.active->metadata->finish = ack.finished;
            lane.active->metadata->stamp = r.snapshot->origin;
        }
        lane.free_at = ack.finished;
        auto* completed = lane.active;
        lane.active = nullptr;
        lane.receipt.reset();
        if (lane.pin) busy_cpus.reset(*lane.pin);
        terminal(*completed,lane);
        --in_flight;
        return true;
    }

    bool freeze(Command& cmd) {
        if (program.exchange) for (const auto& b : cmd.slot->task.inputs) {
            if (!plan.boundary().remote.count(b.producer)) continue;
            auto& value = program.imports.at(b.producer);
            if (value) continue;
            if (auto at = program.exchange->published(b.producer)) {
                outputs.at(b.producer).finish = *at;
                value = program.exchange->view(b.producer);
            }
        }
        return cmd.freeze();
    }

    void wake(Lane& lane,OpeningHandoff* sample) {
        if (sample && audit_activity) {
            measure_opening(sample->notifying,sample->notified,sample->notification,
                            [&]{ lane.signal(); });
        } else {
            if (sample) sample->notifying = now()-plan.boundary().at;
            lane.signal();
            if (sample) sample->notified = now()-plan.boundary().at;
        }
    }

    void flush_wake() {
        if (!deferred) return;
        wake(*deferred->lane,deferred_sample);
        deferred = nullptr;
    }

    // A supervised dispatch grants at most one command per check. Keep the
    // independent inbox closed until the next control unlock.
    struct MailboxRelease {
        Lock inbox;
        Lane* signal = nullptr;
        OpeningHandoff* sample = nullptr;
    };

    bool dispatch(Lock& schedule_lock,Command& cmd,Steady::time_point permit_until,
                  MailboxRelease* release=nullptr) {
        const Slot& s = *cmd.slot;
        auto& r = *cmd.record;
        auto& state = *cmd.state;
        Lane& lane = *cmd.lane;
        Lock inbox(lane.mailbox(),std::defer_lock);
        Lock publication(commit,std::defer_lock);
        if (inline_receipts) {
            inbox.lock();
            publication.lock();
        }
        r.decision = now();
        OpeningHandoff* sample = nullptr;
        if (handoffs && (audit_dispatch || s.start==plan.boundary().at)) {
            // Report order is canonical even if dispatch uses start_limit.
            sample = &handoffs[cmd.record-report.records.data()];
            *sample = {next,stopping ? -1 : last_checked,r.decision-plan.boundary().at};
            if (cmd.poll_release) sample->interior_floor_us = interior_poll_us;
            if (audit_activity && !stopping) {
                sample->checking = last_checking;
                sample->supervision = last_supervision;
                if (audit_dispatch) {
                    sample->wait = prior_wait;
                    prior_wait = {};
                }
            }
        }
        if (stopping || state == State::Cancelled || (report.degraded && s.task.timeout.skip_on_degrade)) {
            r.outcome = CpuOutcome::Cancelled;
        } else if (r.decision >= s.cpu_start_limit()) {
            cmd.reject(Error::MissedSlot,"dispatcher missed reservation");
            // No worker will claim this slot. Preserve the actual decision
            // delay so a stalled dispatcher cannot hide scheduling pressure.
            if (const auto* wait = waiting; wait && wait->pressure && timer_enabled(s.start))
                r.pressure_order = pressure.observe(*wait->pressure,r.decision-s.start,report.pressure);
        } else if (lane.timeline.released() != s.sequence-1 || lane.free_at > s.start) {
            cmd.reject(Error::Blocked,r.lane);
        } else if (const auto& cap = plan.cpu().admission; cap &&
                   (in_flight>=static_cast<std::size_t>(cap->max_in_flight) ||
                    (lane.pin && busy_cpus.test(*lane.pin)))) {
            cmd.reject(Error::Capacity,"CPU capacity held by prior handoff");
        } else if (freeze(cmd)) {
            if (!inline_receipts && !direct) inbox.lock();
            // Freezing a large snapshot or a suspended dispatcher can
            // consume the remaining lease after the control check.
            if (permit_until!=Steady::time_point::max() && Steady::now()>=permit_until) {
                stopping = report.supervision_stopped = true;
                r.snapshot.reset();
                r.outcome = CpuOutcome::Cancelled;
            } else {
                if (lane.active || lane.pending || lane.receipt || !lane.timeline.start(s.sequence))
                    return false;
                state = State::HandedOff;
                const auto active = ++in_flight;
                if (lane.pin) busy_cpus.set(*lane.pin);
                report.peak_in_flight = std::max(report.peak_in_flight,active);
                r.dispatched = now();
                lane.active = &cmd;
                if (direct) return true;
                if (sample && audit_locks && audit_dispatch && &lane==receipt_lane) {
                    auto& p = sample->receipt_poll;
                    p.selected = true;
                    p.budget_us = receipt_poll_us;
                    p.after_claim = poll_after_claim;
                    p.other_cpu = poll_other_cpu;
                    p.dispatch_cpu = current_cpu();
                }
                lane.pending = &cmd;
                lane.claimed.reset();
                if (worker_hints() || (receipt_timer_spin_us && &lane==receipt_lane))
                    lane.decided.store(s.sequence,std::memory_order_relaxed);
                // The dispatcher is already at or past this release. Only a
                // waiter on this exact command is guaranteed a due timeout.
                const bool timed = lane.timed_wait==&cmd;
                if (inline_receipts) publication.unlock();
                if (sample) sample->dispatched = *r.dispatched-plan.boundary().at;
                // Decide under the mailbox lock, using exactly the same
                // waiter identity as the notification fallback below.
                // Peer callbacks can post before the dispatcher returns
                // from notify_one. Exclude shared and paired handoffs.
                const bool delay_inbox = &lane==receipt_lane
                    ? (timed ? defer_timed_mailbox : defer_signaled_mailbox)
                    : release_source_peers && s.task.source && s.task.inputs.empty() && !cmd.pair_timer;
                if (release && delay_inbox && !deferred && !cmd.pair_next && !lane.wake_gate) {
                    release->inbox = std::move(inbox);
                    release->sample = sample;
                    release->signal = timed ? nullptr : &lane;
                    if (timed && sample) sample->notifying = sample->notified = -3;
                    return true;
                }
                inbox.unlock();
                if (timed) {
                    if (sample) sample->notifying = sample->notified = -3;
                    return true;
                }
                // Defer only the signal. Keep the ordinary supervision, lease,
                // cancellation and receipt checks between the two decisions.
                if (cmd.pair_next) {
                    deferred = &cmd;
                    deferred_sample = sample;
                } else {
                    if (deferred && !lane.wake_gate) {
                        // Both grants are visible. The first worker has its
                        // own condition and cannot rely on the second wake.
                        if (deferred_sample) deferred_sample->deferred_wake = true;
                        flush_wake();
                    } else if (deferred) {
                        if (deferred_sample) deferred_sample->notifying = deferred_sample->notified = -2;
                        deferred = nullptr;
                    }
                    if (receipt_wake==ReceiptWake::Unlocked && &lane==receipt_lane && !lane.wake_gate) {
                        // The grant and mailbox are final. A worker may post
                        // while notify_one returns, but only this dispatcher
                        // collects, after its next supervision check.
                        if (samples) activity = DispatcherActivity::Handoff;
                        schedule_lock.unlock();
                        if (sample) sample->unlocked_wake = true;
                        wake(lane,sample);
                        schedule_lock.lock();
                    } else wake(lane,sample);
                }
                return true;
            }
        }
        if (!direct && (worker_hints() || (receipt_timer_spin_us && &lane==receipt_lane)))
            lane.decided.store(s.sequence,std::memory_order_relaxed);
        if (!lane.timeline.cancel(s.sequence)) return false;
        terminal(cmd,lane);
        return true;
    }

    template<class Fn>
    void measure_opening(Time& begin,Time& end,OpeningHandoff::Activity& out,Fn fn) {
        detail::ThreadReading before,after;
        const auto start = Steady::now();
        const bool sampled = before.sample();
        fn();
        const bool measured = sampled && after.sample();
        const auto finish = Steady::now();
        begin = std::chrono::duration_cast<Micros>(start-epoch).count();
        end = std::chrono::duration_cast<Micros>(finish-epoch).count();
        out = {};
        const auto elapsed = std::chrono::duration_cast<std::chrono::nanoseconds>(finish-start);
        if (measured) {
            after.record(before,elapsed.count(),out);
#ifdef __linux__
            if (after.usage.ru_minflt>=before.usage.ru_minflt && after.usage.ru_majflt>=before.usage.ru_majflt) {
                out.minor_faults = after.usage.ru_minflt-before.usage.ru_minflt;
                out.major_faults = after.usage.ru_majflt-before.usage.ru_majflt;
            }
#endif
        }
    }

    void dispatch_due(Lock& lock,Steady::time_point permit_until,MailboxRelease* release=nullptr) {
        // With no active producer, no earlier output can arrive between
        // equal-start decisions. Each slot still freezes and claims separately.
        const auto count = in_flight || stopping ? 1 : commands[next].batch;
        const auto end = next+count;
        while (next<end) {
            if (!dispatch(lock,commands[next],permit_until,count==1 ? release : nullptr)) {
                dispatch_issue = Diagnostic{Error::Invariant,commands[next].slot->task.id,"invalid CPU handoff"};
                return;
            }
            ++next;
        }
    }

    void arm_mailboxes() {
        if (!direct) {
            for (auto& [name,lane] : lanes) {
                if (!needs_arm(lane)) continue;
                Lock inbox(lane.mailbox());
                lane.armed = true;
                inbox.unlock();
                lane.ready.notify_one();
            }
        }
    }

    // Move only a completed source over a contiguous set of completed
    // peers with the same release. Keep collection and timing in FIFO order.
    void prioritize_publication() {
        const auto begin = notifications.begin();
        auto chosen = std::find_if(begin,notifications.end(),[&](const Command* c) {
            return c->lane==receipt_lane && c->record->outcome==CpuOutcome::Completed;
        });
        if (chosen==notifications.end()) return;
        auto first = chosen;
        while (first!=begin && first[-1]->slot->start==(*chosen)->slot->start &&
               first[-1]->record->outcome==CpuOutcome::Completed)
            --first;
        if (first!=chosen) std::rotate(first,chosen,chosen+1);
    }

    // Never delay a due decision or extend the budget after an interrupt.
    bool poll_receipt(Lock& lock,Steady::time_point check_at) {
        const auto* active = receipt_lane->active;
        if (!active || stopping) return false;
        auto* trace = audit_locks && audit_dispatch && handoffs ?
            &handoffs[active->record-report.records.data()].receipt_poll : nullptr;
        // Never wait for the claim itself. A missing or stale hint uses the
        // ordinary interruptible wait, with the queue still under mutex.
        if (poll_after_claim && receipt_claim.load(std::memory_order_acquire)!=active) {
            if (trace) ++trace->skipped;
            return false;
        }
        // Compare with the dispatcher's CPU at this attempt, including
        // retries after migration. An unknown placement never enables spin.
        const int cpu = poll_other_cpu ? current_cpu() : -1;
        if (poll_other_cpu && (cpu<0 || receipt_claim_cpu<0 || cpu==receipt_claim_cpu)) {
            if (trace) ++trace->cpu_skips;
            return false;
        }
        const auto wall = Steady::now();
        const auto budget = release_time(*active->record->dispatched,wall)+Micros(receipt_poll_us);
        const auto release = next<commands.size() ? release_time(commands[next].slot->start,wall)
                                                 : Steady::time_point::max();
        const auto until = std::min({check_at,budget,release});
        if (wall>=until) return false;
        if (trace) {
            ++trace->count;
            trace->begin = std::chrono::duration_cast<Micros>(wall-epoch).count();
            trace->until = std::chrono::duration_cast<Micros>(until-epoch).count();
            trace->begin_cpu = poll_other_cpu ? cpu : current_cpu();
        }
        interrupt_poll.store(false,std::memory_order_relaxed);
        if (samples) activity = DispatcherActivity::Poll;
        lock.unlock();
        bool interrupted;
        while (!(interrupted = interrupt_poll.load(std::memory_order_relaxed)) && Steady::now()<until)
            pause_worker();
        if (trace) {
            using Exit = OpeningHandoff::ReceiptPoll::Exit;
            trace->end = now()-plan.boundary().at;
            trace->end_cpu = current_cpu();
            trace->exit = interrupted ? Exit::Interrupt : until==check_at ? Exit::Check :
                          until==release ? Exit::Release : Exit::Budget;
        }
        lock.lock();
        return true; // recheck supervision, receipts and timing
    }

    std::optional<Diagnostic> schedule(Lock& lock,const CpuHooks& hooks) {
        const bool observe = hooks.timing || monitor_policy;
        Time observer_return = -1;
        MailboxRelease release;
        while (next < commands.size() || in_flight || !notifications.empty()) {
            if (dispatch_error) std::rethrow_exception(dispatch_error);
            if (dispatch_issue) return dispatch_issue;
            auto check_at = Steady::time_point::max();
            auto permit_until = check_at;
            const auto acquired = samples && !receipts.empty() ? now() : -1;
            Time relocking = -1;
            OpeningHandoff::Activity relock;
            OpeningHandoff::ControlUnlock unlock;
            if (!stopping && hooks.supervise) {
                if (samples) activity = DispatcherActivity::Control;
                const bool tracing = handoffs && next<commands.size() &&
                                     (audit_dispatch || commands[next].slot->start==plan.boundary().at);
                std::optional<Steady::time_point> deadline;
                auto release_scheduler = [&] {
                    if (audit_locks && audit_dispatch && handoffs && in_flight) {
                        measure_opening(unlock.begin,unlock.end,unlock.activity,[&] {
                            unlock.releasing = now()-plan.boundary().at;
                            lock.unlock();
                            unlock.released = now()-plan.boundary().at;
                        });
                    } else lock.unlock();
                };
                // No scheduler lock reacquisition, lease extension or user
                // callback while the granted mailbox is held. Keep the signal
                // outside the next decision's supervision measurement.
                if (release.inbox) {
                    release_scheduler();
                    if (release.sample) release.sample->mailbox_releasing = now()-plan.boundary().at;
                    release.inbox.unlock();
                    if (release.signal) wake(*release.signal,release.sample);
                }
                auto supervise = [&] {
                    if (lock) release_scheduler();
                    deadline = hooks.supervise();
                    if (audit_locks && in_flight) {
                        Time begin,end;
                        relocking = now();
                        measure_opening(begin,end,relock,[&]{lock.lock();});
                    } else lock.lock();
                };
                if (tracing && audit_activity)
                    measure_opening(last_checking,last_checked,last_supervision,supervise);
                else supervise();
                if (opening) {
                    opening->checked = tracing && audit_activity ? timestamp(epoch)+last_checked : timestamp();
                    opening = nullptr;
                }
                if (tracing && !audit_activity) last_checked = now()-plan.boundary().at;
                if (!deadline || *deadline<=Steady::now()) stopping = report.supervision_stopped = true;
                else {
                    permit_until = *deadline;
                    check_at = std::min(*deadline,Steady::now()+std::chrono::milliseconds(10));
                }
            }
            // Queued receipts are drained before any further decisions.
            // A lane cannot be reused before a matching receipt is committed.
            const auto after_check = samples && !receipts.empty() ? now() : -1;
            for (auto* lane : receipts) {
                if (samples && lane->receipt) {
                    auto& trace = sample_for(*lane->receipt->command).trace;
                    trace.acquired = trace.activity==DispatcherActivity::Control ? after_check : acquired;
                    // A receipt posted during callbacks stays queued through
                    // the immediate loop restart. Reuse the relock field for
                    // that return, never the subsequent supervision check.
                    if (audit_locks && audit_dispatch && handoffs &&
                        (trace.activity==DispatcherActivity::Timer || trace.activity==DispatcherActivity::Observer))
                        handoffs[lane->receipt->command->record-report.records.data()].dispatch_interval = dispatch_interval;
                    if (audit_locks && trace.activity==DispatcherActivity::Observer)
                        trace.relocking = observer_return;
                    if (audit_locks && trace.activity==DispatcherActivity::Control) {
                        trace.relocking = relocking;
                        if (audit_dispatch && handoffs) {
                            const auto index = lane->receipt->command->record-report.records.data();
                            handoffs[index].control_unlock = unlock;
                        }
                        if (relock.voluntary<=INT32_MAX && relock.involuntary<=INT32_MAX) {
                            trace.relock_cpu_ns = relock.cpu_ns;
                            trace.relock_voluntary = static_cast<std::int32_t>(relock.voluntary);
                            trace.relock_involuntary = static_cast<std::int32_t>(relock.involuntary);
                        }
                    }
                }
                if (!lane->receipt || !collect(*lane))
                    return Diagnostic{Error::Invariant,{},"unmatched CPU receipt"};
            }
            receipts.clear();
            if (observe) {
                const Time at = now();
                Time due = std::numeric_limits<Time>::max();
                for (auto& [name,lane] : lanes) {
                    if (!lane.active) continue;
                    auto& cmd = *lane.active;
                    Time observed = at;
                    if (!cmd.record->started && at>=cmd.slot->cpu_start_limit()) {
                        Lock inbox(lane.mailbox());
                        observed = detail::observe_claim(*cmd.slot,*cmd.record,lane.claimed,at);
                    }
                    due = std::min(due,detail::observe_timing(*cmd.slot,*cmd.record,outputs,
                                                             cmd.sent,observed,true,events));
                }
                for (auto* cmd : notifications)
                    detail::observe_timing(*cmd->slot,*cmd->record,outputs,cmd->sent,at,false,events);
                for (const auto& e : events) {
                    if (e.action==TimeoutAction::Degrade) report.degraded = true;
                    if (e.action==TimeoutAction::Stop) stopping = report.timing_stopped = true;
                }
                if (clock==CpuClock::Steady && due!=std::numeric_limits<Time>::max())
                    check_at = std::min(check_at,release_time(due,Steady::now()));
            }
            if (stopping || !notifications.empty() || !events.empty()) flush_wake();
            if (!notifications.empty() || !events.empty()) {
                if (hooks.terminal || !events.empty()) {
                    if (receipt_lane && notifications.size()>1) prioritize_publication();
                    if (samples) activity = DispatcherActivity::Observer;
                    bool ok = true;
                    auto observe_batch = [&] {
                        lock.unlock();
                        if (hooks.timing)
                            for (const auto& e : events) hooks.timing(e);
                        if (hooks.terminal)
                            for (const auto* cmd : notifications) {
                                if (samples) {
                                    const auto& s = sample_for(*cmd);
                                    *receipt_trace = s.trace;
                                    receipt_trace->notifying = s.notifying.load(std::memory_order_relaxed);
                                }
                                if (!hooks.terminal(*cmd->record)) ok = false;
                            }
                        if (audit_locks && in_flight) observer_return = now();
                        lock.lock();
                    };
                    if (audit_locks && audit_dispatch && handoffs && in_flight) {
                        dispatch_interval.park = {};
                        measure_opening(dispatch_interval.begin,dispatch_interval.end,
                                        dispatch_interval.activity,observe_batch);
                    }
                    else observe_batch();
                    if (!ok) stopping = true;
                    events.clear();
                    notifications.clear();
                    continue; // Collect completions that arrived while unlocked.
                }
                notifications.clear();
            }
            if (receipt_poll_us && poll_receipt(lock,check_at)) continue;
            if (next == commands.size()) {
                if (inline_receipts) {
                    // Close the check-to-sleep race. A worker that saw
                    // draining=false has already decremented in_flight.
                    // A later last worker must take mutex before waking us.
                    Lock check(commit);
                    draining = true;
                }
                if (in_flight) {
                    if (samples) activity = DispatcherActivity::Drain;
                    if (check_at==Steady::time_point::max()) changed.wait(lock);
                    else changed.wait_until(lock,check_at);
                }
                continue;
            }
            auto& cmd = commands[next];
            if (direct && !in_flight && !stopping) {
                reservation = &cmd;
                cmd.lane->ready.notify_one();
                // Keep wake syscalls out of callback entry. A receipt or
                // stop wakes us. If the call stalls the next release still
                // needs an independent decision about the occupied lane.
                while (reservation) {
                    if (next+1<commands.size() && now()<commands[next+1].slot->start)
                        changed.wait_until(lock,release_time(commands[next+1].slot->start,Steady::now()));
                    else changed.wait(lock);
                }
                if (dispatch_error) std::rethrow_exception(dispatch_error);
                if (*cmd.state!=State::HandedOff && *cmd.state!=State::Terminal)
                    return Diagnostic{Error::Invariant,cmd.slot->task.id,"invalid direct dispatch"};
                ++next;
                continue;
            }
            const Time at = now();
            if (!stopping && cmd.slot->start > at) {
                if (clock == CpuClock::Manual) changed.wait(lock);
                else wait_release(lock,cmd.slot->start,check_at,dispatch_wait,
                                  cmd.poll_release ? interior_poll_us : 0);
                continue;
            }
            const bool second = deferred!=nullptr;
            const bool can_defer = defer_timed_mailbox || defer_signaled_mailbox || release_source_peers;
            dispatch_due(lock,permit_until,can_defer && hooks.supervise ? &release : nullptr);
            if (second) flush_wake(); // paired lane rejected, skipped or cancelled
            // With a priority source outstanding, let the next supervision
            // call provide the unlock. An extra unlock/relock here can park
            // the dispatcher behind both returning workers before that check.
            // The active slot keeps the loop alive. No new grant, timing
            // observation or collection can precede the unlocked check.
            // Never reacquire the scheduler mutex with a peer inbox held.
            if (release.inbox || (receipt_lane && receipt_lane->active && hooks.supervise && !stopping)) continue;
            // Give receipt, stop and cancellation callers a turn between batches.
            if (samples) activity = DispatcherActivity::Handoff;
            lock.unlock();
            lock.lock();
        }
        return {};
    }

    void finish(Lock& lock,detail::WindowTeam* team,OpeningTrace::Preparation* trace) {
        shutdown = true;
        if (direct) changed.notify_all();
        terminal_changed.notify_all();
        for (auto& item : lanes) {
            Lock inbox(item.second.mailbox());
            item.second.closed = true;
            item.second.decided.store(std::numeric_limits<std::size_t>::max(),std::memory_order_relaxed);
            // Rejected slots may leave a lane without any grant. Do not
            // launch such a job just to observe close. An outstanding
            // grant still has to drain, even on an exceptional exit.
            if (item.second.first && !item.second.pending) {
                if (trace) ++trace->unused_receivers;
                item.second.first.cancel();
                continue;
            }
            inbox.unlock();
            item.second.signal();
        }
        lock.unlock();
        if (team) team->drain();
        for (auto& item : lanes)
            if (item.second.worker.joinable()) item.second.worker.join();
        // A live publication can beat either notification timestamp. Never
        // wait for the worker on the publication path or patch published cells.
        if (audit_locks && audit_dispatch && handoffs) {
            for (auto& cmd : commands) {
                const auto& s = sample_for(cmd);
                auto& h = handoffs[cmd.record-report.records.data()];
                h.receipt_poll.claim_cpu = s.claim_cpu;
                h.start_limit = cmd.slot->cpu_start_limit()-plan.boundary().at;
                if (h.receipt_poll.selected && receipt_wake==ReceiptWake::Timer &&
                    (!receipt_timer_lead_us || receipt_timer_spin_us)) {
                    h.receipt_timer = s.timer;
                    h.receipt_timer.budget_us = receipt_timer_spin_us;
                    h.receipt_timer.lead_us = receipt_timer_lead_us;
                }
                if (s.notified<0) continue;
                h.receipt_notifying = s.notifying.load(std::memory_order_relaxed)-plan.boundary().at;
                h.receipt_notified = s.notified-plan.boundary().at;
            }
        }
        if (waiting) {
            auto& stats = report.waiting;
            for (const auto& item : lanes) item.second.waiting.merge(stats);
            if (!direct) {
                stats.worker_min_us = stats.min_lead_us;
                stats.worker_max_us = stats.max_lead_us;
            }
            dispatch_wait.merge(stats);
            // The scheduler can still time later releases while a direct
            // callback is outstanding. Both waits use the dispatch range.
            const auto& timer = direct ? stats : dispatch_wait.stats;
            stats.dispatcher_min_us = timer.min_lead_us;
            stats.dispatcher_max_us = timer.max_lead_us;
        }
    }

    Result<CpuReport> run(const CpuHooks& hooks,detail::WindowTeam* team=nullptr,
                          OpeningTrace::Preparation* trace=nullptr) {
        Lock lock(mutex);
        if (used) return Diagnostic{Error::InvalidProgram,{},"scheduler already used"};
        used = true;
        if (clock==CpuClock::Manual && hooks.supervise)
            return Diagnostic{Error::InvalidProgram,{},"supervision requires a steady clock"};
        std::optional<Diagnostic> issue;
        try {
            if (!team) issue = prepare(Observers::from(hooks));
            if (!issue) {
                if (hooks.timing || monitor_policy) events.reserve(3*lanes.size()+3);
                // A drained stream team already owns its threads and prepare()
                // allocated every storage cell. The inbox retains a command or
                // close even when the worker has not yet entered receive().
                const bool prepared = team && team->ready() && hooks.supervise;
                if (trace) trace->submitting = timestamp();
                for (auto& item : lanes) {
                    Lane& lane = item.second;
                    if (prepared) {
                        // Hints, timers and shared wakes need a waiting
                        // receiver even before a command uses this inbox.
                        const bool blocking = !direct && !lane.wake_gate && !needs_arm(lane);
                        team->submit(item.first,[this,&lane]{ receive(lane,true); },true,
                                     blocking ? &lane.first : nullptr);
                        if (trace && lane.first) ++trace->staged_receivers;
                    } else if (team) team->submit(item.first,[this,&lane]{ execute(lane,true); });
                    else {
                        auto work = [this,&lane]{ execute(lane); };
                        const auto it = plan.cpu().workers.find(item.first);
                        if (it!=plan.cpu().workers.end() && it->second.configure_on_self()) {
                            issue = detail::start_configured_worker(lane.worker,it->second,item.first,work);
                            if (issue) break;
                        } else lane.worker = std::thread(work);
                    }
                }
                if (trace) trace->submitted = timestamp();
                // Thread creation and initial scheduling do not consume the first slot.
                if (!issue && !prepared) changed.wait(lock,[&] { return dispatch_error || ready_workers == lanes.size(); });
                if (dispatch_error) std::rethrow_exception(dispatch_error);
                if (!issue && !team) for (const auto& [name,params] : plan.cpu().workers) {
                    if (params.configure_on_self()) continue;
                    issue = detail::configure_thread(params,name,&lanes.at(name).worker);
                    if (issue) break;
                }
                if (!issue && !team) issue = detail::configure_dispatcher(plan.cpu());
                bool armed = false;
                if (!issue && hooks.arm) {
                    lock.unlock();
                    const auto activation = hooks.arm();
                    lock.lock();
                    if (!activation || clock != CpuClock::Steady)
                        issue = Diagnostic{Error::InvalidProgram,{},"activation refused"};
                    else {
                        epoch = *activation;
                        if (opening) {
                            *opening = {};
                            opening->accepted = timestamp();
                        }
                        if (hooks.supervise && hooks.terminal && early() && !commands.empty() &&
                            commands.front().slot->start==plan.boundary().at) {
                            // Activate has fixed the epoch. Only wake timers are
                            // enabled here. Supervised lanes cannot self-dispatch.
                            arm_mailboxes();
                            armed = true;
                            while (!stopping && Steady::now()<epoch)
                                wait_release(lock,plan.boundary().at,epoch,dispatch_wait,0,opening);
                        } else if (opening && opening->accepted<timestamp(epoch)) {
                            if (!changed.wait_until(lock,epoch,[&]{ return stopping; })) {
                                opening->timer = timestamp(epoch);
                                opening->returned = timestamp();
                            }
                        } else changed.wait_until(lock,epoch,[&]{ return stopping; });
                    }
                } else epoch = Steady::now();
                if (!issue) {
                    if (!armed) arm_mailboxes();
                    if (opening) opening->opened = timestamp();
                    issue = schedule(lock,hooks);
                }
            }
        } catch (const std::system_error&) {
            if (!lock.owns_lock()) lock.lock();
            issue = Diagnostic{Error::WorkerUnavailable,{},"CPU worker or wait unavailable"};
        } catch (...) {
            if (!lock.owns_lock()) lock.lock();
            finish(lock,team,trace);
            throw;
        }
        finish(lock,team,trace);
        discarded.clear();
        if (issue) return *issue;
        if (inline_receipts)
            for (auto& cmd : commands) cmd.complete_issue();
        return std::move(report);
    }
};

LocalScheduler::LocalScheduler(Graph g,Plan p,CpuProgram program,CpuClock clock)
    : impl_(std::make_unique<Impl>(std::move(g),std::move(p),std::move(program),clock)) {}
LocalScheduler::~LocalScheduler() = default;

std::optional<Diagnostic> detail::WindowTeam::prepare(LocalScheduler& local,const CpuHooks& hooks,
                                                      Rotation& rotation) {
    return local.impl_->prepare(LocalScheduler::Impl::Observers::from(hooks),&rotation);
}

std::optional<Diagnostic> detail::WindowTeam::prepare_supervised(LocalScheduler& local,
                                                                 Rotation& rotation) {
    // Stream workers always install supervision, timing and terminal hooks
    // on the dispatcher. No live callback or channel is lent to the planner.
    return local.impl_->prepare({true,true},&rotation);
}

const Plan& detail::WindowTeam::plan(const LocalScheduler& local) { return local.impl_->plan; }

void detail::WindowTeam::import_history(LocalScheduler& local) {
    auto& s = *local.impl_;
    for (auto& [id,value] : s.program.imports) {
        if (s.plan.boundary().remote.count(id)) continue;
        if (auto at = s.program.exchange->published(id)) {
            s.outputs.at(id).finish = *at;
            value = s.program.exchange->view(id);
        }
    }
}

Result<CpuReport> detail::WindowTeam::run(LocalScheduler& local,const CpuHooks& hooks,const Imports& imports,
                                          OpeningTrace::Preparation* trace) {
    auto& s = *local.impl_;
    if (trace) trace->importing = s.timestamp();
    if (s.program.exchange) import_history(local);
    else for (auto& [id,value] : s.program.imports) {
        const auto& carried = *imports.at(id);
        if (!carried.value) continue;
        auto& metadata = s.outputs.at(id);
        const auto& stamp = carried.stamp;
        if (metadata.stamp.sampled!=stamp.sampled || metadata.stamp.clock_epoch!=stamp.clock_epoch ||
            metadata.stamp.calibration!=stamp.calibration)
            return Diagnostic{Error::InvalidBoundary,id,"rolling origin mismatch"};
        metadata.finish = carried.finish;
        value = carried.value;
    }
    if (trace) trace->imported = s.timestamp();
    auto copy_pressure = [](PressureMonitor& to,const PressureMonitor& from) {
        to.active.store(from.active.load(std::memory_order_relaxed),std::memory_order_relaxed);
        to.count = from.count;
        to.late = from.late;
        to.previous_high = from.previous_high;
    };
    copy_pressure(s.pressure,pressure);
    s.report.degraded = degraded;
    if (dispatcher_estimate) s.dispatch_wait.predicted = dispatcher_estimate;
    for (auto& [name,lane] : s.lanes) {
        lane.free_at = free_at.at(name);
        if (const auto lead = estimates.at(name))
            lane.waiting.predicted = std::clamp(lead,lane.waiting.low,lane.waiting.high);
    }
    auto result = s.run(hooks,this,trace);
    if (const auto* report = std::get_if<CpuReport>(&result)) {
        warmed = true;
        degraded = report->degraded;
        copy_pressure(pressure,s.pressure);
        dispatcher_estimate = s.dispatch_wait.predicted;
        for (const auto& [name,lane] : s.lanes) {
            free_at.at(name) = lane.free_at;
            estimates.at(name) = lane.waiting.predicted;
        }
    }
    return result;
}

Result<CpuReport> LocalScheduler::run(CpuHooks hooks) {
    const auto& cpu = impl_->plan.cpu();
    if (!cpu.dispatcher && !cpu.timer_slack_ns) return impl_->run(hooks);
    // Never change affinity, priority or timer slack on a caller-owned thread.
    std::optional<Result<CpuReport>> result;
    std::exception_ptr error;
    try {
        std::thread dispatcher([&] {
            try { result = impl_->run(hooks); }
            catch (...) { error = std::current_exception(); }
        });
        dispatcher.join();
    } catch (const std::system_error&) {
        return Diagnostic{Error::WorkerUnavailable,"dispatcher","cannot launch CPU dispatcher"};
    }
    if (error) std::rethrow_exception(error);
    return std::move(*result);
}

bool LocalScheduler::cancel(const std::string& task) {
    Lock lock(impl_->mutex);
    Lock publication(impl_->commit);
    auto it = impl_->states.find(task);
    if (impl_->shutdown || impl_->stopping || it == impl_->states.end() ||
        it->second != State::Pending) return false;
    it->second = State::Cancelled;
    return true;
}
void LocalScheduler::request_stop() {
    Lock lock(impl_->mutex);
    impl_->stopping = true;
    impl_->interrupt_poll.store(true,std::memory_order_relaxed);
    if (impl_->park && impl_->park->interrupt()) impl_->park->notify();
    impl_->changed.notify_all();
}
bool LocalScheduler::advance_to(Time at) {
    Lock lock(impl_->mutex);
    if (impl_->clock != CpuClock::Manual || impl_->shutdown || at < impl_->manual) return false;
    impl_->manual = at;
    impl_->changed.notify_one();
    return true;
}
bool LocalScheduler::wait_terminal(const std::string& task,std::chrono::milliseconds timeout) {
    Lock lock(impl_->mutex);
    auto it = impl_->states.find(task);
    if (it == impl_->states.end()) return false;
    Lock publication(impl_->commit);
    ++impl_->terminal_waiters;
    publication.unlock();
    impl_->terminal_changed.wait_for(lock,timeout,[&] {
        Lock check(impl_->commit);
        return impl_->shutdown || it->second == State::Terminal;
    });
    publication.lock();
    --impl_->terminal_waiters;
    return it->second == State::Terminal;
}
}  // namespace andormu::edge
