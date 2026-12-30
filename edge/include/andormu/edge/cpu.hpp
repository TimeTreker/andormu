#pragma once

#include "compiler.hpp"
#include "inputs.hpp"
#include <any>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <set>

namespace andormu::edge {
namespace detail { class WindowTeam; }

// Payloads are immutable by contract. The references in a call expire on return.
using CpuValue = std::shared_ptr<const std::any>;
using CpuValues = std::map<std::string,CpuValue>;
struct CpuCall {
    const Slot& slot;
    const Snapshot& snapshot;
    const CpuValues& inputs;  // keyed by consumer port
    // Steady time corresponding to the plan boundary. Empty for a manual clock.
    std::optional<std::chrono::steady_clock::time_point> epoch{};
    Time started_us = 0;
    Time boundary_us = 0;

    Time budget_at_start_us() const { return slot.finish-started_us; }
    // A cooperative wall-clock checkpoint. Manual clocks have no wall mapping.
    std::optional<Time> remaining_budget_us() const {
        if (!epoch) return {};
        const auto elapsed = std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now()-*epoch).count();
        const Time window = slot.finish-boundary_us;
        if (elapsed>=window) return 0;
        return elapsed<=started_us-boundary_us ? budget_at_start_us() : window-elapsed;
    }
};
using CpuCallback = std::function<std::any(const CpuCall&)>;

struct CpuRecord;
class CpuExchange {
public:
    virtual ~CpuExchange() = default;
    // Read-only, nonblocking metadata and prebound immutable payload handles.
    virtual std::optional<Time> published(const std::string&) const = 0;
    virtual CpuValue view(const std::string&) const = 0;
    virtual bool publish(const CpuRecord&,Time activation_us) = 0;
};

struct CpuProgram {
    std::set<std::string> cpu_lanes;  // explicit allowlist, one worker per active lane
    std::map<std::string,CpuCallback> callbacks;  // exact occurrence IDs
    CpuValues imports{};  // keyed by prior producer ID
    std::size_t max_workers = 16;
    std::size_t max_tasks = 100000;
    // Opt-in steady-clock experiment. Wake the dispatcher and idle workers
    // early for bounded polling. No early handoff or input freeze.
    Time wake_ahead_us = 0;
    CpuExchange* exchange = nullptr; // borrowed for one supervised run
};

enum class CpuClock { Steady, Manual };
enum class CpuOutcome { Completed, Failed, Expired, Cancelled, Rejected };

enum class ReceiptWake { Locked, Unlocked, Timer }; // supervised priority source only

// Optional stream diagnostics sampled under the scheduler mutex. Activity
// describes the unlocked dispatcher path, not the kernel's thread state.
enum class DispatcherActivity { Handoff, Timer, Drain, Poll, Control, Observer };
struct ReceiptTrace {
    Time queued = -1, notifying = -1, acquired = -1;
    DispatcherActivity activity = DispatcherActivity::Handoff;
    bool first = false; // transition from an empty queue
    // Optional lock audit, in the same logical clock. Relock activity
    // belongs to the dispatcher and may be shared by several receipts.
    Time posting = -1, relocking = -1, relock_cpu_ns = -1;
    std::int32_t relock_voluntary = -1, relock_involuntary = -1;
};

// One dispatcher per supervised window. Absolute steady-clock microseconds.
// A zero timer/returned pair means no timed wait reported a timeout.
// The return includes reacquiring the scheduler mutex.
struct OpeningTrace {
    Time accepted = 0, timer = 0, returned = 0, opened = 0, checked = 0;
    // Rolling worker only, recorded before Drained. Activate reception
    // precedes local checks and reacquiring the scheduler mutex.
    Time prepare_received = 0, load_received = 0, activate_received = 0;
    struct Operation {
        Time begin = 0, end = 0;
        int begin_cpu = -1, end_cpu = -1;
        Time cpu_ns = -1, voluntary = -1, involuntary = -1;
        Time queue_ns = -1; // optional dispatcher run queue delta
    };
    struct Preparation {
        // Previous serve return through the next command wait, on one
        // dispatcher. Includes any checkpoint work. Missing on cold start.
        Time previous_served = 0, waiting = 0;
        Time cpu_ns = -1, voluntary = -1, involuntary = -1;
        Time sending = 0; // Master, before sending this domain's command
        Time planned = 0, register_sent = 0, load_waiting = 0;
        // Stopped can reach the Master before the sending call returns.
        // Publish those observations only with the next window's drain.
        Operation registration{}, previous_stop{}, previous_close{}, load{};
        // Worker queue audit only. The Master can receive Ready before
        // send returns, so keep both dispatcher observations independent.
        Operation setup{}, ready{};
        Time importing = 0, imported = 0, submitting = 0, submitted = 0;
        Time ready_returned = 0, activate_waiting = 0;
        Operation notification{}, activate_wait{};
        Time activate_returned = 0;
        std::size_t staged_receivers = 0, unused_receivers = 0;
        // One budget from Register. Absolute timestamps of the first
        // nonblocking and fallback decisions. Zero if never selected.
        Time load_budget_us = 0, load_first_poll = 0, load_fallback = 0;
    } preparation{};
};

// Handoff samples, relative to the window opening. The worker
// may acquire the mailbox before the notification call returns.
struct OpeningHandoff {
    std::size_t rank = 0; // zero-based order within this domain
    Time checked = -1, decision = -1;
    // -2 for both notification times means the next rank carries
    // the shared signal. A rejected partner forces an individual signal.
    // -3 for both means this command's own mailbox timer replaces the signal.
    Time dispatched = -1, notifying = -1, notified = -1;
    // Optional per-thread measurements. Keep missing values distinct from
    // a successful interval without a context switch.
    struct Activity {
        Time cpu_ns = -1, voluntary = -1, involuntary = -1;
        Time minor_faults = -1, major_faults = -1;
    };
    Time checking = -1;
    Activity supervision{}, notification{};
    // Last dispatcher wait since the preceding decision. Return includes
    // reacquiring the scheduler mutex. A wake may be spurious.
    struct Wait {
        enum class Kind { None, Timeout, Wake, Poll };
        Kind kind = Kind::None;
        Time begin = -1, until = -1, returned = -1;
        int begin_cpu = -1, end_cpu = -1; // point samples, not an affinity guarantee
        Time queue_ns = -1; // dispatcher schedstat delta, includes mutex reacquisition
    };
    Wait wait{};
    Time interior_floor_us = 0; // selected timer lead, not observed CPU time
    bool unlocked_wake = false; // independent signal outside the scheduler mutex
    bool deferred_wake = false; // own signal follows the next rank's successful handoff
    // Lock + dispatch audit only. Copied after drain, including notifications
    // returning after receipt collection. Coalesced receipts have no signal.
    Time receipt_notifying = -1, receipt_notified = -1;
    // Full lock audit, priority lane only. CPU IDs are point samples.
    // Keep the final poll interval and count earlier passes separately.
    struct ReceiptPoll {
        enum class Exit { None, Interrupt, Budget, Check, Release };
        bool selected = false, after_claim = false;
        int dispatch_cpu = -1, claim_cpu = -1, begin_cpu = -1, end_cpu = -1;
        Time budget_us = 0, begin = -1, until = -1, end = -1;
        std::size_t skipped = 0, count = 0;
        Exit exit = Exit::None;
        bool other_cpu = false;
        std::size_t cpu_skips = 0; // same CPU or missing placement, after a matching claim
    } receipt_poll{};
    // Full lock audit, selected worker only. No retry for a rejected claim.
    struct ReceiptPost {
        enum class Path { Inactive, Immediate, Retry, Blocking };
        Path path = Path::Inactive;
        Time budget_us = 0, begin = -1, until = -1;
    } receipt_post{};
    // Dispatcher lock release preceding a control-path enqueue. Read after
    // drain. The outer interval includes thread counter sampling.
    struct ControlUnlock {
        Time begin = -1, releasing = -1, released = -1, end = -1;
        Activity activity{};
    } control_unlock{};
    // Optional selected grant, after releasing the scheduling mutex and
    // immediately before unlocking the worker mailbox.
    Time mailbox_releasing = -1;
    // Timer or terminal observer interval containing this enqueue.
    struct DispatchInterval {
        Time begin = -1, end = -1;
        Activity activity{};
        // Optional one-shot wait outside the scheduler mutex. The CV
        // returns with only its private gate. -1 parking means no CV call.
        struct Park {
            Time budget_us = 0, until = -1, parking = -1;
            Time relocking = -1, relocked = -1;
            bool timeout = false;
        } park{};
    } dispatch_interval{};
    // Lock + dispatch audit. Sample only the callback path between
    // mailbox release and posting, even when no result is published.
    struct WorkerExecution {
        Time begin = -1, end = -1, posting = -1;
        Activity activity{};
    } execution{};
    // Window-relative exclusive limit, and worker-only observations copied
    // after drain. A missing timer or an unused spin has no timestamps.
    Time start_limit = -1;
    struct ReceiptTimer {
        Time budget_us = -1, armed = -1, expired = -1;
        Time until = -1, relocking = -1, relocked = -1;
        Time lead_us = 0;
    } receipt_timer{};
};

// One terminal receipt per occurrence, in planned dispatch order. Times in us.
struct CpuRecord {
    std::string task;
    std::string lane;
    std::size_t sequence = 0;
    Time planned = 0;
    Time decision = 0;
    std::optional<Time> dispatched;
    std::optional<Time> started;
    std::optional<Time> finished;  // posting time, or claim time if the worker missed its slot
    Time retired = 0;             // slot closed by the worker or scheduler
    std::size_t released = 0;
    bool overrun = false;
    CpuOutcome outcome = CpuOutcome::Rejected;
    std::optional<Diagnostic> issue;
    std::optional<Snapshot> snapshot;
    CpuValue output;
    std::size_t pressure_order = 0; // 1-based receipt order when sampling is enabled
    std::optional<bool> poll_offer{}; // normal quota, contested timers only, fixed before activation
};
struct CpuPressureStats {
    std::size_t samples = 0, late = 0, active_samples = 0, entries = 0, exits = 0;
};
struct CpuWaitStats {
    std::size_t samples = 0, increases = 0, decreases = 0;
    std::size_t worker_polls = 0, worker_fallbacks = 0;
    Time min_lead_us = 0, max_lead_us = 0;
    Time dispatcher_min_us = 0, dispatcher_max_us = 0;
    Time worker_min_us = 0, worker_max_us = 0;
    std::size_t pressure_selections = 0, pressure_adjustments = 0;
    std::size_t extra_selections = 0, extra_polls = 0;
};
struct CpuReceiptStats {
    std::size_t inline_retired = 0;
    // Worker acquisitions of the scheduler mutex on the receipt path,
    // including synchronization after an inline retirement.
    std::size_t scheduler_syncs = 0;
};
struct CpuReport {
    std::string revision;
    std::vector<CpuRecord> records;
    bool supervision_stopped = false;
    bool degraded = false;
    bool timing_stopped = false;
    CpuWaitStats waiting{}; // aggregated after workers have joined
    std::size_t peak_in_flight = 0;
    CpuReceiptStats receipts{};
    CpuPressureStats pressure{};
};

enum class TimingOutput { Pending, Published, Suppressed };

struct TimingEvent {
    std::string task, lane, port;
    TimingLimit constraint;
    Time limit, observed;  // Absolute us, except for age and skew (durations).
    bool in_flight;        // The handoff has no worker receipt yet.
    TimingOutput output;   // At observation time. Pending requires the terminal receipt.
    TimeoutAction action = TimeoutAction::Drop;
};

// Optional integration. Invoked on the dispatcher, outside its lock.
// A missing epoch aborts activation. A failed notification stops new handoffs.
struct CpuHooks {
    std::function<std::optional<std::chrono::steady_clock::time_point>()> arm;
    std::function<bool(const CpuRecord&)> terminal;
    // Recheck before each dispatch and at this absolute deadline during
    // idle waits. No deadline (or one already missed) stops new handoffs.
    std::function<std::optional<std::chrono::steady_clock::time_point>()> supervise{};
    // Nonblocking observer. At most once per occurrence and violated limit,
    // including crossings while a worker is still executing.
    std::function<void(const TimingEvent&)> timing{};
};

class LocalScheduler {
public:
    LocalScheduler(Graph graph, Plan plan, CpuProgram program, CpuClock clock = CpuClock::Steady);
    ~LocalScheduler();
    LocalScheduler(const LocalScheduler&) = delete;
    LocalScheduler& operator=(const LocalScheduler&) = delete;

    // Single use. An explicit dispatcher configuration runs on a private thread.
    // All scheduler threads are joined before returning.
    Result<CpuReport> run(CpuHooks hooks = {});
    // Thread-safe controls. A successful handoff is irrevocable, including during stop.
    bool cancel(const std::string& task);
    void request_stop();
    // Manual clock starts at the plan boundary. No automatic clock advancement.
    bool advance_to(Time at);
    bool wait_terminal(const std::string& task, std::chrono::milliseconds timeout);

private:
    friend class detail::WindowTeam;
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
}  // namespace andormu::edge
