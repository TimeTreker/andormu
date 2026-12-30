#pragma once

#include "andormu/edge/rolling.hpp"
#include "cpu_wait.hpp"
#include <condition_variable>
#include <mutex>
#include <set>
#include <thread>
#include <vector>

namespace andormu::edge { struct WorkerStop; }
namespace andormu::edge::detail {
struct Transfer {
    CpuValue value;
    Time finish = 0;
    Stamp stamp{};
};
using Imports = std::map<std::string,std::shared_ptr<Transfer>>;

// The planner only writes Rotation. Feedback belongs to the dispatcher.
struct Rotation {
    std::map<std::string,PollAccount> lanes;
    std::size_t ticket = 0;
    bool earliest_start_limit = false;
    OpeningTrace* opening = nullptr; // dispatcher only, shared after drain
    OpeningHandoff* handoffs = nullptr;
    std::function<Time()> queue_sample{}; // original dispatcher, never a planner or lane
    std::size_t handoff_capacity = 0;
    bool audit_activity = false;
    bool audit_dispatch = false, audit_locks = false;
    Time interior_poll_us = 0;
    std::set<std::string> interior_poll_lanes{};
    bool interior_poll_single = false;
    ReceiptTrace* receipt_trace = nullptr; // borrowed by dispatcher only, after activation
    std::map<std::string,std::size_t> tiebreak_ranks{}; // built once before planning
    std::vector<std::string> wake_pair{};
    std::string receipt_lane{};
    std::string peer_timer_lane{};
    Time receipt_poll_us = 0;
    Time receipt_post_spin_us = 0;
    Time receipt_park_spin_us = 0;
    bool defer_timed_mailbox = false;
    bool defer_signaled_mailbox = false;
    bool release_source_peers = false;
    bool poll_after_claim = false;
    bool poll_other_cpu = false;
    ReceiptWake receipt_wake = ReceiptWake::Locked;
    Time receipt_timer_lead_us = 0; // selected worker only, before an interior release
    Time receipt_timer_spin_us = 0;
    bool deferred_pair = false; // two private mailboxes, signal in order after the second decision
    bool timed_pair = false; // independent blocking timers for matched interior slots
};
class WindowTeam {
    struct Worker {
        std::mutex mutex;
        std::condition_variable changed;
        std::function<void()> job;
        bool closing = false;
        std::thread thread;

        void install(std::function<void()>&& next);
        void work(bool once);
        ~Worker();
    };
    std::map<std::string,Worker> workers;
    std::map<std::string,Time> free_at;
    std::map<std::string,Time> estimates;
    Time dispatcher_estimate = 0;
    PressureMonitor pressure;
    bool degraded = false;
    bool warmed = false;
    bool defer_notifications = false, start_on_dispatch = false;
    std::vector<Worker*> pending; // dispatcher only, reserved before the first window
public:
    // Dispatcher-owned. Resolve the worker and build the receive job
    // before Ready. Only a real mailbox signal needs to wake a thread.
    class Assignment {
        friend class WindowTeam;
        Worker* worker = nullptr;
        std::function<void()> job;
    public:
        Assignment() = default;
        Assignment(const Assignment&) = delete;
        Assignment& operator=(const Assignment&) = delete;
        explicit operator bool() const { return worker!=nullptr; }
        void launch();
        void cancel() { worker = nullptr; job = {}; }
    };
    bool ready() const { return warmed; }
    std::optional<Diagnostic> start(const TemplateGraph& graph,bool notify_after_ready=false,
                                    bool on_dispatch=false,bool once=false);
    // After a full drain only. Preserve scheduling history and operator
    // state, but require a fresh startup barrier on the next window.
    void retire();
    // Startup only, after explicit worker settings, before the first submission.
    enum class CpuMask { Include, Exclude };
    std::optional<Diagnostic> place_worker(const std::string& lane,const std::set<int>& cpus,CpuMask mode);
    void submit(const std::string& lane,std::function<void()> job,bool prepared=false,
                Assignment* first=nullptr);
    bool notifications_pending() const { return !pending.empty(); }
    void notify_pending() noexcept;
    void drain();
    static std::optional<Diagnostic> prepare(LocalScheduler&,const CpuHooks&,Rotation&);
    static std::optional<Diagnostic> prepare_supervised(LocalScheduler&,Rotation&);
    static const Plan& plan(const LocalScheduler&);
    static void import_history(LocalScheduler&);
    Result<CpuReport> run(LocalScheduler&,const CpuHooks&,const Imports&,
                          OpeningTrace::Preparation* trace=nullptr);
};
struct CpuRotation {
    WindowTeam team;
    Rotation polling;
    Time origin = 0;
    // Only on the first hot window. Restore after local preparation and
    // before accepting the authenticated Activate message.
    std::function<bool()> restore{};
    bool audit_bindings = false;
    std::pair<Time,Time>* control_check = nullptr; // dispatcher only, logical microseconds
    Time prepare_received = 0; // dispatcher only, optional opening audit
    Time load_poll_us = 0;
    struct LoadNotice* load_notice = nullptr;
    const class ThreadQueue* queue = nullptr; // same dispatcher for the launch
    WorkerStop* stop_trace = nullptr;
    OpeningTrace::Preparation preparation{};
    OpeningTrace::Operation last_stop{}, last_close{}; // dispatcher-private until next drain
};
}  // namespace andormu::edge::detail
