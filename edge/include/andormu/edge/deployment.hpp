#pragma once

#include "operators.hpp"
#include "runtime.hpp"
#include <set>

namespace andormu::edge {
struct ProcessLayout {
    std::string revision;
    std::map<std::string,std::string> processes; // lane -> process
    std::size_t slots = 0, slot_bytes = 0;
    Time planner_delay_us = 0; // optional stream lookahead delay from current activation
    Time planner_spacing_us = 0; // offset between Master and each successive worker
    bool earliest_start_limit = false; // stream only, for simultaneous releases
    Time handoff_advance_us = 0; // advance internal drain boundaries, keep finite end
    Time checkpoint_stage_us = 0; // optional offset from activation for anonymous file preparation
    std::size_t checkpoint_reserve_bytes = 0; // total file size including envelope, zero keeps v2
    Time checkpoint_poll_us = 0; // bounded snapshot request/reply polling, disabled by default
    bool checkpoint_planner_per_window = false; // join Master lookahead before each cut
    Time restore_poll_us = 0; // standby only, final interval before the original activation
    bool checkpoint_direct_4k = false; // opt-in direct writes for one 4096-byte staged image
    Time interior_poll_us = 0; // dispatcher only, strictly after the rolling window boundary
    Time checkpoint_reserve_us = 0; // window prewrite offset from activation, zero follows intent immediately
    bool checkpoint_precreate = false; // reserve the private pending name before drain
    bool standby_presync = false; // standby may sync after a matching committed notice
    bool checkpoint_sealed_4k = false; // seal one fresh in-flight page after drain
    std::vector<std::string> stream_tiebreak_lanes{}; // ordered subset, equal start and limit only
    std::vector<std::string> stream_wake_pair{}; // adjacent source lanes in one process
    std::string stream_receipt_lane{}; // promote one source inside a completed batch
    Time receipt_poll_us = 0; // dispatcher only, from the selected lane's handoff
    std::set<std::string> interior_poll_lanes{}; // empty applies the floor to every interior release
    Time intent_poll_us = 0; // bounded wake hint for the persistent Master planner
    ReceiptWake receipt_wake = ReceiptWake::Locked;
    Time receipt_timer_lead_us = 0; // selected worker only, before an interior release
    bool deferred_pair = false; // two private mailboxes, signal in order after the second decision
    bool timed_pair = false; // independent blocking timers for matched interior slots
    std::vector<Time> checkpoint_stage_cycle_us{}; // indexed by absolute logical window, in place of checkpoint_stage_us
    bool interior_poll_single = false; // only isolated releases within the local process
    bool pause_intent = false; // bounded planner hint, use processor pause where available
    bool poll_after_claim = false; // same dispatch deadline, require a worker claim before spinning
    bool poll_other_cpu = false; // only with a known claim CPU distinct from the dispatcher
    bool unlock_intent_notify = false; // release the planner mutex before notifying a queued intent
    Time receipt_post_spin_us = 0; // selected worker only, bounded by the current slot finish
    bool release_mailbox_after_scheduler = false; // supervised independent source only
    bool hint_before_collect = false; // advisory only, before snapshot collection
    bool release_only_on_timer = false; // restrict after-scheduler release to confirmed no-signal handoffs
    bool hint_before_seal = false; // only after a successful single-page body barrier
    bool prelink_intent = false; // incumbent sealed pages only, never publish before the grant
    bool release_source_peers = false; // independent grants in the receipt source's process
    std::string stream_peer_timer_lane{}; // independent timer only at matching receipt reservations
    bool paired_intent_prewrite = false; // one additional anonymous page for sealed checkpoints
    Time receipt_park_spin_us = 0; // once before a timed wait while the selected source is active
    Time stream_load_poll_us = 0; // worker, after successor Register only
    Time stream_stop_poll_us = 0; // Master, last outstanding domain after Drained
    std::optional<int> stream_master_cpu{}; // separate stream Master and domain dispatchers
    Time stream_ready_poll_us = 0; // Master, from the last successor Register until all Ready
    bool ready_poll_after_load = false; // wait for all current Load observations before polling
    bool release_only_on_signal = false; // timer fallback when the exact waiter is absent
    Time receipt_timer_spin_us = 0; // selected timer only, bounded from the original release
    std::vector<std::string> stream_prepare_order{}; // successor Prepare only, complete process permutation
    Time stream_register_poll_us = 0; // Master, one shared budget before all successor Registers
    std::set<int> stream_master_cpus{}; // alternative to the single pinned CPU
    std::set<std::string> stream_separate_dispatchers{}; // empty excludes the set from every dispatcher
    std::set<std::string> stream_notify_after_ready{}; // warmed worker notifications only
    std::set<std::string> stream_start_on_dispatch{}; // warmed private blocking lanes only
    bool stream_share_master_cpus = false; // share the Master set with dispatchers, workers unchanged
    std::set<std::string> stream_shared_dispatchers{}; // empty selects all in shared mode
    Time stream_prepare_poll_us = 0; // once per expected successor, measured from its boundary minus lead
    Time stream_prepare_lead_us = 0;
    std::set<std::string> stream_prepare_poll_processes{}; // empty selects every domain
    std::set<std::string> stream_load_poll_processes{}; // empty preserves all-domain Load polling
    bool register_poll_after_first = false; // start the shared interval at the first verified Register
    std::set<std::string> stream_exclude_dispatcher_lanes{}; // remove shared dispatcher CPUs from these workers
    Time finite_activation_lead_ms = 50; // fresh deploy only, after the last Ready
    bool checkpoint_lanes_per_window = false; // join lane threads before each worker snapshot
    bool standby_image_presync = false; // sealed page barrier after an authenticated commit
    bool checkpoint_worker_planner_per_window = false; // join worker lookahead before snapshot
    std::optional<Time> checkpoint_reply_poll_us{}; // Master only, inherits checkpoint_poll_us when omitted
    std::map<std::string,std::set<int>> stream_lane_cpus{}; // exact worker masks, applied on every start
    bool stream_master_only = false; // narrow Master without changing child dispatcher masks
    std::optional<Time> restore_reply_poll_us{}; // standby Master only, inherits restore_poll_us
    bool stream_place_master_planner = false; // apply the Master mask before creating lookahead
    std::set<std::string> stream_receipt_lanes{}; // at most one independent source lane per process
    bool direct_intent_prewrite = false; // require aligned anonymous 4 KiB marker writes
    bool parallel_standby_sync = false; // reuse the idle standby planner for one directory barrier
    bool standby_sync_during_release = false; // direct standby planner syncs while supervisor reaps
    std::map<std::string,int> restore_wait_cpus{}; // process -> CPU only while waiting for hot state
    bool standby_rewrite_4k = false; // replace the leased cut in place only after hot restore
    // Optional inherited mask per child process, including its dispatcher and planners.
    std::map<std::string,std::set<int>> process_cpus{};
    bool rewrite_primary_intent = false; // retain the sealed page for the incumbent's next intent
    std::set<std::string> receipt_lanes() const {
        if (stream_receipt_lane.empty()) return stream_receipt_lanes;
        return {stream_receipt_lane};
    }
};
Result<ProcessLayout> load_processes(const Dag&,std::istream&);

// Payload bytes only. A zero length or empty decode rejects the transfer.
struct PayloadCodec {
    std::function<std::size_t(const std::string&,const std::any&,void*,std::size_t)> encode;
    std::function<std::any(const std::string&,const void*,std::size_t)> decode;
};

// Logical microseconds on the producer's dispatcher. A control check can
// overlap the worker finishing and precedes receipt retirement.
struct PublicationTrace {
    Time checking = 0, checked = 0, retired = 0, encoding = 0;
};

// One required cross-process binding, even when the consumer did not run.
// latest is the inclusive publication limit after transfer and any cutoff.
struct RemoteInput {
    std::string consumer,port,producer;
    Time latest;
    std::optional<Time> published{};
    std::optional<PublicationTrace> trace{}; // live publications only, never restored
    std::optional<ReceiptTrace> receipt{}; // opt-in dispatcher activity at enqueue
    bool late() const { return published && *published>latest; }
};

// Exact same-process binding, including a retained producer from an earlier window.
struct LocalInput {
    std::string consumer,port,producer;
};

// Finite launches only. Absolute monotonic microseconds, same epoch as
// RuntimeReport::activation. Zero means the milestone was not reached.
struct LaunchTrace {
    Time entered = 0, expanding = 0, expanded = 0, planned = 0;
    Time partitioned = 0, spawning = 0, spawned = 0, ready = 0;
};

struct DeploymentReport {
    RuntimeReport runtime;
    std::map<std::uint64_t,std::string> names;
    std::map<std::uint64_t,pid_t> children;
    bool clean_exit = false;
    std::vector<RemoteInput> remote_inputs{};
    std::map<std::string,Time> end_to_end_origins{}; // audited task -> oldest bound sample
    Time begin_us = 0, end_us = 0; // absolute logical interval [begin,end)
    std::vector<LocalInput> local_inputs{};
    std::map<std::uint64_t,OpeningTrace> openings{}; // per domain, after drain only
    std::map<std::string,OpeningHandoff> handoffs{}; // boundary only unless audit_dispatch
    LaunchTrace launch{};
    // Opening audit only. Absolute steady-clock us. The first window has
    // no previous callback. These observations never grant activation.
    struct Transition {
        Time previous_retired = 0, preparing = 0, prepare_sent = 0, plan_taken = 0;
        Time supervising = 0, supervised = 0, retiring = 0;
        std::array<std::size_t,16> prepare_order{}; // one-based domains in actual send order
    } transition{};
    // Successful, audited cuts only. Sync durations are subsets of save.
    struct CheckpointTiming {
        Time collect_us = 0, save_us = 0;
        Time file_sync_us = 0, directory_sync_us = 0, seal_sync_us = 0;
    };
    std::optional<CheckpointTiming> checkpoint_timing{};
};

struct DispatchPhase {
    Time decision = 0, retired = 0;
    std::optional<Time> dispatched{}, published{};
};
using DispatchTrace = std::map<std::string,DispatchPhase>;

// Linux, single-threaded launcher. One fresh run identity per launch.
// An optional preparation gate runs once on the launcher, after partition
// and pool setup, before the first fork or operator initialization.
// Return only after reaping all children, including on partial startup.
Result<DeploymentReport> deploy(const Dag&,const OperatorRegistry&,const ProcessLayout&,
                                RunId,Time windows,
                                std::chrono::milliseconds timeout = std::chrono::seconds(3),
                                const PayloadCodec& codec = {},DispatchTrace* trace = nullptr,
                                const std::function<bool()>& before_spawn = {});

struct StreamRecoveryPoint {
    std::string identity;
    RunId previous;
    Time origin_us, next_begin_us;
    bool reconciliation_required;
    bool operator==(const StreamRecoveryPoint& p) const {
        return previous==p.previous && origin_us==p.origin_us && next_begin_us==p.next_begin_us &&
               identity==p.identity && reconciliation_required==p.reconciliation_required;
    }
};
// Read-only hint for a service manager. Does not authorize execution or
// reserve the cut. Recovery rereads and validates it under exclusive lock.
std::optional<StreamRecoveryPoint> inspect_stream_checkpoint(const std::string& directory);

struct StreamCheckpoint {
    std::string directory;  // trusted, private, already provisioned directory
    std::string identity;   // deployment, operator state format and payload codec revision
    bool resume = false;    // same Linux boot, fresh session and Master, next epoch
    // Supplying a verifier at provisioning persists the requirement. Called
    // only on resume, under the lease before restore and activation. It must
    // be read-only and time bounded. Standby processes already exist then.
    std::function<bool(const StreamRecoveryPoint&)> reconcile{};
    // Keep one O_PATH reference to the current in-flight marker during
    // staged replacement. The next planning pass releases the old inode.
    bool defer_marker_reclaim = false;
    // Pin the previous checkpoint during publication of a prewritten
    // in-flight marker. Independent of the marker pin above.
    bool defer_checkpoint_reclaim = false;
    // Optional exact supervisor observation. Recheck under the lease before
    // reconciliation or restore, including on deployments without a verifier.
    std::optional<StreamRecoveryPoint> expected{};
};
struct StreamStandby {
    RunId previous; // exact active window, supplied by the supervisor
    ipc::Packet preview; // from the expected peer, never an execution grant
    // Called once after all standby workers are prepared. Wait for release
    // of the prior group or cancel. Must return within the progress timeout.
    // With during_release, the planner may sync the committed image and
    // directory concurrently. Do not modify the checkpoint in this callback.
    std::function<bool()> await_release;
    pid_t primary = 0; // expected sender when using direct commit notices
};
// Linux thread CPU and context switch deltas inside a traced barrier.
// All three fields are -1 for an absent or unavailable measurement.
struct SyncActivity {
    Time cpu_ns = -1, voluntary = -1, involuntary = -1;
};
struct TakeoverTrace {
    // Steady-clock microseconds. A zero means that stage did not complete.
    Time released = 0, verified = 0, restored = 0, durable = 0;
    // Inside verification. A checked envelope is not yet a validated cut.
    Time locked = 0, syncing = 0, synced = 0, loaded = 0;
    SyncActivity directory_activity{};
    Time prepared = 0; // Ready barrier, before waiting for a commit or release
    Time presync_begin = 0, presync_end = 0; // before promotion, no lease
    bool reused_directory_sync = false;
    // Only a successfully published post-restore marker has these stamps.
    // An already synced anonymous file has no in-interval file barrier.
    struct Intent {
        Time file_begin = 0, file_end = 0, closing = 0, renaming = 0, renamed = 0;
        Time directory_begin = 0, directory_end = 0;
        SyncActivity directory_activity{};
    } intent{};
    Time guard_ready = 0, first_check = 0; // promotion guard exit and first Activate deadline test
    // Placement accepts at most 16 domains, numbered in activation order.
    std::array<Time,16> domain_checks{}; // zero for an unattempted grant
    std::size_t domain_count = 0;
    // Supervisor observations in domain order, including partial restore attempts.
    std::array<Time,16> restore_sent{}, restore_acked{};
    // Individual barriers inside presync and leased load. Zero means absent.
    Time presync_image_end = 0, presync_directory_begin = 0;
    Time load_image_begin = 0, load_image_end = 0;
    Time presync_image_begin = 0, presync_directory_end = 0;
    Time presync_queued = 0, presync_joined = 0; // direct concurrent release only
};
enum class CutFailure { None, Timing, Coverage, Staging, Collection, Save };
struct CommitTrace {
    // Steady-clock microseconds. A failed save never sets durable.
    Time collecting = 0, saving = 0, durable = 0;
    Time file_sync_us = 0, directory_sync_us = 0; // included in save time
    // Signed time left at the end of the optional activation guard.
    std::optional<Time> grant_slack_us{};
    // Failure counters describe this drained window only.
    CutFailure failure = CutFailure::None;
    std::uint64_t version = 0, incomplete = 0, events = 0, missed_slots = 0;
    std::optional<Time> first_missed_offset_us{};
    // Continuing primary only, after its first cut. ready is the Master's
    // observation at entry to the activation guard, before any waiting.
    Time intent_started = 0, intent_durable = 0, ready = 0;
    // Rejected drains only. One task may violate several timing limits.
    std::uint64_t missing_inputs = 0;
    std::array<std::uint64_t,timing_names.size()> by_limit{};
    // Continuing primary. prepare_sent covers all worker commands. Only
    // asynchronous markers have a queue timestamp. Sync costs are durations.
    Time preparing = 0, prepare_sent = 0, intent_queued = 0;
    Time intent_file_sync_us = 0, intent_directory_sync_us = 0;
    enum class IntentWake { Locked, Unlocked, Polling };
    IntentWake intent_wake = IntentWake::Locked; // valid only for a queued intent
    // Planner prewrites and the drain's wait for the successor. The two
    // sync durations are included in [stage_started,stage_finished].
    Time stage_started = 0, stage_finished = 0, stage_requested = 0;
    Time stage_intent_sync_us = 0, stage_window_sync_us = 0;
    // Absolute steady-clock microseconds, zero when no sync was attempted.
    // A staged intent already has a synced file. Only its directory needs
    // a barrier during publication. Durability still requires success.
    struct Barriers {
        Time file_begin = 0, file_end = 0, directory_begin = 0, directory_end = 0;
        SyncActivity file_activity{},directory_activity{};
        Time seal_begin = 0, seal_end = 0; // file-only publication without a directory mutation
        SyncActivity seal_activity{};
        Time body_begin = 0, body_end = 0; // sealed page suffix before its data barrier
    };
    Barriers checkpoint_sync{},intent_sync{};
    Time seal_sync_us = 0;
    // Completed checkpoint only. Payload excludes padding and envelope.
    // Blocks are allocated 512-byte units before rewriting / after syncing.
    struct Image {
        std::size_t payload_bytes = 0, reserved_bytes = 0, image_bytes = 0, written_bytes = 0;
        Time blocks_before = -1, blocks_after = -1;
    };
    Image image{};
    Time stage_reserving = 0; // absolute steady-clock us at start of the window prewrite
    Time successor_prepared = 0; // Master validation complete, before any scheduled storage wait
    // Copied under the planner mutex at enqueue. Zero means unobserved.
    struct IntentHint {
        Time issued = 0, until = 0, entered = 0, parked = 0;
    } intent_hint{};
    // Optional snapshot for this version, before the retired observer.
    IntentHint retiring_hint{};
    Time hint_sampled = 0;
    Time following_sync_us = -1; // included in stage_intent_sync_us when paired
    bool reused_intent = false; // anonymous marker staged during the preceding window
    // Per-window Master planner only. Work can return before join begins.
    // All timestamps are absolute steady-clock microseconds. Zero if absent.
    struct PlannerExit {
        pid_t tid = 0;
        Time returned = 0, joining = 0, joined = 0;
        bool final_intent = false; // returned immediately after publishing the last marker
    } planner_exit{};
};
// Borrowed by the primary for one launch. Slot zero follows the first
// version, slot one the second. Use two independent standby processes.
struct StreamCoverage {
    struct Peer { pid_t pid; ipc::Channel channel; };
    Peer slots[2];
};
struct StreamHooks {
    // Only after all domains have acknowledged drain and stopped this window.
    std::function<bool(Time,const DeploymentReport&)> retired{};
    std::function<bool()> stop{};
    std::optional<StreamCheckpoint> checkpoint{};
    bool audit_inputs = false; // remote generations and end-to-end origins after drain
    // Send nominal metadata just before activation. Keep this nonblocking.
    std::function<void(RunId,const ipc::Packet&)> offer{};
    std::optional<StreamStandby> standby{};
    TakeoverTrace* takeover_trace = nullptr; // optional, last attempt, supervisor only
    CommitTrace* commit_trace = nullptr; // optional, current window, supervisor only
    StreamCoverage* coverage = nullptr; // require matching Ready before each cut
    // Master-local diagnostics. Cleared at launch. Only a fully drained
    // checkpoint window rejected for timing transfers its report here.
    std::optional<RuntimeReport>* rejected_timing = nullptr;
    bool audit_publications = false; // include input audit and producer stage times
    bool audit_receipts = false; // include publication audit and queue trace
    bool audit_bindings = false; // include input audit, local plan and first missing port
    bool audit_openings = false; // dispatcher activation, timer return and first supervision check
    bool audit_handoffs = false; // includes opening audit and per-command mailbox notification
    bool audit_activity = false; // includes handoffs, thread CPU and switch counts
    bool audit_dispatch = false; // extend activity audit to every release in the window
    bool audit_locks = false; // includes receipts, worker post and supervision relock activity
    std::uint64_t sample_hint_version = 0; // with commit_trace only, zero disables sampling
    std::uint64_t sample_stop_version = 0; // checkpoint only, per-launch version, zero disables sampling
    bool audit_master_queue = false; // include openings and sample blocking Master polls only
    bool audit_worker_queue = false; // include openings and sample dispatcher Register and Load
    // Optional borrowed endpoint for direct on_commit handoff only. A primary
    // with offer sends after sealing. The standby checks its primary's PID.
    // Do not multiplex subsequent previews on this endpoint.
    ipc::Channel* commit_notices = nullptr;
    std::uint64_t worker_image_lock_bytes = 0; // forked domains only, before Register
};
struct StreamReport {
    Time windows = 0;
    std::size_t pool_slots = 0;
    std::uint64_t tasks = 0, completed = 0, events = 0;
    bool requested_stop = false;
    bool timing_pass() const { return tasks && tasks==completed && !events; }
};
Result<StreamReport> deploy_stream(const Dag&,const OperatorRegistry&,const ProcessLayout&,
                                   RunId,Time windows,const PayloadCodec&,StreamHooks = {},
                                   std::chrono::milliseconds timeout = std::chrono::seconds(3));

// The supervisor owns an independently launched primary. Re-arm for every
// authenticated, consecutive preview. Socket loss alone cannot authorize work.
struct StreamFollower {
    ipc::Channel offers;
    pid_t primary;
    RunId first;
    std::function<bool(RunId)> confirm_loss; // verify exit cause and reap the old group
    std::function<void(RunId)> ready{}; // optional nonblocking observer
    bool alternating = false; // paired mode, acknowledge Ready and advance by two
    std::function<void(RunId)> retired{}; // superseded only, before reaping
};
Result<StreamReport> follow_stream(const Dag&,const OperatorRegistry&,const ProcessLayout&,
                                  StreamFollower,Time windows,const PayloadCodec&,StreamHooks,
                                  std::chrono::milliseconds timeout = std::chrono::seconds(3));
}  // namespace andormu::edge
