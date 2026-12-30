#pragma once

#include "deployment.hpp"

namespace andormu::edge {
// Zero leaves the existing bound unchanged. Process limits apply separately
// to each Master and its workers. They never raise inherited limits.
struct StreamServiceLimits {
    std::size_t workers = 0;
    std::size_t pool_payload_bytes = 0; // configured slots * slot_bytes, excludes metadata
    std::uint64_t open_files = 0;       // RLIMIT_NOFILE
    std::uint64_t address_space_bytes = 0; // RLIMIT_AS, virtual memory
    std::uint64_t image_lock_bytes = 0; // nonzero requires locking startup ELF segments within this cap
};

// Opt-in Linux service manager. The caller must own no other children.
// A fresh, private directory per invocation holds the identity reservation
// and cumulative retry budget. Keep it separate from the stream checkpoint.
struct StreamGuard {
    std::string directory;
    // In the child supervisor, after forwarding a verified commit to the
    // manager and before releasing the Master. For bounded observation only.
    std::function<void(const StreamRecoveryPoint&)> confirmed{};
};

// Linux, dedicated single-threaded supervisor. It needs exclusive ownership
// of child reaping. Operators and callbacks run in forked processes.
struct StreamServiceOptions {
    StreamCheckpoint checkpoint;
    // Each replacement consumes the next session, Master boot and epoch,
    // starting at version 1. Reserve those identities for this service.
    std::uint64_t max_restarts = 0;
    // Maximum silence between durable commits, including initial startup.
    std::chrono::milliseconds progress_timeout{5000};
    // Master-local, after durable commit. In guarded mode approval must
    // precede the progress receipt. Use reconcile for any external effects.
    std::function<bool(Time,const DeploymentReport&)> retired{};
    std::function<bool()> stop{};
    StreamServiceLimits limits{};
    std::optional<StreamGuard> guard{};
    bool audit_dispatch = false; // per-window opening and handoff observations, including interior slots
};

struct StreamServiceReport {
    Time windows = 0; // committed in this call, across all Masters
    std::uint64_t tasks = 0, restarts = 0;
    bool requested_stop = false;
    std::optional<StreamRecoveryPoint> last{};
    std::uint64_t supervisor_losses = 0; // included in restarts
};

// Read-only evidence for an external service manager. Active records are
// launch reservations, not window receipts or authorization to resume.
struct StreamReservation {
    enum class State { Active, Completed, Failed };
    State state;
    std::string checkpoint_directory, identity;
    std::uint64_t max_restarts, restarts, supervisor_losses;
    RunId reserved; // first identity authorized for the latest attempt
    Time requested_windows, windows;
    std::uint64_t tasks;
    bool requested_stop;
    // Last observed commit, or the expected starting point before progress.
    std::optional<StreamRecoveryPoint> point{};
};

// Returns no evidence while the manager holds the lease, on another boot,
// or when the reservation cannot be verified.
std::optional<StreamReservation> inspect_stream_reservation(const std::string& directory);

// A restart requires SIGKILL of a Master or guarded supervisor after a confirmed commit, complete
// group reclamation and the same still-future checkpoint under the lease.
// Zero windows runs until stop. A pre-existing stream needs resume + expected.
Result<StreamServiceReport> supervise_stream(const Dag&,const OperatorRegistry&,const ProcessLayout&,
                                             RunId,Time windows,const PayloadCodec&,StreamServiceOptions,
                                             std::chrono::milliseconds timeout = std::chrono::seconds(3));
}  // namespace andormu::edge
