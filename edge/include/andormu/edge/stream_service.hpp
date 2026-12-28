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
    // Master-local, after sending the durable progress receipt. A veto
    // terminates the service. Use reconcile for any external effects.
    std::function<bool(Time,const DeploymentReport&)> retired{};
    std::function<bool()> stop{};
    StreamServiceLimits limits{};
};

struct StreamServiceReport {
    Time windows = 0; // committed in this call, across all Masters
    std::uint64_t tasks = 0, restarts = 0;
    bool requested_stop = false;
    std::optional<StreamRecoveryPoint> last{};
};

// A restart requires SIGKILL of a Master after a confirmed commit, complete
// group reclamation and the same still-future checkpoint under the lease.
// Zero windows runs until stop. A pre-existing stream needs resume + expected.
Result<StreamServiceReport> supervise_stream(const Dag&,const OperatorRegistry&,const ProcessLayout&,
                                             RunId,Time windows,const PayloadCodec&,StreamServiceOptions,
                                             std::chrono::milliseconds timeout = std::chrono::seconds(3));
}  // namespace andormu::edge
