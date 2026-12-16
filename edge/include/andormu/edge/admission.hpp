#pragma once

#include "pci_reset.hpp"
#include "storage.hpp"

namespace andormu::edge {
// Independently provisioned on both sides. All journals use the same
// witnessed volume. A fresh deployment requires fresh process identities.
struct StartupPolicy {
    NvidiaFunction gpu;
    StorageReceipt witness;
    std::vector<ipc::Slice> slices;
    std::chrono::milliseconds lease{1000}; // exclusive deadline, independent of worker progress
};
struct StartupGate {
    StartupPolicy policy;
    std::string trial_directory;
    pid_t supervisor;
    ipc::Channel channel;
};
enum class StartupStage { Reference, Policy, Storage, Workers, Supervisor, Admitted };

// One challenge on a private channel. Never performs a reset. Retain the
// verified guard and channel in the independent supervisor through handoff.
ipc::Status authorize_startup(const ipc::Channel& channel,pid_t master,
    const StartupPolicy& expected,NvidiaReset& guard,std::chrono::milliseconds timeout);
// Serve admission, renewals and the final check on the same private channel.
// Close the endpoint on return. Keep the device guard until safe handoff.
ipc::Status supervise_runtime(const ipc::Channel& channel,pid_t master,
    const StartupPolicy& expected,NvidiaReset& guard,std::chrono::milliseconds timeout);
}  // namespace andormu::edge
