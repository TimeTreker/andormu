#pragma once

#include "gpu_witness.hpp"
#include <chrono>

namespace andormu::edge {
struct GpuWitnessEndpoint {
    std::string address; // numeric IPv4, also checked against the server certificate
    std::uint16_t port;
    std::chrono::milliseconds timeout;
    std::string ca, certificate, private_key, peer_certificate; // PEM paths
};

// Optional Linux TLS adapter. Construct in the process that owns the journal.
// Each operation uses a new authenticated connection and one absolute deadline.
class GpuWitnessClient {
public:
    static std::optional<GpuWitnessClient> create(GpuWitnessScope scope,GpuWitnessEndpoint endpoint);
    // Failure has no floor. An authenticated empty ledger has revision zero.
    std::optional<GpuWitnessFloor> query() const;
    GpuJournalWitness callback() const;
private:
    struct State;
    explicit GpuWitnessClient(std::shared_ptr<State> state) : state_(std::move(state)) {}
    std::shared_ptr<State> state_;
};
}  // namespace andormu::edge
