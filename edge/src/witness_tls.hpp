#pragma once

#include "andormu/edge/gpu_witness_client.hpp"

namespace andormu::edge::detail {
// The service owns one ledger and handles one request at a time.
// Return on a listener or storage error. Request failures close only that peer.
void serve_gpu_witness(GpuWitnessLedger& ledger,const GpuWitnessEndpoint& endpoint,
                       const std::function<void(std::uint16_t)>& ready);
}  // namespace andormu::edge::detail
