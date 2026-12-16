#pragma once

#include "andormu/edge/gpu_witness_client.hpp"
#include "storage_witness.hpp"

namespace andormu::edge::detail {
// The service owns one ledger and handles one request at a time.
// Return on a listener or storage error. Request failures close only that peer.
void serve_gpu_witness(GpuWitnessLedger& ledger,const GpuWitnessEndpoint& endpoint,
                       const std::function<void(std::uint16_t)>& ready);
void serve_storage_witness(StorageLedger& ledger,const GpuWitnessEndpoint& endpoint,
                           const std::function<void(std::uint16_t)>& ready);
// Generation zero requests the floor. A record succeeds only on exact agreement.
using StorageExchange = std::function<std::optional<unsigned>(unsigned)>;
StorageExchange storage_client(StorageScope scope,const GpuWitnessEndpoint& endpoint);
}  // namespace andormu::edge::detail
