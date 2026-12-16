#pragma once

#include "andormu/edge/gpu_witness_client.hpp"

namespace andormu::edge::trial {
bool manifest(std::uint64_t id,unsigned count,unsigned period_us,std::uint64_t witness_volume);
bool run(const std::string& directory,std::uint64_t id,unsigned count,unsigned period_us,std::uint64_t local_volume,
         std::uint64_t budget_us,const GpuWitnessEndpoint& endpoint);
}  // namespace andormu::edge::trial
