#pragma once

#include "andormu/edge/gpu_witness_client.hpp"
#include "check.hpp"
#include <fstream>

namespace witness_fixture {
using namespace andormu::edge;

inline void manifest(const GpuWitnessScope& scope,std::uint64_t volume=0) {
    std::ofstream out("scope");
    const auto& pool = scope.pool;
    const auto& run = pool.run;
    out << run.session << ' ' << run.master_boot << ' ' << run.epoch << ' ' << run.version
        << ' ' << pool.allocation << ' ' << pool.generation << ' ' << scope.plan_digest
        << ' ' << volume << ' ' << scope.lane << std::endl;
    CHECK(out);
}

inline GpuWitnessClient client(const GpuWitnessScope& scope,std::uint16_t port) {
    GpuWitnessEndpoint ep{"127.0.0.1",port,std::chrono::seconds(2),
                          "ca.crt","client.crt","client.key","server.crt"};
    return GpuWitnessClient::create(scope,ep).value();
}
}  // namespace witness_fixture
