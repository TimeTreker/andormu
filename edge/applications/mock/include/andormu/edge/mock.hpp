#pragma once

#include "andormu/edge/cpu.hpp"
#include "andormu/edge/dag.hpp"
#include "andormu/edge/operators.hpp"
#ifdef __linux__
#include "andormu/edge/deployment.hpp"
#endif

namespace andormu::edge {
// Mock payload fields contain signed integers in units specified by the profile.
using MockData = std::map<std::string,std::int64_t>;
using MockOperators = std::map<std::string,CpuCallback>;
Result<MockOperators> load_mocks(const Dag& dag, std::istream& profile);
Result<OperatorRegistry> load_mock_registry(const Dag&,std::istream& profile);
// Allocate independent output storage for one expanded occurrence before arm.
// A bound YAML mock is single-use. Non-YAML callbacks are copied unchanged.
CpuCallback bind_mock(const MockOperators& operators, const std::string& task);
#ifdef __linux__
PayloadCodec mock_codec();
#endif
}  // namespace andormu::edge
