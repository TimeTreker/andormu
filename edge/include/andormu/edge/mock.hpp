#pragma once

#include "cpu.hpp"
#include "dag.hpp"
#include "operators.hpp"

namespace andormu::edge {
// Mock payload fields contain signed integers in units specified by the profile.
using MockData = std::map<std::string,std::int64_t>;
using MockOperators = std::map<std::string,CpuCallback>;
Result<MockOperators> load_mocks(const Dag& dag, std::istream& profile);
Result<OperatorRegistry> load_mock_registry(const Dag&,std::istream& profile);
// Allocate independent output storage for one expanded occurrence before arm.
// A bound YAML mock is single-use. Non-YAML callbacks are copied unchanged.
CpuCallback bind_mock(const MockOperators& operators, const std::string& task);
}  // namespace andormu::edge
