#pragma once

#include "cpu.hpp"
#include "dag.hpp"

namespace andormu::edge {
// Mock payload fields contain signed integers in units specified by the profile.
using MockData = std::map<std::string,std::int64_t>;
using MockOperators = std::map<std::string,CpuCallback>;
Result<MockOperators> load_mocks(const Dag& dag, std::istream& profile);
}  // namespace andormu::edge
