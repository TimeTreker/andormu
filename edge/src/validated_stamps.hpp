#pragma once

#include "andormu/edge/compiler.hpp"

namespace andormu::edge::detail {
// Issued only for a validated plan. The index is the supplied slot position,
// independent of the chronological order used by the validator.
std::optional<Diagnostic> validate_stamps(const Graph&,const Plan&,std::vector<Stamp>&);
}  // namespace andormu::edge::detail
