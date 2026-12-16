#pragma once

#include "compiler.hpp"

namespace andormu::edge {
// No diagnostic means the fixed-order plan satisfies this finite graph.
// Raw candidate slots are inspectable but cannot be turned into an executable Plan here.
std::optional<Diagnostic> validate_slots(const Graph& graph, const std::string& revision,
                                         const BoundaryState& boundary,
                                         const std::vector<Slot>& slots);
inline std::optional<Diagnostic> validate(const Graph& graph, const Plan& plan) {
    if (!(graph.cpu==plan.cpu())) return Diagnostic{Error::PlanMismatch,{},"CPU schedule"};
    return validate_slots(graph,plan.revision(),plan.boundary(),plan.slots());
}
}  // namespace andormu::edge
