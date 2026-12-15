#pragma once

#include "andormu/edge/compiler.hpp"
#include "andormu/edge/inputs.hpp"
#include <limits>

namespace andormu::edge::detail {
using Outputs = std::map<std::string,PriorOutput>;

// A delayed dispatcher must never move the logical freeze point forward.
inline Result<Snapshot> freeze(const Slot& slot, const Outputs& outputs) {
    constexpr auto limit = std::numeric_limits<Time>::max();
    std::vector<Arrival> candidates;
    candidates.reserve(slot.task.inputs.size());
    for (const auto& binding : slot.task.inputs) {
        auto it = outputs.find(binding.producer);
        if (it == outputs.end())
            return Diagnostic{Error::MissingInput, slot.task.id, binding.port};
        const auto& out = it->second;
        if (out.finish > limit - binding.transfer)
            return Diagnostic{Error::Overflow, slot.task.id, binding.port};
        candidates.push_back({binding.port, binding.producer,
                              out.finish + binding.transfer, out.stamp});
    }
    return resolve(slot.task,slot.start,std::move(candidates));
}
}  // namespace andormu::edge::detail
