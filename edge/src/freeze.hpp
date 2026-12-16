#pragma once

#include "andormu/edge/compiler.hpp"
#include "andormu/edge/inputs.hpp"
#include <limits>

namespace andormu::edge::detail {
using Outputs = std::map<std::string,PriorOutput>;

inline bool register_input(Arrival& arrival,const Binding& binding,const PriorOutput& out) {
    if (out.finish>std::numeric_limits<Time>::max()-binding.transfer) return false;
    arrival.registered = out.finish+binding.transfer;
    arrival.stamp = out.stamp;
    return true;
}

// A delayed dispatcher must never move the logical freeze point forward.
inline Result<Snapshot> freeze(const Slot& slot, const Outputs& outputs) {
    std::vector<Arrival> candidates;
    candidates.reserve(slot.task.inputs.size());
    for (const auto& binding : slot.task.inputs) {
        auto it = outputs.find(binding.producer);
        if (it == outputs.end())
            return Diagnostic{Error::MissingInput, slot.task.id, binding.port};
        candidates.push_back({binding.port,binding.producer,0,{}});
        if (!register_input(candidates.back(),binding,it->second))
            return Diagnostic{Error::Overflow, slot.task.id, binding.port};
    }
    return resolve(slot.task,slot.start,std::move(candidates));
}
}  // namespace andormu::edge::detail
