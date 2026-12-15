#pragma once

#include "identity.hpp"

namespace andormu::edge {
// Independently provisioned recovery scope. Never infer a fresh identity,
// a trusted floor or physical exclusion from an image being recovered.
struct ColdStart {
    std::string previous_boot; // /proc/sys/kernel/random/boot_id before power loss
    RunId source, target;
    std::uint64_t min_transition;
    bool valid() const {
        return previous_boot.size()==36 && source.valid() && target.valid() &&
            source.session!=target.session && source.master_boot!=target.master_boot &&
            source.epoch<target.epoch && min_transition<UINT64_MAX;
    }
};
}  // namespace andormu::edge
