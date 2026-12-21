#pragma once

#include "deployment.hpp"

namespace andormu::edge {
// Measurement only. Never used to grant a slot, publish an output or commit a cut.
enum class TimingLevel { Strict, Functional, Standard, High };
enum class RecoveryLevel { Standard, Fast, Seamless };
inline constexpr std::array timing_levels{"strict","functional","standard","high"};
inline constexpr std::array recovery_levels{"standard","fast","seamless"};

struct Acceptance {
    TimingLevel timing = TimingLevel::Strict;
    RecoveryLevel recovery = RecoveryLevel::Seamless;
    // Null means the original hot takeover boundary, not a restart budget.
    std::optional<Time> restart_limit_us() const;
    std::uint64_t allowed_misses(std::uint64_t tasks) const;
};
Result<Acceptance> load_acceptance(const Dag&,std::istream&);

// Accumulate only authenticated, drained stream windows. Completion already
// requires valid inputs, timely output and a matching terminal receipt.
struct TimingAssessment {
    std::uint64_t tasks = 0, completed = 0, blocking_failures = 0;
    std::array<std::uint64_t,action_names.size()> actions{};
    void observe(const DomainReport&);
    bool passes(const Acceptance&,const StreamReport&,Time requested_windows) const;
};
}  // namespace andormu::edge
