#pragma once

#include "identity.hpp"
#include <atomic>
#include <memory>

namespace andormu::edge {
enum class PermitState { Waiting, Active, Revoked };
namespace detail { class PermitWriter; }

// One process-local, non-renewable-by-consumers permission for one run.
// The steady-clock interval is independent of the scheduler's logical clock.
class RunPermit {
public:
    RunId run() const { return run_; }
    PermitState state() const;
private:
    friend class RuntimeMaster;
    friend class detail::PermitWriter;
    explicit RunPermit(RunId run);
    const RunId run_;
    const int owner_;
    Time from_ = 0; // published once, before the first positive deadline
    mutable std::atomic<Time> until_{0}; // zero waits, negative permanently revokes
};
using Permit = std::shared_ptr<const RunPermit>;
}  // namespace andormu::edge
