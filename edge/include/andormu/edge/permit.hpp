#pragma once

#include "identity.hpp"
#include <array>
#include <atomic>
#include <memory>
#include <optional>

namespace andormu::edge {
enum class PermitState { Waiting, Active, Revoked };
namespace detail {
class PermitWriter;
struct PermitWindow {
    Time from = 0; // published once, before the first positive deadline
    std::atomic<Time> until{0}; // zero waits, negative permanently revokes
};
}

// Linux fork-only observation. Cannot consume grants or renew the window.
class GpuWatch {
public:
    using Tag = std::array<std::uint8_t,16>;
    Time valid_until() const; // exclusive steady-clock us, zero unless active
    bool matches(RunId run,int broker) const { return run==run_ && broker==broker_; }
    const Tag& tag() const { return tag_; }
private:
    friend class RuntimeMaster;
    GpuWatch(RunId run,int broker,Tag tag,std::shared_ptr<const detail::PermitWindow> view)
        : run_(run),broker_(broker),tag_(tag),view_(std::move(view)) {}
    RunId run_;
    int broker_;
    Tag tag_;
    std::shared_ptr<const detail::PermitWindow> view_;
};
using Watch = std::shared_ptr<const GpuWatch>;

// One process-local, non-renewable-by-consumers permission for one run.
// The steady-clock interval is independent of the scheduler's logical clock.
class RunPermit {
public:
    RunId run() const { return run_; }
    PermitState state() const;
private:
    friend class RuntimeMaster;
    friend class RemoteGpu;
    friend class GpuRecovery;
    friend class detail::PermitWriter;
    explicit RunPermit(RunId run);
    RunPermit(const RunPermit&) = delete;
    const RunId run_;
    const int owner_;
    std::shared_ptr<detail::PermitWindow> window_{std::make_shared<detail::PermitWindow>()};
    Watch watch_;
    std::optional<std::uint64_t> required_volume_;
    unsigned witnessed_bytes_ = 0;
};
using Permit = std::shared_ptr<const RunPermit>;
}  // namespace andormu::edge
