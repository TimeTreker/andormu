#pragma once

#include "transition.hpp"

namespace andormu::edge {
namespace detail { class DurableFile; }

// Linux. A final, drained source cut. Never restores a grant or buffer.
// Archive once on the Exec thread after seal and before starting a transition.
class RetiredLane {
public:
    static bool archive(const std::string& directory,StateStore& source);
    static std::unique_ptr<RetiredLane> restore(const std::string& directory,PoolId source,
                                                const std::string& lane,const Plan& plan);
    RetiredLane(const RetiredLane&) = delete;
    const Checkpoint& checkpoint() const { return values_; }
    const std::optional<TransitionKey>& attempted() const { return *attempted_; }
    // Reconcile a fresh standby. Installation and an independent decision are
    // still required. Once the request is recorded the cut becomes audit-only.
    Result<std::unique_ptr<ModeManager>> prepare(StateStore& target,ModeChange change,Arbiter arbiter);
private:
    friend class ModeManager;
    RetiredLane() = default;
    std::shared_ptr<detail::DurableFile> file_;
    PoolId pool_{};
    std::string lane_;
    std::uint64_t digest_ = 0, last_transition_ = 0;
    Checkpoint values_;
    std::shared_ptr<std::optional<TransitionKey>> attempted_ =
        std::make_shared<std::optional<TransitionKey>>();
};
}  // namespace andormu::edge
