#pragma once

#include "gpu_recovery.hpp"

namespace andormu::edge {
namespace detail { class DurableFile; }

struct GpuWitnessScope {
    PoolId pool;
    std::string lane;
    std::uint64_t plan_digest;
    bool valid() const;
    bool operator==(const GpuWitnessScope& s) const {
        return pool==s.pool && lane==s.lane && plan_digest==s.plan_digest;
    }
    bool matches(const GpuJournalReceipt& receipt) const;
};

struct GpuWitnessFloor {
    std::string boot; // GPU host that wrote the last receipt
    std::uint64_t revision, image_digest; // revision zero only before the first receipt
    std::string authorized_boot; // only this GPU boot may advance the floor
    bool operator==(const GpuWitnessFloor& f) const {
        return std::tie(boot,revision,image_digest,authorized_boot)==
               std::tie(f.boot,f.revision,f.image_digest,f.authorized_boot);
    }
};

struct WitnessRestart {
    std::string previous_boot; // witness host, independent of the GPU host
    GpuWitnessFloor expected;
};

// Single-threaded service state. One exclusive private directory per scope.
// Only a local authority may provision, approve a new GPU boot or rebind
// after a witness-host reboot. Network requests can only query and record.
class GpuWitnessLedger {
public:
    static std::unique_ptr<GpuWitnessLedger> provision(const std::string& directory,
        GpuWitnessScope scope,const std::string& gpu_boot,std::optional<std::uint64_t> volume={});
    static std::unique_ptr<GpuWitnessLedger> recover(const std::string& directory,
        GpuWitnessScope scope,const std::string& authorized_boot,std::uint64_t minimum_revision,
        std::optional<WitnessRestart> restart={},std::optional<std::uint64_t> volume={});
    ~GpuWitnessLedger();
    const GpuWitnessScope& scope() const { return scope_; }
    std::optional<GpuWitnessFloor> floor() const;
    bool acknowledge(const GpuJournalReceipt& receipt);
    bool authorize_boot(const GpuWitnessFloor& expected,const std::string& next);
    // Local recovery authority only. Fence both writers and independently
    // verify that the original image is still the exact confirmed floor.
    bool replace_pending_boot(const GpuWitnessFloor& expected,const std::string& next);
private:
    explicit GpuWitnessLedger(GpuWitnessScope scope);
    bool fresh_boot(const std::string& next) const;
    bool intact() const;
    bool save(const GpuWitnessFloor& next);
    GpuWitnessScope scope_;
    GpuWitnessFloor floor_{};
    std::vector<std::string> boots_,abandoned_;
    std::vector<std::uint8_t> committed_;
    mutable bool failed_ = false;
    std::unique_ptr<detail::DurableFile> file_;
};
}  // namespace andormu::edge
