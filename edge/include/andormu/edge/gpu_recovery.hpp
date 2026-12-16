#pragma once

#include "gpu.hpp"
#include "power.hpp"
#include "storage.hpp"

namespace andormu::edge {
namespace detail { class GpuLog; }

// Historical observations only. No submitted work or output can be replayed.
struct GpuRecord {
    Grant grant;
    GpuStatus observed = GpuStatus::Invalid; // no receipt yet
    std::uint64_t attempt = 0, dispatch = 0;
    std::optional<Time> consumed{}, completed{};
    std::vector<DeviceUse> pins{};
    Stage recovered() const;
};

struct GpuMapping {
    Owner owner{};
    int broker = 0, worker = 0;
    std::uint64_t dispatch = 0; // zero until the first remote launch
    bool unmapped = false;
    std::array<std::uint8_t,16> nonce{};
    std::vector<std::uint8_t> expected; // Retired frame, never the exported handle
};

struct GpuColdFence {
    std::string origin_boot; // clock, PID and importer evidence belong to this boot
    ColdStart restart;       // last verified migration, never an activation grant
    std::uint64_t source_revision;
    bool importer_retired;   // original receipt verified during migration
};

// A trusted external service must durably acknowledge the next revision
// or the identical last receipt. A lost reply must be safe to retry.
struct GpuJournalReceipt {
    PoolId pool;
    std::string lane, boot;
    std::uint64_t plan_digest, revision, image_digest;
    // Request constraint, outside the stored receipt. If set, the witness
    // must verify its current authorized GPU boot even for a duplicate.
    // A different boot requests a read-only migration check.
    std::string required_boot{};
};
using GpuJournalWitness = std::function<bool(const GpuJournalReceipt&)>;

struct GpuReport {
    PoolSpec pool{};
    std::uint64_t revision = 0;
    std::vector<GpuRecord> commands; // original generation order
    std::vector<HeldBuffer> holds;
    std::optional<GpuMapping> mapping;
    std::optional<GpuColdFence> cold;
    std::optional<std::uint64_t> required_volume;
    std::optional<std::uint64_t> witnessed_digest; // original wire image before decoding
    std::size_t released() const;
    bool drained() const;
};

struct GpuStorage {
    StorageReceipt witness;
    std::string trial_directory;
};

// Independently retained inventory. The optional importer directory, when
// supplied, must contain the exact retirement receipt for this mapping.
struct GpuJournalSource {
    std::string directory;
    PoolSpec pool;
    std::vector<Grant> grants;
    std::uint64_t minimum_revision;
    std::string retirement_directory{};
    std::optional<GpuStorage> storage{};
    GpuJournalWitness witness{};
};

struct GpuHistory {
    std::string boot;
    GpuReport report;
    bool importer_retired = false; // matched historical receipt only
};

// Linux, one private directory per dedicated pool and lane. Provision before
// use. On replacement supply the original independently trusted grant list.
class GpuRecovery {
public:
    static bool provision(const std::string& directory,GlobalScheduler& scheduler,
                          const std::string& lane,BufferPool& pool,
                          std::optional<std::uint64_t> required_volume={},GpuJournalWitness witness={});
    static std::uint64_t revision(const BufferPool& pool);
    static std::unique_ptr<GpuRecovery> recover(const std::string& directory,PoolSpec pool,
        const std::vector<Grant>& grants,std::uint64_t minimum_revision,
        std::optional<std::uint64_t> required_volume={},GpuJournalWitness witness={});
    // Shared, read-only inspection of a specified different Linux boot.
    // Neither a matching receipt nor a clean report proves current exclusion.
    static std::optional<GpuHistory> inspect_after_power_loss(
        const GpuJournalSource& source,const std::string& previous_boot);
    // Under a shared lock, confirm the validated historical image with the
    // old writer still authorized. Never migrate or invoke a device action.
    static bool confirm_after_power_loss(const GpuJournalSource& source,
                                         const std::string& previous_boot);
    // Require fresh independent proof of exclusion, device drain or reset,
    // and invalidation of every old mapping, even for a clean journal.
    using ColdVerifier = std::function<bool(const ColdStart&,const GpuHistory&)>;
    static std::unique_ptr<GpuRecovery> recover_after_power_loss(
        const GpuJournalSource& source,const ColdStart& restart,const ColdVerifier& verify);
    // Reopen an already committed migration in the same Linux boot. The exact
    // target and transition floor are mandatory. Never repeat the device action.
    static std::unique_ptr<GpuRecovery> resume_after_power_loss(
        const GpuJournalSource& source,const ColdStart& restart);
    GpuRecovery(const GpuRecovery&) = delete;
    const GpuReport& report() const;
    // Accept only the original importer's durable drain and unmap evidence.
    bool reconcile(const std::string& retirement_directory);
    // Independent supervisor must verify exclusion and drain of the entire
    // old device domain, including invalidation of every mapping.
    bool retire(const std::function<bool(const GpuReport&)>& verify);
    // A separate owner acknowledgement for each remaining business hold.
    bool release(const BufferUse& use,const std::function<bool(const BufferUse&)>& verify);
private:
    explicit GpuRecovery(std::shared_ptr<detail::GpuLog> log) : log_(std::move(log)) {}
    std::shared_ptr<detail::GpuLog> log_;
};
} // namespace andormu::edge
