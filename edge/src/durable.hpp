#pragma once

#include "wire.hpp"

#include <ctime>
#include <functional>

namespace andormu::edge::detail {
inline bool boot_id(const std::string& value) {
    if (value.size()!=36) return false;
    for (std::size_t i=0; i<value.size(); ++i) {
        const auto c = value[i];
        if (i==8 || i==13 || i==18 || i==23) {
            if (c!='-') return false;
        } else if (!(c>='0' && c<='9') && !(c>='a' && c<='f')) return false;
    }
    return true;
}

struct SyncTimes {
    std::chrono::nanoseconds file{},directory{},seal{};
    struct Span {
        Time begin = 0, end = 0;
        Time cpu_ns = -1, voluntary = -1, involuntary = -1;
    };
    Span file_span{},directory_span{},seal_span{};
    Time body_begin = 0, body_end = 0; // sealed page suffix transfer only
    std::size_t written_bytes = 0;
    // Optional publication timestamps on the same clock as the barriers.
    Time closing = 0, renaming = 0, renamed = 0;
    Time blocks_before = -1, blocks_after = -1; // fstat st_blocks, in 512-byte units
};

// Borrowed descriptors, disjoint measurements. Only the recovery
// path may use these after a primary has announced a durable commit.
class StandbyBarriers {
    int image_fd, directory_fd;
    SyncTimes* times;
public:
    StandbyBarriers(int image,int directory,SyncTimes* t)
        : image_fd(image),directory_fd(directory),times(t) {}
    bool image() const noexcept;
    bool directory() const noexcept;
};

struct SyncPartner {
    // Both calls must finish before returning, including after an error.
    virtual bool run(const StandbyBarriers&) noexcept = 0;
protected:
    ~SyncPartner() = default;
};

struct StageTimes {
    std::chrono::nanoseconds intent{},window{};
    // intent includes both independent syncs when the second page is staged.
    std::optional<std::chrono::nanoseconds> following{};
    bool reused = false;
};

struct PromotionTimes {
    Time locked = 0, syncing = 0, synced = 0; // absolute steady-clock microseconds
    SyncTimes::Span directory_span{};
    bool reused = false;
};

// A trusted, private directory per log, provisioned exactly once. Linux only.
class DurableFile {
public:
    static constexpr std::size_t limit = 8*1024*1024;
    static std::unique_ptr<DurableFile> open(const std::string& directory,bool provision,
                                           std::optional<std::uint64_t> volume={});
    // Validation only. Take a shared lock without syncing or removing pending.
    static std::unique_ptr<DurableFile> inspect(const std::string& directory,
                                              std::optional<std::uint64_t> volume={});
    // Pre-open the same lock description inherited by standby workers.
    // Only the creating process may claim it, and only after the old group
    // has released all references. No image data access until promotion.
    static std::unique_ptr<DurableFile> standby(const std::string& directory);
    // Sync an unnamed record before promotion. Unsupported filesystems
    // retain the ordinary synchronous save path.
    bool prewrite(const ipc::wire::Writer&,bool direct_intent=false);
    // Under the stream lease, stage anonymous storage for the next cut
    // and the exact intent that must follow it. Publish in that order.
    static constexpr std::size_t window_bytes = 16384;
    static constexpr std::size_t envelope_bytes = 4+2+36+8+8;
    static constexpr std::size_t direct_bytes = 4096;
    bool stage_window(const ipc::wire::Writer& next_intent,bool defer_marker_reclaim=false,
                      std::size_t body_bytes=window_bytes,StageTimes* times=nullptr,bool direct_4k=false);
    // The planner may pause between these calls. Neither the next intent
    // nor a new checkpoint may be published in that intermediate state.
    // Release only references to replaced images after durable publication.
    // Safe to repeat before scheduling the next prewrite.
    bool release_retired();
    bool stage_next_intent(const ipc::wire::Writer&,std::size_t body_bytes,StageTimes*,bool direct_4k,
                           bool direct_intent=false);
    // A precreated pending name has no recovery authority.
    bool reserve_window(bool defer_marker_reclaim,StageTimes*,bool precreate=false);
    // A fresh 4 KiB in-flight marker can be sealed exactly once. Never
    // overwrite an existing cut. The marker name is durable before execution.
    static ipc::wire::Writer page_marker(RunId);
    // Optional early link of the next marker. Recovery still discards
    // pending and only the original owner can publish this descriptor.
    bool reserve_marker(RunId,bool prelink=false);
    // Incumbent only. Keep at most one extra anonymous, synced marker.
    // The argument identifies the immediate successor, never a grant.
    bool stage_marker_pair(RunId next,StageTimes*,bool allow_following=true);
    // Bind the next in-flight marker without opening a temporary inode.
    // Only a successful single-page seal can supply the pin for a rewrite.
    bool stage_marker_reuse(RunId next,StageTimes*);
    bool reserved() const { return window_>=0; }
    // Synchronous planner hint only. Never store it, run it on a buffered
    // fallback, or acknowledge durability before the seal barrier.
    using SealHint = std::function<void()>;
    bool save_window(const ipc::wire::Writer&,SyncTimes* times=nullptr,const SealHint& = {});
    // Append implicit zeros only within a private, pre-synced window.
    bool save_padded_window(const ipc::wire::Writer&,SyncTimes* times=nullptr);
    // Pin metadata and sync the directory. For a sealed commit, optionally
    // fdatasync its page as well. No contents read or written before lease.
    bool presync_directory(SyncTimes* = nullptr,bool sealed_page=false,SyncPartner* = nullptr);
    // Consume at most one pinned page barrier. A missing or changed image
    // still needs fdatasync on the descriptor opened under the lease.
    ipc::Packet load_promoted_page(ipc::Packet scratch = {},SyncTimes::Span* image=nullptr);
    // Opt-in hot takeover only. Pin the fully synced, leased image through
    // restore. Only the exact next in-flight marker may replace this cut.
    ipc::Packet load_for_rewrite(RunId,ipc::Packet scratch = {},SyncTimes::Span* image=nullptr);
    bool promote(PromotionTimes* = nullptr);
    ~DurableFile();
    DurableFile(const DurableFile&) = delete;
    bool owned() const;
    const std::string& boot() const { return boot_; }
    int directory_fd() const { return dir_; }
    std::optional<std::uint64_t> required_volume() const { return volume_; }
    bool save(const ipc::wire::Writer& record,SyncTimes* times=nullptr,
              bool defer_checkpoint_reclaim=false);
    // Empty selects only this boot. Otherwise require the exact, different
    // boot supplied by the recovery authority. Writes always use this boot.
    ipc::Packet load(std::size_t bound = limit,const std::string& previous_boot = {},
                     ipc::Packet scratch = {},bool sync_image=false,SyncTimes::Span* image=nullptr) const;
private:
    enum class Access { Provision, Recover, Inspect, Standby };
    static std::unique_ptr<DurableFile> acquire(const std::string& directory,Access access,
                                              std::optional<std::uint64_t> volume);
    bool qualified() const;
    bool rewrite_marker(const ipc::wire::Writer&,SyncTimes*);
    bool promoted_ = false;
    struct RewritePage {
        int fd = -1;
        ipc::Packet before;
    } rewrite_;
    ipc::Packet load_impl(std::size_t,const std::string&,ipc::Packet,bool,int synced_pin,SyncTimes::Span*,
                          RewritePage* hold=nullptr) const;
    bool pin_image(int& slot);
    bool seal_window(const ipc::wire::Writer&,SyncTimes*,const SealHint&);
    bool marker_window_ = false, pending_intent_ = false, reuse_on_seal_ = false;
    bool same_pending(int fd) const;
    bool verify_pending_intent(const ipc::wire::Writer&) const;
    bool stage(const ipc::wire::Writer&,std::chrono::nanoseconds* elapsed=nullptr,bool direct_intent=false);
    bool write_anonymous(const ipc::wire::Writer&,int&,std::chrono::nanoseconds*,bool direct_intent=false);
    bool publish(const ipc::wire::Writer&,int& fd,bool synced,SyncTimes*,std::size_t zeros=0);
    std::optional<std::uint64_t> volume_;
    DurableFile() = default;
    int dir_ = -1, lock_ = -1;
    pid_t owner_ = 0;
    std::string boot_;
    std::string standby_path_;
    int prepared_ = -1;
    int following_ = -1;
    RunId following_run_{};
    int window_ = -1;
    std::size_t reserved_bytes_ = 0;
    int retired_ = -1;
    int retired_checkpoint_ = -1;
    int synchronized_image_ = -1;
    bool page_synced_ = false;
    timespec image_change_{}, directory_change_{}, pending_change_{};
    enum class Stage { Idle, Intent, Ready };
    Stage stage_ = Stage::Idle;
    bool direct_4k_ = false, pending_window_ = false;
    ipc::Packet prepared_record_;
    bool failed_ = false, read_only_ = false;
};

inline void put_run(ipc::wire::Writer& w,RunId run) {
    w.put(run.session); w.put(run.master_boot); w.put(run.epoch); w.put(run.version);
}
inline RunId get_run(ipc::wire::Reader& r) {
    return {r.get(),r.get(),r.get(),r.get()};
}
}  // namespace andormu::edge::detail
