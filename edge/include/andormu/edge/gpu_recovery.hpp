#pragma once

#include "gpu.hpp"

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

struct GpuReport {
    PoolSpec pool{};
    std::uint64_t revision = 0;
    std::vector<GpuRecord> commands; // original generation order
    std::vector<HeldBuffer> holds;
    std::optional<GpuMapping> mapping;
    std::size_t released() const;
    bool drained() const;
};

// Linux, one private directory per dedicated pool and lane. Provision before
// use. On replacement supply the original independently trusted grant list.
class GpuRecovery {
public:
    static bool provision(const std::string& directory,GlobalScheduler& scheduler,
                          const std::string& lane,BufferPool& pool);
    static std::uint64_t revision(const BufferPool& pool);
    static std::unique_ptr<GpuRecovery> recover(const std::string& directory,PoolSpec pool,
        const std::vector<Grant>& grants,std::uint64_t minimum_revision);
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
