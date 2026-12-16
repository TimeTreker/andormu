#pragma once

#include "andormu/edge/gpu_recovery.hpp"
#include "durable.hpp"

namespace andormu::edge::detail {
bool valid_retirement(const GpuReport& report,const GpuMapping& mapping);
ipc::wire::Writer retirement_proof(const GpuMapping& mapping);

class GpuLog {
public:
    std::unique_ptr<DurableFile> file;
    GpuReport report;
    GpuJournalWitness witness;
    bool failed = false;

    bool can_accept(const GpuTicket& ticket) const;
    bool pinned(std::uint64_t serial) const;
    bool save(const BufferPool& pool) noexcept;
    bool record(const GpuReceipt& receipt,const std::vector<DeviceUse>& pins,
                const BufferPool& pool) noexcept;
    bool commit(GpuReport& next);
};
} // namespace andormu::edge::detail
