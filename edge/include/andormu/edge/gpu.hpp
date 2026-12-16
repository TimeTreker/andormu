#pragma once

#include "global.hpp"
#include "inputs.hpp"
#include "pool.hpp"
#include <array>

namespace andormu::edge {
// One event generation per lane reservation. Ticket is immutable across retries.
struct GpuTicket {
    Grant grant;
    std::uint64_t attempt, dispatch;
    // When bound, one read per canonical input port, then an optional output.
    std::vector<BufferUse> buffers{};
    bool operator==(const GpuTicket& t) const {
        return grant == t.grant && attempt == t.attempt && dispatch == t.dispatch &&
               buffers == t.buffers;
    }
};
enum class DeviceSignal { Pending, Complete, FailedAndDrained, Unknown };
// Opaque memory capability. Only exchanged during setup with a trusted peer.
using GpuHandle = std::array<std::uint8_t,64>;
class GpuExport {
public:
    virtual ~GpuExport() = default;
    virtual BufferPool& ledger() = 0;
    // Canonical Linux PCI domain:bus:device.function, if known. Capture at
    // allocation time, while the original device is still available.
    virtual std::string pci_address() const { return {}; }
private:
    friend class RemoteGpu;
    virtual bool expose(Owner peer,GpuHandle& handle) = 0;
    virtual bool unmapped(Owner peer) = 0;
    // A platform reset invalidated the entire allocation. Never free an old
    // device address in a replacement context. Unsupported by default.
    virtual bool discard_after_reset(Owner) { return false; }
};
class GpuBackend {
public:
    virtual ~GpuBackend() = default;
    virtual bool supports(const std::string& task) const = 0;
    virtual bool supports_pool(const BufferPool&) const { return false; }
    virtual bool accepts(const GpuTicket&,const Snapshot&) const { return true; }
    virtual bool open_import(const PoolSpec&,const GpuHandle&) { return false; }
    virtual bool close_import() { return false; }
    // Success certifies enqueue AND recording a fence covering every stream.
    virtual bool enqueue(const GpuTicket& ticket,const Snapshot& snapshot) = 0;
    virtual DeviceSignal query(const GpuTicket& ticket) = 0;
};

enum class GpuStatus {
    Invalid, Conflict, Accepted, Early, Blocked, Cancelled, Expired, Isolated,
    Submitted, Completed, Late, Failed, Unknown, Drained
};
struct GpuReceipt {
    GpuTicket ticket;
    GpuStatus status;
    std::optional<Time> consumed{}, completed{};
    bool overrun = false;
};

// One local writer on the backend's owning thread. The scheduler, pool and
// backends must outlive the Exec. Drain before teardown to avoid isolation.
class GpuExec {
public:
    GpuExec(GlobalScheduler& global,Owner owner,std::string lane,GpuBackend& backend,
            BufferPool* pool=nullptr);
    ~GpuExec();
    GpuExec(const GpuExec&) = delete;
    GpuExec& operator=(const GpuExec&) = delete;
    // Additional controlled submission endpoints share this lane and authority.
    bool bind_peer(Owner peer,GpuBackend& backend);
    // Permanently close this lane and its dedicated pool. Keep polling in-flight work.
    bool seal();
    // Owner thread only. Apply a revoked run to the local receipt and pin
    // tables even if no more commands arrive. Never infer device drain.
    PermitState check_supervision();

    // Input registration facts come from the trusted local data path.
    GpuStatus accept(const GpuTicket& ticket,std::vector<Arrival> inputs);
    GpuStatus submit(const GpuTicket& ticket);
    GpuStatus cancel(const GpuTicket& ticket);
    GpuStatus poll(const GpuTicket& ticket);
    std::optional<GpuReceipt> receipt(const GpuTicket& ticket) const;

private:
    friend class RemoteGpu;
    friend class StateStore;
    friend class CudaBackend;
    friend class ModeManager;
    friend class RetiredLane;
    struct Entry {
        GpuReceipt receipt;
        Snapshot snapshot;
        std::vector<DeviceUse> pins;
        GpuBackend* backend;
    };
    Entry* match(const GpuTicket& ticket);
    bool record(const Entry& entry);
    GpuStatus quarantine(Entry& entry);
    bool retire_unknown(Entry& entry);
    GpuStatus finish(Entry& entry,GpuStatus status);
    bool valid_bindings(const GpuTicket& ticket,const Snapshot& snapshot,
                        const GpuBackend& backend) const;
    GlobalScheduler& global_;
    const std::string lane_;
    std::map<std::uint64_t,std::pair<Owner,GpuBackend*>> backends_;
    BufferPool* pool_;
    std::map<std::string,const Slot*> slots_;
    std::map<std::string,Entry> entries_;
    std::map<std::uint64_t,std::string> dispatches_;
    bool state_bound_ = false;
    bool revoked_ = false;
    std::map<std::string,bool> state_tasks_; // true after the parent state is committed
};
}  // namespace andormu::edge
