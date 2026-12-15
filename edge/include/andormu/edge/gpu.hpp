#pragma once

#include "global.hpp"
#include "inputs.hpp"

namespace andormu::edge {
// One event generation per lane reservation. Ticket is immutable across retries.
struct GpuTicket {
    Grant grant;
    std::uint64_t attempt, dispatch;
    bool operator==(const GpuTicket& t) const {
        return grant == t.grant && attempt == t.attempt && dispatch == t.dispatch;
    }
};
enum class DeviceSignal { Pending, Complete, FailedAndDrained, Unknown };
class GpuBackend {
public:
    virtual ~GpuBackend() = default;
    virtual bool supports(const std::string& task) const = 0;
    // Success certifies enqueue AND recording a fence covering every stream.
    virtual bool enqueue(const GpuTicket& ticket,const Snapshot& snapshot) = 0;
    virtual DeviceSignal query(const GpuTicket& ticket) = 0;
};

enum class GpuStatus {
    Invalid, Conflict, Accepted, Early, Blocked, Cancelled, Expired, Isolated,
    Submitted, Completed, Late, Failed, Unknown
};
struct GpuReceipt {
    GpuTicket ticket;
    GpuStatus status;
    std::optional<Time> consumed{}, completed{};
    bool overrun = false;
};

// One local writer on the backend's owning thread. Scheduler and backend must
// outlive the Exec. They retain ownership of the calendar and workspace.
class GpuExec {
public:
    GpuExec(GlobalScheduler& global,Owner owner,std::string lane,GpuBackend& backend);
    GpuExec(const GpuExec&) = delete;
    GpuExec& operator=(const GpuExec&) = delete;

    // Input registration facts come from the trusted local data path.
    GpuStatus accept(const GpuTicket& ticket,std::vector<Arrival> inputs);
    GpuStatus submit(const GpuTicket& ticket);
    GpuStatus cancel(const GpuTicket& ticket);
    GpuStatus poll(const GpuTicket& ticket);
    std::optional<GpuReceipt> receipt(const GpuTicket& ticket) const;

private:
    struct Entry {
        GpuReceipt receipt;
        Snapshot snapshot;
    };
    Entry* match(const GpuTicket& ticket);
    GpuStatus quarantine(Entry& entry);
    GlobalScheduler& global_;
    Owner owner_;
    GpuBackend& backend_;
    std::map<std::string,const Slot*> slots_;
    std::map<std::string,Entry> entries_;
    std::map<std::uint64_t,std::string> dispatches_;
};
}  // namespace andormu::edge
