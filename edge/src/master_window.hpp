#pragma once

#include "andormu/edge/runtime.hpp"
#include <atomic>

namespace andormu::edge::detail {
// One single-writer cell per domain for the lifetime of this launch.
// A hint may only change the timeout passed to poll, never grant progress.
struct alignas(64) LoadNotice {
    std::atomic<std::uint64_t> version{0};
};
struct LoadNotices {
    const LoadNotice* cells = nullptr;
    std::size_t count = 0;

    bool complete(std::uint64_t version) const {
        for (std::size_t i=0; i<count; ++i)
            if (cells[i].version.load(std::memory_order_acquire)!=version) return false;
        return true;
    }
};

// Owned by the dispatching thread after fork. Only the live Master
// observes it. Unavailable procfs counters never enter the control path.
class MasterQueue {
    int fd_ = -1;
public:
    MasterQueue();
    ~MasterQueue();
    MasterQueue(const MasterQueue&) = delete;
    MasterQueue& operator=(const MasterQueue&) = delete;
    Time sample() const;
};

// Single-use window for a rolling stream. The planner owns successor plans,
// descriptors and empty receipt ledgers. No IPC, deadline, permit or shared
// generation is consumed until the dispatcher takes the whole window.
class StreamMaster {
    std::unique_ptr<MasterWindow> pending;
    std::unique_ptr<MasterWindow> drained;
public:
    StreamMaster();
    ~StreamMaster();
    bool prepare(RunId,std::vector<CpuDomain>);
    RuntimeReport start(RunId,Time boundary,Time origin,std::chrono::milliseconds timeout,
                        std::chrono::milliseconds lead,const ActivationGuard&,Time stop_poll_us=0,
                        bool audit_sends=false,Time ready_poll_us=0,LoadNotices loads={},
                        Time register_poll_us=0,const MasterQueue* queue=nullptr);
};
}  // namespace andormu::edge::detail
