#pragma once

#include "andormu/edge/runtime.hpp"

namespace andormu::edge::detail {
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
                        bool audit_sends=false,Time ready_poll_us=0);
};
}  // namespace andormu::edge::detail
