#pragma once

#include "andormu/edge/runtime.hpp"
#include "rolling_team.hpp"

namespace andormu::edge::detail {
// Bind and allocate a single immutable worker slice. Only serve() may use
// its channel, import real publications or submit work to the live team.
class WorkerWindow {
    std::unique_ptr<LocalScheduler> local;
    std::unique_ptr<LocalScheduler> drained;
    CpuExchange* exchange = nullptr;
    ipc::Slice slice{};
    pid_t process = 0;
public:
    std::optional<Diagnostic> prepare(RunId,Owner,Graph,Plan,CpuProgram,Rotation&);
    LocalReport serve(ipc::Channel,pid_t master,RunId,Owner,Time boundary,
                      std::chrono::milliseconds timeout,CpuRotation&);
};
}  // namespace andormu::edge::detail
