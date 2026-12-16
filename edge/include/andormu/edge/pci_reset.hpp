#pragma once

#include "gpu_ipc.hpp"

namespace andormu::edge {
// Linux, one dedicated physical NVIDIA PCIe endpoint. Pin from an independent
// inventory. Group numbers are local to the current boot.
struct NvidiaFunction {
    std::string bdf;
    unsigned device, subsystem_vendor, subsystem_device, group;
};
enum class ResetStatus {
    Invalid, Unavailable, WrongDevice, BootDisplay, Shared, Driver, Method,
    Eligible, ClaimFailed, ResetFailed, Unhealthy, Verified, AlreadyTried
};
const char* describe(ResetStatus status);
// Read-only. Eligible means permission to proceed to exclusive checks only.
ResetStatus inspect_nvidia(const NvidiaFunction& expected);

// Single-threaded supervisor. Explicit authorization for this function is
// required before calling reset_and_verify or attest. Keep the guard alive
// through handoff. Even a failed VFIO acquisition may affect device state.
class NvidiaReset final {
public:
    explicit NvidiaReset(NvidiaFunction expected);
    ~NvidiaReset();
    NvidiaReset(const NvidiaReset&) = delete;
    NvidiaReset& operator=(const NvidiaReset&) = delete;
    ResetStatus reset_and_verify();
    // Recheck the still-held device for one deployment. No reset or rebind.
    ResetStatus check_isolation(const NvidiaFunction& expected);
    // Renew only an already admitted hold. Any failed recheck is permanent.
    ResetStatus recheck_isolation();
    ipc::Status attest(const ipc::Channel& channel,pid_t broker,const GpuPeer& peer,
                       pid_t worker,std::chrono::milliseconds wait);
private:
    const NvidiaFunction expected_;
    const pid_t owner_;
    bool attempted_ = false, verified_ = false, checked_ = false, admitted_ = false;
    int container_ = -1, group_ = -1, device_ = -1;
};
}  // namespace andormu::edge
