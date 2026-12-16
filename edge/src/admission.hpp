#pragma once

#include "andormu/edge/runtime.hpp"
#include "durable.hpp"

namespace andormu::edge::detail {
struct Monitor {
    ipc::Packet nonce, pending;
    std::uint64_t sequence = 0;
    Time interval = 0, expires = 0, issued = 0;
    Time next() const { return pending.empty() ? expires-interval/2 : expires; }
    ipc::Status send(const StartupGate& gate,bool finish=false);
    ipc::Status accept(const StartupGate& gate,std::chrono::milliseconds wait);
    ipc::Status finish(const StartupGate& gate);
};
// Internal protocol driver. Production supplies only guard checks.
ipc::Status serve_monitor(const ipc::Channel& channel,pid_t master,const StartupPolicy& expected,
    std::chrono::milliseconds timeout,const std::function<bool(bool initial)>& verify);
ipc::Packet startup_scope(const StartupPolicy& policy);
ipc::Status qualify_storage(const StartupGate& gate,const DurableFile& manifest,RuntimeReport& report);
ipc::Status request_startup(const StartupGate& gate,std::chrono::milliseconds timeout,
                            Monitor* monitor=nullptr);
bool supervisor_connected(const StartupGate& gate);
}  // namespace andormu::edge::detail
