#pragma once

#include "andormu/edge/runtime.hpp"
#include "durable.hpp"

namespace andormu::edge::detail {
ipc::Packet startup_scope(const StartupPolicy& policy);
ipc::Status qualify_storage(const StartupGate& gate,const DurableFile& manifest,RuntimeReport& report);
ipc::Status request_startup(const StartupGate& gate,std::chrono::milliseconds timeout);
bool supervisor_connected(const StartupGate& gate);
}  // namespace andormu::edge::detail
