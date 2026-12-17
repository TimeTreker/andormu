#pragma once

#include "operators.hpp"
#include "runtime.hpp"

namespace andormu::edge {
struct ProcessLayout {
    std::string revision;
    std::map<std::string,std::string> processes; // lane -> process
    std::size_t slots = 0, slot_bytes = 0;
};
Result<ProcessLayout> load_processes(const Dag&,std::istream&);

// Payload bytes only. A zero length or empty decode rejects the transfer.
struct PayloadCodec {
    std::function<std::size_t(const std::string&,const std::any&,void*,std::size_t)> encode;
    std::function<std::any(const std::string&,const void*,std::size_t)> decode;
};
PayloadCodec mock_codec();

struct DeploymentReport {
    RuntimeReport runtime;
    std::map<std::uint64_t,std::string> names;
    std::map<std::uint64_t,pid_t> children;
    bool clean_exit = false;
};

struct DispatchPhase {
    Time decision = 0, retired = 0;
    std::optional<Time> dispatched{}, published{};
};
using DispatchTrace = std::map<std::string,DispatchPhase>;

// Linux, single-threaded launcher. One fresh run identity per launch.
// Return only after reaping all children, including on partial startup.
Result<DeploymentReport> deploy(const Dag&,const OperatorRegistry&,const ProcessLayout&,
                                RunId,Time windows,
                                std::chrono::milliseconds timeout = std::chrono::seconds(3),
                                const PayloadCodec& codec = {},DispatchTrace* trace = nullptr);
}  // namespace andormu::edge
