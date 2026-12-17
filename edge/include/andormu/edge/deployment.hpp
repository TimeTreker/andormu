#pragma once

#include "operators.hpp"
#include "runtime.hpp"

namespace andormu::edge {
struct ProcessLayout {
    std::string revision;
    std::map<std::string,std::string> processes; // lane -> process
};
Result<ProcessLayout> load_processes(const Dag&,std::istream&);

struct DeploymentReport {
    RuntimeReport runtime;
    std::map<std::uint64_t,std::string> names;
    std::map<std::uint64_t,pid_t> children;
    bool clean_exit = false;
};

// Linux, single-threaded launcher. One fresh run identity per launch.
// Return only after reaping all children, including on partial startup.
Result<DeploymentReport> deploy(const Dag&,const OperatorRegistry&,const ProcessLayout&,
                                RunId,Time windows,
                                std::chrono::milliseconds timeout = std::chrono::seconds(3));
}  // namespace andormu::edge
