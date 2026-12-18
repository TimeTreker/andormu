#pragma once

#include "durable.hpp"
#include "exchange.hpp"

namespace andormu::edge::detail {
// Only the owner can advance the durable cut. Children inherit the lease
// and the validated initial state until the entire process group exits.
class StreamCut {
    std::unique_ptr<DurableFile> file;
    std::string identity;
    std::uint64_t signature = 0;
    bool guarded = false;
    std::map<std::string,ipc::Packet> states;

public:
    Time origin = 0;
    bool open(const StreamCheckpoint&,const Dag&,const ProcessLayout&,RunId,const Rings&,
              BoundaryState&,std::map<std::string,Time>& expires,Exchange&);
    bool prepare(const std::string& process,const OperatorRegistry::Nodes&) const;
    bool reply(const ipc::Channel&,RunId,const OperatorRegistry::Nodes&) const;
    bool begin(RunId);
    bool commit(const DeploymentReport&,const std::vector<ipc::Channel>&,RunId,Time,
                const BoundaryState&,const std::map<std::string,Time>& expires,
                const Exchange&,std::chrono::milliseconds timeout);
};
}  // namespace andormu::edge::detail
