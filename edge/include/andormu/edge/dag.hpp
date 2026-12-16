#pragma once

#include "periodic.hpp"
#include <iosfwd>

namespace andormu::edge {
// One typed output per node. The operator identifier selects an implementation
// registered by the host, never a library or command from the configuration.
struct Dag {
    TemplateGraph graph;
    std::map<std::string,std::string> operators;
    Time window_us;
};

Result<Dag> load_dag(std::istream& topology, std::istream& deployment);
void write_mermaid(const Dag& dag, std::ostream& out);
}  // namespace andormu::edge
