#include "andormu/edge/dag.hpp"
#include "andormu/edge/validator.hpp"
#include <fstream>
#include <iostream>
#include <limits>

using namespace andormu::edge;

namespace {
int fail(const Diagnostic& d) {
    std::cerr << "Rejected " << d.task << " (" << static_cast<int>(d.code) << "): "
              << d.detail << '\n';
    return 1;
}
}  // namespace

int main(int argc, char** argv) {
    if (argc!=4 || (std::string(argv[1])!="check" && std::string(argv[1])!="diagram")) {
        std::cerr << "usage: edge_dag check|diagram DAG.yaml DEPLOYMENT.yaml\n";
        return 2;
    }
    std::ifstream topology(argv[2]), deployment(argv[3]);
    if (!topology || !deployment) {
        std::cerr << "Cannot open " << (!topology ? argv[2] : argv[3]) << '\n';
        return 1;
    }
    auto config = load_dag(topology,deployment);
    if (auto* d = std::get_if<Diagnostic>(&config)) return fail(*d);
    const auto& dag = std::get<Dag>(config);
    if (std::string(argv[1])=="diagram") {
        write_mermaid(dag,std::cout);
        return 0;
    }
    // Include startup and both sides of the first two window boundaries.
    if (dag.window_us>std::numeric_limits<Time>::max()/3)
        return fail({Error::Overflow,{},"three-window horizon"});
    auto expanded = expand(dag.graph,{0,3*dag.window_us});
    if (auto* d = std::get_if<Diagnostic>(&expanded)) return fail(*d);
    const auto& graph = std::get<Graph>(expanded);
    auto compiled = compile(graph);
    if (auto* d = std::get_if<Diagnostic>(&compiled)) return fail(*d);
    if (auto d = validate(graph,std::get<Plan>(compiled))) return fail(*d);
    std::cout << graph.revision << " nodes=" << dag.graph.tasks.size()
              << " checked_us=" << 3*dag.window_us << " slots=" << graph.tasks.size()
              << " plan=valid\n";
    return 0;
}
