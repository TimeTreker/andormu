#include "andormu/edge/dag.hpp"
#include "andormu/edge/validator.hpp"
#include "demo.hpp"
#include "qualification.hpp"
#include "continuous.hpp"
#include <fstream>
#include <iostream>
#include <limits>

using namespace andormu::edge;
#ifdef __linux__
int deploy_command(const Dag&,int,char**);
#endif

namespace {
int fail(const Diagnostic& d) {
    std::cerr << "Rejected " << d.task << " (" << static_cast<int>(d.code) << "): "
              << d.detail << '\n';
    return 1;
}
}  // namespace

int main(int argc, char** argv) {
    const std::string mode = argc>1 ? argv[1] : "";
#ifdef __linux__
    if (mode=="--service-probe" && argc==2) {
        std::cout << "andormu-edge-service-v1\n";
        return std::cout.flush() ? 0 : 1;
    }
#endif
    if (!(argc==4 && (mode=="check" || mode=="diagram")) &&
        !(argc>=5 && (mode=="demo" || mode=="qualify" || mode=="run"))
#ifdef __linux__
        && !(mode=="deploy" && (argc==6 || argc==8 || argc==9))
        && !(mode=="stream" && argc>=6 && argc<=11)
        && !(mode=="acceptance" && argc==10)
#endif
        ) {
        std::cerr << "usage: edge_dag check|diagram DAG.yaml DEPLOYMENT.yaml\n"
#ifdef __linux__
                     "       edge_dag deploy DAG.yaml DEPLOYMENT.yaml MOCK.yaml PROCESSES.yaml [--windows N [--startup]]\n"
                     "       edge_dag stream DAG.yaml DEPLOYMENT.yaml MOCK.yaml PROCESSES.yaml [--windows N [--acceptance FILE]] [--audit]\n"
                     "       edge_dag acceptance DAG.yaml DEPLOYMENT.yaml MOCK.yaml PROCESSES.yaml --windows N --acceptance FILE\n"
#endif
                     "       edge_dag run DAG.yaml DEPLOYMENT.yaml MOCK.yaml [--windows N] [--receipts]\n"
                     "       edge_dag demo DAG.yaml DEPLOYMENT.yaml MOCK.yaml [--windows N] [--slowdown N]\n"
                     "       edge_dag qualify DAG.yaml DEPLOYMENT.yaml MOCK.yaml --windows N [--profile TRIAL.yaml] [--wake-ahead-us N] [--worker-time] [--events] [--progress|--supervised]\n";
        return 2;
    }
    std::ifstream topology(argv[2]), deployment(argv[3]);
    if (!topology || !deployment) {
        std::cerr << "Cannot open " << (!topology ? argv[2] : argv[3]) << '\n';
        return 1;
    }
    auto config = load_dag(topology,deployment);
    topology.close();
    deployment.close();
    if (auto* d = std::get_if<Diagnostic>(&config)) return fail(*d);
    auto& dag = std::get<Dag>(config);
#ifdef __linux__
    if (mode=="deploy" || mode=="stream" || mode=="acceptance") return deploy_command(dag,argc,argv);
#endif
    if (mode=="demo") return run_demo(std::move(dag),argc,argv);
    if (mode=="run") return continuous(dag,argc,argv);
    if (mode=="qualify") return qualify(dag,argc,argv);
    if (mode=="diagram") {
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
