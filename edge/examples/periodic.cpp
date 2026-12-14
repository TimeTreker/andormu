#include "andormu/edge/periodic.hpp"
#include "andormu/edge/simulator.hpp"
#include "andormu/edge/validator.hpp"
#include <iostream>

using namespace andormu::edge;

int report(const Diagnostic& error) {
    std::cerr << error.task << " " << error.detail << '\n';
    return 1;
}

int main() {
    // Two trajectories, each visible 40 ms after its producer is released.
    TemplateGraph templates{"example",{
        {"plan","cpu0",100000,40000,32000,40000,"trajectory",SourceClock{1,1},{},{},0,2},
        {"ctrl","cpu1",10000,0,1000,10000,"command",{},
         {{{"path","plan","trajectory",2000,Timing{35000,40000,1000},130000}}},{},8}
    }};
    auto expanded = expand(templates,{0,280000});
    if (auto* e = std::get_if<Diagnostic>(&expanded)) return report(*e);
    const auto& graph = std::get<Graph>(expanded);
    auto compiled = compile(graph);
    if (auto* e = std::get_if<Diagnostic>(&compiled)) return report(*e);
    const auto& plan = std::get<Plan>(compiled);
    if (auto e = validate(graph,plan)) return report(*e);
    std::cout << "Validated " << plan.slots().size() << " slots\n";
    auto result = simulate(plan);
    if (auto* e = std::get_if<Diagnostic>(&result)) return report(*e);
    for (const auto& event : std::get<Trace>(result)) {
        if (event.issue) return report(*event.issue);
        if (event.phase == Phase::Started && !event.snapshot->inputs.empty())
            std::cout << event.at << " us  " << event.task << " reads "
                      << event.snapshot->inputs.front().producer << '\n';
    }
}
