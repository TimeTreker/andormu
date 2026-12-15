#include "andormu/edge/cpu.hpp"
#include "andormu/edge/periodic.hpp"
#include <iostream>

using namespace andormu::edge;

int error(const Diagnostic& d) {
    std::cerr << d.task << " " << d.detail << '\n';
    return 1;
}

int main() {
    // Each value produced every 100 ms is consumed twice, at +40 and +90 ms.
    TemplateGraph t{"demo",{
        {"sample","read",100000,0,30000,35000,"int",SourceClock{1,1},{}},
        {"scale","compute",50000,40000,20000,30000,"int",{},
         {{{"x","sample","int",0,Timing{35000,40000,1000},90000}}}}
    }};
    auto expanded = expand(t,{0,200000});
    if (auto* d = std::get_if<Diagnostic>(&expanded)) return error(*d);
    const auto& graph = std::get<Graph>(expanded);
    auto compiled = compile(graph);
    if (auto* d = std::get_if<Diagnostic>(&compiled)) return error(*d);

    CpuProgram program;
    program.cpu_lanes = {"read","compute"};
    for (const auto& t : graph.tasks) {
        if (t.source) program.callbacks[t.id] = [](const CpuCall& call) {
            return static_cast<int>(call.slot.sequence);
        };
        else program.callbacks[t.id] = [](const CpuCall& call) {
            return 10 * std::any_cast<int>(*call.inputs.at("x"));
        };
    }
    LocalScheduler local(graph,std::get<Plan>(compiled),std::move(program));
    auto result = local.run();
    if (auto* d = std::get_if<Diagnostic>(&result)) return error(*d);
    for (const auto& r : std::get<CpuReport>(result).records) {
        if (r.issue) return error(*r.issue);
        if (r.outcome != CpuOutcome::Completed) return 1;
        std::cout << r.task << " planned_us=" << r.planned
                  << " start_delay_us=" << *r.started-r.planned
                  << " finish_us=" << *r.finished;
        if (!r.snapshot->inputs.empty())
            std::cout << " from=" << r.snapshot->inputs.front().producer;
        std::cout << " value=" << std::any_cast<int>(*r.output) << '\n';
    }
}
