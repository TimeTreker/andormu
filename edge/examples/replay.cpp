#include "andormu/edge/simulator.hpp"

#include <iostream>

using namespace andormu::edge;

int main() {
    // All times are microseconds. The source task stands in for upstream compute.
    Graph graph{"example", {
        {"plan/10","cpu0",1,40000,32000,80000,"trajectory",Stamp{0,1,1},{},{}},
        {"control/108","cpu1",1,80000,1000,90000,"control",{},
         {{"plan","plan/10","trajectory",2000,Timing{75000,80000,1000},120000}},{}}
    }};
    auto compiled = compile(graph);
    if (auto* err = std::get_if<Diagnostic>(&compiled)) {
        std::cerr << err->task << " " << err->detail << '\n';
        return 1;
    }
    for (Time cost : {13000,32000,33000}) {
        auto result = simulate(std::get<Plan>(compiled), {{"plan/10",cost}});
        if (auto* err = std::get_if<Diagnostic>(&result)) {
            std::cerr << err->task << " " << err->detail << '\n';
            return 1;
        }
        for (const auto& e : std::get<Trace>(result)) {
            if (e.task == "control/108" && e.phase == Phase::Started)
                std::cout << "register=" << e.snapshot->inputs.front().registered
                          << " us, consume=" << e.at << " us\n";
            if (e.issue) {
                if (e.issue->code != Error::Cutoff) return 1;
                std::cout << "register=" << 40000 + cost + 2000
                          << " us, rejected at exclusive cutoff\n";
            }
        }
    }
}
