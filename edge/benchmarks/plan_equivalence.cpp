// Offline compiler differential probe. Compare the complete stdout across builds.
#include "andormu/edge/identity.hpp"
#include "andormu/edge/periodic.hpp"
#include "andormu/edge/validator.hpp"

#include <algorithm>
#include <chrono>
#include <iostream>
#include <random>

using namespace andormu::edge;
namespace {
void failure(const Diagnostic& d) {
    std::cout << "error " << static_cast<int>(d.code) << ' ' << d.task << ' ' << d.detail << '\n';
}
}  // namespace

int main() {
    std::mt19937 gen(2026121817);
    using namespace std::chrono;
    steady_clock::duration expansion{}, compilation{};
    for (int i=0; i<1000; ++i) {
        TemplateGraph pattern{"comparison",{}};
        const int n = 8 + gen()%15;
        for (int j=0; j<n; ++j) {
            // Same-release ties on shared lanes follow the explicit rank.
            PeriodicTask t{"producer/very/long/name/"+std::to_string(j),
                           "lane/"+std::to_string(gen()%5),Time(50+gen()%100),0,
                           Time(1+gen()%3),400,"data",{},{}};
            t.lane_rank = j;
            if (j<3) t.source = SourceClock{1,1};
            else {
                const int ports = 1 + gen()%3;
                for (int port=0; port<ports; ++port) {
                    const auto& parent = pattern.tasks[gen()%j];
                    t.inputs.push_back({{"p"+std::to_string(port),parent.path,"data",Time(gen()%3),{},{}}});
                }
            }
            pattern.tasks.push_back(std::move(t));
        }
        auto& last = pattern.tasks.back();
        switch (i%10) {
        case 0: last.inputs[0].edge.producer = "absent"; break;
        case 1: last.inputs.push_back(last.inputs[0]); break;
        case 2: last.inputs[0].edge.type = "other"; break;
        case 3: last.relative_deadline = 1; break;
        case 4: last.inputs[0].edge.max_age = 0; break;
        default: last.end_to_end_us = 1500;
        }
        std::shuffle(pattern.tasks.begin(),pattern.tasks.end(),gen);
        auto start = steady_clock::now();
        auto graph = expand(pattern,{0,Time(200+gen()%1000)});
        expansion += steady_clock::now()-start;
        if (auto* error = std::get_if<Diagnostic>(&graph)) {
            failure(*error);
            continue;
        }
        auto& g = std::get<Graph>(graph);
        start = steady_clock::now();
        auto result = compile(g);
        compilation += steady_clock::now()-start;
        if (auto* error = std::get_if<Diagnostic>(&result)) {
            failure(*error);
            continue;
        }
        const auto& plan = std::get<Plan>(result);
        if (validate(g,plan)) return 1;
        std::cout << "plan " << plan.slots().size() << ' ' << fingerprint(plan) << '\n';
    }
    std::cerr << duration_cast<microseconds>(expansion).count() << ' '
              << duration_cast<microseconds>(compilation).count() << '\n';
    return !std::cout.flush();
}
