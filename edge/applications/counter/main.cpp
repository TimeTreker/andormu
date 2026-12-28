#include <andormu/edge/operators.hpp>
#include <fstream>
#include <iostream>
#include <thread>

namespace {
using namespace andormu::edge;

// Thread IDs are included only so the host can observe actual placement.
struct Reading {
    unsigned value;
    std::thread::id producer;
};
struct Scaled {
    unsigned value;
    std::thread::id producer, consumer;
};

class Counter final : public StatefulOperator {
    unsigned count = 0;
    std::any process(const CpuCall&) override {
        return Reading{++count,std::this_thread::get_id()};
    }
};

class Double final : public StatefulOperator {
    std::any process(const CpuCall& call) override {
        const auto& input = std::any_cast<const Reading&>(*call.inputs.at("sample"));
        return Scaled{2*input.value,input.producer,std::this_thread::get_id()};
    }
};

std::optional<Diagnostic> register_nodes(OperatorRegistry& registry) {
    if (auto d = registry.add("counter.next",{{},"Reading.v1"},
                              [](const PeriodicTask&){ return std::make_unique<Counter>(); }))
        return d;
    return registry.add("counter.double",{{{"sample","Reading.v1"}},"Result.v1"},
                        [](const PeriodicTask&){ return std::make_unique<Double>(); });
}

int fail(const Diagnostic& error) {
    std::cerr << error.task << " " << error.detail << '\n';
    return 1;
}
}  // namespace

int main(int argc,char** argv) {
    if (argc!=3) {
        std::cerr << "Usage: edge_counter DAG.yaml Deployment.yaml\n";
        return 1;
    }
    std::ifstream topology(argv[1]),placement(argv[2]);
    if (!topology || !placement) return 1;
    auto dag = load_dag(topology,placement);
    if (auto* d = std::get_if<Diagnostic>(&dag)) return fail(*d);
    OperatorRegistry registry;
    if (auto d = register_nodes(registry)) return fail(*d);

    RollingHooks hooks;
    hooks.retired = [](const Plan&,const CpuReport& report) {
        for (const auto& record : report.records) {
            if (const auto* value = std::any_cast<Scaled>(record.output.get()))
                std::cout << value->value << " workers="
                          << (value->producer==value->consumer ? 1 : 2) << '\n';
        }
        return std::cout.good();
    };
    auto run = run_registered(std::get<Dag>(dag),registry,{0,3},hooks);
    if (auto* d = std::get_if<Diagnostic>(&run)) return fail(*d);
    return std::get<RollingReport>(run).timing_pass() ? 0 : 3;
}
