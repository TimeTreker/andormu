#include "andormu/edge/mock.hpp"

namespace andormu::edge {
namespace {
class MockInstance final : public Operator {
    std::shared_ptr<const MockOperators> templates;
public:
    explicit MockInstance(std::shared_ptr<const MockOperators> ops) : templates(std::move(ops)) {}
    CpuCallback bind(const Task& t) override { return bind_mock(*templates,t.id); }
};
}  // namespace

Result<OperatorRegistry> load_mock_registry(const Dag& dag,std::istream& profile) {
    auto loaded = load_mocks(dag,profile);
    if (auto* d = std::get_if<Diagnostic>(&loaded)) return *d;
    auto templates = std::make_shared<const MockOperators>(std::get<MockOperators>(std::move(loaded)));
    OperatorRegistry registry;
    std::set<std::string> registered;
    for (const auto& t : dag.graph.tasks) {
        const auto& op = dag.operators.at(t.path);
        if (!registered.insert(op).second) continue;
        OperatorSignature sig{{},t.output_type};
        for (const auto& input : t.inputs) sig.inputs.emplace(input.edge.port,input.edge.type);
        if (auto d = registry.add(op,std::move(sig),[templates](const PeriodicTask&) {
            return std::make_unique<MockInstance>(templates);
        })) return *d;
    }
    if (auto d = registry.check(dag)) return *d;
    return registry;
}
}  // namespace andormu::edge
