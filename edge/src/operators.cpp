#include "andormu/edge/operators.hpp"
#include "andormu/edge/validator.hpp"

namespace andormu::edge {
std::optional<Diagnostic> OperatorRegistry::add(std::string name,OperatorSignature sig,
                                                OperatorFactory factory) {
    if (name.empty() || sig.output.empty() || !factory)
        return Diagnostic{Error::InvalidProgram,name,"operator registration"};
    for (const auto& [key,type] : sig.inputs)
        if (key.empty() || type.empty()) return Diagnostic{Error::InvalidPort,name,key};
    if (!entries.try_emplace(name,Entry{std::move(sig),std::move(factory)}).second)
        return Diagnostic{Error::DuplicateId,name,"operator already registered"};
    return {};
}

std::optional<Diagnostic> OperatorRegistry::check(const Dag& dag) const {
    if (dag.graph.tasks.size()!=dag.operators.size())
        return Diagnostic{Error::InvalidProgram,{},"expected one operator per node"};
    for (const auto& task : dag.graph.tasks) {
        const auto node = dag.operators.find(task.path);
        if (node==dag.operators.end() || !entries.count(node->second))
            return Diagnostic{Error::InvalidProgram,task.path,"unregistered operator"};
        const auto& sig = entries.at(node->second).signature;
        if (task.output_type!=sig.output)
            return Diagnostic{Error::TypeMismatch,task.path,"operator output"};
        if (task.inputs.size()!=sig.inputs.size())
            return Diagnostic{Error::InvalidPort,task.path,"operator input count"};
        for (const auto& input : task.inputs) {
            const auto& b = input.edge;
            auto at = sig.inputs.find(b.port);
            if (at==sig.inputs.end()) return Diagnostic{Error::InvalidPort,task.path,b.port};
            if (at->second!=b.type) return Diagnostic{Error::TypeMismatch,task.path,b.port};
        }
    }
    auto expanded = expand(dag.graph,{0,dag.window_us});
    if (auto* d = std::get_if<Diagnostic>(&expanded)) return *d;
    const auto& graph = std::get<Graph>(expanded);
    auto compiled = compile(graph);
    if (auto* d = std::get_if<Diagnostic>(&compiled)) return *d;
    return validate(graph,std::get<Plan>(compiled));
}

std::optional<Diagnostic> OperatorRegistry::execute(const Dag& dag,const Execution& run,
                                                  const std::set<std::string>& lanes) const {
    if (!run) return Diagnostic{Error::InvalidProgram,{},"missing operator execution"};
    return execute_session(dag,[&](const Binder& bind,const Nodes&){return run(bind);},lanes);
}

std::optional<Diagnostic> OperatorRegistry::execute_session(const Dag& dag,const SessionExecution& run,
                                                          const std::set<std::string>& lanes) const {
    if (!run) return Diagnostic{Error::InvalidProgram,{},"missing operator execution"};
    if (auto d = check(dag)) return d;
    struct Session {
        std::vector<std::unique_ptr<Operator>> instances;
        Nodes nodes;
        ~Session() {
            while (!instances.empty()) {
                instances.back()->stop();
                instances.pop_back();
            }
        }
    } session;
    std::string path;
    try {
        session.instances.reserve(dag.graph.tasks.size());
        for (const auto& t : dag.graph.tasks) {
            if (!lanes.empty() && !lanes.count(t.lane)) continue;
            path = t.path;
            auto instance = entries.at(dag.operators.at(path)).factory(t);
            if (!instance) return Diagnostic{Error::InvalidProgram,path,"null operator"};
            auto& node = *instance;
            session.instances.push_back(std::move(instance));
            if (!node.start()) return Diagnostic{Error::CallbackFailed,path,"operator startup"};
            session.nodes.emplace(path,&node);
        }
        path.clear();
        return run([&](const Task& t) {
            return session.nodes.at(t.id.substr(0,t.id.rfind('/')))->bind(t);
        },session.nodes);
    } catch (const std::exception& e) {
        return Diagnostic{Error::CallbackFailed,path,e.what()};
    } catch (...) {
        return Diagnostic{Error::CallbackFailed,path,"operator scope failed"};
    }
}

Result<RollingReport> run_registered(const Dag& dag,const OperatorRegistry& registry,
                                     RollingOptions options,RollingHooks hooks) {
    if (hooks.bind || (options.window_us && options.window_us!=dag.window_us))
        return Diagnostic{Error::InvalidProgram,{},"conflicting binder or window"};
    options.window_us = dag.window_us;
    Result<RollingReport> result;
    auto issue = registry.execute(dag,[&](const auto& bind) -> std::optional<Diagnostic> {
        hooks.bind = bind;
        result = run_rolling(dag.graph,options,std::move(hooks));
        return {};
    });
    if (issue) return *issue;
    return result;
}
}  // namespace andormu::edge
