#pragma once

#include "dag.hpp"
#include "rolling.hpp"

namespace andormu::edge {
struct OperatorSignature {
    std::map<std::string,std::string> inputs; // port -> schema
    std::string output;
};

class Operator {
public:
    virtual ~Operator() = default;
    virtual bool start() { return true; }
    // Concurrent with earlier execution. Only prepare occurrence-local resources.
    virtual CpuCallback bind(const Task&) = 0;
    // Also called for a partially started instance, exactly once after drain.
    virtual void stop() noexcept {}
};

class StatefulOperator : public Operator {
public:
    CpuCallback bind(const Task&) final {
        return [this](const CpuCall& call){return process(call);};
    }
    virtual std::any process(const CpuCall&) = 0;
};

using OperatorFactory = std::function<std::unique_ptr<Operator>(const PeriodicTask&)>;
class OperatorRegistry {
    struct Entry { OperatorSignature signature; OperatorFactory factory; };
    std::map<std::string,Entry> entries;
public:
    std::optional<Diagnostic> add(std::string,OperatorSignature,OperatorFactory);
    std::optional<Diagnostic> check(const Dag&) const;

    // A synchronous scope. No bound callback may escape or remain in flight.
    using Binder = std::function<CpuCallback(const Task&)>;
    using Execution = std::function<std::optional<Diagnostic>(const Binder&)>;
    std::optional<Diagnostic> execute(const Dag&,const Execution&,
                                      const std::set<std::string>& lanes = {}) const;
};

// The registry exclusively supplies the binder. The deployment sets window_us.
Result<RollingReport> run_registered(const Dag&,const OperatorRegistry&,RollingOptions,RollingHooks = {});
}  // namespace andormu::edge
