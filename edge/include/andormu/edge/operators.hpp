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

// Explicit opt-in for a fully drained CPU cut. State is private to the
// implementation. start(), restore(), checkpoint() and stop() must be free
// of external effects. The owning run supplies the state format identity.
class Checkpointable {
public:
    using Bytes = std::vector<std::uint8_t>;
    virtual ~Checkpointable() = default;
    virtual std::optional<Bytes> checkpoint() const = 0;
    virtual bool restore(const Bytes&) = 0;
    // Hot standbys bind callbacks before restore. Opt in only if binding
    // cannot capture mutable state and startup has no external effects.
    virtual bool can_prebind() const { return false; }
    // A drained window may still own its callback closures and outputs
    // during checkpoint(). Opt in only if neither their lifetime nor their
    // destruction affects the snapshot, restoration or external resources.
    virtual bool can_checkpoint_bound() const { return false; }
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
    // Instances are borrowed only within this synchronous execution scope.
    using Nodes = std::map<std::string,Operator*>;
    using SessionExecution = std::function<std::optional<Diagnostic>(const Binder&,const Nodes&)>;
    std::optional<Diagnostic> execute_session(const Dag&,const SessionExecution&,
                                              const std::set<std::string>& lanes) const;
};

// The registry exclusively supplies the binder. The deployment sets window_us.
Result<RollingReport> run_registered(const Dag&,const OperatorRegistry&,RollingOptions,RollingHooks = {});
}  // namespace andormu::edge
