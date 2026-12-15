#pragma once

#include "runtime.hpp"

namespace andormu::edge {
// Original worker stream after Register (1) and Ready (2). One trusted cut,
// starting at sequence 3. No callback payload or activation permission.
struct ReceiptSnapshot {
    ipc::Slice slice;
    Time activation;
    std::vector<ipc::Packet> packets;
};

// Single writer. Rebuild CPU retirement evidence without issuing commands.
class RuntimeReconciler {
public:
    static std::unique_ptr<RuntimeReconciler> create(ipc::Slice expected,const Graph& graph,
        Plan plan,Time activation,std::size_t pending_limit=64);
    ~RuntimeReconciler();
    RuntimeReconciler(const RuntimeReconciler&) = delete;
    ipc::Status accept(const ipc::Message& message);
    ipc::Status install(const ReceiptSnapshot& snapshot);
    const DomainReport& report() const;
    std::uint64_t next() const;
    bool needs_snapshot() const;
private:
    struct Impl;
    explicit RuntimeReconciler(std::unique_ptr<Impl> impl);
    std::unique_ptr<Impl> impl_;
};
}  // namespace andormu::edge
