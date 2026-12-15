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

struct RecoveryDomain {
    Owner owner;
    Graph graph;
    Plan plan;
    std::string receipt_directory;
    std::uint64_t min_confirmed = 2;
};

// Open after the original writers exit. A recovered report never activates
// workers. Ok requires every expected domain to have recorded Stopped.
// Supplying an earlier boot ID selects historical evidence only.
std::optional<ReceiptSnapshot> read_receipts(const std::string& directory);
RuntimeReport recover_runtime(const std::string& activation_directory,RunId run,
    const std::vector<RecoveryDomain>& domains,const std::string& previous_boot={});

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
    friend RuntimeReport recover_runtime(const std::string&,RunId,
        const std::vector<RecoveryDomain>&,const std::string&);
    ipc::Status install_impl(const ReceiptSnapshot& snapshot,bool historical);
    struct Impl;
    explicit RuntimeReconciler(std::unique_ptr<Impl> impl);
    std::unique_ptr<Impl> impl_;
};
}  // namespace andormu::edge
