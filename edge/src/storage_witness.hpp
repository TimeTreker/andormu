#pragma once

#include "storage.hpp"

namespace andormu::edge::detail {
// A lab trial belongs to exactly one target and one continuously powered
// witness. No permission to resume a target writer after a crash.
struct StorageScope {
    std::string target_boot, witness_boot;
    std::uint64_t target_volume = 0, witness_volume = 0, nonce = 0;
    unsigned count = 0, bytes = 0;
    bool valid() const;
    StorageReceipt receipt(unsigned generation) const;
    bool matches(const StorageReceipt& r) const;
    void encode(ipc::wire::Writer& w) const;
};

class StorageLedger {
public:
    static std::unique_ptr<StorageLedger> provision(const std::string& directory,StorageScope scope);
    static std::unique_ptr<StorageLedger> recover(const std::string& directory,StorageScope scope,
                                                  unsigned minimum);
    // Offline extraction never removes a staging file or creates a new floor.
    static std::optional<StorageReceipt> inspect(const std::string& directory,
                                                 const StorageScope& scope,unsigned minimum);
    const StorageScope& scope() const { return scope_; }
    std::optional<unsigned> floor() const;
    bool acknowledge(const StorageReceipt& receipt);
private:
    explicit StorageLedger(StorageScope s) : scope_(std::move(s)) {}
    bool save(unsigned next);
    StorageScope scope_;
    std::unique_ptr<DurableFile> file_;
    mutable std::optional<unsigned> generation_;
};
}  // namespace andormu::edge::detail
