#pragma once

#include <cstdint>
#include <functional>
#include <string>

namespace andormu::edge {
// Linux direct PCIe NVMe + journaled ext4. A successful inspection is a
// prerequisite for a trial, never proof of persistence through power loss.
enum class StorageStatus {
    Ok, Invalid, Directory, Filesystem, Journal, Device, Cache, Changed,
    Write, Readback, Budget, Witness, SameBoot
};
const char* describe(StorageStatus status);
struct StorageProfile {
    StorageStatus status = StorageStatus::Invalid;
    std::uint64_t volume = 0; // non-secret fingerprint of the namespace and extent
};
StorageProfile inspect_storage(const std::string& directory);

struct StorageTrial {
    unsigned count = 0, bytes = 0;
    std::uint64_t budget_us = 0; // per complete save, zero to measure only
};
struct StorageReceipt {
    std::string boot;
    std::uint64_t volume = 0, nonce = 0;
    unsigned generation = 0, count = 0, bytes = 0;
};
struct StorageReport {
    StorageStatus status = StorageStatus::Invalid;
    unsigned checked = 0;
    std::uint64_t max_save_us = 0, max_file_us = 0, max_directory_us = 0;
    std::uint64_t max_readback_us = 0, max_witness_us = 0, max_cycle_us = 0;
};

// Create a NEW child directory under a trusted, durable parent. Preserve it
// for examination. With a witness, wait for independent durable recording
// of every receipt before allowing the next generation.
using StorageWitness = std::function<bool(const StorageReceipt&)>;
StorageReport run_storage_trial(const std::string& directory,StorageTrial trial,
                                const StorageWitness& witness={});
// Read-only. Requires a different boot and the last receipt from the witness.
// checked reports the intact generation, either the floor or its successor.
StorageReport verify_storage(const std::string& directory,const StorageReceipt& floor);
}  // namespace andormu::edge
