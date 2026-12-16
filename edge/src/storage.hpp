#pragma once

#include "andormu/edge/storage.hpp"
#include "durable.hpp"
#include <filesystem>

namespace andormu::edge::detail {
StorageProfile inspect_block(const std::filesystem::path& sys,const std::filesystem::path& proc,
                             const std::string& dev);
StorageProfile inspect_volume(int fd);
bool valid_receipt(const StorageReceipt& receipt);
ipc::wire::Writer trial_record(const StorageReceipt& receipt);
StorageReport check_trial(const DurableFile& file,const StorageReceipt& floor,
                          std::uint64_t volume,bool cold);
}  // namespace andormu::edge::detail
