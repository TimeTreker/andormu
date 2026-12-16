#pragma once

#include "andormu/edge/pci_reset.hpp"
#include <array>
#include <filesystem>

namespace andormu::edge::detail {
using PciConfig = std::array<unsigned char,256>;
bool valid_function(const NvidiaFunction& gpu);
ResetStatus inspect_function(const NvidiaFunction&,const std::filesystem::path& devices);
bool healthy_config(const NvidiaFunction&,const PciConfig&);

// Keep test doubles behind this private boundary. No caller-supplied sysfs
// root or reset result enters the production supervisor API.
template<class Device>
ResetStatus verify_function(Device& device) {
    using S = ResetStatus;
    auto status = device.inspect();
    if (status!=S::Eligible) return status;
    if (!device.claim()) return S::ClaimFailed;
    status = device.inspect();
    if (status!=S::Eligible) return status;
    if (!device.reset()) return S::ResetFailed;
    status = device.inspect();
    if (status!=S::Eligible) return status;
    return device.healthy() ? S::Verified : S::Unhealthy;
}
}  // namespace andormu::edge::detail
