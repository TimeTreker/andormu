#pragma once

#include "compiler.hpp"
#include <tuple>

namespace andormu::edge {
enum class StartMode { Active, Standby };
struct RunId {
    std::uint64_t session, master_boot, epoch, version;
    bool valid() const { return session && master_boot && epoch && version; }
    bool operator==(const RunId& r) const {
        return std::tie(session,master_boot,epoch,version) ==
               std::tie(r.session,r.master_boot,r.epoch,r.version);
    }
};
struct Owner {
    std::uint64_t domain, boot;
    bool valid() const { return domain && boot; }
    bool operator==(const Owner& o) const { return domain == o.domain && boot == o.boot; }
};

// Stable check for accidental slice mismatches between trusted local processes.
std::uint64_t fingerprint(const Plan& plan);
}  // namespace andormu::edge
