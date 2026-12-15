#pragma once

#include "wire.hpp"

namespace andormu::edge::detail {
// A trusted, private directory per log, provisioned exactly once. Linux only.
class DurableFile {
public:
    static constexpr std::size_t limit = 8*1024*1024;
    static std::unique_ptr<DurableFile> open(const std::string& directory,bool provision);
    ~DurableFile();
    DurableFile(const DurableFile&) = delete;
    bool owned() const;
    const std::string& boot() const { return boot_; }
    bool save(const ipc::wire::Writer& record);
    // Empty selects only this boot. Otherwise require the exact, different
    // boot supplied by the recovery authority. Writes always use this boot.
    ipc::Packet load(std::size_t bound = limit,const std::string& previous_boot = {}) const;
private:
    DurableFile() = default;
    int dir_ = -1, lock_ = -1;
    pid_t owner_ = 0;
    std::string boot_;
    bool failed_ = false;
};

inline void put_run(ipc::wire::Writer& w,RunId run) {
    w.put(run.session); w.put(run.master_boot); w.put(run.epoch); w.put(run.version);
}
inline RunId get_run(ipc::wire::Reader& r) {
    return {r.get(),r.get(),r.get(),r.get()};
}
}  // namespace andormu::edge::detail
