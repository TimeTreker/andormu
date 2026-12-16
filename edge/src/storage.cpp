#include "storage.hpp"
#include "hash.hpp"
#include "platform_io.hpp"

#include <fcntl.h>
#include <linux/magic.h>
#include <sys/stat.h>
#include <sys/statfs.h>
#include <sys/statvfs.h>
#include <sys/sysmacros.h>
#include <unistd.h>

namespace andormu::edge {
namespace fs = std::filesystem;
namespace {
using S = StorageStatus;

bool journal(const fs::path& proc,const std::string& name) {
    // Require the internal journal and the live kernel options. fstab may
    // describe a different mount. Refuse partial, missing or conflicting data.
    std::error_code ec;
    if (!fs::is_directory(proc/"fs/jbd2"/(name+"-8"),ec) || ec) return false;
    std::ifstream options(proc/"fs/ext4"/name/"options");
    bool rw = false,barrier = false,ordered = false;
    std::string line;
    while (std::getline(options,line)) {
        if (line=="rw") rw = true;
        else if (line=="barrier" || line=="barrier=1") barrier = true;
        else if (line=="data=ordered" || line=="data=journal") ordered = true;
        else if (line=="ro" || line=="nobarrier" || line=="noload" ||
                 line.rfind("barrier=",0)==0 || line.rfind("data=",0)==0) return false;
    }
    return options.eof() && !options.bad() && rw && barrier && ordered;
}
}  // namespace

StorageProfile detail::inspect_block(const fs::path& sys,const fs::path& proc,const std::string& dev) {
    std::error_code ec;
    const auto block = fs::canonical(sys/"dev/block"/dev,ec);
    if (ec || attribute(block/"dev")!=dev || attribute(block/"ro")!="0") return {S::Device};
    const auto name = block.filename().string();
    const bool partition = fs::exists(block/"partition",ec);
    if (ec) return {S::Device};
    const auto disk = partition ? block.parent_path() : block;
    const auto ns = disk.filename().string();
    const auto controller = disk.parent_path().filename().string();
    unsigned controller_id,nsid,part = 0;
    std::uint64_t start = 0,sectors;
    if (disk.parent_path().parent_path().filename()!="nvme" ||
        controller.rfind("nvme",0)!=0 || !number(controller.substr(4),controller_id) ||
        ns.rfind(controller+"n",0)!=0 || !number(ns.substr(controller.size()+1),nsid) || !nsid ||
        attribute(disk/"device/transport")!="pcie" || attribute(disk/"device/state")!="live" ||
        attribute(disk/"ro")!="0" || !number(attribute(block/"size"),sectors) || !sectors)
        return {S::Device};
    if (partition && (!number(attribute(block/"partition"),part) || !part ||
        name!=ns+"p"+std::to_string(part) || !number(attribute(block/"start"),start)))
        return {S::Device};
    const auto identity = attribute(disk/"wwid");
    if (identity.empty() || identity.find_first_not_of(" \t")==std::string::npos) return {S::Device};
    const auto mode = attribute(disk/"queue/write_cache");
    if (mode!="write through" && !(mode=="write back" && attribute(disk/"queue/fua")=="1"))
        return {S::Cache};
    if (!journal(proc,name) || attribute(sys/"fs/ext4"/name/"errors_count")!="0") return {S::Journal};
    Hash hash;
    hash.add(identity);
    hash.add(part);
    hash.add(start);
    hash.add(sectors);
    return {S::Ok,hash.value};
}

StorageProfile detail::inspect_volume(int fd) {
    struct stat st{};
    struct statfs fs{};
    struct statvfs mount{};
    if (fd<0 || fstat(fd,&st) || !S_ISDIR(st.st_mode)) return {S::Directory};
    if (fstatfs(fd,&fs) || fs.f_type!=EXT4_SUPER_MAGIC || fstatvfs(fd,&mount) ||
        (mount.f_flag&ST_RDONLY)) return {S::Filesystem};
    const auto dev = std::to_string(major(st.st_dev))+":"+std::to_string(minor(st.st_dev));
    return inspect_block("/sys","/proc",dev);
}

StorageProfile inspect_storage(const std::string& directory) {
    if (directory.find('\0')!=std::string::npos) return {S::Invalid};
    const int fd = open(directory.c_str(),O_DIRECTORY|O_RDONLY|O_CLOEXEC|O_NOFOLLOW);
    if (fd<0) return {S::Directory};
    const auto result = detail::inspect_volume(fd);
    close(fd);
    return result;
}

const char* describe(S status) {
    switch (status) {
    case S::Ok: return "ok";
    case S::Invalid: return "invalid arguments";
    case S::Directory: return "directory or lock unavailable";
    case S::Filesystem: return "requires writable ext4";
    case S::Journal: return "ext4 journal, barriers or error checks failed";
    case S::Device: return "requires direct, identified PCIe NVMe storage";
    case S::Cache: return "unsupported write cache or missing FUA";
    case S::Changed: return "storage identity changed";
    case S::Write: return "could not persist image";
    case S::Readback: return "image or generation mismatch";
    case S::Budget: return "save budget exceeded";
    case S::Witness: return "external receipt not confirmed";
    case S::SameBoot: return "verification requires another Linux boot";
    }
    return "unknown";
}
}  // namespace andormu::edge
