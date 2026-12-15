#include "durable.hpp"
#include "hash.hpp"

#include <cerrno>
#include <fcntl.h>
#include <fstream>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>

namespace andormu::edge::detail {
namespace {
constexpr int flags = O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK;
constexpr std::size_t overhead = 4+2+36+8+8;
constexpr unsigned magic = 0x45444701; // EDG v1
bool regular(int fd,struct stat& st) {
    return fstat(fd,&st)==0 && S_ISREG(st.st_mode) && st.st_nlink==1;
}
std::uint64_t checksum(const ipc::Packet& bytes,std::size_t n) {
    Hash hash;
    for (std::size_t i=0; i<n; ++i) hash.byte(bytes[i]);
    return hash.value;
}
bool transfer(int fd,ipc::Packet& bytes,bool writing) {
    std::size_t offset = 0;
    while (offset<bytes.size()) {
        auto* p = bytes.data()+offset;
        const auto remaining = bytes.size()-offset;
        const auto n = writing ? ::write(fd,p,remaining) : ::read(fd,p,remaining);
        if (n<0 && errno==EINTR) continue;
        if (n<=0) return false;
        offset += static_cast<std::size_t>(n);
    }
    return true;
}
}  // namespace

std::unique_ptr<DurableFile> DurableFile::open(const std::string& directory,bool provision) {
    auto file = std::unique_ptr<DurableFile>(new DurableFile);
    if (directory.find('\0')!=std::string::npos ||
        !(std::ifstream("/proc/sys/kernel/random/boot_id") >> file->boot_) ||
        file->boot_.size()!=36) return {};
    const int dir = file->dir_ = ::open(directory.c_str(),O_RDONLY|O_DIRECTORY|flags);
    if (dir<0) return {};
    const int lock = file->lock_ = openat(dir,"lock",O_RDWR|flags|(provision ? O_CREAT|O_EXCL : 0),0600);
    struct stat st{};
    if (lock<0 || !regular(lock,st) || flock(lock,LOCK_EX|LOCK_NB)) return {};
    if (provision && (fstatat(dir,"image",&st,AT_SYMLINK_NOFOLLOW)==0 || errno!=ENOENT))
        return {};
    // A crash can leave an uncommitted staging file. Never read or promote it.
    if (!provision && unlinkat(dir,"pending",0) && errno!=ENOENT) return {};
    if (fsync(dir)) return {};
    file->owner_ = getpid();
    return file;
}

DurableFile::~DurableFile() {
    if (lock_>=0) ::close(lock_);
    if (dir_>=0) ::close(dir_);
}
bool DurableFile::owned() const { return !failed_ && owner_==getpid(); }

bool DurableFile::save(const ipc::wire::Writer& record) {
    if (!owned() || !record.valid || record.bytes.empty() || record.bytes.size()>limit) return false;
    ipc::wire::Writer w(limit+overhead);
    w.put(magic,4); w.string(boot_); w.blob(record.bytes);
    w.put(checksum(w.bytes,w.bytes.size()));
    if (!w.valid) return false;
    // A failed directory sync can leave either generation durable. Stop writing
    // until a new owner has reopened and validated the actual committed image.
    failed_ = true;
    const auto fd = openat(dir_,"pending",O_WRONLY|O_CREAT|O_EXCL|flags,0600);
    if (fd<0) return false;
    const bool synced = transfer(fd,w.bytes,true) && !fsync(fd);
    if (::close(fd) || !synced || renameat(dir_,"pending",dir_,"image") || fsync(dir_)) return false;
    failed_ = false;
    return true;
}

ipc::Packet DurableFile::load(std::size_t bound,const std::string& previous_boot) const {
    if (!owned() || bound>limit || previous_boot==boot_ ||
        (!previous_boot.empty() && previous_boot.size()!=36)) return {};
    const int fd = openat(dir_,"image",O_RDONLY|flags);
    if (fd<0) return {};
    struct stat st{};
    ipc::Packet bytes;
    if (regular(fd,st) && st.st_size>0 && static_cast<std::uint64_t>(st.st_size)<=bound+overhead)
        bytes.resize(static_cast<std::size_t>(st.st_size));
    const bool ok = !bytes.empty() && transfer(fd,bytes,false);
    if (::close(fd) || !ok) return {};
    ipc::wire::Reader r{bytes};
    const auto& expected = previous_boot.empty() ? boot_ : previous_boot;
    if (r.get(4)!=magic || r.string()!=expected) return {};
    auto record = r.blob(bound);
    const auto hash = checksum(bytes,r.pos);
    if (r.get()!=hash || !r.done()) return {};
    return record;
}
}  // namespace andormu::edge::detail
