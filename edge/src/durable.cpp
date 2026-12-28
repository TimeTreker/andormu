#include "durable.hpp"
#include "hash.hpp"
#include "storage.hpp"
#include "thread_reading.hpp"

#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <fstream>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>

namespace andormu::edge::detail {
namespace {
constexpr int flags = O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK;
constexpr std::size_t overhead = DurableFile::envelope_bytes;
constexpr unsigned magic = 0x45444701; // EDG v1
bool regular(int fd,struct stat& st) {
    return fstat(fd,&st)==0 && S_ISREG(st.st_mode) && st.st_nlink==1;
}
std::uint64_t checksum(const ipc::Packet& bytes,std::size_t n,std::size_t* padding=nullptr) {
    // A zero byte only multiplies the FNV state. Fold full, verified zero
    // blocks at the end of a padded cut without changing the wire checksum.
    static constexpr unsigned char zeros[256]{};
    constexpr auto factor = [] {
        Hash h{1};
        for (auto b : zeros) h.byte(b);
        return h.value;
    }();
    const auto end = n;
    while (n>=sizeof(zeros) && !std::memcmp(bytes.data()+n-sizeof(zeros),zeros,sizeof(zeros)))
        n -= sizeof(zeros);
    if (padding) *padding = end-n;
    Hash hash;
    for (std::size_t i=0; i<n; ++i) hash.byte(bytes[i]);
    for (; n<end; n+=sizeof(zeros)) hash.value *= factor;
    return hash.value;
}
bool transfer(int fd,std::uint8_t* bytes,std::size_t size,bool writing) {
    std::size_t offset = 0;
    while (offset<size) {
        auto* p = bytes+offset;
        const auto remaining = size-offset;
        const auto n = writing ? ::write(fd,p,remaining) : ::read(fd,p,remaining);
        if (n<0 && errno==EINTR) continue;
        if (n<=0) return false;
        offset += static_cast<std::size_t>(n);
    }
    return true;
}
bool transfer(int fd,ipc::Packet& bytes,bool writing) {
    return transfer(fd,bytes.data(),bytes.size(),writing);
}
// Never retry an unaligned suffix
// or publish after a short direct write. A full write still needs sync.
bool direct_page(int fd,const ipc::Packet* bytes=nullptr) {
    alignas(DurableFile::direct_bytes) std::uint8_t page[DurableFile::direct_bytes]{};
    if (bytes) {
        if (bytes->size()!=sizeof(page)) return false;
        std::memcpy(page,bytes->data(),sizeof(page));
    }
    ssize_t n;
    do { n = ::write(fd,page,sizeof(page)); } while (n<0 && errno==EINTR);
    return n==static_cast<ssize_t>(sizeof(page));
}
// Only for a private, once-used window already zeroed and synced to
// exactly this size. Never skip the trailing checksum or a nonzero byte.
bool overwrite(int fd,ipc::Packet& bytes,std::size_t padding,std::size_t zeros,SyncTimes* times) {
    const bool split = zeros || padding>=4096;
    if (times) times->written_bytes = bytes.size()-(split ? padding : 0);
    if (!split) return transfer(fd,bytes,true);
    const auto trailer = bytes.size()-sizeof(std::uint64_t);
    return transfer(fd,bytes.data(),trailer-padding,true) &&
           lseek(fd,static_cast<off_t>(trailer+zeros),SEEK_SET)==static_cast<off_t>(trailer+zeros) &&
           transfer(fd,bytes.data()+trailer,sizeof(std::uint64_t),true);
}
// The staged descriptor is a private O_TMPFILE. On kernels which accept
// the creator's fd, link it directly without allocating or resolving a
// procfs pathname. Older kernels can report ENOENT for AT_EMPTY_PATH.
bool link_pending(int fd,int directory) {
    if (linkat(fd,"",directory,"pending",AT_EMPTY_PATH)==0) return true;
    if (errno!=ENOENT && errno!=EINVAL && errno!=EOPNOTSUPP) return false;
    const auto path = "/proc/self/fd/"+std::to_string(fd);
    return linkat(AT_FDCWD,path.c_str(),directory,"pending",AT_SYMLINK_FOLLOW)==0;
}
// Diagnostic only. A failed reading cannot acknowledge a write or veto
// recovery. Never conflate allocated sectors with actual device traffic.
Time allocated_blocks(int fd) {
    struct stat st{};
    return fstat(fd,&st)==0 && st.st_blocks>=0 ? st.st_blocks : -1;
}
bool sync_file(int fd,std::chrono::nanoseconds* elapsed,bool data_only=false,
               SyncTimes::Span* span=nullptr) {
    auto sync = [&] { return data_only ? fdatasync(fd) : fsync(fd); };
    if (!elapsed) return sync()==0;
    using namespace std::chrono;
    ThreadReading before,after;
    const auto start = steady_clock::now();
    const bool sampled = span && before.sample();
    const auto rc = sync();
    const int error = errno;
    const bool measured = sampled && after.sample();
    const auto end = steady_clock::now();
    *elapsed = duration_cast<nanoseconds>(end-start);
    if (span) *span = {duration_cast<microseconds>(start.time_since_epoch()).count(),
                       duration_cast<microseconds>(end.time_since_epoch()).count()};
    if (measured) after.record(before,elapsed->count(),*span);
    if (rc) errno = error;
    return rc==0;
}
ipc::Packet envelope(const std::string& boot,const ipc::wire::Writer& record,
                     std::size_t* padding=nullptr,std::size_t zeros=0) {
    if (record.bytes.size()>DurableFile::limit || zeros>DurableFile::limit-record.bytes.size()) return {};
    ipc::wire::Writer w(DurableFile::limit+overhead);
    w.bytes.reserve(record.bytes.size()+overhead);
    w.put(magic,4); w.string(boot); w.put(record.bytes.size()+zeros);
    w.bytes.insert(w.bytes.end(),record.bytes.begin(),record.bytes.end());
    auto hash = checksum(w.bytes,w.bytes.size(),padding);
    // Each omitted byte is a known zero in the pre-synced extent.
    // Multiply by the FNV prime raised to that count modulo 2^64.
    if (zeros) {
        Hash factor{1};
        factor.byte(0);
        for (; zeros; zeros>>=1) {
            if (zeros&1) hash *= factor.value;
            factor.value *= factor.value;
        }
    }
    w.put(hash);
    return w.valid ? std::move(w.bytes) : ipc::Packet{};
}
}  // namespace

std::unique_ptr<DurableFile> DurableFile::open(const std::string& directory,bool provision,
                                               std::optional<std::uint64_t> volume) {
    return acquire(directory,provision ? Access::Provision : Access::Recover,volume);
}

std::unique_ptr<DurableFile> DurableFile::inspect(const std::string& directory,
                                                  std::optional<std::uint64_t> volume) {
    return acquire(directory,Access::Inspect,volume);
}

std::unique_ptr<DurableFile> DurableFile::standby(const std::string& directory) {
    return acquire(directory,Access::Standby,{});
}

bool DurableFile::prewrite(const ipc::wire::Writer& record,bool direct_intent) {
    return !standby_path_.empty() && stage(record,nullptr,direct_intent);
}

bool DurableFile::stage(const ipc::wire::Writer& record,std::chrono::nanoseconds* elapsed,bool direct_intent) {
    if (failed_ || owner_!=getpid() || !prepared_record_.empty() ||
        !record.valid || record.bytes.empty() || record.bytes.size()>limit) return false;
    if (following_>=0) return false;
    prepared_record_ = record.bytes;
    return write_anonymous(record,prepared_,elapsed,direct_intent);
}

bool DurableFile::write_anonymous(const ipc::wire::Writer& record,int& fd,
                                  std::chrono::nanoseconds* elapsed,bool direct_intent) {
    auto bytes = envelope(boot_,record);
    if (bytes.empty() || fd>=0) return false;
    // A direct marker must be a single, aligned, complete private page.
    // The fsync below still covers the inode before any link or rename.
    fd = openat(dir_,".",O_TMPFILE|O_WRONLY|O_CLOEXEC|(direct_intent ? O_DIRECT : 0),0600);
    if (fd<0) {
        failed_ = direct_intent || (errno!=EOPNOTSUPP && errno!=EINVAL && errno!=EISDIR);
    } else {
        const bool written = direct_intent ? direct_page(fd,&bytes) : transfer(fd,bytes,true);
        if (!written || !sync_file(fd,elapsed)) failed_ = true;
    }
    return !failed_;
}

bool DurableFile::pin_image(int& slot) {
    if (slot>=0) return false;
    slot = openat(dir_,"image",O_PATH|O_NOFOLLOW|O_CLOEXEC);
    struct stat st{};
    if (slot<0 || !regular(slot,st)) failed_ = true;
    return !failed_;
}

bool DurableFile::stage_window(const ipc::wire::Writer& next,bool defer_marker_reclaim,
                               std::size_t body_bytes,StageTimes* times,bool direct_4k) {
    return stage_next_intent(next,body_bytes,times,direct_4k) &&
           reserve_window(defer_marker_reclaim,times);
}

bool DurableFile::release_retired() {
    if (read_only_ || !owned() || stage_!=Stage::Idle || !prepared_record_.empty()) return false;
    // The previous name no longer carries recovery authority. Let the
    // planner pay for the last reference to its unlinked inode.
    for (auto* slot : {&retired_,&retired_checkpoint_}) {
        if (*slot<0) continue;
        const int fd = *slot;
        *slot = -1;
        if (::close(fd)) { failed_ = true; return false; }
    }
    return true;
}

bool DurableFile::stage_next_intent(const ipc::wire::Writer& next,std::size_t body_bytes,
                                    StageTimes* times,bool direct_4k,bool direct_intent) {
    if (times) *times = {};
    if ((direct_4k || direct_intent) && body_bytes!=direct_bytes-overhead) return false;
    if (!body_bytes || body_bytes>limit || !release_retired()) return false;
    if (!stage(next,times ? &times->intent : nullptr,direct_intent)) return false;
    if (prepared_<0 && direct_4k) { failed_ = true; return false; }
    stage_ = Stage::Intent;
    direct_4k_ = direct_4k;
    reserved_bytes_ = body_bytes;
    return true;
}

bool DurableFile::reserve_window(bool defer_marker_reclaim,StageTimes* times,bool precreate) {
    if (reuse_on_seal_ || (precreate && direct_4k_)) return false;
    if (stage_!=Stage::Intent || !owned() || window_>=0) return false;
    if (times) times->window = {};
    if (prepared_<0) {
        // Buffered fallback still requires checkpoint before next intent.
        stage_ = Stage::Ready;
        return true;
    }
    pending_window_ = precreate;
    window_ = precreate ? openat(dir_,"pending",O_WRONLY|O_CREAT|O_EXCL|flags,0600)
                        : openat(dir_,".",O_TMPFILE|O_WRONLY|O_CLOEXEC|(direct_4k_ ? O_DIRECT : 0),0600);
    auto reserve = [&] {
        if (direct_4k_) return direct_page(window_);
        ipc::Packet space(reserved_bytes_+overhead);
        return transfer(window_,space,true);
    };
    if (window_<0 || !reserve() || !sync_file(window_,times ? &times->window : nullptr) ||
        lseek(window_,0,SEEK_SET)!=0) {
        failed_ = true;
        return false;
    }
    // Pin only the active marker until the next planning pass. O_PATH
    // cannot read, rewrite or sync it. The replacement and both durability
    // barriers are unchanged, even on the final checkpoint before a crash.
    if (defer_marker_reclaim && !pin_image(retired_)) return false;
    stage_ = Stage::Ready;
    return true;
}

ipc::wire::Writer DurableFile::page_marker(RunId run) {
    ipc::wire::Writer w;
    w.put(0xff,1); // impossible high byte of a 4 KiB cut's tag length
    w.string("cpu-in-flight-page-1");
    put_run(w,run);
    w.bytes.resize(direct_bytes-overhead);
    return w;
}

bool DurableFile::same_pending(int fd) const {
    struct stat held{},named{};
    return regular(fd,held) && !fstatat(dir_,"pending",&named,AT_SYMLINK_NOFOLLOW) &&
           named.st_dev==held.st_dev && named.st_ino==held.st_ino;
}

bool DurableFile::verify_pending_intent(const ipc::wire::Writer& record) const {
    // A name could have changed while the previous window was running.
    // Recheck both identity and every byte before the publishing rename.
    if (!same_pending(prepared_)) return false;
    ipc::Packet bytes(direct_bytes);
    const int fd = openat(dir_,"pending",O_RDONLY|flags);
    if (fd<0) return false;
    struct stat held{},named{};
    const bool ok = regular(prepared_,held) && regular(fd,named) &&
                    held.st_dev==named.st_dev && held.st_ino==named.st_ino &&
                    named.st_ctim.tv_sec==pending_change_.tv_sec &&
                    named.st_ctim.tv_nsec==pending_change_.tv_nsec &&
                    named.st_size==static_cast<off_t>(bytes.size()) && transfer(fd,bytes,false);
    return !::close(fd) && ok && bytes==envelope(boot_,record) && same_pending(prepared_);
}

bool DurableFile::stage_marker_pair(RunId next,StageTimes* times,bool allow_following) {
    if (times) *times = {};
    if (!next.valid() || !release_retired()) return false;
    const auto marker = page_marker(next);
    if (following_>=0) {
        // Match the complete identity, including the lease incarnation.
        // This remains private until the current image is checked and sealed.
        if (!(following_run_==next) || prepared_>=0) return false;
        prepared_record_ = marker.bytes;
        prepared_ = following_;
        following_ = -1;
        following_run_ = {};
        if (times) times->reused = true;
    } else {
        if (!stage(marker,times ? &times->intent : nullptr)) return false;
        if (allow_following && prepared_>=0 && next.version<UINT64_MAX) {
            auto later = next;
            ++later.version;
            std::chrono::nanoseconds extra{};
            if (!write_anonymous(page_marker(later),following_,times ? &extra : nullptr)) return false;
            if (following_>=0) {
                following_run_ = later;
                if (times) {
                    times->following = extra;
                    times->intent += extra;
                }
            }
        }
    }
    stage_ = Stage::Intent;
    direct_4k_ = false;
    reserved_bytes_ = direct_bytes-overhead;
    return true;
}

bool DurableFile::stage_marker_reuse(RunId next,StageTimes* times) {
    if (times) *times = {};
    if (!next.valid() || !release_retired() || prepared_>=0 || following_>=0 ||
        rewrite_.fd>=0 || window_>=0) return false;
    prepared_record_ = page_marker(next).bytes;
    reserved_bytes_ = direct_bytes-overhead;
    direct_4k_ = false;
    reuse_on_seal_ = true;
    stage_ = Stage::Intent;
    return true;
}

bool DurableFile::reserve_marker(RunId run,bool prelink) {
    if (reuse_on_seal_ && prelink) return false;
    if (!run.valid() || run.version==UINT64_MAX || stage_!=Stage::Intent || !owned() ||
        direct_4k_ || window_>=0 || reserved_bytes_!=direct_bytes-overhead) return false;
    auto next = run;
    ++next.version;
    if (prepared_record_!=page_marker(next).bytes) return false;
    failed_ = true;
    window_ = openat(dir_,"image",O_RDWR|flags);
    struct stat st{};
    ipc::Packet bytes(direct_bytes);
    if (window_<0 || !regular(window_,st) || st.st_size!=static_cast<off_t>(bytes.size()) ||
        !transfer(window_,bytes,false) || bytes!=envelope(boot_,page_marker(run))) return false;
    // The old image remains authoritative. A crash leaves at most the
    // ordinary uncommitted name, cleaned under the recovery lease.
    if (prelink && prepared_>=0) {
        struct stat staged{};
        if (!link_pending(prepared_,dir_) || !regular(prepared_,staged)) return false;
        pending_change_ = staged.st_ctim;
        pending_intent_ = true;
    }
    marker_window_ = true;
    stage_ = Stage::Ready;
    failed_ = false;
    return true;
}

bool DurableFile::seal_window(const ipc::wire::Writer& record,SyncTimes* times,const SealHint& hint) {
    if (times) *times = {};
    failed_ = true;
    if (!qualified() || !record.valid || record.bytes.size()!=direct_bytes-overhead ||
        record.bytes.front()!=0) return false;
    auto bytes = envelope(boot_,record);
    // Same boot and length, so the complete envelope header stays intact.
    // Preserve the invalid tag until the entire suffix and checksum are durable.
    constexpr auto seal = overhead-sizeof(std::uint64_t);
    auto current = [&] {
        struct stat st{},named{};
        return regular(window_,st) && st.st_size==static_cast<off_t>(direct_bytes) &&
               !fstatat(dir_,"image",&named,AT_SYMLINK_NOFOLLOW) &&
               st.st_dev==named.st_dev && st.st_ino==named.st_ino;
    };
    if (bytes.size()!=direct_bytes || !current()) return false;
    if (times) {
        times->blocks_before = allocated_blocks(window_);
        times->written_bytes = direct_bytes-seal;
    }
    if (lseek(window_,seal+1,SEEK_SET)!=static_cast<off_t>(seal+1)) return false;
    auto stamp = [] {
        using namespace std::chrono;
        return duration_cast<microseconds>(steady_clock::now().time_since_epoch()).count();
    };
    if (times) times->body_begin = stamp();
    if (!transfer(window_,bytes.data()+seal+1,bytes.size()-seal-1,true)) return false;
    if (times) times->body_end = stamp();
    if (!sync_file(window_,times ? &times->file : nullptr,true,times ? &times->file_span : nullptr))
        return false;
    // Still failed and unsealed. Revalidate the inode after the hint,
    // including when the dispatcher was preempted during the notification.
    if (hint) hint();
    if (!current() || lseek(window_,seal,SEEK_SET)!=static_cast<off_t>(seal) ||
        !transfer(window_,bytes.data()+seal,1,true) ||
        !sync_file(window_,times ? &times->seal : nullptr,true,times ? &times->seal_span : nullptr) ||
        !current()) return false;
    if (times) times->blocks_after = allocated_blocks(window_);
    const int fd = window_;
    window_ = -1;
    if (reuse_on_seal_) {
        // The checkpoint remains authoritative through the observer and
        // every other admission check. Only save(exact successor) consumes
        // this pin, rechecking the named inode and the complete sealed bytes.
        rewrite_.fd = fd;
        rewrite_.before = std::move(bytes);
        reuse_on_seal_ = false;
    } else if (::close(fd)) return false;
    stage_ = Stage::Idle;
    marker_window_ = false;
    failed_ = false;
    return true;
}

bool StandbyBarriers::image() const noexcept {
    return sync_file(image_fd,times ? &times->file : nullptr,true,times ? &times->file_span : nullptr);
}

bool StandbyBarriers::directory() const noexcept {
    return sync_file(directory_fd,times ? &times->directory : nullptr,false,times ? &times->directory_span : nullptr);
}

bool DurableFile::presync_directory(SyncTimes* times,bool sealed_page,SyncPartner* partner) {
    if (times) *times = {};
    if (standby_path_.empty() || failed_ || owner_!=getpid() || synchronized_image_>=0)
        return false;
    failed_ = true;
    struct stat image{},dir{};
    synchronized_image_ = openat(dir_,"image",O_PATH|O_NOFOLLOW|O_CLOEXEC);
    if (synchronized_image_<0 || !regular(synchronized_image_,image) || fstat(dir_,&dir)) return false;
    image_change_ = image.st_ctim;
    directory_change_ = dir.st_ctim;
    // A primary seals each fresh marker once and replaces the inode before
    // the next activation. Keep the O_PATH pin until the leased open so even
    // a replacement between promotion and load cannot borrow this barrier.
    if (sealed_page && image.st_size==static_cast<off_t>(direct_bytes)) {
        const int fd = openat(dir_,"image",O_RDONLY|flags);
        if (fd<0) return false;
        struct stat opened{};
        const StandbyBarriers barriers(fd,dir_,times);
        const bool ok = regular(fd,opened) && opened.st_dev==image.st_dev && opened.st_ino==image.st_ino &&
                        (partner ? partner->run(barriers) : barriers.image());
        if (::close(fd) || !ok) return false;
        page_synced_ = true;
    }
    // Smaller fallback images never entered the parallel path.
    if (!(partner && page_synced_) && !StandbyBarriers(-1,dir_,times).directory()) return false;
    failed_ = false;
    return true;
}

bool DurableFile::promote(PromotionTimes* times) {
    using namespace std::chrono;
    auto now = [] { return duration_cast<microseconds>(steady_clock::now().time_since_epoch()).count(); };
    if (times) *times = {};
    if (standby_path_.empty() || failed_ || owner_!=getpid() ||
        flock(lock_,LOCK_EX|LOCK_NB)) return false;
    failed_ = true;
    if (times) times->locked = now();
    // An old descriptor must not fence a new directory or a replaced lock.
    struct stat dir{},path{},held{},named{};
    if (fstat(dir_,&dir) || lstat(standby_path_.c_str(),&path) ||
        dir.st_dev!=path.st_dev || dir.st_ino!=path.st_ino ||
        !regular(lock_,held) || fstatat(dir_,"lock",&named,AT_SYMLINK_NOFOLLOW) ||
        held.st_dev!=named.st_dev || held.st_ino!=named.st_ino) return false;
    const bool cleaned = unlinkat(dir_,"pending",0)==0;
    if (!cleaned && errno!=ENOENT) return false;
    bool reuse = false;
    if (synchronized_image_>=0) {
        // The pin prevents inode reuse. A primary that continued to run may
        // have replaced the image or left an unfinished pending file.
        auto same = [](timespec a,timespec b) {
            return a.tv_sec==b.tv_sec && a.tv_nsec==b.tv_nsec;
        };
        struct stat pinned{},current{};
        reuse = !cleaned && same(dir.st_ctim,directory_change_) &&
                regular(synchronized_image_,pinned) && same(pinned.st_ctim,image_change_) &&
                fstatat(dir_,"image",&current,AT_SYMLINK_NOFOLLOW)==0 &&
                pinned.st_dev==current.st_dev && pinned.st_ino==current.st_ino;
        if (!reuse || !page_synced_) {
            const int fd = synchronized_image_;
            synchronized_image_ = -1;
            if (::close(fd)) return false;
        }
    }
    if (times) times->syncing = now();
    nanoseconds elapsed;
    if (!reuse && !sync_file(dir_,times ? &elapsed : nullptr,false,times ? &times->directory_span : nullptr))
        return false;
    if (times) {
        times->reused = reuse;
        times->synced = reuse ? times->syncing : now();
    }
    standby_path_.clear();
    promoted_ = true;
    failed_ = false;
    return true;
}

bool DurableFile::qualified() const {
    if (!volume_) return true;
    if (!*volume_) return false;
    const auto profile = inspect_volume(dir_);
    return profile.status==StorageStatus::Ok && profile.volume==*volume_;
}

std::unique_ptr<DurableFile> DurableFile::acquire(const std::string& directory,Access access,
                                                 std::optional<std::uint64_t> volume) {
    const bool provision = access==Access::Provision;
    const bool inspect = access==Access::Inspect;
    auto file = std::unique_ptr<DurableFile>(new DurableFile);
    if (directory.find('\0')!=std::string::npos ||
        !(std::ifstream("/proc/sys/kernel/random/boot_id") >> file->boot_) ||
        file->boot_.size()!=36) return {};
    const int dir = file->dir_ = ::open(directory.c_str(),O_RDONLY|O_DIRECTORY|flags);
    file->volume_ = volume;
    // Check the opened directory before creating a lock or deleting pending.
    if (dir<0 || !file->qualified()) return {};
    const int mode = (inspect ? O_RDONLY : O_RDWR)|flags|(provision ? O_CREAT|O_EXCL : 0);
    const int lock = file->lock_ = openat(dir,"lock",mode,0600);
    struct stat st{};
    if (lock<0 || !regular(lock,st)) return {};
    if (access==Access::Standby) {
        file->standby_path_ = directory;
        file->owner_ = getpid();
        return file;
    }
    if (flock(lock,(inspect ? LOCK_SH : LOCK_EX)|LOCK_NB)) return {};
    if (provision && (fstatat(dir,"image",&st,AT_SYMLINK_NOFOLLOW)==0 || errno!=ENOENT))
        return {};
    // A crash can leave an uncommitted staging file. Never read or promote it.
    if (access==Access::Recover && unlinkat(dir,"pending",0) && errno!=ENOENT) return {};
    if (!inspect && fsync(dir)) return {};
    file->read_only_ = inspect;
    file->owner_ = getpid();
    return file;
}

DurableFile::~DurableFile() {
    if (rewrite_.fd>=0) ::close(rewrite_.fd);
    if (synchronized_image_>=0) ::close(synchronized_image_);
    if (retired_checkpoint_>=0) ::close(retired_checkpoint_);
    if (retired_>=0) ::close(retired_);
    if (window_>=0) ::close(window_);
    if (prepared_>=0) ::close(prepared_);
    if (following_>=0) ::close(following_);
    if (lock_>=0) ::close(lock_);
    if (dir_>=0) ::close(dir_);
}
bool DurableFile::owned() const { return !failed_ && standby_path_.empty() && owner_==getpid(); }

bool DurableFile::save(const ipc::wire::Writer& record,SyncTimes* times,bool defer_checkpoint_reclaim) {
    if (stage_!=Stage::Idle || (following_>=0 && prepared_record_.empty()) ||
        (!prepared_record_.empty() && record.bytes!=prepared_record_)) return false;
    if (rewrite_.fd>=0) return rewrite_marker(record,times);
    // Only an exact, prewritten intent can displace a pinned checkpoint.
    // A standby cannot publish until it has promoted under lease.
    if (defer_checkpoint_reclaim && prepared_>=0 &&
        (!owned() || read_only_ || !pin_image(retired_checkpoint_))) return false;
    if (!publish(record,prepared_,prepared_>=0,times)) return false;
    prepared_record_.clear();
    return true;
}

bool DurableFile::save_window(const ipc::wire::Writer& record,SyncTimes* times,const SealHint& hint) {
    if (stage_==Stage::Idle) return save(record,times);
    if (stage_!=Stage::Ready || !owned()) return false;
    if (marker_window_ && record.bytes.size()==reserved_bytes_) return seal_window(record,times,hint);
    if ((direct_4k_ || marker_window_) && window_>=0 && record.bytes.size()!=reserved_bytes_) {
        if (!record.valid || record.bytes.empty() || record.bytes.size()>limit) return false;
        if (pending_intent_) {
            // The full checkpoint needs the pending name. Discard only our
            // own prewrite, then recreate the exact marker on the normal
            // synchronous path after the checkpoint and observer checks.
            if (!same_pending(prepared_) || unlinkat(dir_,"pending",0)) {
                failed_ = true;
                return false;
            }
            const int fd = prepared_;
            prepared_ = -1;
            pending_intent_ = false;
            if (::close(fd)) { failed_ = true; return false; }
        }
        // Do not resize a marker or mix I/O modes. A non-fitting v1 record uses
        // the full buffered pending-file path, never a truncated payload.
        const int fd = window_;
        window_ = -1;
        if (::close(fd)) { failed_ = true; return false; }
    }
    if (!publish(record,window_,false,times)) return false;
    // A large checkpoint has no page pin. Its next intent goes through
    // normal synchronous publication with a directory barrier.
    reuse_on_seal_ = false;
    marker_window_ = false;
    stage_ = Stage::Idle;
    return true;
}

bool DurableFile::save_padded_window(const ipc::wire::Writer& record,SyncTimes* times) {
    if (stage_!=Stage::Ready || window_<0 || direct_4k_ || marker_window_ || record.bytes.size()>=reserved_bytes_) return false;
    if (!publish(record,window_,false,times,reserved_bytes_-record.bytes.size())) return false;
    stage_ = Stage::Idle;
    return true;
}

bool DurableFile::publish(const ipc::wire::Writer& record,int& staged,bool synced,SyncTimes* times,
                          std::size_t zeros) {
    if (times) *times = {};
    if (read_only_ || !owned() || !record.valid || record.bytes.empty() ||
        record.bytes.size()>limit) return false;
    // A failed directory sync can leave either generation durable. Stop writing
    // until a new owner has reopened and validated the actual committed image.
    failed_ = true;
    if (!qualified()) return false;
    auto now = [] {
        using namespace std::chrono;
        return duration_cast<microseconds>(steady_clock::now().time_since_epoch()).count();
    };
    if (staged>=0) {
        if (!synced) {
            const bool exact = staged==window_ && record.bytes.size()+zeros==reserved_bytes_;
            std::size_t padding = 0;
            auto bytes = envelope(boot_,record,exact ? &padding : nullptr,zeros);
            if (times) times->blocks_before = allocated_blocks(staged);
            auto write_body = [&] {
                if (!direct_4k_) return overwrite(staged,bytes,padding,zeros,times);
                if (times) times->written_bytes = bytes.size();
                return exact && direct_page(staged,&bytes);
            };
            if (bytes.empty() || !write_body() ||
                (record.bytes.size()+zeros<reserved_bytes_ &&
                 ftruncate(staged,static_cast<off_t>(bytes.size()))) ||
                !sync_file(staged,times ? &times->file : nullptr,
                           exact,times ? &times->file_span : nullptr))
                return false;
            if (times) times->blocks_after = allocated_blocks(staged);
        }
        if (pending_window_ && staged==window_) {
            // The name may have been present for a whole window. Never
            // promote an unrelated file or follow a replacement symlink.
            if (!same_pending(staged)) return false;
            pending_window_ = false;
        } else if (pending_intent_ && staged==prepared_) {
            if (!synced || !verify_pending_intent(record)) return false;
            pending_intent_ = false;
        } else if (!link_pending(staged,dir_)) return false;
        const int fd = staged;
        staged = -1;
        if (times) times->closing = now();
        if (::close(fd)) return false;
    } else {
        auto bytes = envelope(boot_,record);
        if (bytes.empty()) return false;
        const auto fd = openat(dir_,"pending",O_WRONLY|O_CREAT|O_EXCL|flags,0600);
        if (fd<0) return false;
        if (times) {
            times->blocks_before = allocated_blocks(fd);
            times->written_bytes = bytes.size();
        }
        const bool written = transfer(fd,bytes,true) &&
            sync_file(fd,times ? &times->file : nullptr,false,times ? &times->file_span : nullptr);
        if (times && written) times->blocks_after = allocated_blocks(fd);
        if (times) times->closing = now();
        if (::close(fd) || !written) return false;
    }
    if (times) times->renaming = now();
    if (renameat(dir_,"pending",dir_,"image")) return false;
    if (times) times->renamed = now();
    if (!sync_file(dir_,times ? &times->directory : nullptr,false,times ? &times->directory_span : nullptr))
        return false;
    failed_ = false;
    return true;
}

ipc::Packet DurableFile::load(std::size_t bound,const std::string& previous_boot,
                             ipc::Packet bytes,bool sync_image,SyncTimes::Span* image) const {
    return load_impl(bound,previous_boot,std::move(bytes),sync_image,-1,image);
}

ipc::Packet DurableFile::load_for_rewrite(RunId run,ipc::Packet bytes,SyncTimes::Span* image) {
    if (!owned() || !promoted_ || page_synced_ || !run.valid() || stage_!=Stage::Idle ||
        !prepared_record_.empty() || rewrite_.fd>=0) return {};
    promoted_ = false;
    // Reusing a page precludes borrowing a previous image barrier. Sync and
    // verify under this lease, then keep the inode pinned until publication.
    auto payload = load_impl(limit,{},std::move(bytes),true,-1,image,&rewrite_);
    if (payload.empty() || payload.front()!=0) {
        failed_ = true;
        return {};
    }
    // A non-page cut has no retained fd. save() will publish the same
    // marker through a fresh file and directory barrier in that case.
    prepared_record_ = page_marker(run).bytes;
    return payload;
}

bool DurableFile::rewrite_marker(const ipc::wire::Writer& record,SyncTimes* times) {
    if (times) *times = {};
    if (!owned() || read_only_ || !record.valid || record.bytes!=prepared_record_) return false;
    failed_ = true;
    // No directory mutation here. Recheck both the original bytes and
    // the still-linked inode after restore or incumbent admission.
    ipc::Packet prior(direct_bytes);
    const auto marker = envelope(boot_,record);
    struct stat held{};
    if (!qualified() || !regular(rewrite_.fd,held) || held.st_size!=static_cast<off_t>(direct_bytes) ||
        lseek(rewrite_.fd,0,SEEK_SET)!=0 || !transfer(rewrite_.fd,prior,false) || prior!=rewrite_.before)
        return false;
    auto current = [&](int fd) {
        struct stat opened{},named{};
        return regular(fd,opened) && opened.st_size==held.st_size &&
               opened.st_dev==held.st_dev && opened.st_ino==held.st_ino &&
               !fstatat(dir_,"image",&named,AT_SYMLINK_NOFOLLOW) &&
               named.st_dev==held.st_dev && named.st_ino==held.st_ino;
    };
    const int fd = openat(dir_,"image",O_WRONLY|O_DIRECT|flags);
    if (fd<0) return false;
    // A failed or torn transfer never grants execution. Do not rename a
    // fallback over uncertain bytes. The next owner must validate the cut.
    const bool ok = current(fd) && direct_page(fd,&marker) &&
                    sync_file(fd,times ? &times->file : nullptr,true,times ? &times->file_span : nullptr) &&
                    current(fd);
    if (times) {
        using namespace std::chrono;
        times->closing = duration_cast<microseconds>(steady_clock::now().time_since_epoch()).count();
        times->written_bytes = direct_bytes;
    }
    if (::close(fd) || !ok) return false;
    const int pin = rewrite_.fd;
    rewrite_.fd = -1;
    if (::close(pin)) return false;
    prepared_record_.clear();
    rewrite_.before.clear();
    failed_ = false;
    return true;
}

ipc::Packet DurableFile::load_promoted_page(ipc::Packet bytes,SyncTimes::Span* image) {
    if (image) *image = {};
    if (!owned() || read_only_) return {};
    auto result = load_impl(limit,{},std::move(bytes),true,synchronized_image_,image);
    if (synchronized_image_>=0) {
        const int fd = synchronized_image_;
        synchronized_image_ = -1;
        if (::close(fd)) {
            failed_ = true;
            return {};
        }
    }
    return result;
}

ipc::Packet DurableFile::load_impl(std::size_t bound,const std::string& previous_boot,
                                  ipc::Packet bytes,bool sync_image,int synced_pin,SyncTimes::Span* image,
                                  RewritePage* hold) const {
    if (image) *image = {};
    if (!owned() || bound>limit || previous_boot==boot_ ||
        (!previous_boot.empty() && previous_boot.size()!=36)) return {};
    if (sync_image && read_only_) return {};
    const int fd = openat(dir_,"image",(sync_image ? O_RDWR : O_RDONLY)|flags);
    if (fd<0) return {};
    struct stat st{};
    if (!regular(fd,st) || st.st_size<=static_cast<off_t>(overhead) ||
        static_cast<std::uint64_t>(st.st_size)>bound+overhead) {
        ::close(fd);
        return {};
    }
    try {
        bytes.resize(static_cast<std::size_t>(st.st_size));
    } catch (...) {
        ::close(fd);
        throw;
    }
    // A crash after the seal write can precede its data barrier. Only an
    // unchanged, still-pinned committed page has completed it in advance.
    struct stat pinned{};
    const bool synced = synced_pin>=0 && regular(synced_pin,pinned) &&
                        st.st_dev==pinned.st_dev && st.st_ino==pinned.st_ino &&
                        st.st_size==static_cast<off_t>(direct_bytes) &&
                        st.st_ctim.tv_sec==image_change_.tv_sec && st.st_ctim.tv_nsec==image_change_.tv_nsec;
    std::chrono::nanoseconds elapsed;
    const bool ok = (!sync_image || synced || sync_file(fd,image ? &elapsed : nullptr,true,image)) &&
                    transfer(fd,bytes,false);
    // Keep the exact descriptor used for sync and checksum verification.
    // On any parse failure the poisoned owner closes the pin at destruction.
    if (ok && hold && bytes.size()==direct_bytes) hold->fd = fd;
    else if (::close(fd) || !ok) return {};
    ipc::wire::Reader r{bytes};
    const auto& expected = previous_boot.empty() ? boot_ : previous_boot;
    if (r.get(4)!=magic || r.string()!=expected) return {};
    // The envelope has a fixed-size boot ID and exactly one length-prefixed
    // record. Verify in place before exposing or moving any payload bytes.
    const auto size = bytes.size()-overhead;
    if (r.get()!=size || !r.valid) return {};
    const auto begin = r.pos;
    r.pos += size;
    const auto hash = checksum(bytes,r.pos);
    if (r.get()!=hash || !r.done()) return {};
    if (hold && hold->fd>=0) hold->before = bytes;
    bytes.resize(begin+size);
    bytes.erase(bytes.begin(),bytes.begin()+begin);
    return bytes;
}
}  // namespace andormu::edge::detail
