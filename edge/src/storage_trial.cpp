#include "storage.hpp"
#include "platform_io.hpp"

#include <algorithm>
#include <fcntl.h>
#include <sys/random.h>
#include <sys/stat.h>
#include <unistd.h>

namespace andormu::edge {
namespace {
using namespace std::chrono;
using S = StorageStatus;
using detail::DurableFile;
constexpr unsigned magic = 0x53545201; // STR v1
bool valid(unsigned count,unsigned bytes) {
    return count && count<=65536 && bytes>=64 && bytes<=DurableFile::limit;
}
S same_volume(const DurableFile& file,std::uint64_t expected) {
    const auto now = detail::inspect_volume(file.directory_fd());
    if (now.status!=S::Ok) return now.status;
    return now.volume==expected ? S::Ok : S::Changed;
}
StorageProfile create_trial(const std::string& directory,std::optional<std::uint64_t> volume) {
    namespace fs = std::filesystem;
    const fs::path path(directory);
    const auto name = path.filename();
    if (directory.find('\0')!=std::string::npos || name.empty() || name=="." || name=="..")
        return {S::Invalid};
    const auto parent = path.has_parent_path() ? path.parent_path() : fs::path(".");
    const int fd = open(parent.c_str(),O_RDONLY|O_DIRECTORY|O_CLOEXEC|O_NOFOLLOW);
    if (fd<0) return {S::Directory};
    auto profile = detail::inspect_volume(fd);
    if (profile.status==S::Ok && volume && *volume!=profile.volume) profile.status = S::Changed;
    if (profile.status==S::Ok && (mkdirat(fd,name.c_str(),0700) || fsync(fd)))
        profile.status = S::Directory;
    close(fd);
    return profile;
}
std::uint64_t micros(nanoseconds elapsed) {
    return static_cast<std::uint64_t>(ceil<microseconds>(elapsed).count());
}
}  // namespace

bool detail::valid_receipt(const StorageReceipt& r) {
    return valid(r.count,r.bytes) && r.generation && r.generation<=r.count &&
        r.boot.size()==36 && r.nonce;
}

ipc::wire::Writer detail::trial_record(const StorageReceipt& r) {
    ipc::wire::Writer w(DurableFile::limit);
    if (!valid_receipt(r)) {
        w.valid = false;
        return w;
    }
    w.bytes.reserve(r.bytes);
    w.put(magic,4);
    w.put(r.generation,4);
    w.put(r.volume);
    w.put(r.nonce);
    w.put(r.count,4);
    w.put(r.bytes,4);
    // Reconstruct every byte independently of the image, including its tail.
    std::uint64_t pattern = r.nonce ^ (std::uint64_t{r.generation}<<32);
    if (!pattern) pattern = 1;
    while (w.bytes.size()<r.bytes) {
        pattern ^= pattern<<13;
        pattern ^= pattern>>7;
        pattern ^= pattern<<17;
        w.put(pattern,static_cast<int>(std::min<std::size_t>(8,r.bytes-w.bytes.size())));
    }
    return w;
}

StorageReport detail::check_trial(const DurableFile& file,const StorageReceipt& floor,
                                   std::uint64_t volume,bool cold) {
    if (!valid_receipt(floor)) return {S::Invalid};
    if (floor.volume!=volume) return {S::Changed};
    if (cold && floor.boot==file.boot()) return {S::SameBoot};
    if (!cold && floor.boot!=file.boot()) return {S::Readback};
    const auto bytes = file.load(floor.bytes,cold ? floor.boot : std::string{});
    ipc::wire::Reader reader{bytes};
    if (bytes.size()!=floor.bytes || reader.get(4)!=magic) return {S::Readback};
    const auto generation = reader.get(4);
    // Only the next replacement can have reached disk before its receipt
    // reached the independent witness. A warm check must match exactly.
    if (generation!=floor.generation &&
        (!cold || generation!=floor.generation+1 || generation>floor.count)) return {S::Readback};
    auto expected = floor;
    expected.generation = static_cast<unsigned>(generation);
    if (trial_record(expected).bytes!=bytes) return {S::Readback};
    return {S::Ok,expected.generation};
}

StorageReport verify_storage(const std::string& directory,const StorageReceipt& floor) {
    if (!detail::valid_receipt(floor)) return {S::Invalid};
    auto file = DurableFile::inspect(directory);
    if (!file) return {S::Directory};
    const auto profile = detail::inspect_volume(file->directory_fd());
    if (profile.status!=S::Ok) return {profile.status};
    return detail::check_trial(*file,floor,profile.volume,true);
}

namespace {
StorageReport run_trial(const std::string& directory,StorageTrial trial,const StorageWitness& witness,
                        const StorageReceipt* first) {
    if (!valid(trial.count,trial.bytes)) return {S::Invalid};
    std::uint64_t nonce{};
    std::optional<std::uint64_t> volume;
    if (first) {
        if (!witness || !detail::valid_receipt(*first) || first->generation!=1 || !first->volume ||
            first->boot!=detail::attribute("/proc/sys/kernel/random/boot_id")) return {S::Invalid};
        nonce = first->nonce;
        volume = first->volume;
    } else if (getrandom(&nonce,sizeof(nonce),0)!=sizeof(nonce) || !nonce) return {S::Write};
    const auto profile = create_trial(directory,volume);
    if (profile.status!=S::Ok) return {profile.status};
    auto file = DurableFile::open(directory,true,volume);
    if (!file || (first && first->boot!=file->boot())) return {S::Directory};
    StorageReport report{same_volume(*file,profile.volume)};
    if (report.status!=S::Ok) return report;
    StorageReceipt receipt{file->boot(),profile.volume,nonce,0,trial.count,trial.bytes};
    auto stop = [&](S status) { report.status = status; return report; };
    while (receipt.generation<trial.count) {
        const auto cycle = steady_clock::now();
        ++receipt.generation;
        const auto w = detail::trial_record(receipt);
        detail::SyncTimes times;
        const auto start = steady_clock::now();
        if (!file->save(w,&times)) return stop(S::Write);
        const auto elapsed = micros(duration_cast<nanoseconds>(steady_clock::now()-start));
        report.max_save_us = std::max(report.max_save_us,elapsed);
        report.max_file_us = std::max(report.max_file_us,micros(times.file));
        report.max_directory_us = std::max(report.max_directory_us,micros(times.directory));
        const auto readback = steady_clock::now();
        if (file->load(trial.bytes)!=w.bytes) return stop(S::Readback);
        report.max_readback_us = std::max(report.max_readback_us,micros(steady_clock::now()-readback));
        ++report.checked;
        if (trial.budget_us && elapsed>trial.budget_us) return stop(S::Budget);
        if (witness) {
            const auto status = same_volume(*file,profile.volume);
            if (status!=S::Ok) return stop(status);
            const auto sent = steady_clock::now();
            bool confirmed = false;
            try {
                confirmed = witness(receipt);
            } catch (...) {
                return stop(S::Witness);
            }
            report.max_witness_us = std::max(report.max_witness_us,micros(steady_clock::now()-sent));
            if (!confirmed) return stop(S::Witness);
        }
        report.max_cycle_us = std::max(report.max_cycle_us,micros(steady_clock::now()-cycle));
    }
    file.reset();
    auto view = DurableFile::inspect(directory);
    if (!view) return stop(S::Directory);
    const auto status = same_volume(*view,profile.volume);
    if (status!=S::Ok) return stop(status);
    return stop(detail::check_trial(*view,receipt,profile.volume,false).status);
}
}  // namespace

StorageReport run_storage_trial(const std::string& directory,StorageTrial trial,
                                const StorageWitness& witness) {
    return run_trial(directory,trial,witness,nullptr);
}

StorageReport detail::run_bound_trial(const std::string& directory,const StorageReceipt& first,
                                      std::uint64_t budget_us,const StorageWitness& witness) {
    return run_trial(directory,{first.count,first.bytes,budget_us},witness,&first);
}
}  // namespace andormu::edge
