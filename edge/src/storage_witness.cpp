#include "storage_witness.hpp"
#include "platform_io.hpp"

namespace andormu::edge::detail {
namespace {
constexpr unsigned magic = 0x53574c01; // SWL v1
constexpr std::size_t bound = 160;
ipc::wire::Writer image(const StorageScope& scope,unsigned generation) {
    ipc::wire::Writer w(bound);
    w.put(magic,4);
    scope.encode(w);
    w.put(generation,4);
    return w;
}

std::optional<unsigned> read(const DurableFile& file,const StorageScope& scope,unsigned minimum) {
    if (file.boot()!=scope.witness_boot) return {};
    const auto bytes = file.load(bound);
    if (bytes.size()<4) return {};
    ipc::wire::Reader r{bytes};
    r.pos = bytes.size()-4;
    const auto n = static_cast<unsigned>(r.get(4));
    const auto expected = image(scope,n);
    if (n<minimum || n>scope.count || !expected.valid || bytes!=expected.bytes) return {};
    return n;
}
}  // namespace

bool StorageScope::valid() const {
    constexpr auto nil = "00000000-0000-0000-0000-000000000000";
    return boot_id(target_boot) && boot_id(witness_boot) && target_boot!=nil && witness_boot!=nil &&
        target_boot!=witness_boot && target_volume && witness_volume && target_volume!=witness_volume &&
        valid_receipt(receipt(1));
}
StorageReceipt StorageScope::receipt(unsigned generation) const {
    return {target_boot,target_volume,nonce,generation,count,bytes};
}
bool StorageScope::matches(const StorageReceipt& r) const {
    return r.boot==target_boot && r.volume==target_volume && r.nonce==nonce &&
        r.count==count && r.bytes==bytes && r.generation && r.generation<=count;
}
void StorageScope::encode(ipc::wire::Writer& w) const {
    w.string(target_boot); w.string(witness_boot);
    w.put(target_volume); w.put(witness_volume); w.put(nonce); w.put(count,4); w.put(bytes,4);
}

std::unique_ptr<StorageLedger> StorageLedger::provision(const std::string& dir,StorageScope scope) {
    if (!scope.valid() || attribute("/proc/sys/kernel/random/boot_id")!=scope.witness_boot) return {};
    auto ledger = std::unique_ptr<StorageLedger>(new StorageLedger(std::move(scope)));
    ledger->file_ = DurableFile::open(dir,true,ledger->scope_.witness_volume);
    if (!ledger->file_ || ledger->file_->boot()!=ledger->scope_.witness_boot || !ledger->save(0))
        return {};
    return ledger;
}

std::unique_ptr<StorageLedger> StorageLedger::recover(const std::string& dir,StorageScope scope,
                                                       unsigned minimum) {
    if (!scope.valid() || minimum>scope.count) return {};
    // A mismatched manifest or missing floor must not remove staging
    // evidence. Check again after changing from shared to exclusive use.
    auto view = DurableFile::inspect(dir,scope.witness_volume);
    if (!view) return {};
    const auto observed = read(*view,scope,minimum);
    if (!observed) return {};
    view.reset();
    auto ledger = std::unique_ptr<StorageLedger>(new StorageLedger(std::move(scope)));
    ledger->file_ = DurableFile::open(dir,false,ledger->scope_.witness_volume);
    if (!ledger->file_) return {};
    ledger->generation_ = read(*ledger->file_,ledger->scope_,*observed);
    if (!ledger->generation_) return {};
    return ledger;
}

std::optional<StorageReceipt> StorageLedger::inspect(const std::string& dir,
                                                    const StorageScope& scope,unsigned minimum) {
    if (!scope.valid() || !minimum || minimum>scope.count) return {};
    auto file = DurableFile::inspect(dir,scope.witness_volume);
    if (!file) return {};
    const auto n = read(*file,scope,minimum);
    if (!n) return {};
    return scope.receipt(*n);
}

bool StorageLedger::save(unsigned next) {
    generation_.reset();
    const auto record = image(scope_,next);
    if (!file_->save(record) || file_->load(bound)!=record.bytes) return false;
    generation_ = next;
    return true;
}

std::optional<unsigned> StorageLedger::floor() const {
    if (!generation_ || !file_->owned()) return {};
    // Check the live volume and image even for queries and duplicate ACKs.
    const auto profile = inspect_volume(file_->directory_fd());
    if (profile.status!=StorageStatus::Ok || profile.volume!=scope_.witness_volume ||
        read(*file_,scope_,*generation_)!=generation_) generation_.reset();
    return generation_;
}

bool StorageLedger::acknowledge(const StorageReceipt& r) {
    if (!scope_.matches(r)) return false;
    const auto current = floor();
    return current && (r.generation==*current ||
        (r.generation==*current+1 && save(r.generation)));
}
}  // namespace andormu::edge::detail
