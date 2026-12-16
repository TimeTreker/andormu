#include "../src/storage_witness.hpp"
#include "recovery_fixture.hpp"

using namespace andormu::edge;
using detail::StorageLedger;
using detail::StorageScope;

int main() {
    std::string boot;
    CHECK(std::ifstream("/proc/sys/kernel/random/boot_id")>>boot);
    StorageScope scope{prior_boot,boot,11,12,73,3,4096};
    CHECK(scope.valid() && scope.matches(scope.receipt(1)));
    CHECK(!scope.matches(scope.receipt(0)) && !scope.matches(scope.receipt(4)));
    auto invalid = scope;
    invalid.target_boot = boot;
    CHECK(!invalid.valid());
    invalid = scope;
    invalid.target_volume = scope.witness_volume;
    CHECK(!invalid.valid());
    invalid = scope;
    invalid.nonce = 0;
    CHECK(!invalid.valid());

    const auto profile = inspect_storage(".");
    if (profile.status!=StorageStatus::Ok) {
        std::cout << "Storage witness live trial unavailable: " << describe(profile.status) << '\n';
        return 77;
    }
    scope.witness_volume = profile.volume;
    // Exercise the actual target writer independently of the simulated peer.
    Directory target(".");
    auto prepared = scope.receipt(1);
    const auto trial = target.path+"/trial";
    const auto confirm = [](const StorageReceipt&) { return true; };
    CHECK(detail::run_bound_trial(trial,prepared,0,confirm).status==StorageStatus::Invalid);
    prepared.boot = boot;
    CHECK(detail::run_bound_trial(trial,prepared,0,confirm).status==StorageStatus::Changed);
    CHECK(!std::filesystem::exists(trial));
    prepared.volume = profile.volume;
    unsigned received = 0;
    const auto report = detail::run_bound_trial(trial,prepared,0,[&](const auto& r) {
        return r.nonce==prepared.nonce && r.volume==prepared.volume && r.boot==boot &&
               r.generation==++received;
    });
    CHECK(report.status==StorageStatus::Ok && received==scope.count);
    CHECK(report.max_cycle_us>=report.max_save_us && report.max_cycle_us>=report.max_readback_us);
    CHECK(verify_storage(trial,prepared).status==StorageStatus::SameBoot);
    Directory dir(".");
    CHECK(!StorageLedger::provision(dir.path,invalid));
    auto ledger = StorageLedger::provision(dir.path,scope);
    CHECK(ledger && ledger->floor()==0 && !ledger->acknowledge(scope.receipt(2)));
    CHECK(!StorageLedger::recover(dir.path,scope,0));
    ledger.reset();
    CHECK(!StorageLedger::provision(dir.path,scope));
    CHECK(!StorageLedger::inspect(dir.path,scope,1));
    ledger = StorageLedger::recover(dir.path,scope,0);
    CHECK(ledger);
    const auto first = scope.receipt(1);
    CHECK(ledger->acknowledge(first) && ledger->acknowledge(first));
    CHECK(!StorageLedger::inspect(dir.path,scope,1));
    const auto child = fork();
    CHECK(child>=0);
    if (!child) {
        CHECK(!ledger->floor() && !ledger->acknowledge(scope.receipt(2)));
        _exit(0);
    }
    joined(child);
    CHECK(!ledger->acknowledge(scope.receipt(3)));
    for (int field=0; field<5; ++field) {
        auto wrong = scope.receipt(2);
        if (field==0) wrong.boot = boot;
        if (field==1) ++wrong.volume;
        if (field==2) ++wrong.nonce;
        if (field==3) ++wrong.count;
        if (field==4) ++wrong.bytes;
        CHECK(!ledger->acknowledge(wrong) && ledger->floor()==1);
    }
    std::filesystem::copy_file(dir.path+"/image",dir.path+"/first");
    CHECK(ledger->acknowledge(scope.receipt(2)) && !ledger->acknowledge(first));
    ledger.reset();
    std::ofstream(dir.path+"/pending") << "partial";
    CHECK(!StorageLedger::inspect(dir.path,scope,0));
    CHECK(!StorageLedger::inspect(dir.path,scope,3));
    const auto receipt = StorageLedger::inspect(dir.path,scope,1);
    CHECK(receipt && scope.matches(*receipt) && receipt->generation==2);
    CHECK(std::filesystem::exists(dir.path+"/pending"));
    auto other = scope;
    ++other.nonce;
    CHECK(!StorageLedger::recover(dir.path,other,1));
    CHECK(!StorageLedger::recover(dir.path,scope,3));
    CHECK(std::filesystem::exists(dir.path+"/pending"));
    ledger = StorageLedger::recover(dir.path,scope,2);
    CHECK(ledger && ledger->acknowledge(scope.receipt(2)));
    std::filesystem::rename(dir.path+"/first",dir.path+"/image");
    CHECK(!ledger->floor() && !ledger->acknowledge(scope.receipt(3)));
    ledger.reset();
    CHECK(!StorageLedger::recover(dir.path,scope,2));
    dir.corrupt();
    CHECK(!StorageLedger::inspect(dir.path,scope,1));
    std::cout << "Storage witness checked on ext4 PCIe NVMe with a simulated target\n";
}
