#include "../src/storage.hpp"
#include "recovery_fixture.hpp"
#include <sys/stat.h>

using namespace andormu::edge;
namespace fs = std::filesystem;
namespace {
using S = StorageStatus;
using detail::DurableFile;

void profile() {
    Directory directory;
    const fs::path root = directory.path, sys = root/"sys", proc = root/"proc";
    const auto disk = sys/"devices/pci/nvme/nvme2/nvme2n1";
    const auto block = disk/"nvme2n1p3";
    const auto ext4 = proc/"fs/ext4/nvme2n1p3";
    const auto errors = sys/"fs/ext4/nvme2n1p3";
    const auto journal = proc/"fs/jbd2/nvme2n1p3-8";
    auto inspect = [&]{ return detail::inspect_block(sys,proc,"259:8"); };
    CHECK(inspect().status==S::Device);
    for (const auto& path : {sys/"dev/block",disk/"queue",disk/"device",block,ext4,errors,journal})
        fs::create_directories(path);
    fs::create_directory_symlink(block,sys/"dev/block/259:8");
    std::ofstream(block/"dev") << "259:8\n";
    std::ofstream(block/"ro") << "0\n";
    std::ofstream(block/"size") << "1000000\n";
    std::ofstream(block/"start") << "2048\n";
    std::ofstream(block/"partition") << "3\n";
    std::ofstream(disk/"wwid") << "eui.0000000000000001\n";
    std::ofstream(disk/"ro") << "0\n";
    std::ofstream(disk/"device/state") << "live\n";
    std::ofstream(disk/"device/transport") << "pcie\n";
    std::ofstream(disk/"queue/write_cache") << "write back\n";
    CHECK(inspect().status==S::Cache);
    std::ofstream(disk/"queue/fua") << "0\n";
    CHECK(inspect().status==S::Cache);
    std::ofstream(disk/"queue/fua") << "1\n";
    CHECK(inspect().status==S::Journal);
    std::ofstream(errors/"errors_count") << "0\n";
    for (auto options : {"rw\ndata=ordered", "ro\nbarrier\ndata=ordered",
                         "rw\nnobarrier\ndata=ordered", "rw\nbarrier\ndata=writeback",
                         "rw\nbarrier\ndata=ordered\nbarrier=0"}) {
        std::ofstream(ext4/"options") << options << '\n';
        CHECK(inspect().status==S::Journal);
    }
    std::ofstream(ext4/"options") << "rw\nbarrier\ndata=ordered\n";
    const auto original = inspect();
    CHECK(original.status==S::Ok);
    std::ofstream(disk/"queue/write_cache") << "write through\n";
    CHECK(inspect().status==S::Ok);
    std::ofstream(block/"start") << "4096\n";
    CHECK(inspect().volume!=original.volume);
    std::ofstream(block/"start") << "2048\n";
    std::ofstream(disk/"wwid") << "eui.0000000000000002\n";
    CHECK(inspect().volume!=original.volume);
    std::ofstream(errors/"errors_count") << "1\n";
    CHECK(inspect().status==S::Journal);
    std::ofstream(errors/"errors_count") << "0\n";
    fs::remove(journal);
    CHECK(inspect().status==S::Journal);
    std::ofstream(disk/"device/transport") << "tcp\n";
    CHECK(inspect().status==S::Device);
    std::ofstream(disk/"device/transport") << "pcie\n";
    std::ofstream(block/"dev") << "259:88\n";
    CHECK(inspect().status==S::Device);
}

void images() {
    Directory directory;
    auto file = DurableFile::open(directory.path,true);
    CHECK(file);
    StorageReceipt receipt{file->boot(),70,91,3,5,1003};
    CHECK(file->save(detail::trial_record(receipt)));
    CHECK(detail::check_trial(*file,receipt,70,false).checked==3);
    CHECK(detail::check_trial(*file,receipt,70,true).status==S::SameBoot);
    auto old = receipt;
    --old.generation;
    CHECK(detail::check_trial(*file,old,70,false).status==S::Readback);
    file.reset();
    directory.previous();
    receipt.boot = prior_boot;
    std::ofstream(directory.path+"/pending") << "uncommitted";
    auto view = DurableFile::inspect(directory.path);
    CHECK(view);
    auto verify = [&](StorageReceipt r) { return detail::check_trial(*view,r,70,true); };
    CHECK(verify(receipt).status==S::Ok && verify(receipt).checked==3);
    auto wrong = receipt;
    --wrong.generation;
    CHECK(verify(wrong).status==S::Ok && verify(wrong).checked==3);
    --wrong.generation;
    CHECK(verify(wrong).status==S::Readback);
    wrong.generation = 0;
    CHECK(verify(wrong).status==S::Invalid);
    wrong = receipt;
    ++wrong.generation;
    CHECK(verify(wrong).status==S::Readback);
    wrong = receipt;
    wrong.boot[1] = 'a';
    CHECK(verify(wrong).status==S::Readback);
    wrong = receipt;
    ++wrong.volume;
    CHECK(verify(wrong).status==S::Changed);
    wrong = receipt;
    ++wrong.nonce;
    CHECK(verify(wrong).status==S::Readback);
    wrong = receipt;
    ++wrong.bytes;
    CHECK(verify(wrong).status==S::Readback);
    wrong = receipt;
    --wrong.count;
    CHECK(verify(wrong).status==S::Readback);
    directory.corrupt();
    CHECK(verify(receipt).status==S::Readback && fs::exists(directory.path+"/pending"));
    view.reset();
    // Even an intact EDG checksum cannot bless a stale or mixed payload.
    file = DurableFile::open(directory.path,false);
    auto mixed = detail::trial_record(receipt);
    mixed.bytes.back() ^= 1;
    CHECK(file && file->save(mixed));
    file.reset();
    directory.previous();
    view = DurableFile::inspect(directory.path);
    CHECK(view && verify(receipt).status==S::Readback);
}

void live() {
    CHECK(run_storage_trial("unused",{0,64}).status==S::Invalid);
    CHECK(run_storage_trial("unused",{1,63}).status==S::Invalid);
    CHECK(run_storage_trial("unused",{1,DurableFile::limit+1}).status==S::Invalid);
    CHECK(run_storage_trial("unused",{65537,1024}).status==S::Invalid);
    CHECK(inspect_storage(std::string(".\0x",3)).status==S::Invalid);
    const auto profile = inspect_storage(".");
    if (profile.status!=S::Ok) {
        std::cout << "Live trial unavailable: " << describe(profile.status) << '\n';
        return;
    }
    Directory scratch(".");
    const std::string parent = scratch.path, trial = parent+"/run";
    CHECK(run_storage_trial(parent,{1,64}).status==S::Directory);
    StorageReceipt last{};
    auto report = run_storage_trial(trial,{4,4096},[&](const StorageReceipt& r) {
        CHECK(r.volume==profile.volume && r.generation==last.generation+1);
        CHECK(!DurableFile::inspect(trial));
        last = r;
        return true;
    });
    CHECK(report.status==S::Ok && report.checked==4 && last.generation==4);
    CHECK(report.max_save_us>=report.max_file_us && report.max_save_us>=report.max_directory_us);
    CHECK(verify_storage(trial,last).status==S::SameBoot);
    CHECK(run_storage_trial(trial,{1,64}).status==S::Directory);
    CHECK(verify_storage(trial,last).status==S::SameBoot);
    Directory reboot(parent);
    for (auto name : {"lock","image"})
        fs::copy_file(fs::path(trial)/name,fs::path(reboot.path)/name);
    reboot.previous();
    last.boot = prior_boot;
    CHECK(verify_storage(reboot.path,last).checked==4);
    --last.generation;
    CHECK(verify_storage(reboot.path,last).checked==4);
    --last.generation;
    CHECK(verify_storage(reboot.path,last).status==S::Readback);
    report = run_storage_trial(parent+"/lost",{5,128},[](const StorageReceipt& r) {
        return r.generation!=2;
    });
    CHECK(report.status==S::Witness && report.checked==2);
    report = run_storage_trial(parent+"/failed",{5,128},[](const StorageReceipt&) -> bool { throw 1; });
    CHECK(report.status==S::Witness && report.checked==1);
}
}  // namespace

int main() {
    profile();
    images();
    live();
}
