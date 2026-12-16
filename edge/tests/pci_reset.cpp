#include "../src/pci_reset.hpp"
#include "recovery_fixture.hpp"
#include <linux/pci_regs.h>

using namespace andormu::edge;
namespace {
namespace fs = std::filesystem;
using S = ResetStatus;
const NvidiaFunction gpu{"0000:01:00.0",0x2b85,0x10de,0x2059,7};

void inventory() {
    Directory fixture;
    const fs::path root = fixture.path;
    const auto path = root/gpu.bdf;
    auto inspect = [&]{ return detail::inspect_function(gpu,root); };
    CHECK(inspect()==S::Unavailable);
    fs::create_directory(path);
    std::ofstream(path/"vendor") << "0x10de\n";
    std::ofstream(path/"device") << "0x2b85\n";
    std::ofstream(path/"subsystem_vendor") << "0x10de\n";
    std::ofstream(path/"subsystem_device") << "0x2059\n";
    std::ofstream(path/"class") << "0x030000\n";
    std::ofstream(path/"boot_vga") << "1\n";
    CHECK(inspect()==S::BootDisplay);
    std::ofstream(path/"boot_vga") << "0\n";
    fs::create_directories(root/"7"/"devices"/gpu.bdf);
    fs::create_directory_symlink(root/"7",path/"iommu_group");
    CHECK(inspect()==S::Driver);
    fs::create_directory_symlink(root/"vfio-pci",path/"driver");
    std::ofstream(path/"reset_method") << "flr bus\n";
    CHECK(inspect()==S::Method);
    std::ofstream(path/"reset_method") << "flr\n";
    CHECK(inspect()==S::Eligible);
    auto wrong = gpu;
    wrong.group++;
    CHECK(detail::inspect_function(wrong,root)==S::WrongDevice);
    for (const auto& address : {"", "../", "0000:01:20.0", "0000:0A:00.0", "0000:01:00.8",
                                "0000:01:00.1", "0000:01:00.0/"}) {
        wrong.bdf = address;
        CHECK(detail::inspect_function(wrong,root)==S::Invalid);
    }
    std::ofstream(path/"device") << "0x2b85bad!\n";
    CHECK(inspect()==S::Unavailable);
    std::ofstream(path/"device") << "0x2b85\n";
    std::ofstream(path/"sriov_numvfs") << "1\n";
    CHECK(inspect()==S::Shared);
    std::ofstream(path/"sriov_numvfs") << "0\n";
    fs::create_directory(root/"0000:01:00.1");
    CHECK(inspect()==S::Shared);
    fs::remove(root/"0000:01:00.1");
    fs::create_directory(root/"7"/"devices"/"0000:02:00.0");
    CHECK(inspect()==S::Shared);
}

void configuration() {
    detail::PciConfig config{};
    auto set = [&](unsigned i,unsigned value) {
        config[i] = static_cast<unsigned char>(value);
        config[i+1] = static_cast<unsigned char>(value>>8);
    };
    set(PCI_VENDOR_ID,0x10de);
    set(PCI_DEVICE_ID,gpu.device);
    set(PCI_SUBSYSTEM_VENDOR_ID,gpu.subsystem_vendor);
    set(PCI_SUBSYSTEM_ID,gpu.subsystem_device);
    set(PCI_STATUS,PCI_STATUS_CAP_LIST);
    config[PCI_CAPABILITY_LIST] = 0x40;
    config[0x40] = PCI_CAP_ID_PM;
    config[0x41] = 0x60;
    config[0x60] = PCI_CAP_ID_EXP;
    set(0x60+PCI_EXP_FLAGS,2);
    set(0x60+PCI_EXP_DEVCAP+2,PCI_EXP_DEVCAP_FLR>>16);
    CHECK(detail::healthy_config(gpu,config));
    const auto ok = config;
    for (auto bit : {PCI_EXP_DEVSTA_TRPND,PCI_EXP_DEVSTA_FED,PCI_EXP_DEVSTA_NFED,PCI_EXP_DEVSTA_URD}) {
        set(0x60+PCI_EXP_DEVSTA,bit);
        CHECK(!detail::healthy_config(gpu,config));
    }
    for (auto i : {PCI_VENDOR_ID,PCI_DEVICE_ID,PCI_SUBSYSTEM_ID,PCI_HEADER_TYPE,
                   PCI_CAPABILITY_LIST,0x60,0x60+PCI_EXP_DEVCAP+3}) {
        config = ok;
        config[i] ^= 0x10;
        CHECK(!detail::healthy_config(gpu,config));
    }
    config = ok;
    set(PCI_COMMAND,PCI_COMMAND_MASTER);
    CHECK(!detail::healthy_config(gpu,config));
    for (auto next : {0x40,0x41,0xfc,0xff}) {
        config = ok;
        config[0x61] = static_cast<unsigned char>(next);
        config[0xfc] = PCI_CAP_ID_EXP;
        CHECK(!detail::healthy_config(gpu,config));
    }
}

struct Script {
    std::string calls;
    std::string fail;
    bool step(char action) {
        calls += action;
        return calls!=fail;
    }
    S inspect() { return step('i') ? S::Eligible : S::WrongDevice; }
    bool claim() { return step('c'); }
    bool reset() { return step('r'); }
    bool healthy() { return step('h'); }
};
void protocol() {
    auto check = [](const std::string& failure,S expected) {
        Script script{{},failure};
        CHECK(detail::verify_function(script)==expected);
        CHECK(script.calls==(failure.empty() ? "icirih" : failure));
    };
    check("i",S::WrongDevice);
    check("ic",S::ClaimFailed);
    check("ici",S::WrongDevice);
    check("icir",S::ResetFailed);
    check("iciri",S::WrongDevice);
    check("icirih",S::Unhealthy);
    check("",S::Verified);

    // Deliberately invalid. No test can acquire a real device.
    NvidiaReset reset(NvidiaFunction{});
    const auto child = fork();
    CHECK(child>=0);
    if (!child) {
        CHECK(reset.reset_and_verify()==S::Invalid);
        CHECK(reset.reset_and_verify()==S::Invalid);
        _exit(0);
    }
    joined(child);
    CHECK(reset.reset_and_verify()==S::Invalid);
    CHECK(reset.reset_and_verify()==S::AlreadyTried);
}
}  // namespace

int main() {
    inventory();
    configuration();
    protocol();
}
