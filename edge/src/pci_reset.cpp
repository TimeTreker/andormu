#include "pci_reset.hpp"
#include "pci_address.hpp"
#include "platform_io.hpp"

#include <fcntl.h>
#include <linux/pci_regs.h>
#include <linux/vfio.h>
#include <sys/ioctl.h>
#include <unistd.h>

namespace andormu::edge {
namespace fs = std::filesystem;
namespace {
using S = ResetStatus;
constexpr char devices[] = "/sys/bus/pci/devices";
constexpr unsigned nvidia = 0x10de;

struct Vfio {
    const NvidiaFunction& gpu;
    int& container;
    int& group;
    int& device;

    S inspect() const { return inspect_nvidia(gpu); }
    bool claim() {
        constexpr int flags = O_RDWR|O_CLOEXEC|O_NOFOLLOW;
        container = open("/dev/vfio/vfio",flags);
        if (container<0 || ioctl(container,VFIO_GET_API_VERSION)!=VFIO_API_VERSION ||
            ioctl(container,VFIO_CHECK_EXTENSION,VFIO_TYPE1v2_IOMMU)!=1) return false;
        group = open(("/dev/vfio/"+std::to_string(gpu.group)).c_str(),flags);
        vfio_group_status status{};
        status.argsz = sizeof(status);
        if (group<0 || ioctl(group,VFIO_GROUP_GET_STATUS,&status) ||
            !(status.flags&VFIO_GROUP_FLAGS_VIABLE) ||
            (status.flags&VFIO_GROUP_FLAGS_CONTAINER_SET) ||
            ioctl(group,VFIO_GROUP_SET_CONTAINER,&container) ||
            ioctl(container,VFIO_SET_IOMMU,VFIO_TYPE1v2_IOMMU)) return false;
        // The new container has no DMA mappings. Never attach another device.
        device = ioctl(group,VFIO_GROUP_GET_DEVICE_FD,gpu.bdf.c_str());
        return device>=0 && fcntl(device,F_SETFD,FD_CLOEXEC)==0 && held();
    }
    bool held() const {
        vfio_group_status status{};
        status.argsz = sizeof(status);
        constexpr unsigned attached = VFIO_GROUP_FLAGS_VIABLE|VFIO_GROUP_FLAGS_CONTAINER_SET;
        if (ioctl(group,VFIO_GROUP_GET_STATUS,&status) || (status.flags&attached)!=attached)
            return false;
        vfio_device_info info{};
        info.argsz = sizeof(info);
        constexpr unsigned required = VFIO_DEVICE_FLAGS_PCI|VFIO_DEVICE_FLAGS_RESET;
        return !ioctl(device,VFIO_DEVICE_GET_INFO,&info) && (info.flags&required)==required;
    }
    bool reset() const { return ioctl(device,VFIO_DEVICE_RESET)==0; }
    bool healthy() const {
        // Read physical config, not the guest-visible VFIO configuration.
        const auto path = fs::path(devices)/gpu.bdf;
        if (detail::attribute(path/"power_state")!="D0") return false;
        const int fd = open((path/"config").c_str(),O_RDONLY|O_CLOEXEC|O_NOFOLLOW);
        if (fd<0) return false;
        detail::PciConfig bytes{};
        const auto n = pread(fd,bytes.data(),bytes.size(),0);
        return close(fd)==0 && n==static_cast<ssize_t>(bytes.size()) &&
            detail::healthy_config(gpu,bytes);
    }
};
}  // namespace

bool detail::valid_function(const NvidiaFunction& gpu) {
    return valid_bdf(gpu.bdf) && gpu.bdf[11]=='0' && gpu.device && gpu.device<0xffff &&
        gpu.subsystem_vendor && gpu.subsystem_vendor<0xffff && gpu.subsystem_device<0xffff;
}

S detail::inspect_function(const NvidiaFunction& gpu,const fs::path& root) {
    if (!valid_function(gpu)) return S::Invalid;
    const auto path = root/gpu.bdf;
    unsigned vendor,device,subvendor,subdevice,type,group;
    if (!number(attribute(path/"vendor"),vendor,16) ||
        !number(attribute(path/"device"),device,16) ||
        !number(attribute(path/"subsystem_vendor"),subvendor,16) ||
        !number(attribute(path/"subsystem_device"),subdevice,16) ||
        !number(attribute(path/"class"),type,16)) return S::Unavailable;
    if (vendor!=nvidia || device!=gpu.device || subvendor!=gpu.subsystem_vendor ||
        subdevice!=gpu.subsystem_device || (type!=0x030000 && type!=0x030200))
        return S::WrongDevice;
    if (type==0x030000 && attribute(path/"boot_vga")!="0") return S::BootDisplay;
    std::error_code ec;
    const auto iommu = path/"iommu_group";
    const auto id = fs::read_symlink(iommu,ec).filename();
    if (ec || !number(id.string(),group)) return S::Unavailable;
    if (group!=gpu.group) return S::WrongDevice;
    if (fs::exists(path/"physfn",ec) || ec) return S::Shared;
    if (fs::exists(path/"sriov_numvfs",ec) && attribute(path/"sriov_numvfs")!="0")
        return S::Shared;
    if (ec) return S::Unavailable;
    // Require a single-function slot even if ACS splits the functions.
    for (unsigned i=1; i<=7; ++i) {
        if (fs::exists(root/(gpu.bdf.substr(0,11)+std::to_string(i)),ec) || ec)
            return S::Shared;
    }
    fs::directory_iterator it(iommu/"devices",ec),end;
    if (ec || it==end || it->path().filename()!=gpu.bdf) return S::Shared;
    it.increment(ec);
    if (ec || it!=end) return S::Shared;
    if (fs::read_symlink(path/"driver",ec).filename()!="vfio-pci" || ec) return S::Driver;
    if (attribute(path/"reset_method")!="flr") return S::Method;
    return S::Eligible;
}

bool detail::healthy_config(const NvidiaFunction& gpu,const PciConfig& bytes) {
    const auto word = [&](unsigned i) -> unsigned { return bytes[i] | (bytes[i+1]<<8); };
    if (word(PCI_VENDOR_ID)!=nvidia || word(PCI_DEVICE_ID)!=gpu.device ||
        word(PCI_SUBSYSTEM_VENDOR_ID)!=gpu.subsystem_vendor ||
        word(PCI_SUBSYSTEM_ID)!=gpu.subsystem_device ||
        bytes[PCI_HEADER_TYPE]!=PCI_HEADER_TYPE_NORMAL ||
        (word(PCI_COMMAND)&PCI_COMMAND_MASTER) || !(word(PCI_STATUS)&PCI_STATUS_CAP_LIST))
        return false;
    std::array<bool,256> seen{};
    unsigned express = 0;
    for (unsigned i=bytes[PCI_CAPABILITY_LIST]; i; i=bytes[i+PCI_CAP_LIST_NEXT]) {
        if (i<0x40 || i%4 || seen[i]) return false;
        seen[i] = true;
        if (bytes[i]==PCI_CAP_ID_EXP) {
            if (express || i+PCI_EXP_DEVSTA+2>bytes.size()) return false;
            express = i;
        }
    }
    if (!express) return false;
    const auto flags = word(express+PCI_EXP_FLAGS);
    if ((flags&PCI_EXP_FLAGS_TYPE) || !(flags&PCI_EXP_FLAGS_VERS)) return false;
    const auto caps = word(express+PCI_EXP_DEVCAP) | (word(express+PCI_EXP_DEVCAP+2)<<16);
    constexpr unsigned bad = PCI_EXP_DEVSTA_TRPND|PCI_EXP_DEVSTA_NFED|PCI_EXP_DEVSTA_FED|
                             PCI_EXP_DEVSTA_URD;
    return (caps&PCI_EXP_DEVCAP_FLR) && !(word(express+PCI_EXP_DEVSTA)&bad);
}

S inspect_nvidia(const NvidiaFunction& expected) {
    return detail::inspect_function(expected,devices);
}

NvidiaReset::NvidiaReset(NvidiaFunction expected)
    : expected_(std::move(expected)),owner_(getpid()) {}
NvidiaReset::~NvidiaReset() {
    if (device_>=0) close(device_);
    if (group_>=0) close(group_);
    if (container_>=0) close(container_);
}
S NvidiaReset::reset_and_verify() {
    if (owner_!=getpid()) return S::Invalid;
    if (attempted_) return S::AlreadyTried;
    attempted_ = true;
    Vfio device{expected_,container_,group_,device_};
    const auto result = detail::verify_function(device);
    verified_ = result==S::Verified;
    return result;
}
S NvidiaReset::check_isolation(const NvidiaFunction& expected) {
    if (owner_!=getpid() || !verified_) return S::Invalid;
    if (checked_) return S::AlreadyTried;
    checked_ = true;
    if (expected_.bdf!=expected.bdf || expected_.device!=expected.device ||
        expected_.subsystem_vendor!=expected.subsystem_vendor ||
        expected_.subsystem_device!=expected.subsystem_device || expected_.group!=expected.group)
        return S::WrongDevice;
    admitted_ = true;
    return recheck_isolation();
}
S NvidiaReset::recheck_isolation() {
    if (owner_!=getpid() || !admitted_) return S::Invalid;
    admitted_ = false;
    Vfio device{expected_,container_,group_,device_};
    if (!device.held()) return S::ClaimFailed;
    const auto status = device.inspect();
    if (status!=S::Eligible) return status;
    if (!device.healthy()) return S::Unhealthy;
    admitted_ = true;
    return S::Verified;
}
ipc::Status NvidiaReset::attest(const ipc::Channel& channel,pid_t broker,const GpuPeer& peer,
                                pid_t worker,std::chrono::milliseconds wait) {
    if (owner_!=getpid() || attempted_ || peer.reset_pci!=expected_.bdf) return ipc::Status::Invalid;
    return attest_gpu_reset(channel,broker,peer,worker,
                            [this]{return reset_and_verify()==S::Verified;},wait);
}
const char* describe(S status) {
    switch (status) {
    case S::Invalid: return "invalid inventory";
    case S::Unavailable: return "missing platform evidence";
    case S::WrongDevice: return "inventory mismatch";
    case S::BootDisplay: return "boot display or missing display evidence";
    case S::Shared: return "shared function, slot or IOMMU group";
    case S::Driver: return "requires vfio-pci";
    case S::Method: return "requires FLR as the only method";
    case S::Eligible: return "eligible for exclusive checks";
    case S::ClaimFailed: return "VFIO claim failed";
    case S::ResetFailed: return "VFIO reset failed";
    case S::Unhealthy: return "post-reset checks failed";
    case S::Verified: return "verified";
    case S::AlreadyTried: return "already attempted";
    }
    return "unknown";
}
}  // namespace andormu::edge
