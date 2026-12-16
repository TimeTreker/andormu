#include "andormu/edge/pci_reset.hpp"
#include "../src/platform_io.hpp"
#include <iostream>

int main(int argc,char** argv) {
    using namespace andormu::edge;
    NvidiaFunction expected{};
    if (argc!=6 || !detail::number(argv[2],expected.device,16) ||
        !detail::number(argv[3],expected.subsystem_vendor,16) ||
        !detail::number(argv[4],expected.subsystem_device,16) ||
        !detail::number(argv[5],expected.group)) {
        std::cerr << "usage: edge_gpu_probe BDF DEVICE_HEX SUBVENDOR_HEX SUBDEVICE_HEX GROUP\n";
        return 2;
    }
    expected.bdf = argv[1];
    const auto status = inspect_nvidia(expected);
    std::cout << "read-only PCI inspection: " << describe(status) << '\n';
    return status==ResetStatus::Eligible ? 0 : 1;
}
