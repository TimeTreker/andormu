#include "andormu/edge/storage.hpp"
#include "../src/platform_io.hpp"
#include <iostream>

using namespace andormu::edge;
namespace {
bool record(const StorageReceipt& r) {
    const auto line = "ack "+r.boot+" "+std::to_string(r.volume)+" "+std::to_string(r.nonce)+
        " "+std::to_string(r.generation)+" "+std::to_string(r.count)+" "+std::to_string(r.bytes);
    std::cout << line << std::endl;
    char confirmation[192]{};
    return std::cout && std::cin.getline(confirmation,sizeof(confirmation)) &&
        std::cin.gcount()==static_cast<std::streamsize>(line.size()+1) && line==confirmation;
}
int result(const StorageReport& report) {
    std::cout << "status=" << describe(report.status) << " checked=" << report.checked
              << " max_save_us=" << report.max_save_us << " max_file_us=" << report.max_file_us
              << " max_directory_us=" << report.max_directory_us << '\n';
    return report.status==StorageStatus::Ok ? 0 : 1;
}
}  // namespace

int main(int argc,char** argv) {
    using detail::number;
    const std::string command = argc>=2 ? argv[1] : "";
    if (command=="inspect" && argc==3) {
        const auto p = inspect_storage(argv[2]);
        std::cout << "profile=ext4-pcie-nvme status=" << describe(p.status)
                  << " volume=" << p.volume << '\n';
        return p.status==StorageStatus::Ok ? 0 : 1;
    }
    StorageTrial trial{};
    if ((command=="run" || command=="arm") && (argc==5 || argc==6) &&
        number(argv[3],trial.count) && number(argv[4],trial.bytes) &&
        (argc==5 || number(argv[5],trial.budget_us)))
        return result(run_storage_trial(argv[2],trial,command=="arm" ? record : StorageWitness{}));
    StorageReceipt r{};
    if (command=="verify" && argc==10 && std::string(argv[3])=="ack" &&
        number(argv[5],r.volume) && number(argv[6],r.nonce) && number(argv[7],r.generation) &&
        number(argv[8],r.count) && number(argv[9],r.bytes)) {
        r.boot = argv[4];
        const auto report = verify_storage(argv[2],r);
        std::cout << "status=" << describe(report.status) << " recovered=" << report.checked << '\n';
        return report.status==StorageStatus::Ok ? 0 : 1;
    }
    std::cerr << "usage: edge_storage_probe inspect DIR\n"
              << "       edge_storage_probe run|arm NEW_DIR COUNT BYTES [BUDGET_US]\n"
              << "       edge_storage_probe verify DIR ack BOOT VOLUME NONCE GENERATION COUNT BYTES\n";
    return 2;
}
