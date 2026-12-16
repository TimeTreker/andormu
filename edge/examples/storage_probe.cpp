#include "andormu/edge/storage.hpp"
#include "../src/platform_io.hpp"
#ifdef EDGE_STORAGE_TLS
#include "../src/witness_tls.hpp"
#include <sys/random.h>
#endif
#include <iostream>

using namespace andormu::edge;
namespace {
std::string ack(const StorageReceipt& r) {
    return "ack "+r.boot+" "+std::to_string(r.volume)+" "+std::to_string(r.nonce)+
        " "+std::to_string(r.generation)+" "+std::to_string(r.count)+" "+std::to_string(r.bytes);
}
bool record(const StorageReceipt& r) {
    const auto line = ack(r);
    std::cout << line << std::endl;
    char confirmation[192]{};
    return std::cout && std::cin.getline(confirmation,sizeof(confirmation)) &&
        std::cin.gcount()==static_cast<std::streamsize>(line.size()+1) && line==confirmation;
}
int result(const StorageReport& report) {
    std::cout << "status=" << describe(report.status) << " checked=" << report.checked
              << " max_save_us=" << report.max_save_us << " max_file_us=" << report.max_file_us
              << " max_directory_us=" << report.max_directory_us
              << " max_readback_us=" << report.max_readback_us
              << " max_witness_us=" << report.max_witness_us
              << " max_cycle_us=" << report.max_cycle_us << '\n';
    return report.status==StorageStatus::Ok ? 0 : 1;
}

#ifdef EDGE_STORAGE_TLS
bool manifest(const std::string& path,detail::StorageScope& s) {
    std::ifstream in(path);
    std::string token;
    if (!(in>>s.target_boot>>s.witness_boot)) return false;
    for (auto* field : {&s.target_volume,&s.witness_volume,&s.nonce})
        if (!(in>>token) || !detail::number(token,*field)) return false;
    for (auto* field : {&s.count,&s.bytes})
        if (!(in>>token) || !detail::number(token,*field)) return false;
    return !(in>>token) && in.eof() && !in.bad() && s.valid();
}

bool remote(int argc,char** argv) {
    using detail::StorageLedger;
    using detail::number;
    const std::string op = argv[1];
    detail::StorageScope s;
    if (op=="witness-init") {
        if (argc!=8 || !number(argv[4],s.target_volume) || !number(argv[5],s.count) ||
            !number(argv[6],s.bytes) || !number(argv[7],s.witness_volume)) return false;
        s.target_boot = argv[3];
        s.witness_boot = detail::attribute("/proc/sys/kernel/random/boot_id");
        if (getrandom(&s.nonce,sizeof(s.nonce),0)!=sizeof(s.nonce) ||
            !StorageLedger::provision(argv[2],s)) return false;
        std::cout << s.target_boot << ' ' << s.witness_boot << ' ' << s.target_volume << ' '
                  << s.witness_volume << ' ' << s.nonce << ' ' << s.count << ' ' << s.bytes << std::endl;
        return std::cout.good();
    }
    unsigned minimum = 0;
    if (op=="witness-floor") {
        if (argc!=5 || !manifest(argv[3],s) || !number(argv[4],minimum)) return false;
        auto r = StorageLedger::inspect(argv[2],s,minimum);
        if (!r) return false;
        std::cout << ack(*r) << std::endl;
        return std::cout.good();
    }
    const bool query = op=="witness-query";
    if (argc!=(query ? 10 : 12) || !manifest(argv[query ? 2 : 3],s)) return false;
    auto args = argv+argc-7;
    std::uint16_t port{};
    unsigned timeout{};
    if (!number(args[1],port) || !number(args[2],timeout)) return false;
    GpuWitnessEndpoint ep{args[0],port,std::chrono::milliseconds(timeout),
                          args[3],args[4],args[5],args[6]};
    if (op=="witness-serve") {
        if (!number(argv[4],minimum)) return false;
        auto ledger = StorageLedger::recover(argv[2],s,minimum);
        if (!ledger) return false;
        detail::serve_storage_witness(*ledger,ep,[](std::uint16_t bound){
            std::cout << "ready " << bound << std::endl;
        });
        return false;
    }
    std::uint64_t budget = 0;
    if (!query && (op!="witness-arm" || !number(argv[4],budget) ||
        s.target_boot!=detail::attribute("/proc/sys/kernel/random/boot_id"))) return false;
    auto exchange = detail::storage_client(s,ep);
    if (!exchange) return false;
    const auto floor = exchange(0);
    if (!floor) return false;
    if (query) {
        std::cout << (*floor ? ack(s.receipt(*floor)) : "empty") << std::endl;
        return std::cout.good();
    }
    if (*floor) return false;
    auto report = detail::run_bound_trial(argv[2],s.receipt(1),budget,[&](const auto& r) {
        return s.matches(r) && exchange(r.generation)==r.generation;
    });
    if (report.status==StorageStatus::Ok && exchange(0)!=s.count) report.status = StorageStatus::Witness;
    return result(report)==0;
}
#endif
}  // namespace

int main(int argc,char** argv) {
    using detail::number;
    const std::string command = argc>=2 ? argv[1] : "";
#ifdef EDGE_STORAGE_TLS
    if (command.rfind("witness-",0)==0) {
        if (remote(argc,argv)) return 0;
        std::cerr << "Witness unavailable or request refused. Expected one of\n"
            "  witness-init DIR TARGET_BOOT TARGET_VOLUME COUNT BYTES WITNESS_VOLUME\n"
            "  witness-floor DIR MANIFEST MIN_GENERATION\n"
            "  witness-serve DIR MANIFEST MIN_GENERATION IP PORT TIMEOUT_MS CA CERT KEY CLIENT_CERT\n"
            "  witness-query MANIFEST IP PORT TIMEOUT_MS CA CERT KEY SERVER_CERT\n"
            "  witness-arm NEW_DIR MANIFEST SAVE_BUDGET_US IP PORT TIMEOUT_MS CA CERT KEY SERVER_CERT\n";
        return 1;
    }
#endif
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
