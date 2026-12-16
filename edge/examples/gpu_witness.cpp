#include "../src/platform_io.hpp"
#include "../src/witness_tls.hpp"
#include "witness_trial.hpp"
#include <iostream>

using namespace andormu::edge;
namespace {
bool endpoint(char** args,GpuWitnessEndpoint& ep) {
    std::uint16_t port = 0;
    unsigned timeout = 0;
    if (!detail::number(args[1],port) || !detail::number(args[2],timeout)) return false;
    ep = {args[0],port,std::chrono::milliseconds(timeout),args[3],args[4],args[5],args[6]};
    return true;
}

bool run(int argc,char** argv) {
    if (argc<5) return false;
    const std::string op = argv[1];
    if (op=="trial-manifest" || op=="trial") {
        std::uint64_t trial_id = 0,volume = 0,budget = 0;
        unsigned count = 0,period = 0;
        if (op=="trial-manifest")
            return argc==6 && detail::number(argv[2],trial_id) && detail::number(argv[3],count) &&
                   detail::number(argv[4],period) && detail::number(argv[5],volume) &&
                   trial::manifest(trial_id,count,period,volume);
        GpuWitnessEndpoint ep{};
        return argc==15 && detail::number(argv[3],trial_id) && detail::number(argv[4],count) &&
               detail::number(argv[5],period) && detail::number(argv[6],volume) &&
               detail::number(argv[7],budget) && endpoint(argv+8,ep) &&
               trial::run(argv[2],trial_id,count,period,volume,budget,ep);
    }
    GpuWitnessScope scope{};
    std::optional<std::uint64_t> volume;
    std::ifstream manifest(argv[op=="query" ? 2 : 3]);
    auto& run = scope.pool.run;
    std::uint64_t id = 0;
    std::string token;
    for (auto field : {&run.session,&run.master_boot,&run.epoch,&run.version,
                       &scope.pool.allocation,&scope.pool.generation,&scope.plan_digest,&id})
        if (!(manifest>>token) || !detail::number(token,*field)) return false;
    if (!(manifest>>scope.lane) || (manifest>>token) || !manifest.eof() || manifest.bad()) return false;
    if (id) volume = id;
    GpuWitnessEndpoint ep{};
    if (op=="query") {
        if (argc!=10 || !endpoint(argv+3,ep)) return false;
        const auto client = GpuWitnessClient::create(scope,ep);
        if (!client) return false;
        const auto floor = client->query();
        if (!floor) return false;
        std::cout << "authorized_boot=" << floor->authorized_boot << " revision=" << floor->revision
                  << " image_digest=" << floor->image_digest << " boot=" << floor->boot << std::endl;
        return std::cout.good();
    }
    const std::string directory = argv[2],authorized = argv[4];
    if (op=="provision")
        return argc==5 && GpuWitnessLedger::provision(directory,scope,authorized,volume);
    std::uint64_t revision = 0,digest = 0;
    if (argc<6 || !detail::number(argv[5],revision)) return false;
    if (op=="rebind") {
        if (argc!=9 || !detail::number(argv[6],digest)) return false;
        WitnessRestart restart{argv[8],{argv[7],revision,digest,authorized}};
        return bool(GpuWitnessLedger::recover(directory,scope,authorized,revision,restart,volume));
    }
    if (op=="authorize") {
        if (argc!=8 || !detail::number(argv[6],digest)) return false;
        auto ledger = GpuWitnessLedger::recover(directory,scope,authorized,revision,{},volume);
        return ledger && ledger->authorize_boot({authorized,revision,digest,authorized},argv[7]);
    }
    if (op=="replace-pending") {
        if (argc!=9 || !detail::number(argv[6],digest)) return false;
        auto ledger = GpuWitnessLedger::recover(directory,scope,authorized,revision,{},volume);
        return ledger && ledger->replace_pending_boot({argv[7],revision,digest,authorized},argv[8]);
    }
    if (op!="serve" || argc!=13 || !endpoint(argv+6,ep)) return false;
    auto ledger = GpuWitnessLedger::recover(directory,scope,authorized,revision,{},volume);
    if (!ledger) return false;
    detail::serve_gpu_witness(*ledger,ep,[](std::uint16_t bound){
        std::cout << "ready " << bound << std::endl;
    });
    return false; // listener, credential or ledger failure
}
}  // namespace

int main(int argc,char** argv) {
    if (run(argc,argv)) return 0;
    std::cerr << "Witness unavailable or request refused. Expected one of\n"
        "  trial-manifest ID COUNT PERIOD_US WITNESS_VOLUME\n"
        "  trial DIR ID COUNT PERIOD_US LOCAL_VOLUME BUDGET_US IP PORT TIMEOUT_MS CA CERT KEY SERVER_CERT\n"
        "  query MANIFEST IP PORT TIMEOUT_MS CA CERT KEY SERVER_CERT\n"
        "  provision DIR MANIFEST GPU_BOOT\n"
        "  authorize DIR MANIFEST GPU_BOOT REV DIGEST NEXT_GPU_BOOT\n"
        "  replace-pending DIR MANIFEST UNUSED_GPU_BOOT REV DIGEST LAST_GPU_BOOT NEXT_GPU_BOOT\n"
        "  rebind DIR MANIFEST AUTHORIZED_GPU_BOOT REV DIGEST LAST_GPU_BOOT OLD_WITNESS_BOOT\n"
        "  serve DIR MANIFEST AUTHORIZED_GPU_BOOT MIN_REV IP PORT TIMEOUT_MS CA CERT KEY CLIENT_CERT\n";
    return 1;
}
