#include "andormu/edge/deployment.hpp"
#include "andormu/edge/mock.hpp"

#include <charconv>
#include <fstream>
#include <iostream>
#include <string_view>
#include <sys/random.h>

using namespace andormu::edge;
namespace {
int reject(const Diagnostic& issue) {
    std::cerr << issue.task << " " << issue.detail << '\n';
    return 1;
}
}  // namespace

int main(int argc,char** argv) {
    if (argc!=6) {
        std::cerr << "usage: edge_process_receipts DAG DEPLOYMENT MOCK PROCESSES WINDOWS\n";
        return 2;
    }
    Time windows = 0;
    std::string_view count = argv[5];
    auto end = count.data()+count.size();
    const auto parsed = std::from_chars(count.data(),end,windows);
    if (parsed.ec!=std::errc{} || parsed.ptr!=end || windows<1) return 2;
    std::ifstream top(argv[1]), dep(argv[2]), mocks(argv[3]), groups(argv[4]);
    auto config = load_dag(top,dep);
    if (auto* d = std::get_if<Diagnostic>(&config)) return reject(*d);
    const auto& dag = std::get<Dag>(config);
    auto ops = load_mock_registry(dag,mocks);
    if (auto* d = std::get_if<Diagnostic>(&ops)) return reject(*d);
    auto layout = load_processes(dag,groups);
    if (auto* d = std::get_if<Diagnostic>(&layout)) return reject(*d);
    std::uint64_t ids[2];
    if (getrandom(ids,sizeof(ids),0)!=sizeof(ids)) return 1;
    RunId run{ids[0],ids[1],1,1};
    auto attempt = deploy(dag,std::get<OperatorRegistry>(ops),std::get<ProcessLayout>(layout),
                          run,windows,std::chrono::seconds(3),mock_codec());
    if (auto* d = std::get_if<Diagnostic>(&attempt)) return reject(*d);
    const auto& r = std::get<DeploymentReport>(attempt);
    if (!r.clean_exit || r.runtime.status!=ipc::Status::Ok) {
        std::cerr << "Master rejected run, status " << static_cast<int>(r.runtime.status) << '\n';
        return 1;
    }
    // Emit only after draining the full plan. Live formatting would perturb dispatch.
    bool pass = !r.runtime.domains.empty();
    for (const auto& item : r.runtime.domains) {
        const auto& domain = item.second;
        for (const auto& [name,p] : domain.records) {
            const bool complete = p.outcome==CpuOutcome::Completed;
            const auto events = domain.timing.find(name);
            pass &= complete && events==domain.timing.end();
            std::cout << name << " " << complete << " " << (p.issue==Error::MissingInput)
                      << " " << (p.started ? *p.started-p.planned : -1);
            if (events!=domain.timing.end()) for (const auto& e : events->second)
                std::cout << " " << timing_names.at(static_cast<std::size_t>(e.constraint));
            std::cout << '\n';
        }
    }
    if (!std::cout.flush()) return 1;
    return pass ? 0 : 3;
}
