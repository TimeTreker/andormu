#include "andormu/edge/deployment.hpp"
#include "andormu/edge/mock.hpp"
#include <charconv>
#include <atomic>
#include <csignal>
#include <fstream>
#include <iostream>
#include <string_view>
#include <sys/random.h>

using namespace andormu::edge;
namespace {
std::atomic<bool> stopped{false};
static_assert(std::atomic<bool>::is_always_lock_free);
void interrupt(int) { stopped.store(true,std::memory_order_relaxed); }
}  // namespace

int deploy_command(const Dag& dag,int argc,char** argv) {
    const bool stream = std::string_view(argv[1])=="stream";
    Time windows = stream ? 0 : 1;
    const bool events_enabled = argc==9;
    if (events_enabled && std::string_view(argv[8])!="--service-events") return 2;
    if (argc>=8) {
        const std::string_view s = argv[7];
        const auto end = s.data()+s.size();
        auto parsed = std::from_chars(s.data(),end,windows);
        if (std::string_view(argv[6])!="--windows" || parsed.ec!=std::errc{} ||
            parsed.ptr!=end || windows<1) {
            std::cerr << "Expected --windows N with N positive\n";
            return 2;
        }
    }
    auto fail = [](const Diagnostic& d) {
        std::cerr << "Deployment rejected at " << d.task << ": " << d.detail << '\n';
        return 1;
    };
    std::ifstream profile(argv[4]),layout(argv[5]);
    auto mocks = load_mock_registry(dag,profile);
    if (auto* d = std::get_if<Diagnostic>(&mocks)) return fail(*d);
    auto groups = load_processes(dag,layout);
    if (auto* d = std::get_if<Diagnostic>(&groups)) return fail(*d);
    std::uint64_t ids[2];
    if (getrandom(ids,sizeof(ids),0)!=sizeof(ids)) return fail({Error::WorkerUnavailable,{},"run identity"});
    RunId run{ids[0],ids[1],1,1};
    if (stream) {
        std::signal(SIGINT,interrupt);
        std::signal(SIGTERM,interrupt);
        StreamHooks hooks;
        hooks.stop = []{return stopped.load(std::memory_order_relaxed);};
        hooks.retired = [&](Time index,const DeploymentReport& frame) {
            std::size_t tasks = 0, completed = 0, events = 0, missing = 0;
            for (const auto& item : frame.runtime.domains) {
                const auto& d = item.second;
                tasks += d.records.size();
                for (const auto& p : d.records) {
                    completed += p.second.outcome==CpuOutcome::Completed;
                    missing += p.second.issue==Error::MissingInput;
                }
                for (const auto& t : d.timing) events += t.second.size();
            }
            std::cout << "{\"kind\":\"stream_window\",\"mock\":true,\"session\":\"" << run.session
                      << "\",\"index\":" << index << ",\"activation_us\":" << frame.runtime.activation
                      << ",\"begin_us\":" << index*dag.window_us << ",\"tasks\":" << tasks
                      << ",\"completed\":" << completed << ",\"missing_inputs\":" << missing
                      << ",\"timing_events\":" << events << ",\"workers\":{";
            for (const auto& [id,pid] : frame.children)
                std::cout << (id==1 ? "" : ",") << '"' << frame.names.at(id) << "\":" << pid;
            std::cout << "}}\n";
            return bool(std::cout.flush());
        };
        auto result = deploy_stream(dag,std::get<OperatorRegistry>(mocks),std::get<ProcessLayout>(groups),
                                    run,windows,mock_codec(),std::move(hooks));
        if (auto* d = std::get_if<Diagnostic>(&result)) return fail(*d);
        const auto& s = std::get<StreamReport>(result);
        std::cout << "{\"kind\":\"stream_summary\",\"mock\":true,\"windows\":" << s.windows
                  << ",\"tasks\":" << s.tasks << ",\"completed\":" << s.completed
                  << ",\"timing_events\":" << s.events << ",\"pool_slots\":" << s.pool_slots
                  << ",\"requested_stop\":" << std::boolalpha << s.requested_stop
                  << ",\"timing_pass\":" << s.timing_pass() << "}\n";
        if (!std::cout.flush()) return 1;
        return s.timing_pass() ? 0 : 3;
    }
    if (events_enabled) {
        std::cerr << "{\"kind\":\"attempt\",\"session\":\"" << run.session
                  << "\",\"master_boot\":\"" << run.master_boot << "\"}\n";
        if (!std::cerr.flush()) return 1;
    }
    auto result = deploy(dag,std::get<OperatorRegistry>(mocks),std::get<ProcessLayout>(groups),run,windows,
                         std::chrono::seconds(3),mock_codec());
    if (auto* d = std::get_if<Diagnostic>(&result)) return fail(*d);
    const auto& r = std::get<DeploymentReport>(result);
    if (!r.clean_exit || r.runtime.status!=ipc::Status::Ok) {
        if (events_enabled) {
            const auto f = r.runtime.fault;
            const bool lost = (f==SupervisionFault::Worker && r.runtime.status==ipc::Status::Lost)
                           || f==SupervisionFault::ProgressTimeout;
            std::cerr << "{\"kind\":\"fault\",\"domain\":" << r.runtime.failed_domain
                      << ",\"retryable\":" << std::boolalpha << lost << "}\n";
            return 1;
        }
        std::cerr << "Deployment failed, domain " << r.runtime.failed_domain << ", status "
                  << static_cast<int>(r.runtime.status) << '\n';
        return 1;
    }
    std::size_t count = 0, completed = 0, events = 0;
    for (const auto& [id,d] : r.runtime.domains) {
        count += d.records.size();
        for (const auto& item : d.records) completed += item.second.outcome==CpuOutcome::Completed;
        for (const auto& item : d.timing) events += item.second.size();
        std::cout << "{\"kind\":\"process\",\"name\":\"" << r.names.at(id)
                  << "\",\"pid\":" << r.children.at(id) << ",\"domain\":" << id
                  << ",\"tasks\":" << d.records.size() << ",\"activation_us\":" << r.runtime.activation
                  << ",\"session\":\"" << run.session << "\",\"stopped\":" << std::boolalpha << d.stopped << "}\n";
    }
    const bool passed = count && completed==count && !events;
    std::cout << "{\"kind\":\"deployment\",\"mock\":true,\"tasks\":" << count
              << ",\"completed\":" << completed << ",\"timing_events\":" << events
              << ",\"timing_pass\":" << std::boolalpha << passed << "}\n";
    if (!std::cout.flush()) return 1;
    return passed ? 0 : 3;
}
