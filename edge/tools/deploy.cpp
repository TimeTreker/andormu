#include "andormu/edge/acceptance.hpp"
#include "andormu/edge/mock.hpp"
#include <algorithm>
#include <charconv>
#include <atomic>
#include <csignal>
#include <fstream>
#include <iostream>
#include <set>
#include <string_view>
#include <sys/random.h>
#include <sys/socket.h>
#include <unistd.h>
#include <vector>

using namespace andormu::edge;
namespace {
std::atomic<bool> stopped{false};
static_assert(std::atomic<bool>::is_always_lock_free);
void interrupt(int) { stopped.store(true,std::memory_order_relaxed); }
}  // namespace

int deploy_command(const Dag& dag,int argc,char** argv) {
    const bool stream = std::string_view(argv[1])=="stream";
    const bool inspect = std::string_view(argv[1])=="acceptance";
    Time windows = stream ? 0 : 1;
    const bool audit = stream && std::string_view(argv[argc-1])=="--audit";
    const int args = argc-(audit ? 1 : 0);
    if (stream && args!=6 && args!=8 && args!=10) return 2;
    std::optional<Acceptance> policy;
    if ((stream || inspect) && args==10) {
        if (std::string_view(argv[8])!="--acceptance") return 2;
        std::ifstream file(argv[9]);
        auto parsed = load_acceptance(dag,file);
        if (auto* d = std::get_if<Diagnostic>(&parsed)) {
            std::cerr << "Invalid acceptance profile: " << d->detail << '\n';
            return 2;
        }
        policy = std::get<Acceptance>(parsed);
    }
    const bool events_enabled = !stream && argc==9;
    const bool startup = events_enabled && std::string_view(argv[8])=="--startup";
    const bool prepared = events_enabled && std::string_view(argv[8])=="--service-prepared";
    if (events_enabled && !startup && !prepared && std::string_view(argv[8])!="--service-events") return 2;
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
    profile.close();
    layout.close();
    if (auto* d = std::get_if<Diagnostic>(&groups)) return fail(*d);
    if (inspect) {
        if (!policy || dag.window_us<=0 || windows>INT64_MAX/dag.window_us) return 2;
        auto plan = expand(dag.graph,{0,windows*dag.window_us});
        if (auto* d = std::get_if<Diagnostic>(&plan)) return fail(*d);
        std::set<std::string> workers;
        for (const auto& lane : std::get<ProcessLayout>(groups).processes) workers.insert(lane.second);
        const auto limit = policy->restart_limit_us();
        std::cout << "{\"kind\":\"acceptance\",\"timing\":\"" << timing_levels.at(static_cast<std::size_t>(policy->timing))
                  << "\",\"recovery\":\"" << recovery_levels.at(static_cast<std::size_t>(policy->recovery))
                  << "\",\"restart_limit_us\":" << (limit ? std::to_string(*limit) : "null")
                  << ",\"workers\":" << workers.size() << ",\"tasks\":" << std::get<Graph>(plan).tasks.size()
                  << ",\"windows\":" << windows << ",\"window_us\":" << dag.window_us << "}\n";
        return std::cout.flush() ? 0 : 1;
    }
    std::uint64_t ids[2];
    if (getrandom(ids,sizeof(ids),0)!=sizeof(ids)) return fail({Error::WorkerUnavailable,{},"run identity"});
    RunId run{ids[0],ids[1],1,1};
    if (stream) {
        std::signal(SIGINT,interrupt);
        std::signal(SIGTERM,interrupt);
        TimingAssessment score;
        StreamHooks hooks;
        hooks.audit_inputs = audit;
        hooks.stop = []{return stopped.load(std::memory_order_relaxed);};
        hooks.retired = [&](Time index,const DeploymentReport& frame) {
            std::size_t tasks = 0, completed = 0, events = 0, missing = 0;
            std::size_t missed = 0, budget = 0, started = 0, measured = 0;
            Time delay = -1, duration = -1;
            for (const auto& item : frame.runtime.domains) {
                const auto& d = item.second;
                if (policy) score.observe(d);
                tasks += d.records.size();
                for (const auto& p : d.records) {
                    completed += p.second.outcome==CpuOutcome::Completed;
                    missing += p.second.issue==Error::MissingInput;
                    if (!audit || !p.second.started) continue;
                    ++started;
                    delay = std::max(delay,*p.second.started-p.second.planned);
                    const auto origin = frame.end_to_end_origins.find(p.first);
                    if (origin!=frame.end_to_end_origins.end()) {
                        ++measured;
                        duration = std::max(duration,*p.second.finished-origin->second);
                    }
                }
                for (const auto& t : d.timing) {
                    events += t.second.size();
                    if (audit) for (const auto& e : t.second) {
                        missed += e.constraint==TimingLimit::Start;
                        budget += e.constraint==TimingLimit::Budget;
                    }
                }
            }
            std::cout << "{\"kind\":\"stream_window\",\"mock\":true,\"session\":\"" << run.session
                      << "\",\"index\":" << index << ",\"activation_us\":" << frame.runtime.activation
                      << ",\"begin_us\":" << frame.begin_us << ",\"end_us\":" << frame.end_us
                      << ",\"tasks\":" << tasks
                      << ",\"completed\":" << completed << ",\"missing_inputs\":" << missing
                      << ",\"timing_events\":" << events;
            if (audit) {
                std::size_t absent = 0, late = 0;
                for (const auto& link : frame.remote_inputs) {
                    absent += !link.published;
                    late += link.late();
                }
                std::cout << ",\"started\":" << started
                          << ",\"remote_required\":" << frame.remote_inputs.size()
                          << ",\"remote_absent\":" << absent << ",\"remote_late\":" << late
                          << ",\"missed_slots\":" << missed << ",\"over_budget\":" << budget
                          << ",\"end_to_end_tasks\":" << frame.end_to_end_origins.size()
                          << ",\"end_to_end_started\":" << measured
                          << ",\"end_to_end_us\":" << (duration<0 ? "null" : std::to_string(duration))
                          << ",\"start_delay_us\":" << (delay<0 ? "null" : std::to_string(delay));
            }
            std::cout << ",\"workers\":{";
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
                  << ",\"timing_pass\":" << s.timing_pass();
        const bool passed = policy ? score.passes(*policy,s,windows) : s.timing_pass();
        if (policy) {
            std::cout << ",\"acceptance\":{\"timing\":\"" << timing_levels.at(static_cast<std::size_t>(policy->timing))
                      << "\",\"passed\":" << passed << ",\"misses\":" << s.tasks-s.completed
                      << ",\"allowed_misses\":" << policy->allowed_misses(s.tasks)
                      << ",\"blocking_failures\":" << score.blocking_failures << ",\"actions\":{";
            for (std::size_t i=0;i<score.actions.size();++i)
                std::cout << (i ? "," : "") << '"' << action_names[i] << "\":" << score.actions[i];
            std::cout << "}}";
        }
        std::cout << "}\n";
        if (!std::cout.flush()) return 1;
        return passed ? 0 : 3;
    }
    if (events_enabled) {
        std::cerr << "{\"kind\":\"attempt\",\"session\":\"" << run.session
                  << "\",\"master_boot\":\"" << run.master_boot << "\"}\n";
        if (!std::cerr.flush()) return 1;
    }
    std::function<bool()> gate;
    if (prepared) gate = [] {
        // Private SOCK_SEQPACKET from the supervisor. Loss of the peer,
        // invalid length or any other command must leave the plan inert.
        char token = 0;
        if (send(STDIN_FILENO,"R",1,MSG_NOSIGNAL)!=1 ||
            recv(STDIN_FILENO,&token,1,MSG_TRUNC)!=1 || token!='G') return false;
        return close(STDIN_FILENO)==0;
    };
    auto result = deploy(dag,std::get<OperatorRegistry>(mocks),std::get<ProcessLayout>(groups),run,windows,
                         std::chrono::seconds(3),mock_codec(),nullptr,gate);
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
    const TimingEvent* sample = nullptr;
    const bool service = events_enabled && !startup;
    // Compute only after drain. Misses have no start time and must stay
    // visible alongside the distribution of callbacks that did start.
    std::vector<Time> delays;
    std::size_t missed = 0, first_window_missed = 0, opening_missed = 0;
    for (const auto& [id,d] : r.runtime.domains) {
        count += d.records.size();
        for (const auto& [task,p] : d.records) {
            completed += p.outcome==CpuOutcome::Completed;
            if (!service) continue;
            if (p.started) delays.push_back(*p.started-p.planned);
            if (p.issue==Error::MissedSlot) {
                ++missed;
                first_window_missed += p.planned<dag.window_us;
                opening_missed += p.planned==0;
            }
        }
        for (const auto& item : d.timing) {
            events += item.second.size();
            // Stable domain/task traversal, not a cross-process time ordering.
            if (!sample && !item.second.empty()) sample = &item.second.front();
        }
        std::cout << "{\"kind\":\"process\",\"name\":\"" << r.names.at(id)
                  << "\",\"pid\":" << r.children.at(id) << ",\"domain\":" << id
                  << ",\"tasks\":" << d.records.size() << ",\"activation_us\":" << r.runtime.activation
                  << ",\"session\":\"" << run.session << "\",\"stopped\":" << std::boolalpha << d.stopped;
        if (startup)
            std::cout << ",\"registered_us\":" << d.registered_us << ",\"ready_sent_us\":" << d.ready_sent_us;
        std::cout << "}\n";
    }
    const bool passed = count && completed==count && !events;
    std::cout << "{\"kind\":\"deployment\",\"mock\":true,\"tasks\":" << count
              << ",\"completed\":" << completed << ",\"timing_events\":" << events
              << ",\"timing_pass\":" << std::boolalpha << passed;
    if (startup) {
        const auto& l = r.launch;
        std::cout << ",\"launch_us\":{\"entered\":" << l.entered << ",\"expanding\":" << l.expanding
                  << ",\"expanded\":" << l.expanded << ",\"planned\":" << l.planned
                  << ",\"partitioned\":" << l.partitioned << ",\"spawning\":" << l.spawning
                  << ",\"spawned\":" << l.spawned << ",\"inspected\":" << r.runtime.inspected_us
                  << ",\"ready\":" << l.ready << "}";
    }
    if (service) {
        std::sort(delays.begin(),delays.end());
        std::cout << ",\"start_delay\":{\"started\":" << delays.size()
                  << ",\"missed_slots\":" << missed << ",\"first_window_missed\":" << first_window_missed
                  << ",\"opening_missed\":" << opening_missed;
        if (!delays.empty()) {
            // Nearest rank, with no interpolation across distinct slots.
            std::cout << ",\"p95_us\":" << delays[delays.size()-1-delays.size()/20]
                      << ",\"p99_us\":" << delays[delays.size()-1-delays.size()/100]
                      << ",\"max_us\":" << delays.back();
        }
        std::cout << "}";
    }
    if (events_enabled && sample) {
        std::cout << ",\"timing_sample\":{\"task\":\"" << sample->task
                  << "\",\"constraint\":\"" << timing_names.at(static_cast<std::size_t>(sample->constraint))
                  << "\",\"limit_us\":" << sample->limit << ",\"observed_us\":" << sample->observed << "}";
    }
    std::cout << "}\n";
    if (!std::cout.flush()) return 1;
    return passed ? 0 : 3;
}
