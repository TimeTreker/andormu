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
    const bool worker_queue = (argc==9 || argc==10) && std::string_view(argv[argc-1])=="--worker-queue";
    if (worker_queue) --argc;
    const bool queue = argc==9 && std::string_view(argv[8])=="--master-queue";
    if (queue) --argc;
    const bool activation = argc==8 && std::string_view(argv[7])=="--activation";
    if (activation) --argc;
    const bool phases = argc==7 && std::string_view(argv[6])=="--phases";
    const bool locks = argc==7 && std::string_view(argv[6])=="--stream-locks";
    const bool waits = locks || (argc==7 && std::string_view(argv[6])=="--stream-waits");
    const bool dispatch = waits || (argc==7 && std::string_view(argv[6])=="--stream-dispatch");
    const bool activity = dispatch || (argc==7 && std::string_view(argv[6])=="--stream-activity");
    const bool handoffs = activity || (argc==7 && std::string_view(argv[6])=="--stream-handoffs");
    const bool openings = handoffs || (argc==7 && std::string_view(argv[6])=="--stream-openings");
    const bool bindings = openings || (argc==7 && std::string_view(argv[6])=="--stream-bindings");
    const bool receipts = bindings || (argc==7 && std::string_view(argv[6])=="--stream-receipts");
    const bool publication = receipts || (argc==7 && std::string_view(argv[6])=="--stream-publication");
    const bool timeline = publication || (argc==7 && std::string_view(argv[6])=="--stream-timeline");
    const bool schedule = timeline || (argc==7 && std::string_view(argv[6])=="--stream-schedule");
    const bool audit = schedule || (argc==7 && std::string_view(argv[6])=="--stream-inputs");
    const bool stream = audit || (argc==7 && std::string_view(argv[6])=="--stream");
    if ((argc!=6 && !phases && !stream) || (activation && !openings) || ((queue || worker_queue) && !activation)) {
        std::cerr << "usage: edge_process_receipts DAG DEPLOYMENT MOCK PROCESSES WINDOWS [--phases|--stream|--stream-inputs|--stream-schedule|--stream-timeline|--stream-publication|--stream-receipts|--stream-bindings|--stream-openings|--stream-handoffs|--stream-activity|--stream-dispatch|--stream-waits|--stream-locks] [--activation [--master-queue] [--worker-queue]]\n";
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
    top.close();
    dep.close();
    mocks.close();
    groups.close();
    if (auto* d = std::get_if<Diagnostic>(&layout)) return reject(*d);
    std::uint64_t ids[2];
    if (getrandom(ids,sizeof(ids),0)!=sizeof(ids)) return 1;
    RunId run{ids[0],ids[1],1,1};
    if (stream) {
        StreamHooks hooks;
        hooks.audit_inputs = audit;
        hooks.audit_publications = publication;
        hooks.audit_receipts = receipts;
        hooks.audit_bindings = bindings;
        hooks.audit_openings = openings;
        hooks.audit_master_queue = queue;
        hooks.audit_worker_queue = worker_queue;
        hooks.audit_handoffs = handoffs;
        hooks.audit_activity = activity;
        hooks.audit_dispatch = dispatch;
        hooks.audit_locks = locks;
        Time origin = 0;
        hooks.retired = [audit,schedule,timeline,publication,receipts,bindings,openings,handoffs,activity,dispatch,waits,locks,activation,queue,worker_queue,&origin](Time index,const DeploymentReport& frame) {
            if (!index) origin = frame.runtime.activation;
            // One row per window, separate from the per-task receipt format.
            // Align all stamps to the first activation, including early work.
            if (activation) {
                const auto& w = frame.transition;
                std::cout << "@activation " << index << ' ' << frame.begin_us << ' ';
                if (index) std::cout << w.previous_retired-origin;
                else std::cout << '-';
                for (auto stamp : {w.preparing,w.prepare_sent,w.plan_taken,w.supervising,w.supervised,w.retiring})
                    std::cout << ' ' << stamp-origin;
                std::cout << ' ' << frame.runtime.domains.size();
                for (const auto& [id,d] : frame.runtime.domains) {
                    const auto& t = frame.openings.at(id);
                    std::cout << ' ' << id;
                    for (auto stamp : {t.prepare_received,d.registered_us,d.register_received_us,d.load_sending_us,
                                       t.load_received,d.ready_sent_us,d.ready_received_us,d.activate_sending_us,
                                       t.activate_received,t.accepted,d.drained_received_us,d.stopped_received_us})
                        std::cout << ' ' << stamp-origin;
                }
                std::cout << " workers";
                for (const auto& [id,t] : frame.openings) {
                    const auto& p = t.preparation;
                    std::cout << ' ' << id << ' ';
                    if (index) std::cout << p.previous_served-origin;
                    else std::cout << '-';
                    for (auto stamp : {p.waiting,p.sending,p.planned,p.register_sent,p.load_waiting})
                        std::cout << ' ' << stamp-origin;
                    std::cout << ' ' << p.cpu_ns << ' ' << p.voluntary << ' ' << p.involuntary;
                }
                if (index) {
                    std::cout << " prepare_order";
                    for (std::size_t i=0; i<frame.runtime.domains.size(); ++i)
                        std::cout << ' ' << w.prepare_order[i];
                }
                const auto& tail = frame.runtime.stop_poll;
                if (tail.domain)
                    std::cout << " stop_poll " << tail.domain << ' ' << tail.until_us-origin
                              << ' ' << tail.attempts << ' ' << tail.received;
                std::cout << " sends";
                auto operation = [&](const OpeningTrace::Operation& op) {
                    std::cout << ' ' << op.begin-origin << ' ' << op.end-origin << ' '
                              << op.begin_cpu << ' ' << op.end_cpu << ' '
                              << op.cpu_ns << ' ' << op.voluntary << ' ' << op.involuntary;
                };
                for (const auto& [id,d] : frame.runtime.domains) {
                    const auto& p = frame.openings.at(id).preparation;
                    std::cout << ' ' << id << ' ' << d.register_cpu << ' ' << d.stopped_cpu
                              << ' ' << d.stopped_sent_us-origin;
                    operation(p.registration);
                    if (index) {
                        operation(p.previous_stop);
                        operation(p.previous_close);
                    }
                }
                const auto& reg = frame.runtime.register_poll;
                if (reg.until_us) {
                    std::cout << " register_poll " << reg.begin_us-origin << ' ' << reg.until_us-origin
                              << ' ' << reg.attempts << ' ' << reg.received;
                    if (reg.after_first) std::cout << " first";
                }
                const auto& ready = frame.runtime.ready_poll;
                if (ready.until_us)
                    std::cout << " ready_poll " << ready.until_us-origin << ' '
                              << ready.attempts << ' ' << ready.received;
                if (ready.until_us && ready.after_load) {
                    std::cout << " loaded ";
                    if (ready.attempts) std::cout << ready.first_attempt_us-origin;
                    else std::cout << '-';
                }
                if (queue) {
                    std::cout << " master_queue";
                    for (const auto& [id,d] : frame.runtime.domains)
                        std::cout << ' ' << id << ' ' << d.registration.wait_queue_ns << ' ' << d.readiness.wait_queue_ns;
                }
                if (worker_queue) {
                    std::cout << " worker_queue";
                    for (const auto& [id,t] : frame.openings) {
                        const auto& p = t.preparation;
                        std::cout << ' ' << id << ' ' << p.registration.queue_ns << ' ' << p.load.queue_ns;
                        operation(p.load);
                    }
                    std::cout << " ready_work";
                    for (const auto& [id,t] : frame.openings) {
                        const auto& p = t.preparation;
                        std::cout << ' ' << id << ' ' << p.setup.queue_ns << ' ' << p.ready.queue_ns;
                        for (auto stamp : {p.importing,p.imported,p.submitting,p.submitted,
                                           p.ready_returned,p.activate_waiting})
                            std::cout << ' ' << stamp-origin;
                        operation(p.setup);
                        operation(p.ready);
                    }
                    std::cout << " activate_wait";
                    for (const auto& [id,t] : frame.openings) {
                        const auto& p = t.preparation;
                        std::cout << ' ' << id << ' ' << p.staged_receivers << ' ' << p.unused_receivers
                                  << ' ' << p.activate_returned-origin
                                  << ' ' << p.notification.queue_ns << ' ' << p.activate_wait.queue_ns;
                        operation(p.notification);
                        operation(p.activate_wait);
                    }
                    std::cout << " load_poll";
                    for (const auto& [id,t] : frame.openings) {
                        const auto& p = t.preparation;
                        std::cout << ' ' << id << ' ' << p.load_budget_us;
                        for (auto stamp : {p.load_first_poll,p.load_fallback}) {
                            if (stamp) std::cout << ' ' << stamp-origin;
                            else std::cout << " -";
                        }
                    }
                }
                std::cout << " receptions";
                for (const auto& [id,d] : frame.runtime.domains) {
                    std::cout << ' ' << id;
                    for (auto point : {&d.registration,&d.readiness}) {
                        std::cout << ' ' << point->batch << ' ' << point->nonblocking
                                  << ' ' << point->receiving_us-origin;
                        operation(point->wait);
                        operation(point->work);
                    }
                }
                std::cout << '\n';
            }
            struct Inputs {
                std::size_t total = 0, absent = 0, late = 0;
                std::vector<const RemoteInput*> links;
                std::vector<const LocalInput*> local;
            };
            std::map<std::string,Inputs> inputs;
            for (const auto& link : frame.local_inputs) inputs[link.consumer].local.push_back(&link);
            for (const auto& link : frame.remote_inputs) {
                auto& stats = inputs[link.consumer];
                ++stats.total;
                stats.absent += !link.published;
                stats.late += link.late();
                if (schedule) stats.links.push_back(&link);
            }
            for (const auto& item : frame.runtime.domains) {
                const auto& domain = item.second;
                for (const auto& [name,p] : domain.records) {
                    std::cout << index << ' ' << name << ' ' << (p.outcome==CpuOutcome::Completed)
                              << ' ' << (p.issue==Error::MissingInput) << ' '
                              << (p.started ? *p.started-p.planned : -1);
                    if (audit) {
                        const auto& stats = inputs[name];
                        std::cout << ' ' << stats.total << ' ' << stats.absent << ' ' << stats.late;
                        if (schedule) {
                            std::cout << ' ' << frame.runtime.activation-origin << ' ' << p.planned;
                            if (timeline) std::cout << ' ' << p.finished.value_or(-1);
                            if (openings) {
                                const auto& t = frame.openings.at(item.first);
                                const auto at = frame.runtime.activation;
                                std::cout << ' ' << item.first << ' ' << t.accepted-at;
                                if (t.timer) std::cout << ' ' << t.timer-at << ' ' << t.returned-at;
                                else std::cout << " - -";
                                std::cout << ' ' << t.opened-at << ' ' << t.checked-at;
                            }
                            if (handoffs && (dispatch || p.planned==frame.begin_us)) {
                                const auto& h = frame.handoffs.at(name);
                                std::cout << ' ' << h.rank << ' ' << h.checked << ' ' << h.decision
                                          << ' ' << h.dispatched << ' ' << h.notifying << ' ' << h.notified;
                                if (h.deferred_wake) std::cout << " deferred";
                                if (locks) std::cout << " receipt " << h.receipt_notifying << ' '
                                                     << h.receipt_notified << ' ' << h.interior_floor_us;
                                if (locks && h.start_limit>=0)
                                    std::cout << " limit " << h.start_limit;
                                if (locks && h.execution.begin>=0) {
                                    const auto& e = h.execution;
                                    std::cout << " execution " << e.begin << ' ' << e.end << ' ' << e.posting
                                              << ' ' << e.activity.cpu_ns << ' ' << e.activity.voluntary
                                              << ' ' << e.activity.involuntary;
                                }
                                if (locks && !h.receipt_poll.selected && h.mailbox_releasing>=0)
                                    std::cout << " peer_release " << h.mailbox_releasing;
                                if (locks && h.receipt_poll.selected) {
                                    const auto& p = h.receipt_poll;
                                    std::cout << " poll " << p.dispatch_cpu << ' ' << p.claim_cpu << ' '
                                              << p.budget_us << ' ' << p.after_claim << ' ' << p.skipped << ' '
                                              << p.count << ' ' << p.begin << ' ' << p.until << ' ' << p.end
                                              << ' ' << int(p.exit) << ' ' << p.begin_cpu << ' ' << p.end_cpu;
                                    if (p.other_cpu) std::cout << " different_cpu " << p.cpu_skips;
                                    if (h.mailbox_releasing>=0) std::cout << " mailbox " << h.mailbox_releasing;
                                    const auto& timer = h.receipt_timer;
                                    if (timer.lead_us) std::cout << " timer_lead " << timer.lead_us;
                                    if (timer.budget_us>=0)
                                        std::cout << " timer_wait " << timer.budget_us << ' ' << timer.armed
                                                  << ' ' << timer.expired << ' ' << timer.until
                                                  << ' ' << timer.relocking << ' ' << timer.relocked;
                                    const auto& post = h.receipt_post;
                                    if (post.path!=OpeningHandoff::ReceiptPost::Path::Inactive)
                                        std::cout << " post " << int(post.path) << ' ' << post.budget_us
                                                  << ' ' << post.begin << ' ' << post.until;
                                }
                                if (locks && h.dispatch_interval.begin>=0) {
                                    const auto& d = h.dispatch_interval;
                                    std::cout << " interval " << d.begin << ' ' << d.end << ' '
                                              << d.activity.cpu_ns << ' ' << d.activity.voluntary << ' '
                                              << d.activity.involuntary;
                                    const auto& p = d.park;
                                    if (p.budget_us)
                                        std::cout << " park " << p.budget_us << ' ' << p.until << ' '
                                                  << p.parking << ' ' << p.relocking << ' ' << p.relocked
                                                  << ' ' << p.timeout;
                                }
                                if (locks && h.control_unlock.begin>=0) {
                                    const auto& u = h.control_unlock;
                                    std::cout << " unlock " << u.begin << ' ' << u.releasing << ' '
                                              << u.released << ' ' << u.end << ' ' << u.activity.cpu_ns << ' '
                                              << u.activity.voluntary << ' ' << u.activity.involuntary;
                                }
                                if (activity) {
                                    std::cout << ' ' << h.checking;
                                    for (const auto& a : {h.supervision,h.notification})
                                        std::cout << ' ' << a.cpu_ns << ' ' << a.voluntary << ' ' << a.involuntary;
                                }
                                if (waits)
                                    std::cout << ' ' << int(h.wait.kind) << ' ' << h.wait.begin
                                              << ' ' << h.wait.until << ' ' << h.wait.returned;
                            }
                            if (bindings) {
                                std::cout << ' ' << stats.local.size();
                                for (const auto* link : stats.local)
                                    std::cout << ' ' << link->port << ' ' << link->producer;
                                if (p.issue==Error::MissingInput) std::cout << ' ' << p.missing_port;
                            }
                            for (const auto* link : stats.links) {
                                std::cout << ' ' << link->port << ' ' << link->producer << ' ' << link->latest;
                                if (timeline) std::cout << ' ' << link->published.value_or(-1);
                                if (publication) {
                                    if (auto t = link->trace)
                                        std::cout << ' ' << t->checking << ' ' << t->checked
                                                  << ' ' << t->retired << ' ' << t->encoding;
                                    else std::cout << " -1 -1 -1 -1";
                                }
                                if (receipts) {
                                    if (auto q = link->receipt)
                                        std::cout << ' ' << q->queued << ' ' << q->notifying
                                                  << ' ' << q->acquired << ' ' << int(q->activity)
                                                  << ' ' << q->first;
                                    else std::cout << " -1 -1 -1 -1 -1";
                                }
                                if (locks) {
                                    if (const auto& q = link->receipt)
                                        std::cout << ' ' << q->posting << ' ' << q->relocking
                                                  << ' ' << q->relock_cpu_ns << ' ' << q->relock_voluntary
                                                  << ' ' << q->relock_involuntary;
                                    else std::cout << " -1 -1 -1 -1 -1";
                                }
                            }
                        }
                    }
                    const auto events = domain.timing.find(name);
                    if (events!=domain.timing.end()) for (const auto& e : events->second)
                        std::cout << " " << timing_names.at(static_cast<std::size_t>(e.constraint));
                    std::cout << '\n';
                }
            }
            return bool(std::cout.flush());
        };
        auto result = deploy_stream(dag,std::get<OperatorRegistry>(ops),std::get<ProcessLayout>(layout),
                                    run,windows,mock_codec(),std::move(hooks));
        if (auto* d = std::get_if<Diagnostic>(&result)) return reject(*d);
        return std::get<StreamReport>(result).timing_pass() ? 0 : 3;
    }
    DispatchTrace trace;
    auto attempt = deploy(dag,std::get<OperatorRegistry>(ops),std::get<ProcessLayout>(layout),
                          run,windows,std::chrono::seconds(3),mock_codec(),phases ? &trace : nullptr);
    if (auto* d = std::get_if<Diagnostic>(&attempt)) return reject(*d);
    const auto& r = std::get<DeploymentReport>(attempt);
    if (!r.clean_exit || r.runtime.status!=ipc::Status::Ok) {
        std::cerr << "Master rejected run, status " << static_cast<int>(r.runtime.status) << '\n';
        return 1;
    }
    // Emit only after draining the full plan. Live formatting would perturb dispatch.
    bool pass = !r.runtime.domains.empty();
    std::map<std::string,Slot> slots;
    if (phases) {
        auto full = compile(std::get<Graph>(expand(dag.graph,{0,windows*dag.window_us})));
        for (const auto& s : std::get<Plan>(full).slots()) slots.emplace(s.task.id,s);
        std::cout << "task process planned limit decision dispatched claim finish retired published "
                     "completed missing inputs events\n";
    }
    for (const auto& item : r.runtime.domains) {
        const auto& domain = item.second;
        for (const auto& [name,p] : domain.records) {
            const bool complete = p.outcome==CpuOutcome::Completed;
            const auto events = domain.timing.find(name);
            pass &= complete && events==domain.timing.end();
            if (phases) {
                const auto& phase = trace.at(name);
                const auto& slot = slots.at(name);
                std::cout << name << ' ' << r.names.at(item.first) << ' ' << p.planned << ' '
                          << slot.cpu_start_limit() << ' ' << phase.decision << ' '
                          << phase.dispatched.value_or(-1) << ' '
                          << p.started.value_or(p.finished.value_or(-1)) << ' '
                          << (p.started ? p.finished.value_or(-1) : -1) << ' '
                          << phase.retired << ' ' << phase.published.value_or(-1) << ' '
                          << complete << ' ' << (p.issue==Error::MissingInput) << ' ';
                if (slot.task.inputs.empty()) std::cout << '-';
                for (std::size_t i=0; i<slot.task.inputs.size(); ++i) {
                    const auto& b = slot.task.inputs[i];
                    std::cout << (i ? "," : "") << b.port << '=' << b.producer;
                }
                std::cout << ' ';
                if (events==domain.timing.end()) std::cout << '-';
                else for (const auto& e : events->second)
                    std::cout << (&e==&events->second.front() ? "" : ",")
                              << timing_names.at(static_cast<std::size_t>(e.constraint));
                std::cout << '\n';
                continue;
            }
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
