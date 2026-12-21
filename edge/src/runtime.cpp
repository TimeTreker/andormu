#include "andormu/edge/runtime.hpp"
#include "andormu/edge/validator.hpp"
#include "receipts.hpp"
#include "master_window.hpp"
#include "validated_stamps.hpp"
#include "worker_window.hpp"
#include "journal.hpp"
#include "admission.hpp"
#include "storage.hpp"
#include "rolling_team.hpp"
#include "cpu_wait.hpp"
#include "thread_reading.hpp"
#include <sched.h>

#include <algorithm>
#include <cerrno>
#include <charconv>
#include <climits>
#include <fcntl.h>
#include <new>
#include <poll.h>
#include <string_view>
#include <utility>
#include <sys/mman.h>
#include <sys/random.h>
#include <unistd.h>

namespace andormu::edge {
RunPermit::RunPermit(RunId run) : run_(run),owner_(getpid()) {}

Time GpuWatch::valid_until() const {
    using namespace std::chrono;
    const auto until = view_->until.load();
    if (until<=0) return 0;
    const auto at = duration_cast<microseconds>(steady_clock::now().time_since_epoch()).count();
    return at>=view_->from && at<until ? until : 0;
}

Watch RuntimeMaster::gpu_watch() {
    using Window = detail::PermitWindow;
    const auto pid = getpid();
    if (used_ || !permit_ || permit_->owner_!=pid || !run_.valid()) return {};
    if (permit_->watch_) return permit_->watch_;
    if (!std::atomic<Time>::is_always_lock_free) return {};
    GpuWatch::Tag tag{};
    if (getrandom(tag.data(),tag.size(),GRND_NONBLOCK)!=sizeof(tag)) return {};
    // Only the read-only alias survives fork. Close the backing descriptor
    // before returning, so the existing credential-only IPC stays unchanged.
    const int fd = memfd_create("edge-gpu-watch",MFD_CLOEXEC|MFD_ALLOW_SEALING);
    if (fd<0) return {};
    constexpr auto size = sizeof(Window);
    void* writer = MAP_FAILED;
    void* reader = MAP_FAILED;
    if (ftruncate(fd,size)==0)
        writer = mmap(nullptr,size,PROT_READ|PROT_WRITE,MAP_SHARED,fd,0);
    if (writer!=MAP_FAILED && madvise(writer,size,MADV_DONTFORK)==0 &&
        fcntl(fd,F_ADD_SEALS,F_SEAL_SHRINK|F_SEAL_GROW|F_SEAL_FUTURE_WRITE|F_SEAL_SEAL)==0)
        reader = mmap(nullptr,size,PROT_READ,MAP_SHARED,fd,0);
    ::close(fd);
    if (reader==MAP_FAILED) {
        if (writer!=MAP_FAILED) munmap(writer,size);
        return {};
    }
    auto unmap_writer = [pid](Window* p) {
        if (getpid()==pid) munmap(p,sizeof(Window));
    };
    std::unique_ptr<Window,decltype(unmap_writer)> window(new (writer) Window{},unmap_writer);
    auto view = std::shared_ptr<Window>(static_cast<Window*>(reader),[](Window* p) {
        munmap(p,sizeof(Window));
    });
    Watch watch(new GpuWatch(run_,pid,tag,std::move(view)));
    permit_->window_ = std::move(window);
    return permit_->watch_ = std::move(watch);
}

namespace detail {
// Owned by the Runtime Master only. Readers may irrevocably expire a
// deadline if the Master stalls. A delayed renewal must never reopen it.
class PermitWriter {
public:
    explicit PermitWriter(RunPermit& permit) : permit_(permit) {}
    ~PermitWriter() { close(); }
    void close() { permit_.window_->until.store(-1); }
    bool update(Time activation,Time deadline) {
        auto& window = *permit_.window_;
        auto old = window.until.load();
        if (old<0 || deadline<=activation || permit_.state()==PermitState::Revoked) return false;
        if (old==deadline) return true;
        if (!old) window.from = activation;
        return window.until.compare_exchange_strong(old,deadline);
    }
private:
    RunPermit& permit_;
};
}  // namespace detail

namespace {
using namespace ipc;
using namespace std::chrono;
using Clock = steady_clock;
Time now() { return duration_cast<microseconds>(Clock::now().time_since_epoch()).count(); }

class ActivityObservation {
    Clock::time_point start = Clock::now();
    int cpu = sched_getcpu();
    detail::ThreadReading before;
    bool sampled = before.sample();
public:
    OpeningTrace::Operation read() const {
        OpeningTrace::Operation trace;
        detail::ThreadReading after;
        const bool measured = sampled && after.sample();
        trace.end_cpu = sched_getcpu();
        const auto finish = Clock::now();
        trace.begin_cpu = cpu;
        trace.begin = duration_cast<microseconds>(start.time_since_epoch()).count();
        trace.end = duration_cast<microseconds>(finish.time_since_epoch()).count();
        if (measured) after.record(before,duration_cast<nanoseconds>(finish-start).count(),trace);
        return trace;
    }
};

template<class Fn>
void observe_operation(OpeningTrace::Operation& trace,Fn fn,const detail::ThreadQueue* queue=nullptr) {
    const ActivityObservation observation;
    const auto before = queue ? queue->sample() : -1;
    fn();
    const auto delta = queue ? queue->delta(before) : -1;
    trace = observation.read();
    trace.queue_ns = delta;
}

struct Link {
    const Channel& channel;
    pid_t peer;
    Slice slice;
    Inbox inbox;
    std::uint64_t seq = 0;
    std::uint64_t volume = 0;
    Time expires = 0, max_lease = 0;

    Link(const Channel& c,pid_t pid,Slice s) : channel(c), peer(pid), slice(s), inbox(s) {}
    Status send(Kind kind,Time activation = 0,std::optional<Progress> p = {},Time until = 0,
                bool recovery = false,Time* sending=nullptr) {
        const auto sent = now();
        if (sending) *sending = sent;
        if (recovery && sent>=activation) return Status::Timeout;
        auto status = channel.send({slice,kind,seq+1,sent,activation,std::move(p),
                                    kind<=Kind::Activate || kind==Kind::Renew ? volume : 0,until});
        if (status == Status::Ok) ++seq;
        return status;
    }
    Status extend(const Message& m) {
        const auto at = now();
        if (!volume || m.volume!=volume || !m.valid_until || m.sent_at>at ||
            m.valid_until-m.sent_at>max_lease || m.valid_until<=expires) return Status::Stale;
        if (at>=m.valid_until || (expires && at>=expires)) return Status::Timeout;
        expires = m.valid_until;
        return Status::Ok;
    }
    Status expect(Kind kind,Message& m,milliseconds timeout,Time poll_until=0,
                  OpeningTrace::Preparation* audit=nullptr) {
        const auto deadline = Clock::now()+timeout;
        while (Clock::now() < deadline) {
            auto left = ceil<milliseconds>(deadline-Clock::now());
            if (expires) {
                const auto budget = expires-now();
                if (budget<=0) return Status::Timeout;
                left = std::min(left,ceil<milliseconds>(microseconds(budget)));
            }
            const auto decision = poll_until ? now() : 0;
            const bool polling = decision<poll_until;
            if (audit && poll_until) {
                auto& stamp = polling ? audit->load_first_poll : audit->load_fallback;
                if (!stamp) stamp = decision;
            }
            auto status = channel.receive(peer,m,polling ? milliseconds(0) : left);
            if (polling && status==Status::Timeout) {
                detail::pause_worker();
                continue;
            }
            if (status != Status::Ok) return status;
            status = inbox.accept(m);
            if (status == Status::Duplicate) continue;
            if (status != Status::Ok) return status;
            if (m.kind==Kind::Renew && kind==Kind::Stop) {
                status = extend(m);
                if (status!=Status::Ok) return status;
                continue;
            }
            if (expires && now()>=expires) return Status::Timeout;
            if (m.volume!=(kind<=Kind::Activate ? volume : 0)) return Status::Stale;
            if (volume && kind==Kind::Activate && m.kind==kind) return extend(m);
            return m.kind == kind ? Status::Ok : Status::Invalid;
        }
        return Status::Timeout;
    }
    // Bound control work even if a peer keeps replaying control frames.
    Status check_control() {
        for (unsigned i=0; i<8; ++i) {
            if (expires && now()>=expires) return Status::Timeout;
            pollfd fd{channel.fd(),POLLIN,0};
            const auto rc = ::poll(&fd,1,0);
            if (!rc) return Status::Ok;
            if (rc<0 || (fd.revents&(POLLERR|POLLHUP|POLLNVAL))) return Status::Lost;
            Message m{};
            auto status = channel.receive(peer,m,milliseconds(0));
            if (status!=Status::Ok) return status;
            status = inbox.accept(m);
            if (status==Status::Duplicate) continue;
            if (status==Status::Ok && m.kind==Kind::Renew) {
                status = extend(m);
                if (status!=Status::Ok) return status;
                continue;
            }
            return status==Status::Ok ? Status::Invalid : status;
        }
        return Status::Full;
    }
};

Progress progress(const CpuRecord& r,bool audit_bindings) {
    Progress p{r.task,r.lane,r.sequence,r.planned,r.started,r.finished,r.outcome,{}};
    if (r.issue) p.issue = r.issue->code;
    if (audit_bindings && p.issue==Error::MissingInput)
        p.missing_port = r.issue->detail;
    if (r.snapshot) {
        p.inputs.reserve(r.snapshot->inputs.size());
        for (const auto& input : r.snapshot->inputs)
            p.inputs.emplace_back(input.port,input.producer);
    }
    return p;
}

struct Peer {
    Link link;
    DomainReport& report;
    detail::ReceiptState receipts;
    Inbox timing_inbox;
    Time deadline = 0;
    bool audit_sends = false;

    Status apply(const Message& m,Time activation) {
        const auto received = now();
        if (m.sent_at>received) return Status::Invalid;
        if (!report.ready) {
            if (m.volume!=link.volume) return Status::Stale;
            if (m.kind==Kind::Register && link.seq==0) {
                report.registered_us = m.sent_at;
                report.register_received_us = received;
                if (audit_sends) report.register_cpu = sched_getcpu();
                return link.send(Kind::Load,0,{},0,false,&report.load_sending_us);
            }
            if (m.kind!=Kind::Ready || link.seq!=1) return Status::Invalid;
            report.ready_sent_us = m.sent_at;
            report.ready_received_us = received;
            report.ready = true;
            return Status::Ok;
        }
        if (m.kind==Kind::Stopped && !report.drained) return Status::Invalid;
        if (m.progress && !receipts.matches_timing(*m.progress,report)) return Status::Invalid;
        auto status = receipts.apply(m,activation,report);
        if (status!=Status::Ok) return status;
        if (m.kind==Kind::Drained) {
            report.drained_received_us = received;
            return link.send(Kind::Stop,0,{},0,false,&report.stop_sending_us);
        }
        if (m.kind==Kind::Stopped) {
            report.stopped_sent_us = m.sent_at;
            report.stopped_received_us = received;
            if (audit_sends) report.stopped_cpu = sched_getcpu();
        }
        if (m.kind==Kind::Progress) report.delivery_us.push_back(now()-m.sent_at);
        return Status::Ok;
    }
};

Status supervise(std::vector<Peer>& peers,RuntimeReport& result,milliseconds timeout,
                 milliseconds lead,detail::DurableFile* manifest,const StartupGate* gate,
                 detail::PermitWriter& permit,const TimingObserver& timing,Time target,
                 const ActivationGuard& before_activate,Time stop_poll_us,Time ready_poll_us,
                 detail::LoadNotices loads,detail::RegisterPolling policy,const detail::ThreadQueue* queue) {
    const Time budget = duration_cast<microseconds>(timeout).count();
    const Time advance = duration_cast<microseconds>(lead).count();
    std::vector<pollfd> wait;
    for (auto& p : peers) {
        p.deadline = now()+budget;
        wait.push_back({p.link.channel.fd(),POLLIN,0});
    }
    if (gate) wait.push_back({gate->channel.fd(),POLLIN,0});
    detail::Monitor monitor;
    auto fault = [&](Status status,SupervisionFault cause,std::uint64_t domain=0) {
        permit.close();
        result.fault = cause;
        result.failed_domain = domain;
        return status;
    };
    auto renew = [&]() -> Status {
        const auto previous = monitor.expires;
        auto status = monitor.accept(*gate,milliseconds(0));
        if (status!=Status::Ok) return fault(status,SupervisionFault::Supervisor);
        const auto profile = detail::inspect_volume(manifest->directory_fd());
        result.storage = profile.status;
        if (profile.status!=StorageStatus::Ok || profile.volume!=gate->policy.witness.volume) {
            if (profile.status==StorageStatus::Ok) result.storage = StorageStatus::Changed;
            return fault(Status::Lost,SupervisionFault::Storage);
        }
        if (!detail::supervisor_connected(*gate)) return fault(Status::Lost,SupervisionFault::Supervisor);
        // A slow volume check must not bridge a gap in supervision or
        // renew healthy peers after another worker has already timed out.
        const auto checked = now();
        if (checked>=previous) return fault(Status::Timeout,SupervisionFault::Supervisor);
        for (const auto& p : peers)
            if (!p.report.stopped && checked>=p.deadline)
                return fault(Status::Timeout,SupervisionFault::ProgressTimeout,p.report.slice.local.domain);
        for (auto& p : peers) {
            if (p.report.drained) continue;
            status = p.link.send(Kind::Renew,0,{},monitor.expires);
            if (status!=Status::Ok) return fault(status,SupervisionFault::Worker,p.report.slice.local.domain);
        }
        ++result.renewals;
        return Status::Ok;
    };
    const bool audit = !peers.empty() && peers.front().audit_sends;
    std::uint64_t batch = 0;
    std::optional<ActivityObservation> waiting,processing;
    OpeningTrace::Operation observed_wait;
    Time observed_queue = -1;
    std::size_t registered = 0, ready = 0, stopped = 0;
    // One interval for all registration polls, including handling earlier
    // messages and sending Load. No duplicate or EINTR can restart it.
    auto& registration = result.register_poll;
    registration.after_first = policy.after_first;
    auto start_registration = [&](Time at) {
        if (at>INT64_MAX-policy.budget_us) return false;
        registration.begin_us = at;
        registration.until_us = at+policy.budget_us;
        return true;
    };
    if (policy.budget_us && !policy.after_first && !start_registration(now()))
        return fault(Status::Invalid,SupervisionFault::Worker);
    auto& startup = result.ready_poll;
    startup.after_load = loads.cells!=nullptr;
    bool loaded = !startup.after_load;
    while (stopped < peers.size()) {
        const auto at = now();
        Time deadline = INT64_MAX;
        for (const auto& p : peers) {
            if (p.report.stopped) continue;
            if (at>=p.deadline)
                return fault(Status::Timeout,SupervisionFault::ProgressTimeout,p.report.slice.local.domain);
            deadline = std::min(deadline,p.deadline);
        }
        if (result.activation && !permit.update(result.activation,monitor.expires ?
                std::min(deadline,monitor.expires) : deadline))
            return fault(Status::Timeout,gate ? SupervisionFault::Supervisor : SupervisionFault::ProgressTimeout);
        if (monitor.expires) {
            if (at>=monitor.expires) return fault(Status::Timeout,SupervisionFault::Supervisor);
            if (at>=monitor.next()) {
                const auto status = monitor.send(*gate);
                if (status!=Status::Ok) return fault(status,SupervisionFault::Supervisor);
            }
            deadline = std::min(deadline,monitor.next());
        }
        // Until all workers have run after Load, leave the dispatcher
        // asleep on the original fds. A hint alone cannot wake poll.
        if (!loaded && at<startup.until_us && !result.activation)
            loaded = loads.complete(peers.front().link.slice.run.version);
        const auto checking = now();
        const auto left = ceil<milliseconds>(microseconds(deadline-checking)).count();
        if (left<=0) continue;
        auto& tail = result.stop_poll;
        const bool polling_stop = tail.domain && checking<tail.until_us;
        const bool polling_ready = loaded && !result.activation && checking<startup.until_us;
        const bool polling_register = registered<peers.size() && checking<registration.until_us;
        const bool polling = polling_register || polling_stop || polling_ready;
        if (polling_register) ++registration.attempts;
        if (polling_stop) ++tail.attempts;
        if (polling_ready) {
            if (!startup.attempts) startup.first_attempt_us = checking;
            ++startup.attempts;
        }
        const bool opening = audit && !result.activation;
        if (opening) waiting.emplace();
        const auto queued = opening && !polling && queue ? queue->sample() : -1;
        const int n = ::poll(wait.data(),wait.size(),polling ? 0 : static_cast<int>(left));
        if (n < 0 && errno == EINTR) continue;
        if (n < 0) return fault(Status::Lost,SupervisionFault::Worker);
        if (!n) {
            if (polling) detail::pause_worker();
            continue;
        }
        if (opening) {
            observed_queue = queued>=0 ? queue->delta(queued) : -1;
            observed_wait = waiting->read();
            processing.emplace();
            ++batch;
        }
        // Supervision wins ties with progress. No worker or monitor traffic
        // can extend another worker's deadline.
        if (gate && wait.back().revents) {
            if (!monitor.expires || (wait.back().revents&(POLLHUP|POLLERR|POLLNVAL)))
                return fault(Status::Lost,SupervisionFault::Supervisor);
            const auto status = renew();
            if (status!=Status::Ok) return status;
        }
        for (std::size_t i=0; i<peers.size(); ++i) {
            if (!wait[i].revents) continue;
            auto& p = peers[i];
            const auto domain = p.report.slice.local.domain;
            if (monitor.expires && now()>=monitor.expires)
                return fault(Status::Timeout,SupervisionFault::Supervisor);
            if (now()>=p.deadline) return fault(Status::Timeout,SupervisionFault::ProgressTimeout,domain);
            Message m{};
            const auto receiving = opening ? now() : 0;
            auto status = p.link.channel.receive(p.link.peer,m,milliseconds(0));
            if (status!=Status::Ok) return fault(status,SupervisionFault::Worker,domain);
            if (m.kind==Kind::Timing) {
                // Diagnostics cannot renew a lease, reset a progress timeout,
                // advance a receipt sequence or stand in for completion.
                status = p.timing_inbox.accept(m);
                if (status==Status::Ok)
                    status = m.sent_at>now() ? Status::Invalid :
                             p.receipts.observe(m,result.activation,p.report);
                if (status==Status::Duplicate) continue;
                if (status!=Status::Ok) return fault(status,SupervisionFault::Worker,domain);
                const bool stop = m.timing->action==TimeoutAction::Stop;
                if (stop) permit.close();
                if (timing) timing(p.report.slice,*m.timing);
                if (stop) return fault(Status::Timeout,SupervisionFault::TimingStop,domain);
                continue;
            }
            status = p.link.inbox.accept(m);
            if (status==Status::Duplicate) continue;
            if (status!=Status::Ok) return fault(status,SupervisionFault::Worker,domain);
            if (opening && (m.kind==Kind::Register || m.kind==Kind::Ready)) {
                auto& point = m.kind==Kind::Register ? p.report.registration : p.report.readiness;
                point = {batch,polling,observed_wait,processing->read(),receiving,observed_queue};
            }
            status = p.apply(m,result.activation);
            if (status!=Status::Ok && status!=Status::Duplicate)
                return fault(status,SupervisionFault::Worker,domain);
            p.report.confirmed = m.seq;
            if (status==Status::Duplicate) continue;
            p.deadline = now()+budget;
            // Charge the last Load send, preemption and every retry to one
            // interval. Duplicate messages never reach this point. The poll
            // mode cannot replace or extend a peer's progress deadline.
            if (m.kind==Kind::Register) {
                // The triggering batch was already selected by a blocking poll.
                // Charge its Load send and any remaining peers to the same budget.
                if (!registered && policy.after_first && !start_registration(p.report.register_received_us))
                    return fault(Status::Invalid,SupervisionFault::Worker,domain);
                if (polling_register) ++registration.received;
                if (++registered==peers.size() && ready_poll_us &&
                    p.report.register_received_us<=INT64_MAX-ready_poll_us)
                    startup.until_us = p.report.register_received_us+ready_poll_us;
            }
            if (polling_ready && m.kind==Kind::Ready) ++startup.received;
            if (m.kind == Kind::Ready && ++ready == peers.size()) {
                if (gate) {
                    status = detail::qualify_storage(*gate,*manifest,result);
                    if (status!=Status::Ok) return fault(status,SupervisionFault::Storage);
                    result.startup = StartupStage::Supervisor;
                    Time earliest = p.deadline;
                    for (const auto& worker : peers) earliest = std::min(earliest,worker.deadline);
                    const auto remaining = ceil<milliseconds>(microseconds(earliest-now()-advance));
                    if (remaining.count()<=0) return fault(Status::Timeout,SupervisionFault::ProgressTimeout);
                    status = detail::request_startup(*gate,remaining,&monitor);
                    if (status!=Status::Ok) return fault(status,SupervisionFault::Supervisor);
                    if (now()+advance>=monitor.expires || now()+advance>=earliest)
                        return fault(Status::Timeout,SupervisionFault::Supervisor);
                }
                result.activation = target ? target : now()+advance;
                if (target && (target<=now()-budget || target>now()+budget))
                    return fault(Status::Timeout,SupervisionFault::ProgressTimeout);
                if (manifest && !manifest->save(detail::deployment(result)))
                    return fault(Status::Lost,SupervisionFault::Storage);
                bool recovery = false;
                if (before_activate) {
                    const auto decision = before_activate(result.activation);
                    if (decision!=ActivationDecision::Continue && decision!=ActivationDecision::Recover)
                        return fault(Status::Lost,SupervisionFault::Supervisor);
                    recovery = decision==ActivationDecision::Recover;
                    for (auto& peer : peers) peer.receipts.import_history();
                    for (const auto& peer : peers)
                        if (now()>=peer.deadline)
                            return fault(Status::Timeout,SupervisionFault::ProgressTimeout);
                }
                if (gate && !detail::supervisor_connected(*gate))
                    return fault(Status::Lost,SupervisionFault::Supervisor);
                if (!target && now()>=result.activation) return fault(Status::Timeout,SupervisionFault::Storage);
                if (gate) result.startup = StartupStage::Admitted;
                for (auto& target : peers) {
                    // Reuse the exact clock reading enforcing the original
                    // deadline. A failed first grant also has a reading.
                    auto& stamp = target.report.activate_sending_us;
                    status = target.link.send(Kind::Activate,result.activation,{},monitor.expires,recovery,&stamp);
                    if (recovery) {
                        target.report.recovery_check_us = stamp;
                        if (!result.first_recovery_check_us) result.first_recovery_check_us = stamp;
                    }
                    if (recovery && status==Status::Timeout)
                        return fault(status,SupervisionFault::ActivationElapsed,target.report.slice.local.domain);
                    if (status!=Status::Ok)
                        return fault(status,SupervisionFault::Worker,target.report.slice.local.domain);
                }
            }
            // Arm at most once, after authenticating the last outstanding
            // drain and sending Stop. Count send time against the budget.
            if (stop_poll_us && m.kind==Kind::Drained && stopped+1==peers.size() &&
                !tail.domain && p.report.drained_received_us<=INT64_MAX-stop_poll_us) {
                tail.domain = domain;
                tail.until_us = p.report.drained_received_us+stop_poll_us;
            }
            if (p.report.stopped) {
                if (polling_stop && domain==tail.domain) tail.received = true;
                wait[i].fd = -1;
                ++stopped;
            }
        }
    }
    permit.close();
    if (gate) {
        const auto status = monitor.finish(*gate);
        if (status!=Status::Ok) return fault(status,SupervisionFault::Supervisor);
    }
    return Status::Ok;
}
}  // namespace

namespace detail {
// Peer links and receipt indices borrow from the same immovable object.
// Empty ledgers can be built off the handoff path, never reused or retargeted.
struct MasterWindow {
    RunId run;
    pid_t owner = getpid();
    std::vector<CpuDomain> domains;
    RuntimeReport result;
    std::set<pid_t> pids;
    std::vector<Peer> peers;
    bool prepared = false;
    Time stop_poll_us = 0, ready_poll_us = 0;
    RegisterPolling registration;
    LoadNotices loads;
    const ThreadQueue* queue = nullptr;
    struct Publication {
        const CpuExchange& exchange;
        const std::string& id;
        const DomainReport& source;
        Time sampled;
    };
    std::vector<Publication> publications;

    MasterWindow(RunId id,std::vector<CpuDomain> ds) : run(id),domains(std::move(ds)) {}
    MasterWindow(const MasterWindow&) = delete;
    bool inspect(bool rolling,bool guarded,bool allow_remote);
};

bool MasterWindow::inspect(bool rolling,bool guarded,bool allow_remote) {
    struct Producer {
        const DomainReport& report;
        const Slot& slot;
        Stamp stamp;
    };
    std::map<std::string_view,Producer> tasks;
    std::set<std::string> lanes;
    std::vector<Stamp> stamps;
    peers.reserve(domains.size());
    for (const auto& d : domains) {
        if (((guarded || rolling) && !d.exchange) || !d.owner.valid() || d.pid <= 0 || !pids.insert(d.pid).second ||
            d.channel.fd() < 0 || result.domains.count(d.owner.domain) ||
            validate_stamps(d.graph,d.plan,stamps) || d.plan.boundary().at != domains.front().plan.boundary().at)
            return false;
        auto& report = result.domains[d.owner.domain];
        report.slice = {run,d.owner,fingerprint(d.plan)};
        std::set<std::string> local;
        std::size_t index = 0;
        for (const auto& slot : d.plan.slots()) {
            if (!detail::receipt_size(report.slice,slot)) return false;
            if (!tasks.emplace(slot.task.id,Producer{report,slot,stamps[index++]}).second ||
                lanes.count(slot.task.lane)) return false;
            local.insert(slot.task.lane);
        }
        lanes.insert(local.begin(),local.end());
        if (d.exchange && d.plan.boundary().at && !rolling) return false;
        if (!d.plan.boundary().remote.empty() &&
            (!d.exchange || !allow_remote)) return false;
        peers.push_back({Link(d.channel,d.pid,report.slice),report,
                         detail::ReceiptState(d.plan,d.exchange,prepared || guarded),
                         Inbox(report.slice)});
    }
    // Resolve after all slices are indexed. Compare planned metadata only:
    // no live publication may be read by the successor's planner.
    for (const auto& d : domains) for (const auto& [id,expected] : d.plan.boundary().remote) {
        const auto found = tasks.find(id);
        if (found==tasks.end()) return false;
        const auto& source = found->second;
        if (source.report.slice.local.domain==d.owner.domain ||
            source.slot.task.output_type!=expected.type || source.slot.finish!=expected.finish ||
            source.stamp.sampled!=expected.stamp.sampled ||
            source.stamp.clock_epoch!=expected.stamp.clock_epoch ||
            source.stamp.calibration!=expected.stamp.calibration) return false;
        publications.push_back({*d.exchange,id,source.report,source.stamp.sampled});
    }
    return true;
}

ThreadQueue::ThreadQueue() : fd_(::open("/proc/thread-self/schedstat",O_RDONLY|O_CLOEXEC)) {}
ThreadQueue::~ThreadQueue() { if (fd_>=0) ::close(fd_); }

Time ThreadQueue::sample() const {
    if (fd_<0) return -1;
    char line[128];
    const auto n = ::pread(fd_,line,sizeof(line),0);
    if (n<=0) return -1;
    const auto end = line+n;
    Time runtime = 0, queued = 0;
    auto first = std::from_chars(line,end,runtime);
    if (first.ec!=std::errc{} || first.ptr==end || *first.ptr!=' ' || runtime<0) return -1;
    auto second = std::from_chars(first.ptr+1,end,queued);
    if (second.ec!=std::errc{} || second.ptr==end || *second.ptr!=' ' || queued<0) return -1;
    return queued;
}

StreamMaster::StreamMaster() = default;
StreamMaster::~StreamMaster() = default;

bool StreamMaster::prepare(RunId run,std::vector<CpuDomain> domains) {
    if (pending || drained || !run.valid() || domains.empty()) return false;
    const auto at = domains.front().plan.boundary().at;
    if (at<0) return false;
    auto next = std::make_unique<MasterWindow>(run,std::move(domains));
    next->prepared = true;
    if (!next->inspect(at>0,true,true)) return false;
    pending = std::move(next);
    return true;
}

RuntimeReport StreamMaster::start(RunId run,Time boundary,Time origin,milliseconds timeout,
                                  milliseconds lead,const ActivationGuard& guard,Time stop_poll_us,bool audit_sends,
                                  Time ready_poll_us,LoadNotices loads,RegisterPolling registration,
                                  const ThreadQueue* queue) {
    auto window = std::move(pending);
    if (!window || !(window->run==run) || window->domains.front().plan.boundary().at!=boundary ||
        origin<0 || bool(origin)!=bool(boundary) || window->owner!=getpid()) return {};
    if (stop_poll_us<0 || stop_poll_us>1000 || ready_poll_us<0 || ready_poll_us>1000) return {};
    if (loads.cells ? (!ready_poll_us || loads.count!=window->peers.size()) : loads.count!=0)
        return {};
    if (registration.budget_us<0 || registration.budget_us>1000 ||
        (registration.after_first && !registration.budget_us)) return {};
    window->queue = queue;
    window->registration = registration;
    window->loads = loads;
    window->ready_poll_us = ready_poll_us;
    window->stop_poll_us = stop_poll_us;
    if (audit_sends) for (auto& peer : window->peers) peer.audit_sends = true;
    auto result = RuntimeMaster(run).execute(*window,timeout,lead,{},{},origin,guard);
    if (result.status==Status::Ok) {
        // Only retain inert plan/ledger storage. Do not extend any channel
        // lifetime past supervision or keep a grant alive during reclamation.
        for (auto& d : window->domains) d.channel.close();
        drained = std::move(window);
    }
    return result;
}
}  // namespace detail

RuntimeReport RuntimeMaster::run(std::vector<CpuDomain> domains,milliseconds timeout,
                                 milliseconds lead,const std::string& activation_directory,
                                 TimingObserver timing,Time rolling_origin,
                                 const ActivationGuard& before_activate) {
    detail::MasterWindow window(run_,std::move(domains));
    return execute(window,timeout,lead,activation_directory,std::move(timing),rolling_origin,before_activate);
}

RuntimeReport RuntimeMaster::execute(detail::MasterWindow& window,milliseconds timeout,
                                     milliseconds lead,const std::string& activation_directory,
                                     TimingObserver timing,Time rolling_origin,
                                     const ActivationGuard& before_activate) {
    auto& result = window.result;
    auto& domains = window.domains;
    auto& peers = window.peers;
    const auto& pids = window.pids;
    if (gate_) result.startup = StartupStage::Policy;
    if (used_ || !permit_ || permit_->owner_!=getpid()) return std::move(result);
    used_ = true;
    detail::PermitWriter permit(*permit_);
    // Consume the private channel on every outcome, including policy denial.
    auto gate = std::move(gate_);
    if (before_activate && (gate || !activation_directory.empty() || permit_->watch_)) return std::move(result);
    if (!run_.valid() || domains.empty() || timeout.count() > INT_MAX ||
        lead.count() <= 0 || timeout <= lead) return std::move(result);
    Time target = 0;
    if (rolling_origin) {
        const auto boundary = domains.front().plan.boundary().at;
        if (rolling_origin<0 || boundary<=0 || rolling_origin>INT64_MAX-boundary ||
            gate || !activation_directory.empty() || permit_->watch_) return std::move(result);
        target = rolling_origin+boundary;
    }
    if (window.prepared) {
        if (bool(target)!=bool(domains.front().plan.boundary().at) ||
            !(window.run==run_) || window.owner!=getpid()) return std::move(result);
        if (!before_activate) for (auto& p : peers) p.receipts.import_history();
    } else if (!window.inspect(bool(target),bool(before_activate),!gate && activation_directory.empty()))
        return std::move(result);
    if (!window.prepared) result.inspected_us = now();
    if (gate) {
        const auto& policy = gate->policy;
        if (activation_directory.empty() || gate->trial_directory.empty() ||
            gate->supervisor<=0 || gate->supervisor==getpid() || pids.count(gate->supervisor) ||
            gate->channel.fd()<0 || policy.slices.size()!=peers.size() ||
            detail::startup_scope(policy).empty()) return std::move(result);
        for (const auto& slice : policy.slices) {
            const auto found = result.domains.find(slice.local.domain);
            if (found==result.domains.end() || !(found->second.slice==slice)) {
                result.status = Status::Stale;
                return std::move(result);
            }
        }
        // An undersized storage trial cannot qualify the largest atomic
        // replacement the admitted slices may need, including shutdown.
        if (detail::deployment(result).bytes.size()>policy.witness.bytes) {
            result.status = Status::Full;
            return std::move(result);
        }
        for (std::size_t i=0; i<peers.size(); ++i) {
            const auto status = detail::journal_capacity(peers[i].link.slice,domains[i].plan,
                                                        policy.witness.bytes);
            if (status!=Status::Ok) { result.status = status; return std::move(result); }
            peers[i].link.volume = policy.witness.volume;
        }
        result.startup = StartupStage::Storage;
    }
    std::unique_ptr<detail::DurableFile> manifest;
    if (!activation_directory.empty()) {
        manifest = detail::DurableFile::open(activation_directory,true);
        if (!manifest) { result.status = Status::Lost; return std::move(result); }
    }
    if (gate) {
        result.status = detail::qualify_storage(*gate,*manifest,result);
        if (result.status!=Status::Ok) return std::move(result);
        result.startup = StartupStage::Workers;
    }
    result.status = supervise(peers,result,timeout,lead,manifest.get(),gate ? &*gate : nullptr,
                              permit,timing,target,before_activate,window.stop_poll_us,window.ready_poll_us,
                              window.loads,window.registration,window.queue);
    // Peers can report out of order. A published slot must ultimately match
    // the producer's own successful receipt before the run can be accepted.
    if (result.status==Status::Ok) for (const auto& binding : window.publications) {
        const auto at = binding.exchange.published(binding.id);
        const auto& records = binding.source.records;
        const auto it = records.find(binding.id);
        if (it==records.end() || bool(at)!=(it->second.outcome==CpuOutcome::Completed) ||
            (at && (!it->second.finished || *at<*it->second.finished || *at<binding.sampled))) {
            result.status = Status::Conflict;
            return std::move(result);
        }
    }
    return std::move(result);
}

static LocalReport serve_local(Channel channel,pid_t master,const ipc::Slice& slice,
                               LocalScheduler& local,CpuExchange* exchange,milliseconds timeout,
                               const std::string& receipt_directory,std::optional<std::uint64_t> required_volume,
                               milliseconds max_lease,detail::CpuRotation* rotation,bool prepared) {
    if (timeout.count() <= 0 || timeout.count() > INT_MAX) return {Status::Invalid,{}};
    if (required_volume && (!*required_volume || receipt_directory.empty() || max_lease.count()<=0 ||
        max_lease.count()>INT_MAX)) return {Status::Invalid,{}};
    const auto& plan = detail::WindowTeam::plan(local);
    Link link(channel,master,slice);
    std::optional<detail::ReceiptJournal> journal;
    if (!receipt_directory.empty()) {
        auto provisioned = journal.emplace().provision(receipt_directory,link.slice,plan);
        if (provisioned!=Status::Ok) return {provisioned,{}};
        if (required_volume) {
            const auto checked = journal->check_volume(*required_volume);
            if (checked!=Status::Ok) return {checked,{}};
            link.volume = *required_volume;
            link.max_lease = duration_cast<microseconds>(max_lease).count();
        }
    } else if (!prepared) {
        for (const auto& slot : plan.slots())
            if (!detail::receipt_size(link.slice,slot)) return {Status::Invalid,{}};
    }
    Message m{};
    Time registered = 0;
    auto* opening = rotation ? rotation->polling.opening : nullptr;
    Status status;
    if (opening) {
        observe_operation(rotation->preparation.registration,[&] {
            status = link.send(Kind::Register,0,{},0,false,&registered);
            rotation->preparation.register_sent = now();
        },rotation->queue);
    } else status = link.send(Kind::Register,0,{},0,false,&registered);
    if (status == Status::Ok && !rotation) status = link.expect(Kind::Load,m,timeout);
    if (status != Status::Ok) return {status,{}};
    Time activation = 0, load_received = 0, activate_received = 0;
    const auto boundary = plan.boundary().at;
    if (exchange && (!receipt_directory.empty() || (boundary && !rotation))) return {Status::Invalid,{}};
    if (rotation && (!exchange || bool(rotation->origin)!=bool(boundary) ||
        rotation->origin>INT64_MAX-boundary)) return {Status::Invalid,{}};
    auto* trace_ready = opening && rotation->queue ? &rotation->preparation : nullptr;
    std::optional<ActivityObservation> setup;
    Time setup_queue = -1;
    CpuHooks hooks;
    hooks.arm = [&]() -> std::optional<Clock::time_point> {
        if (trace_ready) {
            const auto delta = rotation->queue->delta(setup_queue);
            trace_ready->setup = setup->read();
            trace_ready->setup.queue_ns = delta;
        }
        if (required_volume && (status=journal->check_volume(*required_volume))!=Status::Ok)
            return {};
        if (trace_ready) {
            observe_operation(trace_ready->ready,[&] {
                status = link.send(Kind::Ready);
                trace_ready->ready_returned = now();
            },rotation->queue);
        } else status = link.send(Kind::Ready);
        // Flush the post-Ready notifications even on send failure.
        // First-dispatch assignments remain private to the scheduler.
        if (trace_ready) {
            observe_operation(trace_ready->notification,[&] {
                if (rotation->team.notifications_pending()) rotation->team.notify_pending();
            },rotation->queue);
        } else if (rotation && rotation->team.notifications_pending()) rotation->team.notify_pending();
        if (status==Status::Ok && rotation && rotation->restore) {
            auto restore = std::exchange(rotation->restore,{});
            if (!restore()) return {};
            detail::WindowTeam::import_history(local);
        }
        if (status != Status::Ok) return {};
        if (trace_ready) {
            observe_operation(trace_ready->activate_wait,[&] {
                trace_ready->activate_waiting = now();
                status = link.expect(Kind::Activate,m,timeout);
                trace_ready->activate_returned = now();
            },rotation->queue);
        } else status = link.expect(Kind::Activate,m,timeout);
        if (status != Status::Ok) return {};
        // Validate at the original check point, including all sampling.
        const auto at = now();
        if (opening) activate_received = at;
        // Subsequent CPU windows must match the established epoch exactly.
        // A late Ready consumes the original slots. It cannot shift a deadline.
        const bool next = rotation && rotation->origin;
        const auto budget = duration_cast<microseconds>(timeout).count();
        if ((next && (m.activate_at!=rotation->origin+boundary || m.activate_at<=at-budget)) ||
            (!next && m.activate_at<=at) || m.activate_at-at>budget) {
            status = Status::Invalid;
            return {};
        }
        if (required_volume && (status=journal->check_volume(*required_volume))!=Status::Ok)
            return {};
        if (journal && !journal->activate(link.slice,m.activate_at)) {
            status = Status::Lost;
            return {};
        }
        if (!next && now()>=m.activate_at) {
            status = Status::Timeout;
            return {};
        }
        activation = m.activate_at-boundary;
        if (rotation) rotation->origin = activation;
        return Clock::time_point(microseconds(m.activate_at));
    };
    // Continue journaling completions and cancellations after channel loss.
    // Failed storage stops the stream permanently at its last intact prefix.
    hooks.supervise = [&]() -> std::optional<Clock::time_point> {
        const auto previous = link.expires;
        auto* check = rotation ? rotation->control_check : nullptr;
        if (check) check->first = now()-activation;
        if (status==Status::Ok) status = link.check_control();
        if (check) check->second = now()-activation;
        if (status==Status::Ok && previous!=link.expires)
            status = journal->check_volume(link.volume);
        if (status!=Status::Ok) return {};
        return link.expires ? Clock::time_point(microseconds(link.expires)) : Clock::time_point::max();
    };
    bool failed = false;
    auto notify = [&](Kind kind,std::optional<Progress> p = {}) {
        if (!journal) {
            if (status==Status::Ok) status = link.send(kind,0,std::move(p));
            return;
        }
        if (failed) return;
        auto packet = encode({link.slice,kind,link.seq+1,now(),0,std::move(p)});
        if (!journal->append(packet)) {
            failed = true;
            status = Status::Lost;
            return;
        }
        ++link.seq;
        if (status==Status::Ok) status = channel.send_packet(packet);
    };
    std::uint64_t timing_seq = 0;
    hooks.timing = [&](const TimingEvent& e) {
        if (status!=Status::Ok) return;
        Message alert{link.slice,Kind::Timing,++timing_seq,now()};
        alert.timing = e;
        status = channel.send(alert);
        // Signal loss even if the offending callback never returns. The
        // dispatcher still drains and journals already accepted work.
        if (status!=Status::Ok) channel.close();
    };
    hooks.terminal = [&](const CpuRecord& r) {
        if (exchange && status==Status::Ok && !exchange->publish(r,activation)) {
            status = Status::Invalid;
            channel.close();
            return false;
        }
        notify(Kind::Progress,progress(r,rotation && rotation->audit_bindings));
        return status == Status::Ok;
    };
    if (rotation) {
        // Overlap local validation and storage allocation with Master validation.
        // No pool reads, worker submissions or Ready until Load is authenticated.
        if (!prepared) {
            if (auto issue = detail::WindowTeam::prepare(local,hooks,rotation->polling))
                return {Status::Invalid,Result<CpuReport>(*issue)};
        }
        // Charge send time and retries to one non-renewable polling interval.
        const auto budget = prepared && boundary && !rotation->restore ? rotation->load_poll_us : 0;
        const auto until = budget>0 && budget<=1000 && registered<=INT64_MAX-budget ? registered+budget : 0;
        auto load = [&] {
            if (opening) rotation->preparation.load_waiting = now();
            if (trace_ready && until) trace_ready->load_budget_us = budget;
            status = link.expect(Kind::Load,m,timeout,until,trace_ready);
            if (opening && status==Status::Ok) load_received = now();
        };
        if (opening && rotation->queue)
            observe_operation(rotation->preparation.load,load,rotation->queue);
        else load();
        if (status!=Status::Ok) return {status,{}};
        if (rotation->load_notice)
            rotation->load_notice->version.store(slice.run.version,std::memory_order_release);
    }
    if (trace_ready) {
        setup.emplace();
        setup_queue = rotation->queue->sample();
    }
    auto execution = rotation ? rotation->team.run(local,hooks,{},trace_ready) : local.run(hooks);
    if (std::holds_alternative<Diagnostic>(execution)) {
        if (status==Status::Ok) status = Status::Invalid;
    } else {
        if (status==Status::Ok && std::get<CpuReport>(execution).supervision_stopped)
            status = Status::Timeout;
        if (opening) {
            opening->preparation = rotation->preparation;
            opening->prepare_received = rotation->prepare_received;
            opening->load_received = load_received;
            opening->activate_received = activate_received;
        }
        notify(Kind::Drained);
    }
    if (status == Status::Ok) status = link.expect(Kind::Stop,m,timeout);
    auto* trace = prepared && rotation ? rotation->stop_trace : nullptr;
    if (status==Status::Ok && trace) trace->received_us = now();
    if (status==Status::Ok && opening && prepared) {
        // The Master can consume the shared opening as soon as Stopped
        // is sent. Never write the shared cell on this side of Drained.
        observe_operation(rotation->last_stop,[&] { notify(Kind::Stopped); });
        observe_operation(rotation->last_close,[&] { channel.close(); });
        if (trace) {
            trace->returned_us = rotation->last_stop.end;
            trace->closed_us = rotation->last_close.end;
        }
    } else if (status==Status::Ok) {
        notify(Kind::Stopped);
        if (trace) {
            trace->returned_us = now();
            channel.close();
            trace->closed_us = now();
        }
    }
    return {status,std::move(execution)};
}

LocalReport serve_cpu(Channel channel,pid_t master,RunId run,Owner owner,Graph graph,
                      Plan plan,CpuProgram program,milliseconds timeout,const std::string& receipt_directory,
                      std::optional<std::uint64_t> required_volume,milliseconds max_lease,
                      detail::CpuRotation* rotation) {
    const ipc::Slice slice{run,owner,fingerprint(plan)};
    auto* exchange = program.exchange;
    LocalScheduler local(std::move(graph),std::move(plan),std::move(program));
    return serve_local(std::move(channel),master,slice,local,exchange,timeout,receipt_directory,
                       required_volume,max_lease,rotation,false);
}

std::optional<Diagnostic> detail::WorkerWindow::prepare(RunId run,Owner owner,Graph graph,Plan plan,
                                                         CpuProgram program,Rotation& polling) {
    if (local || drained || !run.valid() || !owner.valid() || !program.exchange)
        return Diagnostic{Error::InvalidProgram,{},"invalid worker preparation"};
    slice = {run,owner,fingerprint(plan)};
    for (const auto& slot : plan.slots())
        if (!receipt_size(slice,slot))
            return Diagnostic{Error::Capacity,slot.task.id,"worker receipt too large"};
    exchange = program.exchange;
    auto next = std::make_unique<LocalScheduler>(std::move(graph),std::move(plan),std::move(program));
    if (auto issue = WindowTeam::prepare_supervised(*next,polling)) return issue;
    process = getpid();
    local = std::move(next);
    return {};
}

LocalReport detail::WorkerWindow::serve(Channel channel,pid_t master,RunId run,Owner owner,
                                       Time boundary,milliseconds timeout,CpuRotation& rotation) {
    auto ready = std::move(local);
    if (!ready || process!=getpid() || !(run==slice.run) || !(owner==slice.local) ||
        boundary!=WindowTeam::plan(*ready).boundary().at) return {Status::Invalid,{}};
    auto report = serve_local(std::move(channel),master,slice,*ready,exchange,timeout,{},{},{},&rotation,true);
    // The link is already closed. A checkpoint-capable worker can keep the
    // drained storage until its snapshot reply, never across a new dispatch.
    if (report.status==Status::Ok) drained = std::move(ready);
    return report;
}
}  // namespace andormu::edge
