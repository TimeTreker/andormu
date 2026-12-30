#include "andormu/edge/stream_service.hpp"
#include "durable.hpp"
#include "image_lock.hpp"
#include <algorithm>
#include <cerrno>
#include <climits>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <dirent.h>
#include <set>
#include <string_view>
#include <sys/prctl.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>

namespace andormu::edge {
namespace {
using namespace std::chrono;
using ipc::wire::Reader;
using ipc::wire::Writer;

Diagnostic unavailable(const char* why) {
    return {Error::WorkerUnavailable,{},why};
}

// Reject oversized layouts before opening any service state.
bool admitted(const ProcessLayout& layout,const StreamServiceLimits& limits) {
    if (limits.pool_payload_bytes && layout.slots &&
        layout.slot_bytes>limits.pool_payload_bytes/layout.slots) return false;
    if (limits.workers) {
        std::set<std::string_view> workers;
        for (const auto& [lane,name] : layout.processes)
            if (workers.insert(name).second && workers.size()>limits.workers) return false;
    }
    return true;
}

// setrlimit does not revoke existing mappings or descriptors. Reject
// inherited state which already exceeds the requested envelope.
bool fits(int resource,rlim_t cap) {
    if (resource==RLIMIT_AS) {
        auto* stat = std::fopen("/proc/self/statm","r");
        if (!stat) return false;
        unsigned long long pages = 0;
        const bool ok = std::fscanf(stat,"%llu",&pages)==1;
        std::fclose(stat);
        const auto size = sysconf(_SC_PAGESIZE);
        return ok && size>0 && pages<=cap/static_cast<unsigned long long>(size);
    }
    auto* files = opendir("/proc/self/fd");
    if (!files) return false;
    bool ok = true;
    errno = 0;
    while (auto* entry = readdir(files)) {
        if (entry->d_name[0]=='.') continue;
        const auto fd = std::strtoull(entry->d_name,nullptr,10);
        if (fd!=static_cast<unsigned>(dirfd(files)) && fd>=cap) ok = false;
    }
    ok = ok && !errno;
    closedir(files);
    return ok;
}

bool constrain(int resource,std::uint64_t requested) {
    if (!requested) return true;
    rlimit current{};
    if (getrlimit(resource,&current)) return false;
    const auto cap = std::min<std::uint64_t>(current.rlim_cur,requested);
    if (!cap || cap==RLIM_INFINITY || !fits(resource,cap)) return false;
    const rlimit limit{static_cast<rlim_t>(cap),static_cast<rlim_t>(cap)};
    return !setrlimit(resource,&limit) && !getrlimit(resource,&current) &&
           current.rlim_cur==cap && current.rlim_max==cap;
}

// Do not fork from a multithreaded process or race a child exit handler.
bool dedicated() {
    struct sigaction action{};
    if (sigaction(SIGCHLD,nullptr,&action) || action.sa_handler!=SIG_DFL ||
        (action.sa_flags&SA_NOCLDWAIT)) return false;
    auto* threads = opendir("/proc/self/task");
    if (!threads) return false;
    std::size_t count = 0;
    errno = 0;
    while (auto* entry = readdir(threads))
        if (entry->d_name[0]!='.') ++count;
    const bool ok = !errno && count==1;
    closedir(threads);
    return ok;
}

// The Master cannot fork any workers until its parent has made it the
// leader of a private process group and sent the start packet.
class Group {
    pid_t pid;
    milliseconds grace;
    bool grouped = false;
public:
    Group(pid_t child,milliseconds limit) : pid(child),grace(limit) {}
    Group(const Group&) = delete;
    ~Group() { if (pid>0) finish(true); }
    bool start(ipc::Channel& channel) {
        grouped = setpgid(pid,pid)==0;
        return grouped && channel.send_packet({1})==ipc::Status::Ok;
    }
    Diagnostic cancel(const char* reason) {
        return unavailable(finish(true) ? reason : "stream group cleanup unconfirmed");
    }
    // Keep the leader waitable until the last group signal. Only reap
    // members of this group, including workers adopted by the subreaper.
    std::optional<int> finish(bool abort) {
        bool timed_out = false;
        const auto until = steady_clock::now()+grace;
        for (;;) {
            siginfo_t info{};
            if (waitid(P_PID,static_cast<id_t>(pid),&info,WEXITED|WNOWAIT|WNOHANG)) {
                if (errno==EINTR) continue;
                return {};
            }
            if (info.si_pid==pid || abort) break;
            if (steady_clock::now()>=until) {
                timed_out = true;
                break;
            }
            std::this_thread::sleep_for(100us);
        }
        // Retain the leader until the group signal, even if it already
        // exited. Workers may still hold the old lease on a failed start.
        if (kill(grouped ? -pid : pid,SIGKILL) && errno!=ESRCH) return {};
        const auto target = grouped ? -pid : pid;
        const auto deadline = steady_clock::now()+grace;
        std::optional<int> leader;
        for (;;) {
            int status = 0;
            const auto child = waitpid(target,&status,WNOHANG);
            if (child<0 && errno==ECHILD) break;
            if (child<0 && errno!=EINTR) return {};
            if (child>0 && child==pid) {
                leader = status;
                pid = 0; // no more signalling, even on cleanup failure
            }
            if (steady_clock::now()>=deadline) return {};
            if (child==0) std::this_thread::sleep_for(100us);
        }
        return timed_out ? std::nullopt : leader;
    }
};

enum class Notice : unsigned char { Commit=1, Complete, Failed, MasterLost };

bool send_error(ipc::Channel& channel,const Diagnostic& issue) {
    Writer w;
    w.put(static_cast<unsigned>(Notice::Failed),1);
    w.put(static_cast<unsigned>(issue.code));
    // An occurrence ID that fit a worker receipt might not fit alongside
    // a detailed diagnostic. Keep the error and never truncate an identity.
    const auto available = ipc::max_packet-w.bytes.size()-2*sizeof(std::uint64_t);
    if (issue.detail.size()>available) return false;
    const bool omit = issue.task.size()>available-issue.detail.size();
    auto blob = [&](const std::string& s) {
        w.blob(reinterpret_cast<const std::uint8_t*>(s.data()),s.size());
    };
    if (omit) {
        w.blob(nullptr,0);
        blob(issue.detail+" task_omitted=1");
    } else {
        blob(issue.task);
        blob(issue.detail);
    }
    return w.valid && channel.send_packet(w.bytes)==ipc::Status::Ok;
}

int master(ipc::Channel& channel,pid_t parent,const Dag& dag,const OperatorRegistry& registry,
           const ProcessLayout& layout,RunId run,Time windows,const PayloadCodec& codec,
           const StreamServiceOptions& options,milliseconds timeout) {
    ipc::Packet start;
    if (prctl(PR_SET_PDEATHSIG,SIGKILL) || getppid()!=parent ||
        channel.receive_packet(parent,start,timeout)!=ipc::Status::Ok ||
        start!=ipc::Packet{1} || getpgrp()!=getpid()) return 1;
    StreamHooks hooks;
    hooks.checkpoint = options.checkpoint;
    hooks.audit_dispatch = options.audit_dispatch;
    hooks.audit_locks = options.audit_dispatch;
    hooks.worker_image_lock_bytes = options.limits.image_lock_bytes;
    hooks.audit_worker_queue = options.audit_dispatch;
    hooks.stop = options.stop;
    hooks.retired = [&](Time index,const DeploymentReport& frame) {
        if (frame.runtime.domains.empty()) return false;
        const auto id = frame.runtime.domains.begin()->second.slice.run;
        std::uint64_t tasks = 0;
        for (const auto& [key,domain] : frame.runtime.domains) {
            if (!(domain.slice.run==id) || !domain.drained || !domain.stopped) return false;
            tasks += domain.records.size();
        }
        Writer w;
        w.put(static_cast<unsigned>(Notice::Commit),1);
        detail::put_run(w,id);
        w.time(index);
        w.time(frame.begin_us);
        w.time(frame.end_us);
        w.time(frame.runtime.activation);
        w.put(tasks);
        // A supervisor crash may only expose an observer-approved receipt
        // to the manager. Block the next intent until the relay has finished.
        if (options.guard && options.retired && !options.retired(index,frame)) return false;
        if (!w.valid || channel.send_packet(w.bytes)!=ipc::Status::Ok) return false;
        if (!options.guard) return !options.retired || options.retired(index,frame);
        ipc::Packet ack;
        return channel.receive_packet(parent,ack,options.progress_timeout)==ipc::Status::Ok &&
               ack==ipc::Packet{2};
    };
    Result<StreamReport> outcome = Diagnostic{Error::Capacity,{},"stream process limit unavailable"};
    if (constrain(RLIMIT_NOFILE,options.limits.open_files) &&
        constrain(RLIMIT_AS,options.limits.address_space_bytes)) {
        if (!detail::lock_startup_image(options.limits.image_lock_bytes))
            outcome = Diagnostic{Error::Capacity,{},"cannot lock stream startup image within limit"};
        else outcome = deploy_stream(dag,registry,layout,run,windows,codec,std::move(hooks),timeout);
    }
    if (const auto* issue = std::get_if<Diagnostic>(&outcome))
        return send_error(channel,*issue) ? 0 : 1;
    const auto& result = std::get<StreamReport>(outcome);
    if (result.tasks!=result.completed || result.events) return 1;
    Writer w;
    w.put(static_cast<unsigned>(Notice::Complete),1);
    w.time(result.windows);
    w.put(result.tasks);
    w.put(result.requested_stop,1);
    return w.valid && channel.send_packet(w.bytes)==ipc::Status::Ok ? 0 : 1;
}

// The private connection belongs to exactly one attempt. Validate sequence,
// logical boundaries and the steady origin before recording any progress.
struct Attempt {
    RunId first;
    Time windows, width, advance;
    const StreamCheckpoint& checkpoint;
    StreamServiceReport& total;
    Time committed = 0;
    std::uint64_t tasks = 0;
    bool complete = false;
    std::optional<Diagnostic> error{};

    bool accept(const ipc::Packet& packet) {
        Reader r{packet};
        const auto kind = static_cast<Notice>(r.get(1));
        if (kind==Notice::Failed) {
            const auto code = r.get();
            const auto task = r.blob(ipc::max_packet), detail = r.blob(ipc::max_packet);
            if (!r.done() || code>static_cast<unsigned>(Error::EndToEnd)) return false;
            error = Diagnostic{static_cast<Error>(code),{task.begin(),task.end()},{detail.begin(),detail.end()}};
            return true;
        }
        if (kind==Notice::Complete) {
            const auto n = r.time();
            const auto count = r.get(), stopped = r.get(1);
            if (!r.done() || n!=committed || count!=tasks || stopped>1 ||
                (!stopped && (!windows || committed!=windows))) return false;
            total.requested_stop = stopped;
            complete = true;
            return true;
        }
        if (kind!=Notice::Commit || (windows && committed>=windows) || total.windows==INT64_MAX ||
            static_cast<std::uint64_t>(committed)>UINT64_MAX-first.version) return false;
        auto expected = first;
        expected.version += static_cast<std::uint64_t>(committed);
        const auto id = detail::get_run(r);
        const auto index = r.time(), begin = r.time(), end = r.time(), at = r.time();
        const auto count = r.get();
        const auto& previous = total.last ? total.last : checkpoint.expected;
        if (!r.done() || !(expected==id) || begin!=(previous ? previous->next_begin_us : 0) ||
            index!=begin/width+(begin%width!=0) || index>=INT64_MAX/width ||
            end!=(index+1)*width-(committed+1==windows ? 0 : advance) ||
            at<=begin || (previous && previous->origin_us!=at-begin) ||
            !count || count>UINT64_MAX-total.tasks) return false;
        total.last = StreamRecoveryPoint{checkpoint.identity,id,at-begin,end,bool(checkpoint.reconcile)};
        ++committed;
        ++total.windows;
        tasks += count;
        total.tasks += count;
        return true;
    }
};

// The manager starts with no children. It can therefore prove that every
// adopted descendant has left without signalling a saved PID or PGID.
bool childless() {
    siginfo_t info{};
    return waitid(P_ALL,0,&info,WEXITED|WNOWAIT|WNOHANG)<0 && errno==ECHILD;
}

class SupervisedTree {
    pid_t leader;
    milliseconds grace;
public:
    SupervisedTree(pid_t pid,milliseconds timeout) : leader(pid),grace(timeout) {}
    SupervisedTree(const SupervisedTree&) = delete;
    ~SupervisedTree() { if (leader>0) finish(true); }

    std::optional<int> finish(bool cancel) {
        const auto until = steady_clock::now()+grace;
        std::optional<int> status;
        // The dedicated manager is the sole reaper. Once the leader has
        // been waited, it must never again be the target of a signal.
        if (cancel && leader>0 && kill(leader,SIGKILL) && errno!=ESRCH) return {};
        for (;;) {
            int code = 0;
            const auto pid = waitpid(-1,&code,WNOHANG);
            if (pid<0 && errno==ECHILD) {
                leader = 0;
                return status;
            }
            if (pid<0 && errno!=EINTR) return {};
            if (pid>0 && pid==leader) {
                leader = 0;
                status = code;
            }
            if (steady_clock::now()>=until) return {};
            if (!pid) std::this_thread::sleep_for(100us);
        }
    }
};

// Each launch consumes a durable reservation before fork. Keep the exact
// bytes outside the supervisor and compare again after its entire tree exits.
// A damaged or substituted image is never overwritten to repair a failure.
class Reservations {
    std::unique_ptr<detail::DurableFile> file;
    ipc::Packet reserved;
public:
    using State = StreamReservation::State;

    bool open(const StreamGuard& guard,const StreamCheckpoint& checkpoint) {
        struct stat log{}, cut{};
        if (stat(guard.directory.c_str(),&log) || stat(checkpoint.directory.c_str(),&cut) ||
            !S_ISDIR(log.st_mode) || !S_ISDIR(cut.st_mode) ||
            (log.st_dev==cut.st_dev && log.st_ino==cut.st_ino)) return false;
        file = detail::DurableFile::open(guard.directory,true);
        return bool(file);
    }
    bool intact() const {
        return file && !reserved.empty() && file->load()==reserved;
    }
    bool write(State state,const StreamServiceOptions& options,RunId run,Time windows,
               const StreamServiceReport& total) {
        if (!file || (!reserved.empty() && !intact())) return false;
        Writer w(detail::DurableFile::limit);
        w.string("stream-reservation-1");
        w.put(static_cast<unsigned>(state),1);
        w.string(options.checkpoint.directory);
        w.string(options.checkpoint.identity);
        w.put(options.max_restarts);
        w.put(total.restarts);
        w.put(total.supervisor_losses);
        detail::put_run(w,run);
        w.time(windows);
        w.time(total.windows);
        w.put(total.tasks);
        w.put(total.requested_stop,1);
        const auto& point = total.last ? total.last : options.checkpoint.expected;
        w.put(bool(point),1);
        if (point) {
            detail::put_run(w,point->previous);
            w.time(point->origin_us);
            w.time(point->next_begin_us);
            w.put(point->reconciliation_required,1);
        }
        if (!w.valid || !file->save(w)) return false;
        reserved = std::move(w.bytes);
        return intact();
    }
};

struct Service {
    const Dag& dag;
    const OperatorRegistry& registry;
    const ProcessLayout& layout;
    const PayloadCodec& codec;
    StreamServiceOptions& options;
    milliseconds timeout;

    // One private group. No diagnostic and no Complete means that waitpid
    // confirmed SIGKILL and all the old workers have been reaped.
    std::optional<Diagnostic> execute(Attempt& attempt,ipc::Channel* manager) const {
        auto [receiver,sender] = ipc::Channel::pair();
        const auto parent = getpid();
        const auto pid = fork();
        if (pid<0) return unavailable("cannot start stream Master");
        if (!pid) {
            receiver.close();
            if (manager) manager->close();
            try {
                _exit(master(sender,parent,dag,registry,layout,attempt.first,attempt.windows,
                             codec,options,timeout));
            } catch (...) { _exit(1); }
        }
        Group group(pid,timeout);
        sender.close();
        if (!group.start(receiver)) return group.cancel("cannot isolate stream Master");
        ipc::Packet packet;
        while (!attempt.complete && !attempt.error) {
            const auto status = receiver.receive_packet(pid,packet,options.progress_timeout);
            if (status==ipc::Status::Lost) break;
            if (status==ipc::Status::Timeout) return group.cancel("stream service progress timeout");
            if (status!=ipc::Status::Ok || !attempt.accept(packet))
                return group.cancel("invalid stream service receipt");
            if (manager && !attempt.complete && !attempt.error) {
                if (manager->send_packet(packet)!=ipc::Status::Ok)
                    return group.cancel("cannot relay stream receipt");
                if (options.guard->confirmed) options.guard->confirmed(*attempt.total.last);
                if (receiver.send_packet({2})!=ipc::Status::Ok)
                    return group.cancel("cannot acknowledge stream receipt");
            }
        }
        const auto status = group.finish(false);
        if (!status) return unavailable("stream group cleanup unconfirmed");
        if (WIFEXITED(*status) && WEXITSTATUS(*status)==0) {
            if (attempt.error) return *attempt.error;
            if (attempt.complete) {
                if (manager && manager->send_packet(packet)!=ipc::Status::Ok)
                    return unavailable("cannot relay stream completion");
                return {};
            }
        }
        if (attempt.complete || attempt.error || !WIFSIGNALED(*status) || WTERMSIG(*status)!=SIGKILL)
            return unavailable("unexpected stream Master exit");
        return {};
    }

    int supervisor(Attempt& attempt,ipc::Channel& manager,pid_t parent) const {
        if (prctl(PR_SET_PDEATHSIG,SIGKILL) || getppid()!=parent ||
            prctl(PR_SET_CHILD_SUBREAPER,1)) return 1;
        if (const auto issue = execute(attempt,&manager))
            return send_error(manager,*issue) ? 0 : 1;
        if (attempt.complete) return 0;
        return manager.send_packet({static_cast<unsigned char>(Notice::MasterLost)})==
               ipc::Status::Ok ? 0 : 1;
    }

    std::optional<Diagnostic> watch(Attempt& attempt) const {
        auto [receiver,sender] = ipc::Channel::pair();
        const auto parent = getpid();
        const auto pid = fork();
        if (pid<0) return unavailable("cannot start stream supervisor");
        if (!pid) {
            receiver.close();
            try {
                _exit(supervisor(attempt,sender,parent));
            } catch (...) { _exit(1); }
        }
        SupervisedTree tree(pid,timeout);
        sender.close();
        ipc::Packet packet;
        bool master_lost = false;
        while (!attempt.complete && !attempt.error) {
            const auto status = receiver.receive_packet(pid,packet,options.progress_timeout);
            if (status==ipc::Status::Lost) break;
            if (status==ipc::Status::Ok &&
                packet==ipc::Packet{static_cast<unsigned char>(Notice::MasterLost)}) {
                master_lost = true;
                break;
            }
            if (status!=ipc::Status::Ok || !attempt.accept(packet)) {
                if (!tree.finish(true)) return unavailable("stream supervisor cleanup unconfirmed");
                return unavailable(status==ipc::Status::Timeout ? "stream supervisor progress timeout"
                                                               : "invalid stream supervisor receipt");
            }
        }
        const auto status = tree.finish(false);
        if (!status) return unavailable("stream supervisor cleanup unconfirmed");
        if (WIFEXITED(*status) && WEXITSTATUS(*status)==0) {
            if (attempt.error) return *attempt.error;
            if (attempt.complete || master_lost) return {};
        }
        if (attempt.complete || attempt.error || master_lost ||
            !WIFSIGNALED(*status) || WTERMSIG(*status)!=SIGKILL)
            return unavailable("unexpected stream supervisor exit");
        ++attempt.total.supervisor_losses;
        return {};
    }
};

Result<StreamServiceReport> supervise(const Service& service,RunId run,Time windows) {
    StreamServiceReport total;
    auto& options = service.options;
    auto& cp = options.checkpoint;
    Reservations ledger;
    if (options.guard && !ledger.open(*options.guard,cp))
        return Diagnostic{Error::InvalidBoundary,{},"stream guard needs a fresh reservation directory"};
    auto finish = [&](Result<StreamServiceReport> result) -> Result<StreamServiceReport> {
        const bool ok = std::holds_alternative<StreamServiceReport>(result);
        if (options.guard && !ledger.write(ok ? Reservations::State::Completed : Reservations::State::Failed,
                                            options,run,windows,total))
            return Diagnostic{Error::InvalidBoundary,{},"stream reservation finalization failed"};
        return result;
    };
    for (;;) {
        const auto remaining = windows ? windows-total.windows : 0;
        Attempt attempt{run,remaining,service.dag.window_us,service.layout.handoff_advance_us,cp,total};
        if (options.guard && !ledger.write(Reservations::State::Active,options,run,windows,total))
            return Diagnostic{Error::InvalidBoundary,{},"stream reservation unavailable"};
        const auto issue = options.guard ? service.watch(attempt) : service.execute(attempt,nullptr);
        if (issue) return finish(*issue);
        if (attempt.complete) return finish(total);
        if (!attempt.committed || (windows && total.windows==windows))
            return finish(unavailable("no confirmed intermediate stream commit"));
        if (total.restarts>=options.max_restarts)
            return finish(unavailable("stream restart budget exhausted"));
        // A newer in-flight marker, a different cut or an expired boundary
        // all block recovery. The new Master checks again under its lease.
        const auto point = inspect_stream_checkpoint(cp.directory);
        if (!point || !(*point==*total.last) ||
            point->origin_us+point->next_begin_us<=duration_cast<microseconds>(
                steady_clock::now().time_since_epoch()).count())
            return finish(Diagnostic{Error::InvalidBoundary,{},"stream service has no matching future cut"});
        cp.expected = point;
        cp.resume = true;
        ++total.restarts;
        run = {run.session+1,run.master_boot+1,run.epoch+1,1};
    }
}
}  // namespace

std::optional<StreamReservation> inspect_stream_reservation(const std::string& directory) {
    auto file = detail::DurableFile::inspect(directory);
    if (!file) return {};
    const auto bytes = file->load();
    ipc::wire::Reader r{bytes};
    if (r.string()!="stream-reservation-1") return {};
    using State = StreamReservation::State;
    StreamReservation v{};
    v.state = static_cast<State>(r.get(1));
    v.checkpoint_directory = r.string();
    v.identity = r.string();
    v.max_restarts = r.get();
    v.restarts = r.get();
    v.supervisor_losses = r.get();
    v.reserved = detail::get_run(r);
    v.requested_windows = r.time();
    v.windows = r.time();
    v.tasks = r.get();
    const auto stopped = r.get(1), present = r.get(1);
    if (v.state>State::Failed || stopped>1 || present>1 || !v.reserved.valid() ||
        v.restarts>v.max_restarts || (v.requested_windows && v.windows>v.requested_windows) ||
        (v.windows && !present) || bool(v.tasks)!=bool(v.windows) ||
        (v.state!=State::Failed && v.supervisor_losses>v.restarts) ||
        (v.state==State::Completed && !stopped &&
         (!v.requested_windows || v.windows!=v.requested_windows))) return {};
    v.requested_stop = stopped;
    if (present) {
        const auto previous = detail::get_run(r);
        const auto origin = r.time(), next = r.time();
        const auto guarded = r.get(1);
        if (!previous.valid() || !origin || !next || origin>INT64_MAX-next || guarded>1) return {};
        v.point = StreamRecoveryPoint{v.identity,previous,origin,next,bool(guarded)};
    }
    if (!r.done()) return {};
    return v;
}

Result<StreamServiceReport> supervise_stream(const Dag& dag,const OperatorRegistry& registry,
                                             const ProcessLayout& layout,RunId run,Time windows,
                                             const PayloadCodec& codec,StreamServiceOptions options,
                                             milliseconds timeout) {
    const auto& cp = options.checkpoint;
    const auto budget = options.max_restarts;
    if (!run.valid() || windows<0 || dag.window_us<=0 || cp.directory.empty() || cp.identity.empty() ||
        cp.resume!=bool(cp.expected) || timeout<=50ms || timeout.count()>INT_MAX ||
        options.progress_timeout<=0ms || options.progress_timeout.count()>INT_MAX ||
        budget>UINT64_MAX-run.session || budget>UINT64_MAX-run.master_boot ||
        budget>UINT64_MAX-run.epoch)
        return Diagnostic{Error::InvalidProgram,{},"invalid stream service arguments or identity range"};
    if (!admitted(layout,options.limits))
        return Diagnostic{Error::Capacity,{},"stream layout exceeds service limits"};
    int prior = 0;
    if (!dedicated() || (options.guard && !childless()) || prctl(PR_GET_CHILD_SUBREAPER,&prior) ||
        (!prior && prctl(PR_SET_CHILD_SUBREAPER,1)))
        return unavailable("stream service needs a dedicated single-threaded supervisor");
    Result<StreamServiceReport> result;
    try {
        result = supervise({dag,registry,layout,codec,options,timeout},run,windows);
    } catch (...) {
        if (!prior && prctl(PR_SET_CHILD_SUBREAPER,0))
            return unavailable("cannot restore supervisor subreaper state");
        return unavailable("stream service supervision failed");
    }
    if (!prior && prctl(PR_SET_CHILD_SUBREAPER,0))
        return unavailable("cannot restore supervisor subreaper state");
    return result;
}
}  // namespace andormu::edge
