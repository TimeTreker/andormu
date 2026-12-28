#include "andormu/edge/stream_service.hpp"
#include "durable.hpp"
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

enum class Notice : unsigned char { Commit=1, Complete, Failed };

int master(ipc::Channel& channel,pid_t parent,const Dag& dag,const OperatorRegistry& registry,
           const ProcessLayout& layout,RunId run,Time windows,const PayloadCodec& codec,
           const StreamServiceOptions& options,milliseconds timeout) {
    ipc::Packet start;
    if (prctl(PR_SET_PDEATHSIG,SIGKILL) || getppid()!=parent ||
        channel.receive_packet(parent,start,timeout)!=ipc::Status::Ok ||
        start!=ipc::Packet{1} || getpgrp()!=getpid()) return 1;
    StreamHooks hooks;
    hooks.checkpoint = options.checkpoint;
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
        if (!w.valid || channel.send_packet(w.bytes)!=ipc::Status::Ok) return false;
        return !options.retired || options.retired(index,frame);
    };
    Result<StreamReport> outcome = Diagnostic{Error::Capacity,{},"stream process limit unavailable"};
    if (constrain(RLIMIT_NOFILE,options.limits.open_files) &&
        constrain(RLIMIT_AS,options.limits.address_space_bytes))
        outcome = deploy_stream(dag,registry,layout,run,windows,codec,std::move(hooks),timeout);
    Writer w;
    if (const auto* issue = std::get_if<Diagnostic>(&outcome)) {
        w.put(static_cast<unsigned>(Notice::Failed),1);
        w.put(static_cast<unsigned>(issue->code));
        for (const auto* s : {&issue->task,&issue->detail})
            w.blob(reinterpret_cast<const std::uint8_t*>(s->data()),s->size());
    } else {
        const auto& result = std::get<StreamReport>(outcome);
        if (result.tasks!=result.completed || result.events) return 1;
        w.put(static_cast<unsigned>(Notice::Complete),1);
        w.time(result.windows);
        w.put(result.tasks);
        w.put(result.requested_stop,1);
    }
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

Result<StreamServiceReport> supervise(const Dag& dag,const OperatorRegistry& registry,
                                     const ProcessLayout& layout,RunId run,Time windows,
                                     const PayloadCodec& codec,StreamServiceOptions& options,
                                     milliseconds timeout) {
    StreamServiceReport total;
    auto& cp = options.checkpoint;
    for (;;) {
        auto [receiver,sender] = ipc::Channel::pair();
        const auto remaining = windows ? windows-total.windows : 0;
        const auto parent = getpid();
        const auto pid = fork();
        if (pid<0) return unavailable("cannot start stream Master");
        if (!pid) {
            receiver.close();
            try {
                _exit(master(sender,parent,dag,registry,layout,run,remaining,codec,options,timeout));
            } catch (...) { _exit(1); }
        }
        Group group(pid,timeout);
        sender.close();
        if (!group.start(receiver)) return group.cancel("cannot isolate stream Master");
        Attempt attempt{run,remaining,dag.window_us,layout.handoff_advance_us,cp,total};
        ipc::Packet packet;
        while (!attempt.complete && !attempt.error) {
            const auto status = receiver.receive_packet(pid,packet,options.progress_timeout);
            if (status==ipc::Status::Lost) break;
            if (status==ipc::Status::Timeout) return group.cancel("stream service progress timeout");
            if (status!=ipc::Status::Ok || !attempt.accept(packet))
                return group.cancel("invalid stream service receipt");
        }
        const auto status = group.finish(false);
        if (!status) return unavailable("stream group cleanup unconfirmed");
        if (WIFEXITED(*status) && WEXITSTATUS(*status)==0) {
            if (attempt.error) return *attempt.error;
            if (attempt.complete) return total;
        }
        if (attempt.complete || attempt.error || !WIFSIGNALED(*status) || WTERMSIG(*status)!=SIGKILL)
            return unavailable("unexpected stream Master exit");
        if (!attempt.committed || (windows && total.windows==windows))
            return unavailable("no confirmed intermediate stream commit");
        if (total.restarts>=options.max_restarts)
            return unavailable("stream restart budget exhausted");
        // A newer in-flight marker, a different cut or an expired boundary
        // all block recovery. The new Master checks again under its lease.
        const auto point = inspect_stream_checkpoint(cp.directory);
        if (!point || !(*point==*total.last) ||
            point->origin_us+point->next_begin_us<=duration_cast<microseconds>(
                steady_clock::now().time_since_epoch()).count())
            return Diagnostic{Error::InvalidBoundary,{},"stream service has no matching future cut"};
        cp.expected = point;
        cp.resume = true;
        ++total.restarts;
        run = {run.session+1,run.master_boot+1,run.epoch+1,1};
    }
}
}  // namespace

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
    if (!dedicated() || prctl(PR_GET_CHILD_SUBREAPER,&prior) ||
        (!prior && prctl(PR_SET_CHILD_SUBREAPER,1)))
        return unavailable("stream service needs a dedicated single-threaded supervisor");
    Result<StreamServiceReport> result;
    try {
        result = supervise(dag,registry,layout,run,windows,codec,options,timeout);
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
