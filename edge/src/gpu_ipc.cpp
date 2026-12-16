#include "andormu/edge/gpu_ipc.hpp"
#include "gpu_log.hpp"
#include "pci_address.hpp"
#include "wire.hpp"

#include <algorithm>
#include <cerrno>
#include <climits>
#include <poll.h>
#include <set>
#include <sys/random.h>
#include <sys/syscall.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>

namespace andormu::edge {
namespace {
using namespace std::chrono;
using ipc::Packet;
using ipc::Status;
using ipc::wire::Writer;
using ipc::wire::Reader;
enum class Op : std::uint8_t {
    Open=1, Ready, Launch, Submitted, Done, DrainedFailure, Close, Closed, Retired,
    CheckReset, ResetVerified
};
constexpr std::size_t max_inputs = 64;
constexpr unsigned durable_protocol = 0x47505503;

Time now_us() { return duration_cast<microseconds>(steady_clock::now().time_since_epoch()).count(); }

// The fixed deadline belongs to this exchange. A renewal may permit the
// next launch but cannot extend a packet already sitting in the socket.
Status authorize(const GpuPeer& peer,const ipc::Channel& channel,Time until) {
    if (!peer.watch && peer.retirement_directory.empty()) return Status::Ok;
    // The broker may have exited with a valid launch still queued.
    pollfd fd{channel.fd(),POLLRDHUP,0};
    if (fd.fd<0 || ::poll(&fd,1,0)!=0) return Status::Lost;
    if (!peer.watch) return Status::Ok;
    if (until<=0) return Status::Invalid;
    const auto live = peer.watch->valid_until();
    if (!live) return Status::Lost;
    if (until>live) return Status::Stale;
    return now_us()<until ? Status::Ok : Status::Timeout;
}

// Once mapped, observe revocation even when both endpoints are idle.
// Renewals never restart the peer's independent silence timeout.
Status receive_live(const GpuPeer& peer,const ipc::Channel& channel,pid_t sender,
                    Packet& packet,Time fixed=0) {
    if (!peer.watch) return channel.receive_packet(sender,packet,peer.timeout);
    const auto end = now_us()+duration_cast<microseconds>(peer.timeout).count();
    for (;;) {
        const auto live = peer.watch->valid_until();
        const auto until = fixed ? std::min(live,fixed) : live;
        const auto at = now_us();
        if (at>=end) return Status::Timeout;
        const auto left = microseconds(std::max<Time>(0,std::min(end,until)-at));
        // One nonblocking receive can identify an already queued launch for
        // exact retirement. Authorization is checked again after decoding.
        const auto status = channel.receive_packet(sender,packet,std::min(10ms,ceil<milliseconds>(left)));
        if (status!=Status::Timeout) return status;
        if (!live) return Status::Lost;
        if (fixed && now_us()>=fixed) return Status::Timeout;
    }
}

bool valid(const GpuPeer& peer) {
    const auto& p = peer.pool;
    return peer.slice.run.valid() && peer.slice.local.valid() && !peer.lane.empty() &&
        (!peer.required_volume || (*peer.required_volume && !peer.retirement_directory.empty())) &&
        peer.lane.size() <= 1024 && (peer.reset_pci.empty() || detail::valid_bdf(peer.reset_pci)) &&
        peer.origin>=0 && peer.timeout.count()>0 &&
        peer.timeout.count()<=INT_MAX && peer.slice.run==p.id.run &&
        valid_buffer(p,{p.id,0,1,0,1,{Element::U8,1,1,1}});
}
Writer header(const GpuPeer& p,Op op,std::uint64_t seq) {
    Writer w;
    const auto& s = p.slice;
    // Reset evidence uses its own post-exit challenge, independent of liveness.
    const bool supervised = p.watch && op!=Op::CheckReset;
    const bool durable = !p.retirement_directory.empty() && op!=Op::CheckReset;
    w.put(durable ? durable_protocol : supervised ? 0x47505502 : 0x47505501,4);
    w.put(static_cast<std::uint8_t>(op),1); w.put(seq);
    w.put(s.run.session); w.put(s.run.master_boot); w.put(s.run.epoch); w.put(s.run.version);
    w.put(s.local.domain); w.put(s.local.boot); w.put(s.digest); w.string(p.lane);
    w.put(p.pool.id.allocation); w.put(p.pool.id.generation);
    w.put(p.pool.slots); w.put(p.pool.slot_bytes); w.put(p.pool.readers_per_slot);
    w.time(p.origin);
    if (durable) w.put(supervised,1);
    if (supervised) for (auto byte : p.watch->tag()) w.put(byte,1);
    return w;
}
bool prefix(const Packet& packet,const Packet& expected) {
    return packet.size()>=expected.size() &&
        std::equal(expected.begin(),expected.end(),packet.begin());
}
// Echo the complete last launch with its opcode replaced. This stays within
// one packet even at maximum size and covers the snapshot and buffer versions.
Packet retirement(Packet launch_packet) {
    launch_packet.at(4) = static_cast<std::uint8_t>(Op::Retired);
    return launch_packet;
}
Packet receipt(const GpuPeer& peer,Op op,std::uint64_t seq,const GpuTicket& t,Time until) {
    auto w = header(peer,op,seq);
    if (peer.watch) w.time(until);
    w.string(t.grant.task); w.put(t.grant.generation); w.put(t.attempt); w.put(t.dispatch);
    if (!w.valid) return {};
    return std::move(w.bytes);
}
Status expect(const ipc::Channel& link,pid_t sender,const Packet& expected,milliseconds timeout) {
    Packet packet;
    auto status = link.receive_packet(sender,packet,timeout);
    if (status!=Status::Ok) return status;
    return packet==expected ? Status::Ok : Status::Conflict;
}
Status expect_live(const GpuPeer& peer,const ipc::Channel& channel,pid_t sender,
                   const Packet& expected,Time until) {
    Packet packet;
    const auto status = receive_live(peer,channel,sender,packet,until);
    if (status!=Status::Ok) return status;
    if (packet!=expected) return Status::Conflict;
    return authorize(peer,channel,until);
}
Packet launch(const GpuPeer& peer,std::uint64_t seq,const GpuTicket& t,const Snapshot& snapshot,
              Time until) {
    const auto& g = t.grant;
    if (snapshot.inputs.size()>max_inputs || t.buffers.empty() ||
        t.buffers.size()>max_inputs+1) return {};
    auto w = header(peer,Op::Launch,seq);
    if (peer.watch) w.time(until);
    w.string(g.task); w.put(g.generation); w.put(t.attempt); w.put(t.dispatch);
    w.time(g.earliest); w.time(g.latest); w.time(g.expires); w.time(g.tail);
    w.put(snapshot.inputs.size(),1);
    for (const auto& a : snapshot.inputs) {
        w.string(a.port); w.string(a.producer); w.time(a.registered);
        w.time(a.stamp.sampled); w.put(a.stamp.clock_epoch); w.put(a.stamp.calibration);
    }
    w.put(t.buffers.size(),1);
    for (const auto& u : t.buffers) {
        const auto& r = u.ref;
        if (!(u.holder.owner==peer.slice.local) || !valid_buffer(peer.pool,r)) return {};
        w.put(r.slot); w.put(r.generation); w.put(r.offset); w.put(r.bytes);
        w.put(static_cast<std::uint8_t>(r.layout.type),1);
        w.put(r.layout.rows); w.put(r.layout.columns); w.put(r.layout.stride);
        w.put(u.holder.delivery);
    }
    if (!w.valid) return {};
    return std::move(w.bytes);
}
struct Job {
    GpuTicket ticket;
    Snapshot snapshot;
};
struct Permission {
    const Grant* grant;
    const Slot* slot;
    bool used = false;
};
using Registry = std::map<std::string,Permission>;
std::optional<Job> decode_job(const PoolSpec& pool,const Packet& packet,std::size_t offset,
                              const Registry& allowed) {
    Reader r{packet,offset};
    const auto it = allowed.find(r.string());
    if (it==allowed.end() || it->second.used) return {};
    const auto& g = *it->second.grant;
    const auto* slot = it->second.slot;
    if (r.get()!=g.generation) return {};
    GpuTicket t{g,r.get(),r.get()};
    if (!t.attempt || !t.dispatch || r.time()!=g.earliest || r.time()!=g.latest ||
        r.time()!=g.expires || r.time()!=g.tail) return {};
    const auto count = r.get(1);
    if (count>max_inputs || (slot && count!=slot->task.inputs.size())) return {};
    std::vector<Arrival> inputs;
    for (std::size_t i=0; i<count; ++i)
        inputs.push_back({r.string(),r.string(),r.time(),{r.time(),r.get(),r.get()}});
    const auto uses = r.get(1);
    if (!uses || uses<count || uses>count+1) return {};
    for (std::size_t i=0; i<uses; ++i) {
        BufferRef ref{pool.id,r.get(),r.get(),r.get(),r.get(),
            {static_cast<Element>(r.get(1)),r.get(),r.get(),r.get()}};
        const auto delivery = r.get();
        if (!valid_buffer(pool,ref) || (delivery!=0)!=(i<count)) return {};
        for (const auto& previous : t.buffers)
            if (previous.ref.slot==ref.slot && (!delivery || previous.holder.delivery==delivery))
                return {};
        t.buffers.push_back({ref,{g.owner,delivery}});
    }
    if (!r.valid || r.pos!=packet.size()) return {};
    // Historical evidence has no executable slot. The live registry always
    // requires a matching slot and independently resolves the snapshot.
    if (!slot) return Job{std::move(t),{}};
    auto frozen = resolve(slot->task,slot->start,std::move(inputs));
    if (!std::holds_alternative<Snapshot>(frozen)) return {};
    return Job{std::move(t),std::get<Snapshot>(std::move(frozen))};
}
}  // namespace

bool detail::valid_retirement(const GpuReport& report,const GpuMapping& m) {
    const auto& pool = report.pool;
    const auto cmd = std::find_if(report.commands.begin(),report.commands.end(),[&](const auto& c){
        return c.grant.owner==m.owner && (!m.dispatch || c.dispatch==m.dispatch);
    });
    if (cmd==report.commands.end()) return false;
    const auto& g = cmd->grant;
    ipc::wire::Reader r{m.expected};
    if (r.get(4)!=durable_protocol || r.get(1)!=static_cast<unsigned>(Op::Retired)) return false;
    const auto seq = r.get();
    if (!(get_run(r)==g.run) || r.get()!=g.owner.domain || r.get()!=g.owner.boot ||
        r.get()!=g.digest || r.string()!=g.lane || r.get()!=pool.id.allocation ||
        r.get()!=pool.id.generation || r.get()!=pool.slots || r.get()!=pool.slot_bytes ||
        r.get()!=pool.readers_per_slot) return false;
    r.time(); // origin
    const auto supervised = r.get(1);
    if (supervised>1) return false;
    if (supervised) {
        // The exact tag is also covered by the byte-for-byte proof.
        for (std::size_t i=0; i<GpuWatch::Tag{}.size(); ++i) r.get(1);
    }
    if (!m.dispatch) return seq==1 && r.done();
    if (supervised && !r.time()) return false;
    if (!r.valid || seq<2 || !cmd->consumed || (m.unmapped && cmd->recovered()==Stage::Unknown))
        return false;
    const auto job = decode_job(pool,m.expected,r.pos,{{g.task,{&g,nullptr}}});
    if (!job || job->ticket.attempt!=cmd->attempt || job->ticket.dispatch!=cmd->dispatch ||
        job->ticket.buffers.size()!=cmd->pins.size()) return false;
    for (std::size_t i=0; i<cmd->pins.size(); ++i)
        if (!(job->ticket.buffers[i]==cmd->pins[i].use)) return false;
    return true;
}

RemoteGpu::RemoteGpu(ipc::Channel channel,pid_t worker,GpuPeer peer,GpuExport& memory,
                     std::optional<ipc::Channel> recovery)
    : channel_(std::move(channel)),worker_(worker),peer_(std::move(peer)),memory_(memory),
      recovery_(std::move(recovery)),expected_retirement_(header(peer_,Op::Retired,1).bytes) {}
RemoteGpu::~RemoteGpu() {
    if (exposed_) fail(Status::Lost);
    if (pidfd_>=0) ::close(pidfd_);
}
bool RemoteGpu::fail(Status status) {
    status_ = status;
    channel_.close();
    if (exposed_) {
        memory_.ledger().seal();
        memory_.ledger().disconnect(peer_.slice.local);
    }
    return false;
}

Result<std::unique_ptr<RemoteGpu>> RemoteGpu::connect(ipc::Channel channel,pid_t worker,
                                                      GpuPeer peer,GpuExport& memory,
                                                      std::optional<ipc::Channel> recovery,
                                                      WorkerControl control) {
    const auto& actual = memory.ledger().spec();
    const auto& permit = memory.ledger().permit_;
    const auto& journal = memory.ledger().journal_;
    const bool durable = !peer.retirement_directory.empty();
    if (!valid(peer) || worker<=0 || worker==getpid() ||
        (!peer.reset_pci.empty() && peer.reset_pci!=memory.pci_address()) ||
        (control!=WorkerControl::Cooperative && control!=WorkerControl::ManagedChild) ||
        memory.ledger().sealed() || memory.ledger().exported() ||
        (static_cast<bool>(journal)!=durable) ||
        (journal && journal->report.required_volume!=peer.required_volume) ||
        (permit ? (!peer.watch || permit->watch_!=peer.watch || permit->state()!=PermitState::Active)
                : static_cast<bool>(peer.watch)) ||
        !(actual.id==peer.pool.id) ||
        actual.slots!=peer.pool.slots || actual.slot_bytes!=peer.pool.slot_bytes ||
        actual.readers_per_slot!=peer.pool.readers_per_slot)
        return Diagnostic{Error::InvalidProgram,{},"GPU peer or allocation"};
    auto link = std::unique_ptr<RemoteGpu>(
        new RemoteGpu(std::move(channel),worker,std::move(peer),memory,std::move(recovery)));
    if (control==WorkerControl::ManagedChild) {
#if defined(SYS_pidfd_open) && defined(SYS_pidfd_send_signal)
        link->pidfd_ = static_cast<int>(syscall(SYS_pidfd_open,worker,0));
        siginfo_t info{};
        // A pidfd can refer to an unrelated process. Check parentage before
        // exposing the allocation, then authenticate Ready on the private socket.
        if (link->pidfd_<0 ||
            waitid(P_PIDFD,static_cast<id_t>(link->pidfd_),&info,WEXITED|WNOHANG|WNOWAIT) ||
            info.si_pid!=0)
            return Diagnostic{Error::WorkerUnavailable,{},"live managed GPU child required"};
        link->controller_ = getpid();
#else
        return Diagnostic{Error::WorkerUnavailable,{},"pidfd support required"};
#endif
    }
    GpuMapping mapping;
    if (journal) {
        mapping.owner = link->peer_.slice.local;
        mapping.broker = getpid();
        mapping.worker = worker;
        mapping.expected = link->expected_retirement_;
        if (journal->failed || !journal->file->owned() ||
            (journal->report.mapping && !journal->report.mapping->unmapped) ||
            getrandom(mapping.nonce.data(),mapping.nonce.size(),0)!=ssize_t(mapping.nonce.size()))
            return Diagnostic{Error::WorkerUnavailable,{},"GPU mapping journal"};
        if (!detail::valid_retirement(journal->report,mapping))
            return Diagnostic{Error::InvalidProgram,{},"GPU mapping grant scope"};
    }
    GpuHandle handle{};
    if (!memory.expose(link->peer_.slice.local,handle))
        return Diagnostic{Error::WorkerUnavailable,{},"GPU export"};
    link->exposed_ = true;
    memory.ledger().exported_ = true;
    auto request = header(link->peer_,Op::Open,1);
    auto ready = header(link->peer_,Op::Ready,1);
    const auto until = link->peer_.watch ? link->peer_.watch->valid_until() : 0;
    if (link->peer_.watch) {
        request.time(until);
        ready.time(until);
    }
    if (journal) {
        for (auto b : mapping.nonce) {
            request.put(b,1);
            ready.put(b,1);
        }
        if (link->peer_.required_volume) {
            request.put(*link->peer_.required_volume);
            ready.put(*link->peer_.required_volume);
        }
        journal->report.mapping = std::move(mapping);
        if (!memory.ledger().save())
            return Diagnostic{Error::WorkerUnavailable,{},"GPU mapping persistence"};
    }
    request.bytes.insert(request.bytes.end(),handle.begin(),handle.end());
    if (authorize(link->peer_,link->channel_,until)!=Status::Ok ||
        link->channel_.send_packet(request.bytes)!=Status::Ok ||
        expect_live(link->peer_,link->channel_,worker,ready.bytes,until)!=Status::Ok)
        return Diagnostic{Error::WorkerUnavailable,{},"GPU import handshake"};
    return link;
}
bool RemoteGpu::supports(const std::string&) const {
    return exposed_ && status_==Status::Ok && !memory_.ledger().sealed();
}
bool RemoteGpu::supports_pool(const BufferPool& pool) const { return &memory_.ledger()==&pool; }
bool RemoteGpu::accepts(const GpuTicket& t,const Snapshot& snapshot) const {
    const auto& g = t.grant;
    return g.owner==peer_.slice.local && g.run==peer_.slice.run && g.lane==peer_.lane &&
           g.digest==peer_.slice.digest && !launch(peer_,sequence_+1,t,snapshot,0).empty();
}

bool RemoteGpu::enqueue(const GpuTicket& t,const Snapshot& snapshot) {
    const auto& g = t.grant;
    if (active_ || !supports(g.task) || !(g.owner==peer_.slice.local) ||
        !(g.run==peer_.slice.run) || g.lane!=peer_.lane || g.digest!=peer_.slice.digest)
        return false;
    launch_until_ = peer_.watch ? peer_.watch->valid_until() : 0;
    auto packet = launch(peer_,++sequence_,t,snapshot,launch_until_);
    if (packet.empty()) return fail(Status::Invalid);
    reported_.reset();
    auto& journal = memory_.ledger().journal_;
    if (journal) {
        auto m = *journal->report.mapping;
        if (m.unmapped || m.worker!=worker_ || m.broker!=getpid()) return fail(Status::Conflict);
        m.dispatch = t.dispatch;
        m.expected = retirement(packet);
        if (!detail::valid_retirement(journal->report,m)) return fail(Status::Conflict);
        expected_retirement_ = m.expected;
        journal->report.mapping = std::move(m);
        if (!memory_.ledger().save()) return fail(Status::Lost);
        const auto at = now_us()-peer_.origin;
        if (at<g.earliest || at>g.latest || at>=g.expires) return fail(Status::Stale);
    } else if (recovery_) expected_retirement_ = retirement(packet);
    if (memory_.ledger().sealed() || authorize(peer_,channel_,launch_until_)!=Status::Ok)
        return fail(Status::Lost);
    active_ = t;
    auto status = channel_.send_packet(packet);
    if (status==Status::Ok)
        status = expect_live(peer_,channel_,worker_,receipt(peer_,Op::Submitted,sequence_,t,launch_until_),
                             launch_until_);
    if (status!=Status::Ok) return fail(status);
    deadline_ = steady_clock::now()+peer_.timeout;
    return true;
}
DeviceSignal RemoteGpu::query(const GpuTicket& t) {
    if (!active_ || !(*active_==t)) return DeviceSignal::Unknown;
    Packet packet;
    auto status = channel_.receive_packet(worker_,packet,milliseconds(0));
    if (status==Status::Timeout && steady_clock::now()<deadline_) return DeviceSignal::Pending;
    if (status==Status::Ok) {
        const bool ok = packet==receipt(peer_,Op::Done,sequence_,t,launch_until_);
        if (ok || packet==receipt(peer_,Op::DrainedFailure,sequence_,t,launch_until_)) {
            reported_.swap(active_);
            return ok ? DeviceSignal::Complete : DeviceSignal::FailedAndDrained;
        }
        status = Status::Conflict;
    }
    fail(status);
    return DeviceSignal::Unknown;
}
bool RemoteGpu::record_unmap() {
    auto& pool = memory_.ledger();
    if (pool.journal_) {
        pool.journal_->report.mapping->unmapped = true;
        if (!pool.save()) return false;
    }
    pool.exported_ = false;
    exposed_ = false;
    return true;
}
bool RemoteGpu::close() {
    if (active_ || !exposed_ || status_!=Status::Ok || memory_.ledger().stats().device_uses)
        return false;
    auto status = channel_.send_packet(header(peer_,Op::Close,++sequence_).bytes);
    if (status==Status::Ok)
        status = expect(channel_,worker_,header(peer_,Op::Closed,sequence_).bytes,peer_.timeout);
    if (status!=Status::Ok) return fail(status);
    if (!memory_.unmapped(peer_.slice.local)) return fail(Status::Conflict);
    if (!record_unmap()) return fail(Status::Lost);
    channel_.close();
    return true;
}
Status RemoteGpu::seal(GpuExec& exec) {
    const auto peer = peer_.slice.local;
    auto bound = exec.backends_.find(peer.domain);
    if (!exposed_ ||
        exec.pool_!=&memory_.ledger() || exec.lane_!=peer_.lane ||
        bound==exec.backends_.end() || !(bound->second.first==peer) ||
        bound->second.second!=this)
        return Status::Invalid;
    const auto schedule = exec.global_.inventory(peer_.lane);
    if (!schedule || std::none_of(schedule->reservations.begin(),schedule->reservations.end(),
        [&](const Reservation& r) {
            return r.grant.owner==peer && r.grant.run==peer_.slice.run &&
                   r.grant.digest==peer_.slice.digest;
        })) return Status::Stale;
    // The importer may have drained just as the Master revoked the run.
    // Keep that exact ticket subject to the same unmap and token checks.
    if (reported_) {
        auto* last = exec.match(*reported_);
        if (last && last->backend==this && last->receipt.status==GpuStatus::Unknown)
            active_.swap(reported_);
    }
    auto* entry = active_ ? exec.match(*active_) : nullptr;
    if (active_ && (!entry || entry->backend!=this)) return Status::Conflict;
    if (!exec.seal()) return Status::Conflict;
    // The worker may still be in a driver call. Disconnect the submission
    // path and retain all old accesses until its separate proof arrives.
    if (status_==Status::Ok) fail(Status::Lost);
    if (entry && entry->receipt.status==GpuStatus::Submitted) exec.quarantine(*entry);
    return Status::Ok;
}

Status RemoteGpu::force_isolate(GpuExec& exec,milliseconds wait) {
    if (pidfd_<0 || controller_!=getpid() || wait.count()<0 || wait.count()>INT_MAX)
        return Status::Invalid;
    const auto sealed = seal(exec);
    if (sealed!=Status::Ok || excluded_) return sealed;
#if defined(SYS_pidfd_send_signal)
    if (!signalled_) {
        if (syscall(SYS_pidfd_send_signal,pidfd_,SIGKILL,nullptr,0) && errno!=ESRCH)
            return Status::Lost;
        signalled_ = true;
    }
    const auto until = steady_clock::now()+wait;
    pollfd pfd{pidfd_,POLLIN,0};
    for (;;) {
        const auto left = ceil<milliseconds>(until-steady_clock::now()).count();
        const auto rc = ::poll(&pfd,1,static_cast<int>(std::max<decltype(wait.count())>(0,left)));
        if (rc<0 && errno==EINTR) {
            if (steady_clock::now()>=until) return Status::Timeout;
            continue;
        }
        if (!rc) return Status::Timeout;
        if (rc<0 || !(pfd.revents&POLLIN)) return Status::Lost;
        excluded_ = true;
        return Status::Ok;
    }
#else
    return Status::Invalid;
#endif
}

Status RemoteGpu::reconcile(GpuExec& exec,milliseconds wait) {
    if (verifier_ || !recovery_ || wait.count()<0 || wait.count()>INT_MAX) return Status::Invalid;
    const auto sealed = seal(exec);
    if (sealed!=Status::Ok) return sealed;
    const auto peer = peer_.slice.local;
    auto* entry = active_ ? exec.match(*active_) : nullptr;
    if (memory_.ledger().stats().device_uses != (entry ? entry->pins.size() : 0))
        return Status::Conflict;
    const auto result = expect(*recovery_,worker_,expected_retirement_,wait);
    if (result==Status::Timeout) return result;
    recovery_->close();
    if (result!=Status::Ok) return result;
    if (entry && !exec.retire_unknown(*entry)) return Status::Conflict;
    if (!memory_.unmapped(peer)) return Status::Conflict;
    if (!record_unmap()) return Status::Lost;
    active_.reset();
    return Status::Ok;
}

namespace {
constexpr std::size_t nonce_size = 16;
Packet reset_scope(const GpuPeer& peer,pid_t worker) {
    auto w = header(peer,Op::CheckReset,1);
    w.put(static_cast<std::uint64_t>(worker));
    w.string(peer.reset_pci);
    return std::move(w.bytes);
}
}  // namespace

Status RemoteGpu::confirm_reset(GpuExec& exec,const ipc::Channel& channel,pid_t supervisor,
                                milliseconds wait) {
    if (!excluded_ || peer_.reset_pci.empty() || peer_.reset_pci!=memory_.pci_address() ||
        getpid()!=controller_ || supervisor<=0 || supervisor==worker_ ||
        supervisor==controller_ || wait.count()<0 || wait.count()>INT_MAX ||
        (verifier_ && verifier_!=supervisor)) return Status::Invalid;
    const auto sealed = seal(exec);
    if (sealed!=Status::Ok) return sealed;
    auto* entry = active_ ? exec.match(*active_) : nullptr;
    auto& pool = memory_.ledger();
    if ((entry && entry->receipt.status!=GpuStatus::Unknown) ||
        pool.stats().device_uses!=(entry ? entry->pins.size() : 0)) return Status::Conflict;
    if (!verifier_) {
        // Challenge only after pidfd exit. A reply from an earlier reset or
        // another launch cannot certify this fence. Never repeat the request.
        auto packet = reset_scope(peer_,worker_);
        const auto n = packet.size();
        packet.resize(n+nonce_size);
        if (getrandom(packet.data()+n,nonce_size,GRND_NONBLOCK)!=nonce_size) return Status::Lost;
        const auto sent = channel.send_packet(packet);
        if (sent!=Status::Ok) return sent;
        verifier_ = supervisor;
        packet[4] = static_cast<std::uint8_t>(Op::ResetVerified);
        expected_reset_ = std::move(packet);
        if (recovery_) recovery_->close();
    }
    const auto result = expect(channel,verifier_,expected_reset_,wait);
    if (result!=Status::Ok) return result;
    if (!memory_.discard_after_reset(peer_.slice.local)) return Status::Conflict;
    if (entry && !exec.retire_unknown(*entry)) return Status::Conflict;
    if (!record_unmap()) return Status::Lost;
    active_.reset();
    return Status::Ok;
}

Status attest_gpu_reset(const ipc::Channel& channel,pid_t broker,const GpuPeer& peer,
                        pid_t worker,const std::function<bool()>& verify,milliseconds wait) {
    if (!valid(peer) || peer.reset_pci.empty() || !verify || worker<=0 || broker<=0 || broker==worker ||
        getpid()==worker || getpid()==broker) return Status::Invalid;
    Packet packet;
    const auto status = channel.receive_packet(broker,packet,wait);
    if (status!=Status::Ok) return status;
    const auto expected = reset_scope(peer,worker);
    if (!prefix(packet,expected) || packet.size()!=expected.size()+nonce_size)
        return Status::Conflict;
    try {
        if (!verify()) return Status::Lost;
    } catch (...) {
        return Status::Lost;
    }
    packet[4] = static_cast<std::uint8_t>(Op::ResetVerified);
    return channel.send_packet(packet);
}

Status serve_gpu(ipc::Channel channel,pid_t broker,const GpuPeer& peer,
                 const Plan& plan,const std::vector<Grant>& manifest,GpuBackend& backend,
                 std::optional<ipc::Channel> recovery) {
    if (!valid(peer) || peer.slice.digest!=fingerprint(plan) || manifest.empty() ||
        (peer.watch && !peer.watch->matches(peer.slice.run,broker)))
        return Status::Invalid;
    Registry allowed;
    for (const auto& g : manifest) {
        if (!(g.owner==peer.slice.local) || !(g.run==peer.slice.run) ||
            g.digest!=peer.slice.digest || g.lane!=peer.lane || !backend.supports(g.task) ||
            !allowed.emplace(g.task,Permission{&g,nullptr}).second) return Status::Invalid;
    }
    for (const auto& slot : plan.slots()) {
        auto it = allowed.find(slot.task.id);
        if (it==allowed.end()) continue;
        const auto& g = *it->second.grant;
        if (slot.task.lane!=peer.lane || g.generation!=slot.sequence ||
            g.earliest!=slot.start || g.latest>slot.latest_start ||
            g.latest<g.earliest || g.expires<=g.earliest) return Status::Invalid;
        it->second.slot = &slot;
    }
    for (const auto& item : allowed) if (!item.second.slot) return Status::Invalid;
    Packet packet;
    auto status = channel.receive_packet(broker,packet,peer.timeout);
    if (status!=Status::Ok) return status;
    const auto open = header(peer,Op::Open,1).bytes;
    GpuHandle handle{};
    if (!prefix(packet,open)) return Status::Stale;
    ipc::wire::Reader reader{packet,open.size()};
    const auto open_until = peer.watch ? reader.time() : 0;
    GpuMapping mapping;
    std::unique_ptr<detail::DurableFile> journal;
    if (!peer.retirement_directory.empty()) {
        mapping.broker = broker;
        mapping.worker = getpid();
        for (auto& b : mapping.nonce) b = static_cast<std::uint8_t>(reader.get(1));
        if (peer.required_volume && reader.get()!=*peer.required_volume) return Status::Stale;
    }
    if (!reader.valid || packet.size()!=reader.pos+handle.size()) return Status::Stale;
    std::copy(packet.begin()+reader.pos,packet.end(),handle.begin());
    auto ready = header(peer,Op::Ready,1);
    if (peer.watch) ready.time(open_until);
    if (!peer.retirement_directory.empty()) {
        for (auto b : mapping.nonce) ready.put(b,1);
        if (peer.required_volume) ready.put(*peer.required_volume);
        journal = detail::DurableFile::open(peer.retirement_directory,true,peer.required_volume);
        if (!journal) return Status::Lost;
    }
    status = authorize(peer,channel,open_until);
    if (status!=Status::Ok) return status;
    if (!backend.open_import(peer.pool,handle)) return Status::Invalid;
    auto& last = mapping.expected;
    last = header(peer,Op::Retired,1).bytes;
    auto unmap = [&] {
        return backend.close_import() &&
            (!journal || journal->save(detail::retirement_proof(mapping)));
    };
    // Only reachable before a launch or after a matching all-stream drain.
    auto retire = [&](Status cause) {
        channel.close();
        if (!recovery && !peer.watch && !journal) return cause;
        if (!unmap()) return Status::Lost;
        if (!recovery) return cause;
        const auto sent = recovery->send_packet(last);
        return sent==Status::Ok ? cause : sent;
    };
    status = authorize(peer,channel,open_until);
    if (status==Status::Ok) status = channel.send_packet(ready.bytes);
    if (status!=Status::Ok) return retire(status);
    std::set<std::uint64_t> dispatches;
    for (std::uint64_t seq=2; ; ++seq) {
        status = receive_live(peer,channel,broker,packet);
        if (status!=Status::Ok) return retire(status);
        if (packet==header(peer,Op::Close,seq).bytes) {
            if (!unmap()) return Status::Lost;
            status = channel.send_packet(header(peer,Op::Closed,seq).bytes);
            channel.close();
            if (recovery) recovery->send_packet(last);
            return status;
        }
        const auto start = header(peer,Op::Launch,seq).bytes;
        if (!prefix(packet,start)) return Status::Conflict;
        ipc::wire::Reader command{packet,start.size()};
        const auto until = peer.watch ? command.time() : 0;
        if (!command.valid || (peer.watch && !until)) return Status::Invalid;
        auto job = decode_job(peer.pool,packet,command.pos,allowed);
        if (!job || !dispatches.insert(job->ticket.dispatch).second) return Status::Invalid;
        const auto& t = job->ticket;
        const auto& g = t.grant;
        allowed.at(g.task).used = true;
        // The broker has already consumed the unique grant. The worker still
        // has to reject a delayed command at the actual submission point.
        status = authorize(peer,channel,until);
        const Time now = now_us()-peer.origin;
        if (now<g.earliest || now>g.latest || now>=g.expires) status = Status::Stale;
        if (status!=Status::Ok) {
            if (!peer.watch && !journal) return status;
            // A fully decoded but denied launch never reached the backend.
            // Prove unmapping against that exact packet, never against a guess.
            last = retirement(std::move(packet));
            return retire(status);
        }
        try {
            if (!backend.enqueue(t,job->snapshot)) return Status::Lost;
            status = channel.send_packet(receipt(peer,Op::Submitted,seq,t,until));
            if (status!=Status::Ok && !recovery && !peer.watch && !journal) return status;
            const auto deadline = steady_clock::now()+peer.timeout;
            DeviceSignal signal;
            while ((signal=backend.query(t))==DeviceSignal::Pending) {
                if (steady_clock::now()>=deadline) return Status::Timeout;
                std::this_thread::sleep_for(microseconds(50));
            }
            if (signal!=DeviceSignal::Complete && signal!=DeviceSignal::FailedAndDrained)
                return Status::Lost;
            if (recovery || journal) last = retirement(std::move(packet));
            if (status!=Status::Ok) return retire(status);
            // In-flight work may drain after the launch window. A revoked
            // runtime can receive retirement evidence, never a fresh result.
            if (peer.watch && !peer.watch->valid_until()) return retire(Status::Lost);
            const auto op = signal==DeviceSignal::Complete ? Op::Done : Op::DrainedFailure;
            status = channel.send_packet(receipt(peer,op,seq,t,until));
            if (status!=Status::Ok) return retire(status);
        } catch (...) {
            return Status::Lost;
        }
    }
}
}  // namespace andormu::edge
