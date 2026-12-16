#include "admission.hpp"
#include "pci_reset.hpp"
#include "storage.hpp"

#include <algorithm>
#include <climits>
#include <poll.h>
#include <sys/random.h>
#include <unistd.h>

namespace andormu::edge {
namespace {
using namespace std::chrono;
using ipc::Status;
constexpr unsigned magic = 0x41444d02; // ADM v2
constexpr std::size_t nonce_size = 16;
constexpr unsigned request = 1,approved = 2;
constexpr unsigned renew = 3, renewed = 4, finish_run = 5, finished = 6;
Time now() { return duration_cast<microseconds>(steady_clock::now().time_since_epoch()).count(); }
milliseconds remaining(Time expires) {
    return ceil<milliseconds>(microseconds(std::max<Time>(0,expires-now())));
}
ipc::Packet challenge(unsigned op,const ipc::Packet& nonce,std::uint64_t seq,Time at) {
    ipc::wire::Writer w;
    w.put(magic,4); w.put(op,1); w.put(seq); w.time(at);
    w.bytes.insert(w.bytes.end(),nonce.begin(),nonce.end());
    return std::move(w.bytes);
}
}  // namespace

ipc::Packet detail::startup_scope(const StartupPolicy& policy) {
    const auto& gpu = policy.gpu;
    const auto& r = policy.witness;
    if (!valid_function(gpu) || !r.volume || !valid_receipt(r) ||
        policy.lease.count()<=0 || policy.lease.count()>INT_MAX ||
        policy.slices.empty() || policy.slices.size()>ipc::max_packet/24) return {};
    const auto run = policy.slices.front().run;
    if (!run.valid()) return {};
    std::map<std::uint64_t,ipc::Slice> ordered;
    for (const auto& s : policy.slices) {
        if (!(s.run==run) || !s.local.valid() || !ordered.emplace(s.local.domain,s).second) return {};
    }
    ipc::wire::Writer w(ipc::max_packet-nonce_size);
    w.put(magic,4);
    w.put(request,1);
    put_run(w,run);
    w.put(policy.lease.count());
    w.string(gpu.bdf);
    w.put(gpu.device); w.put(gpu.subsystem_vendor); w.put(gpu.subsystem_device); w.put(gpu.group);
    w.string(r.boot); w.put(r.volume); w.put(r.nonce);
    w.put(r.generation); w.put(r.count); w.put(r.bytes);
    w.put(ordered.size());
    for (const auto& [domain,s] : ordered) {
        w.put(domain); w.put(s.local.boot); w.put(s.digest);
    }
    if (!w.valid) return {};
    return std::move(w.bytes);
}

Status detail::qualify_storage(const StartupGate& gate,const DurableFile& manifest,RuntimeReport& report) {
    report.startup = StartupStage::Storage;
    const auto& floor = gate.policy.witness;
    const auto profile = inspect_volume(manifest.directory_fd());
    report.storage = profile.status;
    if (profile.status!=StorageStatus::Ok) return Status::Lost;
    if (profile.volume!=floor.volume) {
        report.storage = StorageStatus::Changed;
        return Status::Stale;
    }
    const auto trial = verify_storage(gate.trial_directory,floor);
    report.storage = trial.status;
    return trial.status==StorageStatus::Ok ? Status::Ok : Status::Lost;
}

bool detail::supervisor_connected(const StartupGate& gate) {
    // The supervisor may only answer a pending challenge.
    pollfd peer{gate.channel.fd(),POLLIN,0};
    return peer.fd>=0 && poll(&peer,1,0)==0;
}

Status detail::request_startup(const StartupGate& gate,milliseconds timeout,Monitor* monitor) {
    auto packet = startup_scope(gate.policy);
    if (packet.empty() || timeout.count()<=0 || timeout.count()>INT_MAX) return Status::Invalid;
    const auto n = packet.size();
    packet.resize(n+nonce_size);
    if (getrandom(packet.data()+n,nonce_size,GRND_NONBLOCK)!=nonce_size) return Status::Lost;
    const auto interval = duration_cast<microseconds>(gate.policy.lease).count();
    const auto expires = now()+interval;
    auto status = gate.channel.send_packet(packet);
    if (status!=Status::Ok) return status;
    ipc::Packet response;
    status = gate.channel.receive_packet(gate.supervisor,response,std::min(timeout,remaining(expires)));
    if (status!=Status::Ok) return status;
    packet[4] = approved;
    if (response!=packet) return Status::Conflict;
    if (now()>=expires) return Status::Timeout;
    if (!supervisor_connected(gate)) return Status::Lost;
    if (monitor) {
        monitor->nonce.assign(packet.end()-nonce_size,packet.end());
        monitor->interval = interval;
        monitor->expires = expires;
    }
    return Status::Ok;
}

Status detail::Monitor::send(const StartupGate& gate,bool finish) {
    if (!pending.empty() || sequence==UINT64_MAX || nonce.size()!=nonce_size) return Status::Invalid;
    issued = now();
    if (issued>=expires) return Status::Timeout;
    pending = challenge(finish ? finish_run : renew,nonce,++sequence,issued);
    const auto status = gate.channel.send_packet(pending);
    pending[4] = finish ? finished : renewed;
    return status;
}

Status detail::Monitor::accept(const StartupGate& gate,milliseconds wait) {
    if (pending.empty()) return Status::Conflict;
    ipc::Packet reply;
    auto status = gate.channel.receive_packet(gate.supervisor,reply,std::min(wait,remaining(expires)));
    if (status!=Status::Ok) return status;
    if (now()>=expires) return Status::Timeout;
    if (reply!=pending) return Status::Conflict;
    // Account for the entire round trip. A late reply never restores a lease.
    expires = issued+interval;
    pending.clear();
    return Status::Ok;
}

Status detail::Monitor::finish(const StartupGate& gate) {
    if (!pending.empty()) {
        const auto status = accept(gate,remaining(expires));
        if (status!=Status::Ok) return status;
    }
    const auto status = send(gate,true);
    return status==Status::Ok ? accept(gate,remaining(expires)) : status;
}

namespace {
Status approve(const ipc::Channel& channel,pid_t master,const StartupPolicy& expected,
               milliseconds timeout,const std::function<bool(bool)>& verify,ipc::Packet& nonce) {
    auto scope = detail::startup_scope(expected);
    if (scope.empty() || master<=0 || master==getpid() || timeout.count()<=0 ||
        timeout.count()>INT_MAX) return Status::Invalid;
    ipc::Packet packet;
    auto status = channel.receive_packet(master,packet,timeout);
    if (status!=Status::Ok) return status;
    if (packet.size()!=scope.size()+nonce_size ||
        !std::equal(scope.begin(),scope.end(),packet.begin())) return Status::Conflict;
    nonce.assign(packet.end()-nonce_size,packet.end());
    if (!verify(true)) return Status::Lost;
    packet[4] = approved;
    return channel.send_packet(packet);
}
}  // namespace

Status detail::serve_monitor(const ipc::Channel& channel,pid_t master,const StartupPolicy& expected,
                             milliseconds timeout,const std::function<bool(bool)>& verify) {
    ipc::Packet nonce;
    auto status = approve(channel,master,expected,timeout,verify,nonce);
    if (status!=Status::Ok) return status;
    const auto interval = duration_cast<microseconds>(expected.lease).count();
    Time last = 0,expires = now()+interval;
    for (std::uint64_t seq=1; seq; ++seq) {
        ipc::Packet packet;
        status = channel.receive_packet(master,packet,remaining(expires));
        if (status!=Status::Ok) return status;
        ipc::wire::Reader r{packet};
        if (r.get(4)!=magic) return Status::Invalid;
        const auto op = static_cast<unsigned>(r.get(1));
        if ((op!=renew && op!=finish_run) || r.get()!=seq) return Status::Conflict;
        const auto issued = r.time();
        if (!r.valid || issued<last || issued>now() || packet!=challenge(op,nonce,seq,issued))
            return Status::Stale;
        if (now()>=expires || issued+interval<=now()) return Status::Timeout;
        if (!verify(false)) return Status::Lost;
        if (now()>=expires) return Status::Timeout;
        packet[4] = op==renew ? renewed : finished;
        status = channel.send_packet(packet);
        if (status!=Status::Ok || op==finish_run) return status;
        last = issued;
        expires = issued+interval;
    }
    return Status::Invalid;
}

Status authorize_startup(const ipc::Channel& channel,pid_t master,
        const StartupPolicy& expected,NvidiaReset& guard,milliseconds timeout) {
    ipc::Packet nonce;
    return approve(channel,master,expected,timeout,[&](bool) {
        return guard.check_isolation(expected.gpu)==ResetStatus::Verified;
    },nonce);
}

Status supervise_runtime(const ipc::Channel& channel,pid_t master,
        const StartupPolicy& expected,NvidiaReset& guard,milliseconds timeout) {
    return detail::serve_monitor(channel,master,expected,timeout,[&](bool initial) {
        return (initial ? guard.check_isolation(expected.gpu) : guard.recheck_isolation())
            ==ResetStatus::Verified;
    });
}
}  // namespace andormu::edge
