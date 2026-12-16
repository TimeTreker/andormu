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
constexpr unsigned magic = 0x41444d01; // ADM v1
constexpr std::size_t nonce_size = 16;
constexpr unsigned request = 1,approved = 2;
}  // namespace

ipc::Packet detail::startup_scope(const StartupPolicy& policy) {
    const auto& gpu = policy.gpu;
    const auto& r = policy.witness;
    if (!valid_function(gpu) || !r.volume || !valid_receipt(r) ||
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
    // No more packets are allowed after the decision. A closed peer or
    // queued duplicate cannot authorize an activation.
    pollfd peer{gate.channel.fd(),POLLIN,0};
    return peer.fd>=0 && poll(&peer,1,0)==0;
}

Status detail::request_startup(const StartupGate& gate,milliseconds timeout) {
    auto packet = startup_scope(gate.policy);
    if (packet.empty() || timeout.count()<=0 || timeout.count()>INT_MAX) return Status::Invalid;
    const auto n = packet.size();
    packet.resize(n+nonce_size);
    if (getrandom(packet.data()+n,nonce_size,GRND_NONBLOCK)!=nonce_size) return Status::Lost;
    auto status = gate.channel.send_packet(packet);
    if (status!=Status::Ok) return status;
    ipc::Packet response;
    status = gate.channel.receive_packet(gate.supervisor,response,timeout);
    if (status!=Status::Ok) return status;
    packet[4] = approved;
    if (response!=packet) return Status::Conflict;
    return supervisor_connected(gate) ? Status::Ok : Status::Lost;
}

Status authorize_startup(const ipc::Channel& channel,pid_t master,
        const StartupPolicy& expected,NvidiaReset& guard,milliseconds timeout) {
    auto scope = detail::startup_scope(expected);
    if (scope.empty() || master<=0 || master==getpid() || timeout.count()<=0 ||
        timeout.count()>INT_MAX) return Status::Invalid;
    ipc::Packet packet;
    auto status = channel.receive_packet(master,packet,timeout);
    if (status!=Status::Ok) return status;
    if (packet.size()!=scope.size()+nonce_size ||
        !std::equal(scope.begin(),scope.end(),packet.begin())) return Status::Conflict;
    if (guard.check_isolation(expected.gpu)!=ResetStatus::Verified) return Status::Lost;
    packet[4] = approved;
    return channel.send_packet(packet);
}
}  // namespace andormu::edge
