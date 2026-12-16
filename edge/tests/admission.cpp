#include "../src/admission.hpp"
#include "../src/storage.hpp"
#include "andormu/edge/reconciliation.hpp"
#include "fixtures.hpp"
#include "recovery_fixture.hpp"
#include <algorithm>

using namespace andormu::edge;
using namespace std::chrono_literals;
using namespace andormu::edge::ipc;

namespace {
constexpr RunId run{101,10,8,2};
constexpr Owner owner{3,7};
const Graph graph{"cpu",{fixtures::source("read","lane",0,50000,200000)}};
const auto plan = std::get<Plan>(compile(graph));
const StartupPolicy policy{{"0000:01:00.0",0x2b85,0x10de,0x2059,7},
                           {prior_boot,123,55,4,5,512},{{run,owner,fingerprint(plan)}}};

enum class Reply { Approve, WrongScope, Unverified, Corrupt, Replay, Silence };
void service(Channel& channel,pid_t parent,StartupPolicy expected,Reply reply) {
    if (reply==Reply::WrongScope || reply==Reply::Unverified) {
        NvidiaReset guard(expected.gpu);
        if (reply==Reply::WrongScope) ++expected.gpu.group;
        auto status = authorize_startup(channel,parent,expected,guard,2s);
        CHECK(status==(reply==Reply::WrongScope ? Status::Conflict : Status::Lost));
        return;
    }
    Packet packet;
    CHECK(channel.receive_packet(parent,packet,2s)==Status::Ok);
    auto scope = detail::startup_scope(expected);
    CHECK(packet.size()==scope.size()+16 && std::equal(scope.begin(),scope.end(),packet.begin()));
    if (reply==Reply::Replay) {
        // Save the answer to the first challenge and present it for the next.
        CHECK(channel.send_packet(packet)==Status::Ok);
        Packet next;
        CHECK(channel.receive_packet(parent,next,2s)==Status::Ok);
        CHECK(next!=packet && next.size()==packet.size());
    }
    if (reply!=Reply::Silence) {
        packet[4] = 2;
        if (reply==Reply::Corrupt) packet.back() ^= 1;
        CHECK(channel.send_packet(packet)==Status::Ok);
    }
    CHECK(channel.receive_packet(parent,packet,4s)==Status::Lost);
}

void protocol() {
    auto bad = policy;
    bad.slices.push_back(bad.slices.front());
    CHECK(detail::startup_scope(bad).empty());
    ++bad.slices.back().local.domain;
    const auto two = detail::startup_scope(bad);
    std::reverse(bad.slices.begin(),bad.slices.end());
    CHECK(!two.empty() && detail::startup_scope(bad)==two);
    ++bad.slices.back().run.epoch;
    CHECK(detail::startup_scope(bad).empty());
    bad = policy;
    bad.witness.volume = 0;
    CHECK(detail::startup_scope(bad).empty());
    bad = policy;
    bad.gpu.bdf = "../";
    CHECK(detail::startup_scope(bad).empty());
    for (auto mode : {Reply::Approve,Reply::WrongScope,Reply::Unverified,Reply::Corrupt,
                      Reply::Replay,Reply::Silence}) {
        auto [client,server] = Channel::pair();
        const auto parent = getpid();
        auto pid = fork();
        CHECK(pid>=0);
        if (!pid) {
            client.close();
            service(server,parent,policy,mode);
            _exit(0);
        }
        server.close();
        StartupGate gate{policy,"",pid,std::move(client)};
        if (mode==Reply::Replay) CHECK(detail::request_startup(gate,2s)==Status::Conflict);
        auto result = detail::request_startup(gate,mode==Reply::Silence ? 100ms : 2s);
        CHECK(result==(mode==Reply::Approve ? Status::Ok : mode==Reply::Silence ? Status::Timeout :
            mode==Reply::Corrupt || mode==Reply::Replay ? Status::Conflict : Status::Lost));
        gate.channel.close();
        joined(pid);
    }
}

enum class Case { WrongPlan, TooSmall, SameBoot, WrongVolume, Unqualified, Legacy, Damage, Deny, Pass };
void deployment(Case mode,StorageProfile profile) {
    Directory activation("."),receipts("."),trial(".");
    auto expected = policy;
    if (profile.status==StorageStatus::Ok) expected.witness.volume = profile.volume;
    if (mode==Case::WrongVolume) ++expected.witness.volume;
    if (mode==Case::WrongPlan) ++expected.slices[0].digest;
    if (mode==Case::TooSmall) expected.witness.bytes = 256;
    {
        auto file = detail::DurableFile::open(trial.path,true);
        CHECK(file);
        if (mode==Case::SameBoot) expected.witness.boot = file->boot();
        CHECK(file->save(detail::trial_record(expected.witness)));
    }
    if (mode!=Case::SameBoot) trial.previous();
    auto [client,server] = Channel::pair();
    const auto master = getpid();
    const auto supervisor = fork();
    CHECK(supervisor>=0);
    if (!supervisor) {
        client.close();
        if (mode==Case::Pass)
            CHECK(detail::serve_monitor(server,master,expected,2s,[](bool){return true;})==Status::Ok);
        else if (mode==Case::Deny)
            service(server,master,expected,Reply::Unverified);
        else {
            Packet unused;
            CHECK(server.receive_packet(master,unused,4s)==Status::Lost);
        }
        _exit(0);
    }
    server.close();
    auto [a,b] = Channel::pair();
    auto worker = fork();
    CHECK(worker>=0);
    if (!worker) {
        client.close();
        a.close();
        if (mode==Case::Damage) {
            const auto& s = expected.slices.front();
            const auto volume = expected.witness.volume;
            CHECK(b.send({s,Kind::Register,1,0,0,{},volume})==Status::Ok);
            Message m{};
            CHECK(b.receive(master,m,3s)==Status::Ok && m.kind==Kind::Load);
            trial.corrupt();
            CHECK(b.send({s,Kind::Ready,2,0,0,{},volume})==Status::Ok);
            CHECK(b.receive(master,m,3s)==Status::Lost);
            _exit(0);
        }
        CpuProgram p;
        p.cpu_lanes.insert("lane");
        p.callbacks["read"] = [mode](const CpuCall&) { CHECK(mode==Case::Pass); return 1; };
        std::optional<std::uint64_t> volume = expected.witness.volume;
        if (mode==Case::Legacy) volume.reset();
        auto report = serve_cpu(std::move(b),master,run,owner,graph,plan,std::move(p),
                                4s,receipts.path,volume);
        CHECK((report.status==Status::Ok)==(mode==Case::Pass));
        _exit(0);
    }
    b.close();
    std::vector<CpuDomain> domains;
    domains.push_back({owner,worker,std::move(a),graph,plan});
    RuntimeMaster runtime(run,{expected,trial.path,supervisor,std::move(client)});
    CHECK(runtime.permit()->state()==PermitState::Waiting);
    auto report = runtime.run(std::move(domains),3s,150ms,activation.path);
    CHECK(runtime.permit()->state()==PermitState::Revoked);
    joined(worker);
    joined(supervisor);
    if (mode==Case::Pass) {
        CHECK(report.status==Status::Ok && report.startup==StartupStage::Admitted);
        CHECK(report.activation>0 && report.domains.at(owner.domain).stopped);
        CHECK(recover_runtime(activation.path,run,{{owner,graph,plan,receipts.path}}).status==Status::Ok);
        return;
    }
    CHECK(report.status!=Status::Ok && !report.activation);
    CHECK(!std::filesystem::exists(activation.path+"/image"));
    CHECK(!std::filesystem::exists(receipts.path+"/image"));
    CHECK(report.domains.at(owner.domain).records.empty());
    if (mode==Case::WrongPlan) CHECK(report.startup==StartupStage::Policy && report.status==Status::Stale);
    if (mode==Case::TooSmall) CHECK(report.startup==StartupStage::Policy && report.status==Status::Full);
    if (mode==Case::Legacy) CHECK(report.startup==StartupStage::Workers && report.status==Status::Stale);
    if (mode==Case::SameBoot) CHECK(report.storage==StorageStatus::SameBoot);
    if (mode==Case::WrongVolume) CHECK(report.storage==StorageStatus::Changed);
    if (mode==Case::Unqualified) CHECK(report.startup==StartupStage::Storage);
    if (mode==Case::Damage) CHECK(report.storage==StorageStatus::Readback);
    if (mode==Case::Deny) CHECK(report.startup==StartupStage::Supervisor && report.status==Status::Lost);
}
}  // namespace

int main() {
    protocol();
    auto profile = inspect_storage(".");
    deployment(Case::WrongPlan,profile);
    deployment(Case::TooSmall,profile);
    if (profile.status==StorageStatus::Ok) {
        for (auto mode : {Case::SameBoot,Case::WrongVolume,Case::Legacy,Case::Damage,Case::Deny,Case::Pass})
            deployment(mode,profile);
    } else deployment(Case::Unqualified,profile);
}
