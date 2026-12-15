#include "andormu/edge/arbiter.hpp"
#include "transition_fixture.hpp"

#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

using namespace std::chrono;
namespace {
using ipc::Status;
enum class Case { Success, Veto, StalePolicy, Expired, WrongReply, Lost, WrongPid, LostReply };

void exercise(Case scenario) {
    Time now = 0;
    Mode old(now,StartMode::Active), next(now,StartMode::Standby);
    auto [client,server] = ipc::Channel::pair();
    const auto parent = getpid();
    pid_t child = -1;
    auto m = std::get<Manager>(ModeManager::prepare(*old.state,*next.state,change(),
        [&](const TransitionKey& k){return request_ruling(client,child,k,2s);}));
    // Preinstall the decision policy before either side receives a message.
    Ruling policy{m->key(),scenario==Case::Veto ? Verdict::Abort : Verdict::Commit};
    if (scenario==Case::StalePolicy) ++policy.key.digest;
    child = fork();
    CHECK(child>=0);
    if (!child) {
        client.close();
        if (scenario==Case::Lost) _exit(0);
        if (scenario==Case::WrongReply) {
            ipc::Packet request;
            CHECK(server.receive_packet(parent,request,2s)==Status::Ok);
            request[4] = 2; // Commit with a changed activation boundary
            request.back() ^= 1;
            CHECK(server.send_packet(request)==Status::Ok);
            _exit(0);
        }
        if (scenario==Case::Expired) now = policy.key.decide_before;
        EpochArbiter supervisor(policy.key.source,[&]{return now;});
        const auto pid = scenario==Case::WrongPid ? parent+100000 : parent;
        const auto status = supervisor.serve(server,pid,policy,2s);
        if (scenario==Case::StalePolicy) CHECK(status==Status::Conflict);
        else if (scenario==Case::Expired || scenario==Case::WrongPid) CHECK(status==Status::Stale);
        else if (scenario==Case::LostReply) CHECK(status==Status::Lost);
        else CHECK(status==Status::Ok);
        if (scenario==Case::Success) {
            CHECK(supervisor.current()==policy.key.target);
            CHECK(supervisor.serve(server,parent,policy,2s)==Status::Duplicate);
            auto rival = policy;
            ++rival.key.id;
            ++rival.key.target.epoch;
            CHECK(supervisor.serve(server,parent,rival,2s)==Status::Stale);
            CHECK(supervisor.current()==policy.key.target);
        } else if (scenario==Case::LostReply) {
            CHECK(supervisor.current()==policy.key.target && supervisor.last()->verdict==Verdict::Commit);
        } else {
            CHECK(supervisor.current()==policy.key.source);
            CHECK(supervisor.last().has_value()==(scenario==Case::Veto));
        }
        _exit(0);
    }
    server.close();
    CHECK(m->drain() && m->reconcile());
    install(*m);
    if (scenario==Case::LostReply) CHECK(shutdown(client.fd(),SHUT_RD)==0);
    const auto phase = m->decide();
    if (scenario==Case::Success) {
        CHECK(phase==Phase::Committed && next.pool->standby());
        auto duplicate = request_ruling(client,child,m->key(),2s);
        CHECK(duplicate && duplicate->verdict==Verdict::Commit);
        auto rival = m->key();
        ++rival.id;
        ++rival.target.epoch;
        CHECK(!request_ruling(client,child,rival,2s));
        now = 20;
        CHECK(m->activate()==Phase::Active);
        auto t = next.start();
        CHECK(next.gpu->poll(t)==GpuStatus::Completed);
        CHECK(next.state->commit("p",8,3,t,{2},{reader})==Publish::Committed);
        CHECK(next.pool->release(t.buffers.back()) && next.pool->release({t.buffers.back().ref,reader}));
    } else {
        CHECK(phase==(scenario==Case::Veto ? Phase::Aborted : Phase::Isolated));
        CHECK(next.pool->sealed() && old.pool->sealed());
        CHECK(!next.pool->acquire(writer,layout));
    }
    int status;
    CHECK(waitpid(child,&status,0)==child && WIFEXITED(status) && !WEXITSTATUS(status));
}
}  // namespace
int main() {
    for (auto scenario : {Case::Success,Case::Veto,Case::StalePolicy,Case::Expired,
                          Case::WrongReply,Case::Lost,Case::WrongPid,Case::LostReply}) exercise(scenario);
}
