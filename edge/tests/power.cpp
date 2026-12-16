#include "andormu/edge/arbiter.hpp"
#include "andormu/edge/pci_reset.hpp"
#include "recovery_fixture.hpp"

using namespace andormu::edge;
using namespace std::chrono_literals;
using ipc::Status;

#ifdef EDGE_TEST_RENAME_CUTS
// Test-binary-only fault injection. Kill the writer after data sync, or
// after atomic replacement but before the directory flush and IPC reply.
static int cut_point = 0;
extern "C" int __real_renameat(int,const char*,int,const char*);
extern "C" int __wrap_renameat(int from,const char* a,int to,const char* b) {
    if (cut_point==1) _exit(0);
    const auto rc = __real_renameat(from,a,to,b);
    if (cut_point==2 && rc==0) _exit(0);
    return rc;
}
#endif

namespace {
constexpr RunId root{1,1,7,41}, source{1,1,8,42}, target{2,2,9,43};
const ColdStart restart{prior_boot,source,target,15};
constexpr Ruling prior{{15,81,root,source,110,120},Verdict::Commit};
constexpr Ruling fresh{{17,90,source,target,10,20},Verdict::Commit};
Time clock_at() { return 1; }
bool verify(const ColdStart& scope) { return scope.source==source && scope.target==target; }

void request(const Directory& dir,const Ruling& policy,Status expected,Time at) {
    auto [client,server] = ipc::Channel::pair();
    const auto parent = getpid();
    const auto child = fork();
    CHECK(child>=0);
    if (!child) {
        client.close();
        auto a = EpochArbiter::recover(dir.path,root,7,0,[=]{return at;});
        CHECK(a && a->serve(server,parent,policy,2s)==expected);
        _exit(0);
    }
    server.close();
    auto reply = request_ruling(client,child,policy.key,2s);
    if (expected==Status::Ok || expected==Status::Duplicate)
        CHECK(reply && reply->verdict==policy.verdict);
    else CHECK(!reply);
    joined(child);
}
void previous(const Directory& dir) {
    CHECK(EpochArbiter::provision(dir.path,root,clock_at));
    request(dir,prior,Status::Ok,100);
    dir.previous();
    CHECK(!EpochArbiter::recover(dir.path,root,7,0,clock_at));
}
}  // namespace

int main() {
    Directory dir;
    previous(dir);
    const auto recover = [&](const ColdStart& scope) {
        return EpochArbiter::recover_after_power_loss(dir.path,root,scope,verify,clock_at);
    };
    auto bad = restart;
    ++bad.min_transition;
    CHECK(!recover(bad));
    bad = restart;
    ++bad.source.version;
    CHECK(!recover(bad));
    bad = restart;
    bad.previous_boot[0] = 'a';
    CHECK(!recover(bad));
    bad = restart;
    bad.target.session = source.session;
    CHECK(!bad.valid());
    bad = restart;
    bad.target.master_boot = source.master_boot;
    CHECK(!bad.valid());
    bad = restart;
    bad.target.epoch = source.epoch;
    CHECK(!bad.valid());
    CHECK(!EpochArbiter::recover_after_power_loss(dir.path,root,restart,{},clock_at));
    CHECK(!EpochArbiter::recover_after_power_loss(dir.path,root,restart,
        [](const ColdStart&){return false;},clock_at));
    CHECK(!EpochArbiter::recover_after_power_loss(dir.path,root,restart,
        [](const ColdStart&) -> bool {throw 1;},clock_at));
    NvidiaReset missing(NvidiaFunction{});
    CHECK(!EpochArbiter::recover_after_power_loss(dir.path,root,restart,
        [&](const ColdStart& scope) {
            return verify(scope) && missing.reset_and_verify()==ResetStatus::Verified;
        },clock_at));
    CHECK(missing.reset_and_verify()==ResetStatus::AlreadyTried);
    auto a = recover(restart);
    CHECK(a && a->current()==source && a->last()->key==prior.key && a->pending_target()==target);
    a.reset();
    CHECK(!recover(restart));
    request(dir,prior,Status::Stale,1); // same requester PID as before power loss
    auto rival = fresh;
    ++rival.key.target.version;
    request(dir,rival,Status::Stale,1);
    auto abort = fresh;
    abort.key.id = 16;
    abort.verdict = Verdict::Abort;
    request(dir,abort,Status::Ok,1);
    request(dir,rival,Status::Stale,2);
    request(dir,fresh,Status::Ok,2);
    request(dir,fresh,Status::Duplicate,3);
    auto committed = EpochArbiter::recover(dir.path,root,9,17,clock_at);
    CHECK(committed && committed->current()==target && !committed->pending_target());

    Directory torn;
    previous(torn);
    std::filesystem::copy_file(torn.path+"/image",torn.path+"/pending");
    torn.corrupt();
    CHECK(!EpochArbiter::recover_after_power_loss(torn.path,root,restart,verify,clock_at));
    CHECK(!EpochArbiter::provision(torn.path,root,clock_at));
    Directory repeated;
    previous(repeated);
    CHECK(EpochArbiter::recover_after_power_loss(repeated.path,root,restart,verify,clock_at));
    const std::string intermediate = "93a73265-d491-43ea-af6b-335c61f33fe1";
    repeated.previous(intermediate);
    auto again = restart;
    again.previous_boot = intermediate;
    CHECK(!EpochArbiter::recover_after_power_loss(repeated.path,root,again,verify,clock_at));
    again.target = {3,3,10,44};
    auto replaced = EpochArbiter::recover_after_power_loss(repeated.path,root,again,
        [&](const ColdStart& s){return s.target==again.target;},clock_at);
    CHECK(replaced && replaced->pending_target()==again.target && replaced->last()->key==prior.key);
#ifdef EDGE_TEST_RENAME_CUTS
    for (int point : {1,2}) {
        Directory crash;
        previous(crash);
        auto pid = fork();
        CHECK(pid>=0);
        if (!pid) {
            cut_point = point;
            EpochArbiter::recover_after_power_loss(crash.path,root,restart,verify,clock_at);
            _exit(1);
        }
        joined(pid);
        CHECK(std::filesystem::exists(crash.path+"/pending")== (point==1));
        auto same = EpochArbiter::recover(crash.path,root,8,15,clock_at);
        if (point==1) {
            CHECK(!same);
            same = EpochArbiter::recover_after_power_loss(crash.path,root,restart,verify,clock_at);
        }
        CHECK(same && same->current()==source && same->pending_target()==target);
        CHECK(!std::filesystem::exists(crash.path+"/pending"));
    }
#endif
}
