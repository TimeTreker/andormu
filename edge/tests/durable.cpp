#include "andormu/edge/arbiter.hpp"
#include "recovery_fixture.hpp"
#include <sys/socket.h>

using namespace andormu::edge;
using namespace std::chrono_literals;
using ipc::Status;
namespace {
constexpr RunId anchor{1,10,7,41}, next{1,10,8,42}, later{1,10,9,43};
constexpr Ruling first{{15,81,anchor,next,16,20},Verdict::Commit};
constexpr Ruling second{{16,82,next,later,30,35},Verdict::Abort};
Time clock_at() { return 5; }

// Each attempt uses a different process. _exit deliberately skips destructors.
void attempt(const Directory& dir,Ruling policy,Status expected,Time now=5,bool drop=false,
             bool fail_write=false) {
    auto [client,server] = ipc::Channel::pair();
    const auto parent = getpid();
    const auto child = fork();
    CHECK(child>=0);
    if (!child) {
        client.close();
        auto a = EpochArbiter::recover(dir.path,anchor,7,0,[=]{return now;});
        CHECK(a);
        if (fail_write) CHECK(std::filesystem::create_directory(dir.path+"/pending"));
        CHECK(a->serve(server,parent,policy,2s)==expected);
        if (fail_write) {
            CHECK(!a->last() && a->current()==anchor);
            CHECK(a->serve(server,parent,policy,2s)==Status::Lost);
        }
        _exit(0);
    }
    server.close();
    if (drop) CHECK(shutdown(client.fd(),SHUT_RD)==0);
    auto reply = request_ruling(client,child,policy.key,2s);
    if (expected==Status::Ok || expected==Status::Duplicate)
        CHECK(reply && reply->key==policy.key && reply->verdict==policy.verdict);
    else CHECK(!reply);
    joined(child);
}
}  // namespace

int main() {
    Directory dir;
    CHECK(!EpochArbiter::recover(dir.path,anchor,7,0,clock_at));
    auto initial = EpochArbiter::provision(dir.path,anchor,clock_at);
    CHECK(initial && !initial->last());
    CHECK(!EpochArbiter::provision(dir.path,anchor,clock_at));
    CHECK(!EpochArbiter::recover(dir.path,anchor,7,0,clock_at));
    initial.reset();
    attempt(dir,first,Status::Lost,5,true);
    CHECK(!EpochArbiter::recover(dir.path,next,8,15,clock_at));
    CHECK(!EpochArbiter::recover(dir.path,anchor,9,15,clock_at));
    CHECK(!EpochArbiter::recover(dir.path,anchor,8,16,clock_at));
    std::ofstream(dir.path+"/pending") << "partial";
    auto saved = EpochArbiter::recover(dir.path,anchor,8,15,clock_at);
    CHECK(saved && saved->current()==next && saved->last()->key==first.key);
    saved.reset();
    attempt(dir,first,Status::Duplicate,20);
    attempt(dir,{first.key,Verdict::Abort},Status::Conflict);
    attempt(dir,{{16,82,anchor,later,30,35},Verdict::Commit},Status::Stale);
    attempt(dir,second,Status::Ok,7);
    attempt(dir,second,Status::Duplicate);
    auto veto = EpochArbiter::recover(dir.path,anchor,8,16,clock_at);
    CHECK(veto && veto->current()==next && veto->last()->verdict==Verdict::Abort);
    veto.reset();
    const Ruling third{{17,83,next,later,30,35},Verdict::Commit};
    attempt(dir,third,Status::Stale,6); // rollback from the saved observation
    attempt(dir,third,Status::Stale,9);
    dir.corrupt();
    CHECK(!EpochArbiter::recover(dir.path,anchor,7,0,clock_at));
    std::filesystem::resize_file(dir.path+"/image",4);
    CHECK(!EpochArbiter::recover(dir.path,anchor,7,0,clock_at));
    CHECK(std::filesystem::remove(dir.path+"/image"));
    CHECK(!EpochArbiter::recover(dir.path,anchor,7,0,clock_at));
    CHECK(!EpochArbiter::provision(dir.path,anchor,clock_at));

    Directory fault;
    CHECK(EpochArbiter::provision(fault.path,anchor,clock_at));
    attempt(fault,first,Status::Lost,5,false,true);
    CHECK(std::filesystem::remove(fault.path+"/pending"));
    auto unchanged = EpochArbiter::recover(fault.path,anchor,7,0,clock_at);
    CHECK(unchanged && !unchanged->last() && unchanged->current()==anchor);
}
