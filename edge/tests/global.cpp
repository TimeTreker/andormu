#include "andormu/edge/global.hpp"
#include "check.hpp"
#include "fixtures.hpp"
#include <thread>

using namespace andormu::edge;
using namespace fixtures;
namespace {
constexpr RunId run{1,2,7,41};
constexpr Owner owner{1,5};
Time at = 0;
using Authority = std::unique_ptr<GlobalScheduler>;
using Leases = std::map<std::string,Lease>;
auto admit(const Graph& g,const Leases& leases) {
    return GlobalScheduler::create(run,g,std::get<Plan>(compile(g)),leases,[]{return at;});
}
Authority single() {
    auto t = source("B","gpu",0,8,17);
    t.release = 3;
    return std::get<Authority>(admit({"v1",{t}},{{"B",{owner,10}}}));
}
}  // namespace

int main() {
    auto g = chains();
    Leases leases{{"B",{owner,10}},{"D",{{2,7},50}}};
    auto global = std::get<Authority>(admit(g,leases));
    const auto b = global->lookup("B")->grant, d = global->lookup("D")->grant;
    CHECK(b.earliest==3 && b.latest==3 && b.tail==11 && d.earliest==11);
    CHECK(d.latest==11 && d.tail==26); // fixed consumer E
    CHECK(global->consume(d)==Decision::Early);
    auto bad = b;
    ++bad.owner.boot;
    CHECK(global->consume(bad)==Decision::Stale);
    bad = b;
    ++bad.latest;
    CHECK(global->consume(bad)==Decision::Stale);
    at = 3;
    CHECK(global->consume(b)==Decision::Started);
    CHECK(!global->cancel(b) && !global->complete(b));
    CHECK(global->submitted(b) && !global->submitted(b));
    at = 11;
    CHECK(global->consume(d)==Decision::Blocked);
    CHECK(global->complete(b) && !global->complete(b));
    CHECK(global->consume(d)==Decision::Started);
    CHECK(global->unknown(d) && !global->cancel(d));
    CHECK(global->lane("gpu")->isolated && global->lane("gpu")->released==1);

    leases.erase("B");
    CHECK(failed(admit(g,leases),Error::ResourceConflict));
    leases["B"] = {{2,6},10};
    CHECK(failed(admit(g,leases),Error::InvalidProgram));
    leases["B"] = {owner,3};
    CHECK(failed(admit(g,leases),Error::InvalidTime));

    // G1: exact latest, expiry and an in-flight tail.
    global = single();
    const auto grant = global->lookup("B")->grant;
    CHECK(grant.latest==9 && grant.tail==17);
    at = 9;
    CHECK(global->consume(grant)==Decision::Started);
    CHECK(global->submitted(grant));
    at = 10;
    CHECK(global->consume(grant)==Decision::Closed && global->lane("gpu")->released==0);
    CHECK(global->isolate("gpu"));
    at = 17;
    CHECK(global->complete(grant) && global->lane("gpu")->released==1);
    CHECK(global->lookup("B")->completed==17 && global->lane("gpu")->isolated);
    global = single();
    at = 10;
    CHECK(global->consume(grant)==Decision::Expired && global->lane("gpu")->released==1);

    // G2: one successor at 52 constrains the last possible start to 44.
    auto second = source("second","gpu",1,1,80);
    second.release = 52;
    Graph pair{"g2",{source("first","gpu",0,8,80),second}};
    global = std::get<Authority>(admit(pair,{{"first",{owner,50}},{"second",{owner,80}}}));
    CHECK(global->lookup("first")->grant.latest==44);
    CHECK(global->lookup("first")->grant.tail==52);
    at = 45;
    CHECK(global->consume(global->lookup("first")->grant)==Decision::Expired);

    // G3: consecutive cancellations cannot close the running predecessor.
    Graph sequence{"g3",{}};
    leases.clear();
    for (unsigned i=0; i<4; ++i) {
        const auto id = std::to_string(i);
        sequence.tasks.push_back(source(id,"gpu",i,2));
        leases[id] = {owner,50};
    }
    global = std::get<Authority>(admit(sequence,leases));
    at = 0;
    auto first = global->lookup("0")->grant, last = global->lookup("3")->grant;
    CHECK(global->consume(first)==Decision::Started && global->submitted(first));
    CHECK(global->cancel(global->lookup("1")->grant));
    CHECK(global->cancel(global->lookup("2")->grant));
    at = 6;
    CHECK(global->consume(last)==Decision::Blocked && global->lane("gpu")->released==0);
    CHECK(global->complete(first) && global->lane("gpu")->released==3);
    at = 5;
    CHECK(global->consume(last)==Decision::Isolated);

    at = 8;
    for (int i=0; i<100; ++i) {
        global = single();
        bool cancelled = false;
        std::thread other([&]{cancelled = global->cancel(grant);});
        auto decision = global->consume(grant);
        other.join();
        CHECK((cancelled && decision==Decision::Closed) ||
              (!cancelled && decision==Decision::Started));
        CHECK(global->consume(grant)==Decision::Closed);
    }
    // Seal and consume serialize. An earlier start still owns the resource.
    for (int i=0; i<50; ++i) {
        global = single();
        std::thread other([&]{CHECK(global->seal("gpu"));});
        const auto result = global->consume(grant);
        other.join();
        CHECK(global->seal("gpu") && !global->seal("unknown"));
        auto view = global->inventory("gpu").value();
        CHECK(view.state.isolated && view.reservations.size()==1);
        if (result==Decision::Started) {
            CHECK(!view.state.released && view.reservations[0].stage==Stage::Submitting);
            CHECK(global->submitted(grant) && global->complete(grant));
        } else {
            CHECK(result==Decision::Closed && view.state.released==1);
            CHECK(view.reservations[0].stage==Stage::Cancelled);
        }
        CHECK(global->lane("gpu")->released==1 && !global->inventory("unknown"));
    }
}
