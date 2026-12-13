#include "andormu/edge/simulator.hpp"
#include "check.hpp"
#include "fixtures.hpp"

#include <algorithm>
#include <limits>

using namespace andormu::edge;
using namespace fixtures;

int main() {
    auto plan = std::get<Plan>(compile(timed()));
    for (Time cost : {13,32}) {
        auto t = std::get<Trace>(simulate(plan,{{"plan",cost}}));
        CHECK(t.size() == 4 && t[1].at == 40 + cost);
        CHECK(t[2].at == 80 && t[2].phase == Phase::Started);
        CHECK(t[2].snapshot->inputs.at(0).producer == "plan");
    }
    for (Time cost : {33,34}) {
        auto t = std::get<Trace>(simulate(plan,{{"plan",cost}}));
        CHECK(t.size() == 3 && t[1].overrun);
        CHECK(t.back().phase == Phase::Rejected && t.back().issue->code == Error::Cutoff);
    }
    auto expiry = std::get<Trace>(simulate(plan,{{"plan",41}}));
    CHECK(expiry[1].issue->code == Error::MissingInput);
    CHECK(expiry[2].phase == Phase::Expired && expiry[2].released == 1);
    CHECK(failed(simulate(plan,{{"unknown",1}}),Error::InvalidInjection));
    CHECK(failed(simulate(plan,{{"plan",2},{"plan",{}}}),Error::InvalidInjection));
    CHECK(failed(simulate(plan,{{"plan",0}}),Error::InvalidInjection));
    CHECK(failed(simulate(plan,{{"plan",std::numeric_limits<Time>::max()}}),
                 Error::InvalidInjection));

    Graph g{"g3",{source("A","gpu",1,2),source("B","gpu",2,2),
                  source("C","gpu",3,2),source("D","gpu",4,2)}};
    auto gpu = std::get<Plan>(compile(g));
    auto busy = std::get<Trace>(simulate(gpu,{{"A",9},{"B",{}},{"C",{}}}));
    CHECK(busy.size() == 5 && busy[1].phase == Phase::Cancelled && busy[1].released == 0);
    CHECK(busy[3].at == 6 && busy[3].issue->code == Error::Blocked);
    CHECK(busy.back().at == 9 && busy.back().released == 4 && busy.back().overrun);
    auto tie = std::get<Trace>(simulate(gpu,{{"A",6},{"B",{}},{"C",{}}}));
    CHECK(tie[3].at == 6 && tie[3].phase == Phase::Completed && tie[3].released == 3);
    CHECK(tie[4].at == 6 && tie[4].phase == Phase::Started && tie[4].task == "D");

    g = chains();
    auto a = std::get<Trace>(simulate(std::get<Plan>(compile(g))));
    std::reverse(g.tasks.begin(),g.tasks.end());
    auto reversed = std::get<Plan>(compile(g));
    auto b = std::get<Trace>(simulate(reversed));
    CHECK(a.size() == 10 && b.size() == a.size());
    for (std::size_t i=0; i<a.size(); ++i) {
        CHECK(a[i].task == b[i].task && a[i].at == b[i].at && a[i].phase == b[i].phase);
        CHECK(!a[i].issue);
    }
    auto lost = std::get<Trace>(simulate(reversed,{{"A",{}}}));
    CHECK(lost[1].task == "B" && lost[1].issue->code == Error::MissingInput);
    CHECK(lost.back().task == "E" && lost.back().phase == Phase::Completed);
}
