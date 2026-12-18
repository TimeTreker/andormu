#include "andormu/edge/compiler.hpp"
#include "check.hpp"
#include "fixtures.hpp"
#include <algorithm>
#include <limits>

using namespace andormu::edge;
using namespace fixtures;

int main() {
    auto g = chains();
    const auto plan = std::get<Plan>(compile(g));
    CHECK(plan.revision() == "v1");
    CHECK(plan.slots().size() == 5);
    CHECK(plan.slots()[1].task.id == "B" && plan.slots()[1].latest_start == 9);
    CHECK(plan.slots()[2].task.id == "C" && plan.slots()[2].finish == 14);
    CHECK(plan.slots()[4].task.id == "E" && plan.slots()[4].finish == 28);
    std::reverse(g.tasks.begin(),g.tasks.end());
    auto reordered = std::get<Plan>(compile(g));
    for (std::size_t i=0; i<plan.slots().size(); ++i) {
        const auto& x = plan.slots()[i];
        const auto& y = reordered.slots()[i];
        CHECK(x.task.id == y.task.id && x.start == y.start &&
              x.latest_start == y.latest_start && x.sequence == y.sequence);
    }
    g = chains();
    g.tasks[3].order = 1;
    CHECK(failed(compile(g), Error::Deadline));
    g.tasks[3].order = 10;
    CHECK(failed(compile(g), Error::DuplicateOrder));
    g = chains();
    g.tasks[0].order = 2; // C -> A through the lane, A -> B -> C through data.
    CHECK(failed(compile(g), Error::Cycle));
    g = chains();
    g.tasks[1].inputs.front().producer = "missing";
    CHECK(failed(compile(g), Error::UnknownProducer));
    g = chains();
    g.tasks[1].inputs.front().type = "bad";
    CHECK(failed(compile(g), Error::TypeMismatch));
    g = chains();
    g.tasks[1].inputs.push_back(g.tasks[1].inputs.front());
    CHECK(failed(compile(g), Error::InvalidPort));
    g = chains();
    g.tasks[1].id = "A";
    CHECK(failed(compile(g), Error::DuplicateId));
    g = timed();
    auto t = std::get<Plan>(compile(g));
    CHECK(t.slots()[0].latest_start == 40 && t.slots()[1].start == 80);
    g.tasks[0].budget++;
    CHECK(failed(compile(g), Error::Cutoff));
    g = timed();
    g.tasks[1].inputs[0].timing->guard = 0;
    CHECK(failed(compile(g), Error::InvalidTime));
    g = timed();
    g.tasks[1].inputs[0].max_age = 85;
    CHECK(std::get<Plan>(compile(g)).slots()[1].latest_start == 85);
    g.tasks[1].inputs[0].max_age = 79;
    CHECK(failed(compile(g), Error::Age));
    g = timed();
    g.tasks[1].inputs[0].transfer = std::numeric_limits<Time>::max();
    CHECK(failed(compile(g), Error::Overflow));
    g = timed();
    g.tasks[0].budget = std::numeric_limits<Time>::max();
    CHECK(failed(compile(g), Error::Overflow));
    g = timed();
    g.tasks[0].budget = 0;
    CHECK(failed(compile(g), Error::InvalidTime));
    CHECK(failed(compile({}), Error::InvalidGraph));
    g = {"expand", {source("detect/0/left","cpu",1,1),
                    source("detect/0/right","cpu",2,1),
                    after("join/0","detect/0/left","cpu",3,1)}};
    g.tasks[2].inputs.push_back({"second","detect/0/right","data",0,{},{}});
    CHECK(std::get<Plan>(compile(g)).slots()[2].start == 2);
    // B becomes ready ahead of Z through two ports and a lane edge.
    // A remote input sorts between those ports and tightens the age bound.
    const std::string root = "A/producer/with/a/long/name";
    auto join = after("B",root,"shared",2,3);
    join.inputs.push_back({"z",root,"data",2,{},{}});
    join.inputs.push_back({"mid","remote","data",0,{},8});
    join.inputs.push_back({"past","prior","data",0,{},{}});
    Graph mixed{"indexed",{source("Z","independent",1,2),join,source(root,"shared",1,1)}};
    mixed.boundary.revision = mixed.revision;
    mixed.boundary.outputs.emplace("prior",PriorOutput{"data",0,{0,1,1}});
    mixed.boundary.remote.emplace("prior",PriorOutput{"data",5,{1,1,1}});
    CHECK(failed(compile(mixed),Error::InvalidBoundary));
    mixed.boundary.remote.clear();
    mixed.boundary.remote.emplace("remote",PriorOutput{"data",5,{1,1,1}});
    for (int i=0; i<2; ++i) {
        const auto compiled = std::get<Plan>(compile(mixed));
        const auto& slots = compiled.slots();
        CHECK(slots.size()==3 && slots[0].task.id==root && slots[2].task.id=="Z");
        CHECK(slots[1].task.id=="B" && slots[1].sequence==2 && slots[1].start==5);
        CHECK(slots[1].latest_start==9 && slots[0].latest_start==6);
        std::reverse(mixed.tasks.begin(),mixed.tasks.end());
        std::reverse(mixed.tasks[1].inputs.begin(),mixed.tasks[1].inputs.end());
    }
    g.tasks[1].source->clock_epoch++;
    CHECK(failed(compile(g), Error::ClockEpoch));
}
