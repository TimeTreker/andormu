#include "andormu/edge/validator.hpp"
#include "andormu/edge/periodic.hpp"
#include "andormu/edge/simulator.hpp"
#include "check.hpp"
#include <algorithm>
#include <limits>

using namespace andormu::edge;

int main() {
    TemplateGraph data{"r",{{"src","cpu",10,3,2,10,"frame",SourceClock{1,2},{}}}};
    auto graph = std::get<Graph>(expand(data,{0,23}));
    CHECK(graph.tasks.size()==2 && graph.tasks.back().release==13);
    CHECK(failed(expand(data,{0,24,2}),Error::Capacity));
    CHECK(failed(expand(data,{0,0}),Error::InvalidTime));
    CHECK(failed(expand(data,{3,13}),Error::InvalidBoundary));
    CHECK(failed(expand(data,{3,13},{3}),Error::InvalidBoundary));
    BoundaryState carry{3,{},{{"cpu",8}},"r"};
    graph = std::get<Graph>(expand(data,{3,13},carry));
    CHECK(graph.tasks.size()==1 && graph.tasks.front().id=="src/0");
    auto plan = std::get<Plan>(compile(graph));
    CHECK(!validate(graph,plan));
    CHECK(plan.slots().front().start==8);
    graph.boundary.available["cpu"] = 12;
    CHECK(failed(compile(graph),Error::Deadline));
    CHECK(plan.boundary().available.at("cpu")==8);

    data.tasks[0].phase = 10;
    CHECK(failed(expand(data,{0,10}),Error::InvalidTime));
    data.tasks[0].phase = 0;
    data.tasks[0].period = 0;
    CHECK(failed(expand(data,{0,10}),Error::InvalidTime));
    data.tasks[0].period = 1;
    constexpr Time top = std::numeric_limits<Time>::max();
    CHECK(failed(expand(data,{0,top}),Error::Capacity));
    carry = {top-1,{},{{"cpu",top-1}},"r"};
    CHECK(failed(expand(data,{top-1,top},carry),Error::Overflow));
    data.tasks[0].budget = data.tasks[0].relative_deadline = 1;
    graph = std::get<Graph>(expand(data,{top-1,top},carry));
    CHECK(std::get<Plan>(compile(graph)).slots()[0].finish==top);

    TemplateGraph feedback{"state",{{"filter","cpu",10,0,2,10,"state",{},
        {{{"parent","filter","state",0,{},{}},1}}}}};
    CHECK(failed(expand(feedback,{0,20}),Error::MissingInput));
    BoundaryState seed{0,{{"filter/-1",{"state",0,{0,1,7}}}},{},"state"};
    CHECK(failed(expand(feedback,{0,20,2,1},seed),Error::Capacity));
    auto left = std::get<Graph>(expand(feedback,{0,20},seed));
    CHECK(left.tasks[0].inputs[0].producer=="filter/-1");
    auto trace = std::get<Trace>(simulate(std::get<Plan>(compile(left))));
    CHECK(trace.size()==4 && trace.back().phase==Phase::Completed);
    BoundaryState next{20,{},{{"cpu",20}},"state"};
    CHECK(failed(expand(feedback,{20,40},next),Error::MissingInput));
    next.outputs["filter/1"] = {"state",trace[3].at,trace[2].snapshot->origin};
    auto right = std::get<Graph>(expand(feedback,{20,40},next));
    CHECK(!validate(right,std::get<Plan>(compile(right))));
    auto resumed = std::get<Trace>(simulate(std::get<Plan>(compile(right))));
    CHECK(resumed.size()==4 && resumed[0].snapshot->inputs[0].producer=="filter/1");
    CHECK(resumed[0].snapshot->origin.sampled==0 && resumed[3].at==32);
    next.revision = "old";
    CHECK(failed(expand(feedback,{20,40},next),Error::InvalidBoundary));
    next.revision = "state";
    next.outputs["filter/1"].finish = 21;
    CHECK(failed(expand(feedback,{20,40},next),Error::InvalidBoundary));
    feedback.tasks[0].inputs[0].lag = 0;
    CHECK(failed(compile(std::get<Graph>(expand(feedback,{0,20}))),Error::Cycle));

    // Unequal rates and one shared lane. Same-release ties use explicit ranks.
    TemplateGraph rates{"rates",{
        {"z","cpu",7,0,1,6,"raw",SourceClock{1,2},{},{}},
        {"a","cpu",10,0,1,8,"value",{},{{{"x","z","raw",0,{},{}}}},{},0,{},1}
    }};
    graph = std::get<Graph>(expand(rates,{0,31}));
    CHECK(graph.tasks[0].id=="z/0" && graph.tasks[1].id=="a/0");
    CHECK(graph.tasks.back().inputs[0].producer=="z/4");
    CHECK(std::holds_alternative<Plan>(compile(graph)));
    rates.tasks[1].phase = 2;
    // Interleaved lanes, multi-digit ticks, two bindings and a tie on rank.
    rates.tasks.push_back({"raw/second","aux",5,0,1,4,"raw",SourceClock{1,2},{}});
    rates.tasks.push_back({"raw/first","aux",5,0,1,4,"raw",SourceClock{1,2},{}});
    rates.tasks[1].inputs.push_back({{"y","raw/first","raw",0,{},{}}});
    auto wide = std::get<Graph>(expand(rates,{0,105}));
    CHECK(wide.tasks.size()==68);
    for (std::size_t i=0; i<42; ++i) {
        const auto& t = wide.tasks[i];
        CHECK(t.id==(i%2 ? "raw/second/" : "raw/first/")+std::to_string(i/2));
        CHECK(t.order==i && t.release==static_cast<Time>(5*(i/2)));
    }
    for (std::size_t i=42; i<wide.tasks.size(); ++i) {
        const auto& t = wide.tasks[i];
        CHECK(t.lane=="cpu" && t.order==i-42);
        if (t.source) continue;
        CHECK(t.inputs[0].producer=="z/"+std::to_string(t.release/7));
        CHECK(t.inputs[1].producer=="raw/first/"+std::to_string(t.release/5));
    }
    CHECK(!validate(wide,std::get<Plan>(compile(wide))));
    std::reverse(rates.tasks.begin(),rates.tasks.end());
    auto reversed = std::get<Graph>(expand(rates,{0,105}));
    CHECK(reversed.tasks.size()==wide.tasks.size());
    CHECK(!validate(reversed,std::get<Plan>(compile(wide))));
    std::reverse(rates.tasks.begin(),rates.tasks.end());
    rates.tasks[1].phase = 0;
    rates.tasks[1].lane_rank=0;
    CHECK(failed(compile(std::get<Graph>(expand(rates,{0,31}))),Error::Cycle));
}
