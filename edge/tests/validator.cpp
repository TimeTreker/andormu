#include "andormu/edge/validator.hpp"
#include "check.hpp"
#include "fixtures.hpp"
#include <algorithm>
#include <limits>
#include <random>

using namespace andormu::edge;
using namespace fixtures;

void reject(const Graph& g, const std::vector<Slot>& slots, Error code) {
    auto diagnostic = validate_slots(g,g.revision,g.boundary,slots);
    CHECK(diagnostic && diagnostic->code == code);
}

int main() {
    auto g = chains();
    auto plan = std::get<Plan>(compile(g));
    CHECK(!validate(g,plan));
    std::reverse(g.tasks.begin(),g.tasks.end());
    CHECK(!validate(g,plan));
    CHECK(validate_slots(g,"old",{},plan.slots())->code==Error::PlanMismatch);
    auto slots = plan.slots();
    slots.pop_back();
    reject(g,slots,Error::PlanMismatch);
    slots = plan.slots();
    slots[1] = slots[0];
    reject(g,slots,Error::PlanMismatch);
    slots = plan.slots();
    slots[1].task.inputs[0].producer = "D";
    reject(g,slots,Error::PlanMismatch);
    slots = plan.slots();
    slots[1].task.budget++;
    reject(g,slots,Error::PlanMismatch);
    slots = plan.slots();
    slots[1].latest_start++;
    reject(g,slots,Error::InvalidSlack);
    slots = plan.slots();
    slots[1].latest_start--;
    reject(g,slots,Error::InvalidSlack);
    slots = plan.slots();
    slots[3].sequence++;
    reject(g,slots,Error::ResourceConflict);
    slots = plan.slots();
    slots[3].start--;
    slots[3].finish--;
    reject(g,slots,Error::ResourceConflict);
    slots = plan.slots();
    slots[1].start--;
    slots[1].finish--;
    reject(g,slots,Error::NotVisible);
    slots = plan.slots();
    std::swap(slots[0],slots[1]);
    reject(g,slots,Error::PlanMismatch);
    slots = plan.slots();
    slots[0].start = std::numeric_limits<Time>::min();
    reject(g,slots,Error::Deadline);

    // A declaration alone cannot satisfy a dependency. The later task D
    // has an index entry but no result when B is checked.
    auto future = chains();
    slots = plan.slots();
    future.tasks[1].inputs[0].producer = "D";
    slots[1].task.inputs = future.tasks[1].inputs;
    reject(future,slots,Error::MissingInput);

    auto ports = chains();
    auto& inputs = ports.tasks[1].inputs;
    inputs.push_back(inputs.front());
    inputs.back().port = "also";
    auto multi = std::get<Plan>(compile(ports));
    CHECK(!validate(ports,multi)); // Unsorted declaration, canonical plan.
    std::reverse(inputs.begin(),inputs.end());
    CHECK(!validate(ports,multi));
    slots = multi.slots();
    std::swap(slots[1].task.inputs[0],slots[1].task.inputs[1]);
    reject(ports,slots,Error::PlanMismatch);
    inputs[1].port = inputs[0].port;
    slots[1].task.inputs = inputs;
    reject(ports,slots,Error::PlanMismatch);

    g = timed();
    plan = std::get<Plan>(compile(g));
    CHECK(!validate(g,plan));
    slots = plan.slots();
    slots[1].start++;
    slots[1].finish++;
    reject(g,slots,Error::PlanMismatch);
    slots = plan.slots();
    slots[1].start--;
    slots[1].finish--;
    reject(g,slots,Error::NotVisible);
    // Change both the declaration and candidate to reach the semantic checks.
    slots = plan.slots();
    auto& b = slots[1].task.inputs[0];
    b.timing->guard = 2;
    g.tasks[1].inputs[0] = b;
    reject(g,slots,Error::Cutoff);
    b.timing->guard = 1;
    b.max_age = 79;
    g.tasks[1].inputs[0] = b;
    reject(g,slots,Error::Age);
    b.max_age = 82;
    g.tasks[1].inputs[0] = b;
    reject(g,slots,Error::InvalidSlack);
    b.transfer = std::numeric_limits<Time>::max();
    g.tasks[1].inputs[0] = b;
    reject(g,slots,Error::Overflow);

    g = {"prior",{after("new","prev","cpu",0,3)},
        {10,{{"prev",{"data",7,{2,1,7}}}},{{"cpu",15}},"prior"}};
    g.tasks[0].release = 10;
    plan = std::get<Plan>(compile(g));
    CHECK(!validate(g,plan));
    auto boundary = g.boundary;
    auto renamed = boundary.outputs.extract("prev");
    renamed.key() = "other";
    boundary.outputs.insert(std::move(renamed));
    CHECK(validate_slots(g,g.revision,boundary,plan.slots())->code==Error::InvalidBoundary);
    boundary = g.boundary;
    auto collision = g;
    collision.boundary.remote.emplace("prev",PriorOutput{"data",11,{2,1,7}});
    reject(collision,plan.slots(),Error::InvalidBoundary);
    collision = g;
    collision.boundary.outputs.emplace("new",PriorOutput{"data",8,{2,1,7}});
    reject(collision,plan.slots(),Error::InvalidGraph);
    slots = plan.slots();
    slots[0].task.id = "prev";
    reject(g,slots,Error::PlanMismatch);
    boundary.outputs.at("prev").stamp.sampled++;
    CHECK(validate_slots(g,g.revision,boundary,plan.slots())->code==Error::InvalidBoundary);
    slots = plan.slots();
    slots[0].start--;
    slots[0].finish--;
    reject(g,slots,Error::ResourceConflict);

    // Each generated DAG uses only earlier instances as parents and lane predecessors.
    std::mt19937 rng(77);
    for (int run=0; run<100; ++run) {
        Graph dag{"random",{}};
        for (unsigned i=0; i<30; ++i) {
            Task task = source(std::to_string(i),std::to_string(rng()%5),i,1+rng()%9,10000);
            task.release = rng()%40;
            if (i && rng()%3) {
                task.source.reset();
                for (unsigned j=0; j<2; ++j)
                    task.inputs.push_back({std::to_string(j),std::to_string(rng()%i),"data",
                                           static_cast<Time>(rng()%7),{},{}});
            }
            dag.tasks.push_back(task);
        }
        std::shuffle(dag.tasks.begin(),dag.tasks.end(),rng);
        const auto p = std::get<Plan>(compile(dag));
        CHECK(!validate(dag,p));
        auto damaged = p.slots();
        damaged[rng()%damaged.size()].latest_start--;
        reject(dag,damaged,Error::InvalidSlack);
    }
}
