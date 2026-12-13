#include "andormu/edge/simulator.hpp"
#include "check.hpp"

#include <algorithm>
#include <random>

using namespace andormu::edge;

// Explicitly expand a bounded example. The compiler does not infer rates.
Graph scenario() {
    Graph g{"multirate",{}};
    for (unsigned frame=0; frame<6; ++frame) {
        const Time r = 50000 * frame;
        const auto id = std::to_string(frame);
        g.tasks.push_back({"cam/"+id,"capture",frame,r,3000,r+3000,"image",
                           Stamp{r,1,7},{},{}});
        g.tasks.push_back({"bev/"+id,"gpu",frame,r,33000,r+36000,"bev",{},
                           {{"cam","cam/"+id,"image",0,{},{}}},{}});
    }
    for (unsigned k=0; k<3; ++k) {
        const Time r = 100000 * k;
        const auto id = std::to_string(k);
        g.tasks.push_back({"loc/"+id,"loc",k,r+30000,5000,r+39000,"pose",
                           Stamp{r+30000,1,7},{},{}});
        g.tasks.push_back({"plan/"+id,"planner",k,r+40000,32000,r+80000,"trajectory",{},
            {{"bev","bev/"+std::to_string(2*k),"bev",3000,Timing{r+40000,r+40000,1000},40000},
             {"loc","loc/"+id,"pose",0,{},10000}},30000});
        for (unsigned i=0; i<10; ++i) {
            const auto tick = 10*k+8+i;
            const Time start = 10000 * tick;
            g.tasks.push_back({"ctrl/"+std::to_string(tick),"ctrl",tick,
                start,1000,start+10000,"command",{},
                {{"plan","plan/"+id,"trajectory",2000,Timing{r+75000,r+80000,1000},170000}},{}});
        }
    }
    return g;
}

int main() {
    Graph g = scenario();
    auto plan = std::get<Plan>(compile(g));
    auto normal = std::get<Trace>(simulate(plan));
    CHECK(normal.size() == 2*g.tasks.size());
    unsigned consumed = 0;
    for (const auto& e : normal) {
        CHECK(!e.issue);
        if (e.phase != Phase::Started || e.task.find("ctrl/") != 0) continue;
        const auto& ref = e.snapshot->inputs.at(0);
        CHECK(ref.producer == "plan/"+std::to_string((e.at-80000)/100000));
        CHECK(e.at - ref.stamp.sampled == 80000 + (consumed%10)*10000);
        ++consumed;
    }
    CHECK(consumed == 30);

    // One missed trajectory must never fall back implicitly or poison the next interval.
    auto late = std::get<Trace>(simulate(plan,{{"plan/1",33000}}));
    unsigned rejected = 0;
    for (const auto& e : late) {
        if (!e.issue) continue;
        CHECK(e.at >= 180000 && e.at < 280000 && e.issue->code == Error::Cutoff);
        ++rejected;
    }
    CHECK(rejected == 10 && late.back().phase == Phase::Completed);
    CHECK(late.back().task == "ctrl/37");

    std::mt19937 random(42);
    for (int run=0; run<100; ++run) {
        std::shuffle(g.tasks.begin(),g.tasks.end(),random);
        auto shuffled = std::get<Plan>(compile(g));
        std::vector<Injection> jitter;
        for (const auto& task : g.tasks) {
            const auto duration = std::uniform_int_distribution<Time>(1,task.budget)(random);
            jitter.push_back({task.id,duration});
        }
        auto trace = std::get<Trace>(simulate(shuffled,jitter));
        CHECK(trace.size() == normal.size());
        std::size_t starts = 0;
        for (const auto& event : trace) {
            CHECK(!event.issue && !event.overrun);
            if (event.phase != Phase::Started) continue;
            const auto it = std::find_if(normal.begin(),normal.end(),[&](const Record& ref) {
                return ref.phase == Phase::Started && ref.task == event.task;
            });
            CHECK(it != normal.end() && it->at == event.at);
            CHECK(it->snapshot->origin.sampled == event.snapshot->origin.sampled);
            CHECK(it->snapshot->inputs.size() == event.snapshot->inputs.size());
            for (std::size_t i=0; i<event.snapshot->inputs.size(); ++i)
                CHECK(it->snapshot->inputs[i].producer == event.snapshot->inputs[i].producer);
            ++starts;
        }
        CHECK(starts == g.tasks.size());
    }

    for (auto& task : g.tasks)
        if (task.id.find("ctrl/") == 0) task.inputs[0].max_age = 120000;
    auto result = compile(g);
    CHECK(failed(result,Error::Age));
    CHECK(std::get<Diagnostic>(result).task == "ctrl/13");
}
