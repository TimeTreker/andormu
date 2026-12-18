// Standalone differential test. Link the reference validator under the
// previous_validate_slots name as described in review/STREAM_INTENT.zh-CN.md.
#include "andormu/edge/validator.hpp"
#include "../tests/check.hpp"
#include "../tests/fixtures.hpp"

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <new>
#include <random>

using namespace andormu::edge;
namespace andormu::edge {
std::optional<Diagnostic> previous_validate_slots(const Graph&,const std::string&,
                                                  const BoundaryState&,const std::vector<Slot>&);
}

// Count ordinary operator new calls in this single-threaded executable only.
static std::size_t calls = 0;
void* operator new(std::size_t n) {
    ++calls;
    if (auto* p = std::malloc(n ? n : 1)) return p;
    throw std::bad_alloc();
}
void operator delete(void* p) noexcept { std::free(p); }
void operator delete(void* p,std::size_t) noexcept { std::free(p); }

namespace {
void measure(const Graph& graph,const Plan& plan,int example) {
    constexpr int repeats = 1000;
    for (auto fn : {previous_validate_slots,validate_slots,validate_slots,previous_validate_slots}) {
        const auto start = std::chrono::steady_clock::now();
        calls = 0;
        for (int i=0; i<repeats; ++i)
            CHECK(!fn(graph,graph.revision,graph.boundary,plan.slots()));
        const auto allocations = calls;
        const auto elapsed = std::chrono::steady_clock::now()-start;
        std::cout << example << ' ' << (fn==validate_slots ? "new" : "old") << ' '
                  << allocations/repeats << ' '
                  << std::chrono::duration_cast<std::chrono::nanoseconds>(elapsed).count()/repeats << '\n';
    }
}
}  // namespace

int main() {
    std::mt19937 rng(18891);
    std::size_t compared = 0;
    for (int n=0; n<100; ++n) {
        Graph graph{"differential",{}};
        auto id = [&](unsigned i) { return (n%2 ? "T" : "andormu.long.path/")+std::to_string(i); };
        for (unsigned i=0; i<80; ++i) {
            const auto cost = 1+rng()%7;
            auto t = fixtures::source(id(i),"l"+std::to_string(rng()%13),i,cost,100000);
            t.release = rng()%30;
            if (i && rng()%3) {
                t.source.reset();
                for (unsigned j=0; j<3; ++j)
                    t.inputs.push_back({std::to_string(j),id(rng()%i),"data",static_cast<Time>(rng()%5),{},{}});
                if (n%4<2) std::shuffle(t.inputs.begin(),t.inputs.end(),rng);
            }
            graph.tasks.push_back(std::move(t));
        }
        std::shuffle(graph.tasks.begin(),graph.tasks.end(),rng);
        const auto plan = std::get<Plan>(compile(graph));
        auto slots = plan.slots();
        auto compare = [&] {
            const auto a = previous_validate_slots(graph,graph.revision,graph.boundary,slots);
            const auto b = validate_slots(graph,graph.revision,graph.boundary,slots);
            CHECK(bool(a)==bool(b));
            if (a) CHECK(a->task==b->task && a->code==b->code && a->detail==b->detail);
            ++compared;
        };
        compare();
        for (std::size_t i=0; i<slots.size(); ++i) {
            auto& slot = slots[i];
            const auto& original = plan.slots()[i];
            auto mutate = [&](auto change) {
                change();
                compare();
                slot = original;
            };
            mutate([&] { --slot.latest_start; });
            mutate([&] { slot.task.id = slots[(i+1)%slots.size()].task.id; });
            mutate([&] { ++slot.sequence; });
            mutate([&] { ++slot.finish; });
            mutate([&] { slot.task.lane.clear(); });
            mutate([&] { --slot.start; });
            auto& inputs = slot.task.inputs;
            if (inputs.empty()) continue;
            mutate([&] { inputs.front().port.clear(); });
            mutate([&] { inputs.front().producer = slot.task.id; });
            mutate([&] { std::reverse(inputs.begin(),inputs.end()); });
        }
        if (n<2) measure(graph,plan,n);
    }
    std::cout << "matched " << compared << '\n';
}
