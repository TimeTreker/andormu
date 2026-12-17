#include "andormu/edge/mock.hpp"
#include "check.hpp"

#include <algorithm>
#include <cstdlib>
#include <fstream>
#include <new>
#include <stdexcept>

using namespace andormu::edge;

namespace {
// Single-threaded callback probe. Count ordinary allocations, including
// long field names and any's storage, separately from input construction.
std::size_t allocations = 0;
bool counting = false;
}

void* operator new(std::size_t n) {
    if (counting) ++allocations;
    if (auto* p = std::malloc(n ? n : 1)) return p;
    throw std::bad_alloc();
}
void* operator new[](std::size_t n) { return ::operator new(n); }
void operator delete(void* p) noexcept { std::free(p); }
void operator delete[](void* p) noexcept { std::free(p); }
void operator delete(void* p,std::size_t) noexcept { std::free(p); }
void operator delete[](void* p,std::size_t) noexcept { std::free(p); }

int main(int argc,char** argv) {
    CHECK(argc==4);
    std::ifstream topology(argv[1]),deployment(argv[2]),profile(argv[3]);
    auto dag = std::get<Dag>(load_dag(topology,deployment));
    auto ops = std::get<MockOperators>(load_mocks(dag,profile));
    auto graph = std::get<Graph>(expand(dag.graph,{0,3*dag.window_us}));
    auto plan = std::get<Plan>(compile(graph));
    std::map<std::string,CpuCallback> bound;
    std::vector<const Slot*> slots;
    for (const auto& slot : plan.slots()) {
        const auto& id = slot.task.id;
        bound.emplace(id,bind_mock(ops,id));
        slots.push_back(&slot);
    }
    std::sort(slots.begin(),slots.end(),[](auto* a,auto* b){return a->start<b->start;});
    CHECK(slots.size()==232);
    CpuValues published;
    for (const auto* slot : slots) {
        const auto& id = slot->task.id;
        CpuValues inputs;
        for (const auto& b : slot->task.inputs) inputs.emplace(b.port,published.at(b.producer));
        Snapshot snapshot{};
        CpuCall call{*slot,snapshot,inputs};
        if (slot==slots.front()) CHECK(!bound.at(slots.back()->task.id)(call).has_value());
        const auto expected = ops.at(id.substr(0,id.find('/')))(call);
        auto& callback = bound.at(id);
        counting = true;
        auto output = callback(call);
        counting = false;
        CHECK(std::any_cast<const MockData&>(output)==std::any_cast<const MockData&>(expected));
        CHECK(!callback(call).has_value());
        published.emplace(id,std::make_shared<const std::any>(std::move(output)));
    }
    CHECK(allocations==0);
    auto field = [&](const char* task,const char* key) {
        return std::any_cast<const MockData&>(*published.at(task)).at(key);
    };
    CHECK(field("imu/0","accel_x_mm_s2")==10 && field("imu/1","accel_x_mm_s2")==12);
    CHECK(field("control/10","steering_mdeg")==field("vehicle_status/9","steering_mdeg"));
    CHECK(field("control/10","request_id")==10 && field("control/10","test_only")==1);
    for (const auto* id : {"imu","imu/","imu/-1","imu/3x","imu/9223372036854775808"}) {
        try { (void)bind_mock(ops,id); CHECK(false); }
        catch (const std::invalid_argument&) {}
    }
    std::cout << slots.size() << " prepared mock outputs, " << allocations << " callback allocations\n";
}
