#include "andormu/edge/operators.hpp"
#include "check.hpp"
#include <atomic>
#include <stdexcept>

using namespace andormu::edge;
namespace {
constexpr Time span = 100000;
Dag graph() {
    return {{"demo",{
        {"a","left",span,0,30000,50000,"Count",SourceClock{1,2},{}},
        {"b","right",span,0,30000,50000,"Count",SourceClock{1,2},{}},
        {"c","sink",span,0,50000,95000,"Total",{},
         {{{"x","a","Count"},0},{{"y","b","Count"},0}}}}},
        {{"a","counter"},{"b","counter"},{"c","add"}},span};
}

struct Trace {
    std::vector<std::string> events;
    std::atomic<int> active{0};
    std::string fault;
};

class Counter final : public StatefulOperator {
    Trace& trace;
    std::string name;
    int count = 0;
    bool started = false;
public:
    Counter(Trace& history,std::string id) : trace(history),name(std::move(id)) {}
    bool start() override {
        trace.events.push_back("+"+name);
        if (trace.fault=="throw"+name) throw std::runtime_error("start failed");
        started = trace.fault!=name;
        return started;
    }
    std::any process(const CpuCall& c) override {
        CHECK(started);
        ++trace.active;
        ++count;
        int value = count;
        if (name=="c")
            value = std::any_cast<int>(*c.inputs.at("x")) + std::any_cast<int>(*c.inputs.at("y"));
        --trace.active;
        return value;
    }
    void stop() noexcept override {
        CHECK(!trace.active);
        started = false;
        trace.events.push_back("-"+name);
    }
    ~Counter() override { CHECK(!started); }
};

OperatorRegistry registry(Trace& trace) {
    OperatorRegistry r;
    OperatorFactory make = [&](const PeriodicTask& t) -> std::unique_ptr<Operator> {
        if (trace.fault=="null"+t.path) return {};
        return std::make_unique<Counter>(trace,t.path);
    };
    CHECK(!r.add("counter",{{},"Count"},make));
    CHECK(!r.add("add",{{{"x","Count"},{"y","Count"}},"Total"},make));
    CHECK(r.add("counter",{{},"Other"},make)->code==Error::DuplicateId);
    CHECK(r.add("",{{},"Count"},make));
    CHECK(r.add("bad",{{{"","Count"}},"Total"},make));
    CHECK(r.add("empty",{{},"Total"},{}));
    return r;
}
void preflight() {
    Trace trace;
    auto r = registry(trace);
    auto d = graph();
    d.operators.at("c") = "missing";
    CHECK(failed(run_registered(d,r,{span,1}),Error::InvalidProgram));
    d = graph();
    d.graph.tasks.back().inputs[0].edge.port = "wrong";
    CHECK(failed(run_registered(d,r,{span,1}),Error::InvalidPort));
    d = graph();
    d.graph.tasks.back().inputs[1].edge.type = "Wrong";
    CHECK(failed(run_registered(d,r,{span,1}),Error::TypeMismatch));
    d = graph();
    d.graph.tasks[1].output_type = "Wrong";
    CHECK(failed(run_registered(d,r,{span,1}),Error::TypeMismatch));
    d = graph();
    d.graph.tasks.back().relative_deadline = 1;
    CHECK(failed(run_registered(d,r,{span,1}),Error::Deadline));
    RollingHooks injected;
    injected.bind = [](const Task&){return CpuCallback{};};
    CHECK(failed(run_registered(graph(),r,{span,1},injected),Error::InvalidProgram));
    CHECK(trace.events.empty());
}

void lifecycle() {
    Trace trace;
    auto r = registry(trace);
    for (const auto& fault : {"b","throwb","nullc"}) {
        trace.fault = fault;
        trace.events.clear();
        auto result = run_registered(graph(),r,{span,1});
        CHECK(std::holds_alternative<Diagnostic>(result));
        CHECK(trace.events==std::vector<std::string>({"+a","+b","-b","-a"}));
    }
    trace.events.clear();
    trace.fault.clear();
    RollingHooks hooks;
    int windows = 0;
    hooks.retired = [&](const Plan&,const CpuReport& report) {
        CHECK(!trace.active && trace.events.size()==3);
        ++windows;
        for (const auto& row : report.records) {
            CHECK(row.output);
            CHECK(std::any_cast<int>(*row.output)==(row.lane=="sink"?2:1)*windows);
        }
        return true;
    };
    auto report = std::get<RollingReport>(run_registered(graph(),r,{0,3},hooks));
    CHECK(windows==3 && report.completed==9);
    const std::vector<std::string> normal{"+a","+b","+c","-c","-b","-a"};
    CHECK(trace.events==normal);
    trace.events.clear();
    hooks.retired = [](const Plan&,const CpuReport&)->bool { throw std::runtime_error("sink"); };
    CHECK(failed(run_registered(graph(),r,{span,3},hooks),Error::CallbackFailed));
    CHECK(trace.events==normal);
}
}  // namespace
int main() {
    preflight();
    lifecycle();
}
