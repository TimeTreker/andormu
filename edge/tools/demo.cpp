#include "demo.hpp"
#include "andormu/edge/mock.hpp"

#include <algorithm>
#include <charconv>
#include <csignal>
#include <fstream>
#include <iostream>
#include <limits>
#include <thread>

using namespace andormu::edge;

namespace {
volatile std::sig_atomic_t stopping = 0;
void interrupt(int) { stopping = 1; }

bool positive(const std::string& arg, Time& value) {
    auto end = arg.data()+arg.size();
    auto result = std::from_chars(arg.data(),end,value);
    return result.ec==std::errc{} && result.ptr==end && value>0;
}

// Wall time only paces the display. A late wakeup never skips a logical sample.
struct Pacer {
    Time slowdown;
    std::chrono::steady_clock::time_point start = std::chrono::steady_clock::now();

    void wait(Time at) const {
        using namespace std::chrono;
        while (!stopping) {
            const auto elapsed = duration_cast<microseconds>(steady_clock::now()-start).count();
            const auto remaining = at*slowdown-elapsed;
            if (remaining<=0) return;
            std::this_thread::sleep_for(microseconds(std::min<Time>(remaining,50000)));
        }
    }
};

// Identifiers and field names are restricted to the loader's ASCII alphabet.
void emit(const CpuRecord& r, const std::string& type) {
    std::cout << "{\"mock\":true,\"task\":\"" << r.task << "\",\"type\":\"" << type
              << "\",\"planned_us\":" << r.planned << ",\"oldest_sample_us\":"
              << r.snapshot->origin.sampled << ",\"inputs\":{";
    const char* sep = "";
    for (const auto& a : r.snapshot->inputs) {
        std::cout << sep << '"' << a.port << "\":\"" << a.producer << '"';
        sep = ",";
    }
    std::cout << "},\"output\":{";
    sep = "";
    for (const auto& [key,value] : std::any_cast<const MockData&>(*r.output)) {
        std::cout << sep << '"' << key << "\":" << value;
        sep = ",";
    }
    std::cout << "}}\n";
}

struct History {
    BoundaryState boundary;
    CpuValues values;
};

std::optional<Diagnostic> window(const Dag& dag, const MockOperators& ops, const Pacer& pacer,
                                 History& previous) {
    const auto begin = previous.boundary.at;
    if (begin>std::numeric_limits<Time>::max()/pacer.slowdown-dag.window_us)
        return Diagnostic{Error::Overflow,{},"next window"};
    const auto end = begin+dag.window_us;
    auto expanded = expand(dag.graph,{begin,end},previous.boundary);
    if (auto* d = std::get_if<Diagnostic>(&expanded)) return *d;
    auto& graph = std::get<Graph>(expanded);
    auto compiled = compile(graph);
    if (auto* d = std::get_if<Diagnostic>(&compiled)) return *d;
    auto& plan = std::get<Plan>(compiled);

    CpuProgram program;
    std::map<Time,std::size_t> groups;
    History next{{end,{},{},dag.graph.revision},{}};
    for (const auto& t : dag.graph.tasks) next.boundary.available.emplace(t.lane,end);
    for (const auto& slot : plan.slots()) {
        const auto& task = slot.task;
        if (slot.finish>end)
            return Diagnostic{Error::InvalidBoundary,task.id,"reservation crosses demo window"};
        ++groups[slot.start];
        // A mock result is published across windows at its nominal slot end.
        // Only completed callbacks below supply the stamp and payload.
        next.boundary.outputs.emplace(task.id,PriorOutput{task.output_type,slot.finish,{}});
        program.cpu_lanes.insert(task.lane);
        program.callbacks.emplace(task.id,std::cref(ops.at(task.id.substr(0,task.id.find('/')))));
    }
    for (const auto& entry : graph.boundary.outputs)
        program.imports.emplace(entry.first,previous.values.at(entry.first));

    // Run real callbacks concurrently within each group. Advance the controlled
    // clock only after the last terminal receipt at the current start time.
    LocalScheduler local(std::move(graph),std::move(plan),std::move(program),CpuClock::Manual);
    auto current = groups.begin();
    auto advance = [&] {
        pacer.wait(current->first);
        return local.advance_to(current->first);
    };
    if (!advance()) return Diagnostic{Error::InvalidTime,{},"initial mock clock"};
    CpuHooks hooks;
    hooks.terminal = [&](const CpuRecord& r) {
        if (current==groups.end() || current->first!=r.planned) return false;
        if (--current->second) return true;
        ++current;
        return current==groups.end() || advance();
    };
    auto report = local.run(hooks);
    if (auto* d = std::get_if<Diagnostic>(&report)) return *d;
    const auto& records = std::get<CpuReport>(report).records;
    for (const auto& r : records) {
        if (r.issue) return r.issue;
        if (r.outcome!=CpuOutcome::Completed || !r.finished || *r.finished>end)
            return Diagnostic{Error::InvalidBoundary,r.task,"missing or late mock output"};
        next.boundary.outputs.at(r.task).stamp = r.snapshot->origin;
        next.values.emplace(r.task,r.output);
    }
    pacer.wait(end);
    for (const auto& r : records) emit(r,next.boundary.outputs.at(r.task).type);
    if (!std::cout.flush()) return Diagnostic{Error::CallbackFailed,{},"cannot write mock output"};
    previous = std::move(next);
    return {};
}
}  // namespace

int run_demo(Dag dag, int argc, char** argv) {
    Time windows = 0, factor = 1;
    bool stretched = false;
    for (int i=5; i<argc; i+=2) {
        const std::string key = argv[i];
        if (i+1<argc && key=="--windows" && !windows && positive(argv[i+1],windows)) continue;
        if (i+1<argc && key=="--slowdown" && !stretched && positive(argv[i+1],factor)) {
            stretched = true;
            continue;
        }
        std::cerr << "Expected --windows N or --slowdown N with a positive integer\n";
        return 2;
    }
    std::ifstream profile(argv[4]);
    if (!profile) {
        std::cerr << "Cannot open mock profile " << argv[4] << '\n';
        return 1;
    }
    auto mocks = load_mocks(dag,profile);
    if (auto* d = std::get_if<Diagnostic>(&mocks)) {
        std::cerr << "Invalid mock profile " << d->task << ": " << d->detail << '\n';
        return 1;
    }
    std::signal(SIGINT,interrupt);
    History previous;
    const Pacer pacer{factor};
    while (!stopping) {
        if (auto error = window(dag,std::get<MockOperators>(mocks),pacer,previous)) {
            std::cerr << "Mock window failed at " << error->task << " ("
                      << static_cast<int>(error->code) << "): " << error->detail << '\n';
            return 1;
        }
        if (windows && --windows==0) break;
    }
    return 0;
}
