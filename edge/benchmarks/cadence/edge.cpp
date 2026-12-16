#include "probe.hpp"
#include "andormu/edge/cpu.hpp"
#include "andormu/edge/dag.hpp"
#include <fstream>

using namespace andormu::edge;

template<class T> T checked(Result<T> result) {
    if (auto* d = std::get_if<Diagnostic>(&result))
        throw std::runtime_error(d->task+" "+d->detail);
    return std::get<T>(std::move(result));
}

int main(int argc,char** argv) try {
    if (argc!=6 && argc!=8) return 2;
    Probe probe(argv);
    std::ifstream topology(argv[4]),deployment(argv[5]);
    const auto dag = checked(load_dag(topology,deployment));
    const auto& t = dag.graph.tasks.front();
    if (dag.graph.tasks.size()!=1 || !t.source || t.phase || t.first_tick ||
        t.period!=probe.period_ms*1000 || t.budget>t.period ||
        dag.operators.at(t.path)!="cadence.measure")
        throw std::invalid_argument("expected one periodic cadence.measure source at requested rate");
    auto graph = checked(expand(dag.graph,{0,t.period*probe.count}));
    auto plan = checked(compile(graph));
    CpuProgram program;
    if (argc==8) {
        if (std::string_view(argv[6])!="--wake-ahead-us") return 2;
        const std::string_view value(argv[7]);
        const auto end = value.data()+value.size();
        const auto parsed = std::from_chars(value.data(),end,program.wake_ahead_us);
        if (parsed.ec!=std::errc{} || parsed.ptr!=end) return 2;
    }
    program.cpu_lanes.insert(t.lane);
    for (const auto& task : graph.tasks)
        program.callbacks[task.id] = [&](const CpuCall&){return probe.tick();};
    LocalScheduler engine(std::move(graph),std::move(plan),std::move(program));
    const auto report = checked(engine.run());
    std::size_t expired = 0;
    for (const auto& r : report.records)
        if (r.started && r.outcome!=CpuOutcome::Completed) ++expired;
    return probe.emit("edge",expired);
} catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
}
