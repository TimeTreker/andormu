#include "andormu/edge/periodic.hpp"
#include <algorithm>
#include <limits>
#include <numeric>
#include <set>
#include <tuple>
#include <utility>

namespace andormu::edge {
namespace {
constexpr Time limit = std::numeric_limits<Time>::max();
Time lower_tick(const PeriodicTask& task, Time at) {
    return at <= task.phase ? 0 : 1 + (at - task.phase - 1) / task.period;
}
struct Range {
    const PeriodicTask* task;
    Time first;
    Time end;
};
std::string identity(const PeriodicTask& task, Time tick) {
    return task.path + "/" + std::to_string(tick);
}
// Sort compact positions instead of repeatedly moving entire tasks and
// their bindings. Each cycle maps destination positions to original sources.
void order_by_lane(std::vector<Task>& tasks) {
    const auto less = [](const Task& a, const Task& b) {
        return std::tie(a.lane,a.release,a.order,a.id) <
               std::tie(b.lane,b.release,b.order,b.id);
    };
    if (std::is_sorted(tasks.begin(),tasks.end(),less)) return;
    std::vector<std::size_t> source(tasks.size());
    std::iota(source.begin(),source.end(),std::size_t{0});
    std::sort(source.begin(),source.end(),[&](auto a,auto b) { return less(tasks[a],tasks[b]); });
    for (std::size_t first=0; first<source.size(); ++first) {
        if (source[first]==first) continue;
        auto saved = std::move(tasks[first]);
        auto dest = first;
        while (source[dest]!=first) {
            const auto next = source[dest];
            tasks[dest] = std::move(tasks[next]);
            source[dest] = dest;
            dest = next;
        }
        tasks[dest] = std::move(saved);
        source[dest] = dest;
    }
}
}  // namespace

Result<Graph> expand(const TemplateGraph& graph, Window w, const BoundaryState& state) {
    if (w.begin < 0 || w.end <= w.begin)
        return Diagnostic{Error::InvalidTime, {}, "empty or reversed window"};
    if (!state.remote.empty() || state.at != w.begin || !state.applies_to(graph.revision))
        return Diagnostic{Error::InvalidBoundary, {}, "window start or revision"};
    if (graph.revision.empty() || graph.tasks.empty())
        return Diagnostic{Error::InvalidGraph, {}, "empty template or revision"};

    for (const auto& [lane, at] : state.available)
        if (lane.empty() || at < w.begin)
            return Diagnostic{Error::InvalidBoundary,lane,"availability before window"};

    std::map<std::string, Range> ranges;
    std::size_t count = 0, edges = 0;
    for (const auto& t : graph.tasks) {
        if (!t.timeout.valid())
            return Diagnostic{Error::InvalidGraph,t.path,"invalid timeout policy"};
        if (t.path.empty() || t.lane.empty() || t.output_type.empty() ||
            t.source.has_value() != t.inputs.empty())
            return Diagnostic{Error::InvalidGraph,t.path,"path, lane, type or role"};
        if (t.period <= 0 || t.phase < 0 || t.phase >= t.period || t.first_tick < 0 ||
            (t.end_tick && *t.end_tick <= t.first_tick) || t.budget <= 0 ||
            t.min_execution_us<1 || t.min_execution_us>t.budget ||
            t.relative_deadline <= 0 || (t.max_skew && *t.max_skew < 0) ||
            (t.end_to_end_us && *t.end_to_end_us<=0))
            return Diagnostic{Error::InvalidTime,t.path,"period, phase, lifetime or cost"};
        const Time first = std::max(t.first_tick, lower_tick(t,w.begin));
        const Time end = std::min(t.end_tick.value_or(limit), lower_tick(t,w.end));
        if (!ranges.emplace(t.path,Range{&t,first,end}).second)
            return Diagnostic{Error::DuplicateId,t.path,"template path"};
        if (end <= first) continue;
        const auto n = static_cast<std::uint64_t>(end - first);
        if (n > w.max_instances - count ||
            n > std::numeric_limits<std::uint32_t>::max() - count ||
            (!t.inputs.empty() && n > (w.max_bindings - edges) / t.inputs.size()))
            return Diagnostic{Error::Capacity,t.path,"instance or edge limit"};
        count += static_cast<std::size_t>(n);
        edges += static_cast<std::size_t>(n) * t.inputs.size();
        if (w.begin && !state.available.count(t.lane))
            return Diagnostic{Error::InvalidBoundary,t.path,"lane availability required"};
    }
    if (!count) return Diagnostic{Error::InvalidGraph,{},"no releases in window"};

    Graph result{graph.revision,{}};
    if (!graph.cpu.valid()) return Diagnostic{Error::InvalidGraph,{},"invalid CPU schedule"};
    result.cpu = graph.cpu;
    for (const auto& t : graph.tasks) result.cpu.workers.erase(t.lane);
    if (!result.cpu.workers.empty())
        return Diagnostic{Error::InvalidGraph,result.cpu.workers.begin()->first,"unknown worker lane"};
    for (const auto& t : graph.tasks) {
        const auto& range = ranges.at(t.path);
        const auto it = graph.cpu.workers.find(t.lane);
        if (range.first<range.end && it!=graph.cpu.workers.end()) result.cpu.workers.insert(*it);
    }
    result.boundary.at = w.begin;
    result.boundary.revision = state.revision;
    result.boundary.available = state.available;
    result.tasks.reserve(count);
    for (const auto& [path,range] : ranges) {
        const auto& t = *range.task;
        std::set<std::string> ports;
        std::vector<const PeriodicTask*> producers;
        if (range.first<range.end) producers.reserve(t.inputs.size());
        for (const auto& input : t.inputs) {
            const auto& b = input.edge;
            if (!ports.insert(b.port).second || b.port.empty())
                return Diagnostic{Error::InvalidPort,path,b.port};
            const auto parent = ranges.find(b.producer);
            if (parent==ranges.end())
                return Diagnostic{Error::UnknownProducer,path,b.producer};
            const auto* producer = parent->second.task;
            if (range.first<range.end) producers.push_back(producer);
            if (!t.timeout.skip_on_degrade && producer->timeout.skip_on_degrade)
                return Diagnostic{Error::InvalidGraph,path,"required input skipped on degrade: "+b.port};
            if (producer->output_type != b.type)
                return Diagnostic{Error::TypeMismatch,path,b.port};
            if (input.lag < 0 || b.transfer < 0 || (b.max_age && *b.max_age < 0) ||
                (b.timing && (b.timing->guard <= 0 || b.timing->cutoff < b.timing->guard ||
                              b.timing->visible < b.timing->cutoff)))
                return Diagnostic{Error::InvalidTime,path,b.port};
        }
        for (Time k = range.first; k < range.end; ++k) {
            // The exclusive upper tick proves this product and sum fit in Time.
            const Time release = t.phase + k * t.period;
            const auto id = identity(t,k);
            if (release > limit - t.relative_deadline)
                return Diagnostic{Error::Overflow,id,"deadline"};
            if (state.outputs.count(id))
                return Diagnostic{Error::InvalidBoundary,id,"import shadows local instance"};
            Task task{id,t.lane,t.lane_rank,release,t.budget,release+t.relative_deadline,
                      t.output_type,{},{},t.max_skew,t.timeout,t.end_to_end_us,t.min_execution_us};
            if (t.source) task.source = Stamp{release,t.source->epoch,t.source->calibration};
            task.inputs.reserve(t.inputs.size());
            for (std::size_t i=0; i<t.inputs.size(); ++i) {
                const auto& input = t.inputs[i];
                auto b = input.edge;
                const auto& p = *producers[i];
                const Time offset = b.timing ? b.timing->visible : 0;
                if (offset > release || p.phase > release - offset)
                    return Diagnostic{Error::MissingInput,id,b.port};
                const Time index = (release - offset - p.phase) / p.period - input.lag;
                b.producer = identity(p,index);
                // A single explicit untimed seed can initialize a feedback edge.
                const bool seed = index == -1 && !p.first_tick && !b.timing && input.lag == 1;
                if (!seed && (index < p.first_tick || (p.end_tick && index >= *p.end_tick)))
                    return Diagnostic{Error::MissingInput,id,b.producer};
                const Time produced = seed ? 0 : p.phase + index * p.period;
                if (seed || produced < w.begin) {
                    const auto prior = state.outputs.find(b.producer);
                    if (prior == state.outputs.end())
                        return Diagnostic{Error::MissingInput,id,b.producer};
                    const auto& value = prior->second;
                    if (value.type != b.type || value.finish > w.begin ||
                        value.stamp.sampled < 0 || value.stamp.sampled > value.finish ||
                        (seed && value.finish != 0) ||
                        (p.end_to_end_us && value.finish-value.stamp.sampled>*p.end_to_end_us) ||
                        (!seed && (value.finish <= produced ||
                                   value.finish - produced > p.relative_deadline)) ||
                        (!seed && p.source && (value.stamp.sampled != produced ||
                            value.stamp.clock_epoch != p.source->epoch ||
                            value.stamp.calibration != p.source->calibration)))
                        return Diagnostic{Error::InvalidBoundary,id,b.producer};
                    result.boundary.outputs.emplace(*prior);
                }
                if (b.timing) {
                    // Chosen by visibility, so both absolute times are <= release.
                    b.timing->cutoff += produced;
                    b.timing->visible += produced;
                }
                task.inputs.push_back(std::move(b));
            }
            result.tasks.push_back(std::move(task));
        }
    }
    order_by_lane(result.tasks);
    std::uint32_t next = 0;
    std::string lane;
    for (auto& task : result.tasks) {
        if (task.lane != lane) {
            lane = task.lane;
            next = 0;
        }
        task.order = next++;
    }
    return result;
}
}  // namespace andormu::edge
