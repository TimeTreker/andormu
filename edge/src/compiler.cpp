#include "andormu/edge/compiler.hpp"
#include "cpu_admission.hpp"
#include "andormu/edge/inputs.hpp"

#include <algorithm>
#include <limits>
#include <map>
#include <set>

namespace andormu::edge {
namespace {
using Id = std::string;
struct Node {
    std::size_t incoming = 0;
    std::vector<Id> successors;
    Id resource_parent;
    std::size_t sequence = 0;
    Time finish = 0;
    Time latest_finish = 0;
    Stamp origin{};
};

Diagnostic issue(Error code, const Task& task, std::string detail) {
    return {code, task.id, std::move(detail)};
}
}  // namespace

Result<Plan> compile(Graph graph) {
    if (graph.revision.empty() || graph.tasks.empty())
        return Diagnostic{Error::InvalidGraph, {}, "missing revision or tasks"};
    std::map<Id, Task*> tasks;
    std::map<Id, Node> nodes;
    std::map<Id, std::map<std::uint32_t,Id>> lanes;
    const auto& boundary = graph.boundary;
    if (boundary.at < 0 || !boundary.applies_to(graph.revision))
        return Diagnostic{Error::InvalidBoundary, {}, "window start or revision"};
    for (const auto& [lane, free_at] : boundary.available)
        if (lane.empty() || free_at < boundary.at)
            return Diagnostic{Error::InvalidBoundary, lane, "availability"};
    for (const auto& [id, prior] : boundary.outputs) {
        if (id.empty() || prior.type.empty() || prior.stamp.sampled < 0 ||
            prior.finish < prior.stamp.sampled || prior.finish > boundary.at)
            return Diagnostic{Error::InvalidBoundary, id, "prior output"};
    }
    auto imports = boundary.outputs;
    for (const auto& [id,v] : boundary.remote) {
        if (id.empty() || v.type.empty() || v.stamp.sampled<0 || v.finish<=boundary.at ||
            v.finish<v.stamp.sampled || !imports.emplace(id,v).second)
            return Diagnostic{Error::InvalidBoundary,id,"remote output"};
    }
    for (auto& t : graph.tasks) {
        if (!t.timeout.valid()) return issue(Error::InvalidGraph,t,"invalid timeout policy");
        if (imports.count(t.id) || (boundary.at && t.release < boundary.at) ||
            (boundary.at && !boundary.available.count(t.lane)))
            return issue(Error::InvalidBoundary, t, "identity, release or lane");
        if (t.id.empty() || t.lane.empty() || t.output_type.empty() ||
            t.source.has_value() != t.inputs.empty())
            return issue(Error::InvalidGraph, t, "identity, lane, type or source role");
        if (t.min_execution_us<1 || t.min_execution_us>t.budget)
            return issue(Error::InvalidTime,t,"minimum execution time outside budget");
        if (t.release < 0 || t.budget <= 0 || t.deadline < 0 ||
            (t.max_skew && *t.max_skew < 0))
            return issue(Error::InvalidTime, t, "negative time or nonpositive budget");
        if (!tasks.emplace(t.id, &t).second)
            return issue(Error::DuplicateId, t, t.id);
        if (!lanes[t.lane].emplace(t.order, t.id).second)
            return issue(Error::DuplicateOrder, t, t.lane);
        nodes[t.id].latest_finish = t.deadline;
        std::sort(t.inputs.begin(), t.inputs.end(),
                  [](const Binding& a, const Binding& b) { return a.port < b.port; });
    }

    auto link = [&](const Id& from, const Id& to) {
        nodes.at(from).successors.push_back(to);
        ++nodes.at(to).incoming;
    };
    for (const auto& [id, t] : tasks) {
        Id previous;
        for (const auto& b : t->inputs) {
            if (b.port.empty() || b.port == previous)
                return issue(Error::InvalidPort, *t, b.port);
            previous = b.port;
            const auto prior = imports.find(b.producer);
            const bool imported = prior != imports.end();
            if (!imported && !tasks.count(b.producer))
                return issue(Error::UnknownProducer, *t, b.producer);
            if (!imported && !t->timeout.skip_on_degrade && tasks.at(b.producer)->timeout.skip_on_degrade)
                return issue(Error::InvalidGraph,*t,"required input skipped on degrade: "+b.port);
            if (b.type != (imported ? prior->second.type : tasks.at(b.producer)->output_type))
                return issue(Error::TypeMismatch, *t, b.port);
            if (b.transfer < 0 || (b.max_age && *b.max_age < 0) ||
                (b.timing && (b.timing->guard <= 0 || b.timing->guard > b.timing->cutoff ||
                              b.timing->cutoff > b.timing->visible)))
                return issue(Error::InvalidTime, *t, b.port);
            if (!imported) link(b.producer, id);
        }
    }
    for (const auto& lane : lanes) {
        Id prev;
        std::size_t sequence = 0;
        for (const auto& entry : lane.second) {
            const auto& id = entry.second;
            nodes.at(id).sequence = ++sequence;
            nodes.at(id).resource_parent = prev;
            if (!prev.empty()) link(prev, id);
            prev = id;
        }
    }

    std::set<Id> ready;
    for (const auto& [id,n] : nodes)
        if (n.incoming == 0) ready.insert(id);
    std::vector<Id> order;
    while (!ready.empty()) {
        const Id id = *ready.begin();
        ready.erase(ready.begin());
        order.push_back(id);
        for (const auto& child : nodes.at(id).successors)
            if (--nodes.at(child).incoming == 0) ready.insert(child);
    }
    for (const auto& [id,n] : nodes)
        if (n.incoming) return Diagnostic{Error::Cycle, id, "blocked after adding lane order"};

    constexpr auto limit = std::numeric_limits<Time>::max();
    Plan plan(std::move(graph.revision), std::move(graph.boundary));
    if (!graph.cpu.valid()) return Diagnostic{Error::InvalidGraph,{},"invalid CPU schedule"};
    for (const auto& item : graph.cpu.workers)
        if (!lanes.count(item.first)) return Diagnostic{Error::InvalidGraph,item.first,"unknown worker lane"};
    plan.cpu_ = std::move(graph.cpu);
    for (const auto& id : order) {
        auto& n = nodes.at(id);
        Task& t = *tasks.at(id);
        Time start = t.release;
        const auto free_at = plan.boundary().available.find(t.lane);
        if (free_at != plan.boundary().available.end()) start = std::max(start, free_at->second);
        if (!n.resource_parent.empty())
            start = std::max(start, nodes.at(n.resource_parent).finish);
        std::vector<Arrival> arrivals;
        for (const auto& b : t.inputs) {
            const auto prior = imports.find(b.producer);
            const bool imported = prior != imports.end();
            const Time finish = imported ? prior->second.finish : nodes.at(b.producer).finish;
            const Stamp origin = imported ? prior->second.stamp : nodes.at(b.producer).origin;
            if (finish > limit - b.transfer)
                return issue(Error::Overflow, t, b.port);
            const Time registration = finish + b.transfer;
            if (b.timing && registration > b.timing->cutoff - b.timing->guard)
                return issue(Error::Cutoff, t, b.port);
            start = std::max(start, b.timing ? b.timing->visible : registration);
            arrivals.push_back({b.port,b.producer,registration,origin});
        }
        if (start > limit - t.budget) return issue(Error::Overflow, t, "finish");
        n.finish = start + t.budget;
        if (n.finish > t.deadline) return issue(Error::Deadline, t, "fixed order");
        auto snapshot = resolve(t, start, std::move(arrivals));
        if (auto* error = std::get_if<Diagnostic>(&snapshot)) return *error;
        n.origin = std::get<Snapshot>(snapshot).origin;
        std::optional<Time> end;
        if (t.end_to_end_us) {
            if (*t.end_to_end_us<=0) return issue(Error::InvalidTime,t,"end_to_end_us");
            if (*t.end_to_end_us>limit-n.origin.sampled) return issue(Error::Overflow,t,"end_to_end_us");
            end = n.origin.sampled+*t.end_to_end_us;
            if (n.finish>*end) return issue(Error::EndToEnd,t,"oldest sample to completion");
            n.latest_finish = std::min(n.latest_finish,*end);
        }
        plan.slots_.push_back({std::move(t),start,n.finish,0,n.sequence,end});
    }

    // Forward feasibility implies every subtraction below has a nonnegative result.
    for (auto it = plan.slots_.rbegin(); it != plan.slots_.rend(); ++it) {
        auto& slot = *it;
        const auto& t = slot.task;
        const auto& n = nodes.at(t.id);
        Time latest = n.latest_finish - t.budget;
        for (const auto& b : t.inputs) {
            const auto prior = imports.find(b.producer);
            const Time sampled = prior == imports.end()
                ? nodes.at(b.producer).origin.sampled : prior->second.stamp.sampled;
            // A mathematical bound above the representable horizon cannot tighten it.
            if (b.max_age && *b.max_age <= limit - sampled)
                latest = std::min(latest, sampled + *b.max_age);
        }
        if (latest < slot.start) return issue(Error::Deadline,t,"negative slack");
        slot.latest_start = latest;
        if (!n.resource_parent.empty()) {
            auto& parent = nodes.at(n.resource_parent);
            parent.latest_finish = std::min(parent.latest_finish,latest);
        }
        for (const auto& b : t.inputs) {
            if (imports.count(b.producer)) continue;
            auto& parent = nodes.at(b.producer);
            const Time bound = b.timing ? b.timing->cutoff - b.timing->guard : latest;
            parent.latest_finish = std::min(parent.latest_finish, bound - b.transfer);
        }
    }
    if (auto issue = detail::check_cpu_capacity(plan.cpu(),plan.slots())) return *issue;
    return plan;
}
}  // namespace andormu::edge
