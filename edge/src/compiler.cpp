#include "andormu/edge/compiler.hpp"
#include "cpu_admission.hpp"
#include "andormu/edge/inputs.hpp"

#include <algorithm>
#include <limits>
#include <map>

namespace andormu::edge {
namespace {
using Id = std::string;
// Node addresses are stable in the ordered map for the entire compilation.
// Inputs follow the sorted binding order, including distinct ports of one producer.
struct Node {
    struct Input {
        Node* local;
        const PriorOutput* imported;
        Time finish() const { return local ? local->finish : imported->finish; }
        const Stamp& origin() const { return local ? local->origin : imported->stamp; }
    };
    Task* task = nullptr;
    std::size_t incoming = 0;
    std::vector<Node*> successors;
    std::vector<Input> inputs;
    Node* resource_parent = nullptr;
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
    std::map<Id, Node> nodes;
    std::map<Id, std::map<std::uint32_t,Node*>> lanes;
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
    for (const auto& [id,v] : boundary.remote) {
        if (id.empty() || v.type.empty() || v.stamp.sampled<0 || v.finish<=boundary.at ||
            v.finish<v.stamp.sampled || boundary.outputs.count(id))
            return Diagnostic{Error::InvalidBoundary,id,"remote output"};
    }
    // Keep pointers into the two disjoint maps. Moving the maps into
    // Plan below preserves their elements through both scheduling passes.
    const auto imported_output = [&boundary](const Id& id) -> const PriorOutput* {
        const auto remote = boundary.remote.find(id);
        if (remote!=boundary.remote.end()) return &remote->second;
        const auto prior = boundary.outputs.find(id);
        return prior==boundary.outputs.end() ? nullptr : &prior->second;
    };
    for (auto& t : graph.tasks) {
        if (!t.timeout.valid()) return issue(Error::InvalidGraph,t,"invalid timeout policy");
        if (imported_output(t.id) || (boundary.at && t.release < boundary.at) ||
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
        const auto [it,inserted] = nodes.try_emplace(t.id);
        if (!inserted) return issue(Error::DuplicateId, t, t.id);
        auto& n = it->second;
        if (!lanes[t.lane].emplace(t.order, &n).second)
            return issue(Error::DuplicateOrder, t, t.lane);
        n.task = &t;
        n.latest_finish = t.deadline;
        std::sort(t.inputs.begin(), t.inputs.end(),
                  [](const Binding& a, const Binding& b) { return a.port < b.port; });
    }

    auto link = [](Node& from, Node& to) {
        from.successors.push_back(&to);
        ++to.incoming;
    };
    for (auto& [id,n] : nodes) {
        const auto* t = n.task;
        n.inputs.reserve(t->inputs.size());
        Id previous;
        for (const auto& b : t->inputs) {
            if (b.port.empty() || b.port == previous)
                return issue(Error::InvalidPort, *t, b.port);
            previous = b.port;
            const auto* imported = imported_output(b.producer);
            const auto parent = imported ? nodes.end() : nodes.find(b.producer);
            auto* local = parent == nodes.end() ? nullptr : &parent->second;
            if (!imported && !local)
                return issue(Error::UnknownProducer, *t, b.producer);
            if (local && !t->timeout.skip_on_degrade && local->task->timeout.skip_on_degrade)
                return issue(Error::InvalidGraph,*t,"required input skipped on degrade: "+b.port);
            if (b.type != (imported ? imported->type : local->task->output_type))
                return issue(Error::TypeMismatch, *t, b.port);
            if (b.transfer < 0 || (b.max_age && *b.max_age < 0) ||
                (b.timing && (b.timing->guard <= 0 || b.timing->guard > b.timing->cutoff ||
                              b.timing->cutoff > b.timing->visible)))
                return issue(Error::InvalidTime, *t, b.port);
            n.inputs.push_back({local,imported});
            if (local) link(*local,n);
        }
    }
    for (const auto& lane : lanes) {
        Node* prev = nullptr;
        std::size_t sequence = 0;
        for (const auto& entry : lane.second) {
            auto* n = entry.second;
            n->sequence = ++sequence;
            n->resource_parent = prev;
            if (prev) link(*prev,*n);
            prev = n;
        }
    }

    // Choose the smallest ready ID, even when newly unblocked. All task
    // identities stay intact until the entire topological order is fixed.
    auto later = [](const Node* a, const Node* b) { return a->task->id > b->task->id; };
    std::vector<Node*> ready, order;
    ready.reserve(lanes.size());
    order.reserve(nodes.size());
    for (auto& [id,n] : nodes)
        if (n.incoming == 0) ready.push_back(&n);
    std::make_heap(ready.begin(),ready.end(),later);
    while (!ready.empty()) {
        std::pop_heap(ready.begin(),ready.end(),later);
        auto* n = ready.back();
        ready.pop_back();
        order.push_back(n);
        for (auto* child : n->successors) {
            if (--child->incoming) continue;
            ready.push_back(child);
            std::push_heap(ready.begin(),ready.end(),later);
        }
    }
    for (const auto& [id,n] : nodes)
        if (n.incoming) return Diagnostic{Error::Cycle, id, "blocked after adding lane order"};

    constexpr auto limit = std::numeric_limits<Time>::max();
    Plan plan(std::move(graph.revision), std::move(graph.boundary));
    if (!graph.cpu.valid()) return Diagnostic{Error::InvalidGraph,{},"invalid CPU schedule"};
    for (const auto& item : graph.cpu.workers)
        if (!lanes.count(item.first)) return Diagnostic{Error::InvalidGraph,item.first,"unknown worker lane"};
    plan.cpu_ = std::move(graph.cpu);
    plan.slots_.reserve(order.size());
    for (auto* node : order) {
        auto& n = *node;
        Task& t = *n.task;
        Time start = t.release;
        const auto free_at = plan.boundary().available.find(t.lane);
        if (free_at != plan.boundary().available.end()) start = std::max(start, free_at->second);
        if (n.resource_parent)
            start = std::max(start, n.resource_parent->finish);
        std::vector<Arrival> arrivals;
        arrivals.reserve(t.inputs.size());
        for (std::size_t i=0; i<t.inputs.size(); ++i) {
            const auto& b = t.inputs[i];
            const Time finish = n.inputs[i].finish();
            const Stamp origin = n.inputs[i].origin();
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
    for (std::size_t index=order.size(); index>0; --index) {
        auto& slot = plan.slots_[index-1];
        const auto& t = slot.task;
        const auto& n = *order[index-1];
        Time latest = n.latest_finish - t.budget;
        for (std::size_t i=0; i<t.inputs.size(); ++i) {
            const auto& b = t.inputs[i];
            const Time sampled = n.inputs[i].origin().sampled;
            // A mathematical bound above the representable horizon cannot tighten it.
            if (b.max_age && *b.max_age <= limit - sampled)
                latest = std::min(latest, sampled + *b.max_age);
        }
        if (latest < slot.start) return issue(Error::Deadline,t,"negative slack");
        slot.latest_start = latest;
        if (n.resource_parent) {
            auto& parent = *n.resource_parent;
            parent.latest_finish = std::min(parent.latest_finish,latest);
        }
        for (std::size_t i=0; i<t.inputs.size(); ++i) {
            auto* parent = n.inputs[i].local;
            if (!parent) continue;
            const auto& b = t.inputs[i];
            const Time bound = b.timing ? b.timing->cutoff - b.timing->guard : latest;
            parent->latest_finish = std::min(parent->latest_finish, bound - b.transfer);
        }
    }
    if (auto issue = detail::check_cpu_capacity(plan.cpu(),plan.slots())) return *issue;
    return plan;
}
}  // namespace andormu::edge
