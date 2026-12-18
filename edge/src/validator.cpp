#include "andormu/edge/validator.hpp"
#include "validated_stamps.hpp"

#include <algorithm>
#include <limits>
#include <set>
#include <string_view>
#include <tuple>

namespace andormu::edge {
namespace {
bool same(const Stamp& a, const Stamp& b) {
    return a.sampled == b.sampled && a.clock_epoch == b.clock_epoch &&
           a.calibration == b.calibration;
}
bool same(const BoundaryState& a, const BoundaryState& b) {
    if (a.at != b.at || a.revision != b.revision ||
        a.available != b.available || a.outputs.size() != b.outputs.size())
        return false;
    if (a.remote.size()!=b.remote.size()) return false;
    for (const auto* source : {&a.outputs,&a.remote}) {
        const auto& target = source==&a.outputs ? b.outputs : b.remote;
        auto it = target.begin();
        for (const auto& [id,x] : *source) {
            if (it->first!=id) return false;
            const auto& y = it->second;
            if (x.finish != y.finish || x.type != y.type || !same(x.stamp,y.stamp)) return false;
            ++it;
        }
    }
    return true;
}
bool same(const Binding& a, const Binding& b) {
    if (a.port != b.port || a.producer != b.producer || a.type != b.type ||
        a.transfer != b.transfer || a.max_age != b.max_age || bool(a.timing) != bool(b.timing))
        return false;
    return !a.timing || (a.timing->cutoff == b.timing->cutoff &&
           a.timing->guard == b.timing->guard && a.timing->visible == b.timing->visible);
}
bool matches(const Task& expected, const Task& candidate) {
    if (!candidate.timeout.valid() || !(expected.timeout==candidate.timeout) ||
        expected.end_to_end_us!=candidate.end_to_end_us ||
        expected.min_execution_us!=candidate.min_execution_us) return false;
    if (expected.lane != candidate.lane || expected.order != candidate.order ||
        expected.release != candidate.release || expected.budget != candidate.budget ||
        expected.deadline != candidate.deadline || expected.output_type != candidate.output_type ||
        expected.max_skew != candidate.max_skew || bool(expected.source) != bool(candidate.source) ||
        expected.inputs.size() != candidate.inputs.size()) return false;
    if (expected.source && !same(*expected.source,*candidate.source)) return false;
    // Compiled inputs are canonical. Avoid building a tree for an already
    // ordered declaration, while still rejecting empty or repeated ports.
    std::size_t i = 0;
    for (; i<expected.inputs.size(); ++i) {
        const auto& b = expected.inputs[i];
        if (b.port.empty()) return false;
        if (i && b.port<=expected.inputs[i-1].port) break;
    }
    if (i==expected.inputs.size())
        return std::equal(expected.inputs.begin(),expected.inputs.end(),candidate.inputs.begin(),
                          [](const Binding& a,const Binding& b) { return same(a,b); });
    std::map<std::string_view,const Binding*> ports;
    for (const auto& b : expected.inputs)
        if (b.port.empty() || !ports.emplace(b.port,&b).second) return false;
    auto it = ports.begin();
    for (const auto& b : candidate.inputs) {
        if (!same(*it->second,b)) return false;
        ++it;
    }
    return true;
}
// All views and pointers are borrowed from immutable graph/plan storage
// for this validation call only. A declared slot has no usable output
// until it passes the chronological walk.
struct Output {
    std::string_view type;
    Time finish;
    Stamp stamp;
};
struct Entry {
    const Task* expected = nullptr;
    const Slot* slot = nullptr;
    std::size_t position = 0;
    Time latest = 0;
    std::optional<Output> output{};
};
}  // namespace

static std::optional<Diagnostic> inspect_slots(const Graph& graph,const std::string& revision,
                                               const BoundaryState& boundary,
                                               const std::vector<Slot>& slots,
                                               std::vector<Stamp>* stamps) {
    if (graph.revision.empty() || revision != graph.revision || slots.empty() ||
        slots.size() != graph.tasks.size())
        return Diagnostic{Error::PlanMismatch,{},"revision or instance count"};
    if (boundary.at < 0 || !boundary.applies_to(revision) || !same(graph.boundary,boundary))
        return Diagnostic{Error::InvalidBoundary,{},"carry-in mismatch"};
    for (const auto& [lane,at] : boundary.available)
        if (lane.empty() || at < boundary.at)
            return Diagnostic{Error::InvalidBoundary,lane,"availability"};
    std::map<std::string_view,Entry> index;
    for (const auto& [id,v] : boundary.outputs) {
        if (id.empty() || v.type.empty() || v.stamp.sampled < 0 ||
            v.finish < v.stamp.sampled || v.finish > boundary.at)
            return Diagnostic{Error::InvalidBoundary,id,"imported output"};
        index.try_emplace(index.end(),id)->second.output = Output{v.type,v.finish,v.stamp};
    }
    for (const auto& [id,v] : boundary.remote) {
        if (id.empty() || v.type.empty() || v.stamp.sampled<0 || v.finish<=boundary.at ||
            v.finish<v.stamp.sampled)
            return Diagnostic{Error::InvalidBoundary,id,"remote output"};
        auto [it,inserted] = index.try_emplace(id);
        if (!inserted) return Diagnostic{Error::InvalidBoundary,id,"remote output"};
        it->second.output = Output{v.type,v.finish,v.stamp};
    }

    for (const auto& t : graph.tasks)
        if (t.id.empty() || !index.emplace(t.id,Entry{&t}).second)
            return Diagnostic{Error::InvalidGraph,t.id,"instance identity"};

    std::vector<Entry*> chronological;
    chronological.reserve(slots.size());
    for (const auto& s : slots) {
        const auto& t = s.task;
        const auto it = index.find(t.id);
        if (it==index.end() || !it->second.expected || it->second.slot || !matches(*it->second.expected,t))
            return Diagnostic{Error::PlanMismatch,t.id,"task or binding changed"};
        if (t.lane.empty() || t.output_type.empty() || t.source.has_value()!=t.inputs.empty() ||
            t.min_execution_us<1 || t.min_execution_us>t.budget ||
            t.release < boundary.at || (t.max_skew && *t.max_skew < 0))
            return Diagnostic{Error::InvalidGraph,t.id,"role, lane, type or time"};
        if (s.start < t.release || s.finish <= s.start || s.finish - s.start != t.budget ||
            s.finish > t.deadline)
            return Diagnostic{Error::Deadline,t.id,"release, duration or deadline"};
        if (s.latest_start < s.start || s.latest_start > t.deadline - t.budget)
            return Diagnostic{Error::InvalidSlack,t.id,"latest start outside window"};
        auto& entry = it->second;
        entry.slot = &s;
        entry.position = chronological.size();
        entry.latest = t.deadline-t.budget;
        chronological.push_back(&entry);
    }

    // Check the supplied intervals directly. Neither the compiler's ready queue
    // nor its forward/backward traversal is used to build a second plan.
    std::sort(chronological.begin(),chronological.end(),[](const Entry* a,const Entry* b) {
        return std::tie(a->slot->start,a->slot->task.id) < std::tie(b->slot->start,b->slot->task.id);
    });
    std::map<std::string_view,Entry*> lanes;
    if (!graph.cpu.valid()) return Diagnostic{Error::InvalidGraph,{},"invalid CPU schedule"};
    std::multiset<Time> finishes;
    std::map<int,Time> pinned_until;
    constexpr Time limit = std::numeric_limits<Time>::max();
    for (auto* current : chronological) {
        auto& entry = *current;
        const auto* s = entry.slot;
        const Task& t = s->task;
        if (const auto& cap = graph.cpu.admission) {
            // Independent check using the validator's chronological walk.
            while (!finishes.empty() && *finishes.begin()<=s->start) finishes.erase(finishes.begin());
            if (finishes.size()>=static_cast<std::size_t>(cap->max_in_flight))
                return Diagnostic{Error::Capacity,t.id,"too many simultaneous CPU reservations"};
            finishes.insert(s->finish);
            const auto worker = graph.cpu.workers.find(t.lane);
            if (worker!=graph.cpu.workers.end() && worker->second.cpu) {
                const int cpu = *worker->second.cpu;
                if ((graph.cpu.dispatcher && graph.cpu.dispatcher->cpu==cpu) || pinned_until[cpu]>s->start)
                    return Diagnostic{Error::ResourceConflict,t.id,"CPU affinity collision"};
                pinned_until[cpu] = s->finish;
            }
        }
        auto& prev = lanes[t.lane];
        Time earliest = t.release;
        if (prev) {
            const auto& p = *prev->slot;
            if (p.finish > s->start || p.task.order >= t.order ||
                prev->position >= entry.position || p.sequence+1 != s->sequence)
                return Diagnostic{Error::ResourceConflict,t.id,t.lane};
            earliest = std::max(earliest,p.finish);
            prev->latest = std::min(prev->latest,s->latest_start - p.task.budget);
        } else {
            const auto free = boundary.available.find(t.lane);
            if (boundary.at && free == boundary.available.end())
                return Diagnostic{Error::InvalidBoundary,t.id,"unknown lane availability"};
            if (free != boundary.available.end()) earliest = std::max(earliest,free->second);
            if (s->sequence != 1 || earliest > s->start)
                return Diagnostic{Error::ResourceConflict,t.id,t.lane};
        }
        prev = &entry;

        std::optional<Stamp> oldest = t.source;
        if (oldest && (oldest->sampled < 0 || oldest->sampled > t.release))
            return Diagnostic{Error::InvalidTime,t.id,"source stamp"};
        Time newest = 0;
        for (const auto& b : t.inputs) {
            const auto parent = index.find(b.producer);
            if (parent==index.end() || !parent->second.output)
                return Diagnostic{Error::MissingInput,t.id,b.port};
            const auto& out = *parent->second.output;
            if (out.type != b.type) return Diagnostic{Error::TypeMismatch,t.id,b.port};
            if (b.transfer < 0 || (b.max_age && *b.max_age < 0))
                return Diagnostic{Error::InvalidTime,t.id,b.port};
            if (out.finish > limit - b.transfer)
                return Diagnostic{Error::Overflow,t.id,b.port};
            const Time registered = out.finish + b.transfer;
            Time bound = s->latest_start;
            Time visible = registered;
            if (b.timing) {
                const auto& timing = *b.timing;
                if (timing.guard <= 0 || timing.guard > timing.cutoff ||
                    timing.cutoff > timing.visible)
                    return Diagnostic{Error::InvalidTime,t.id,b.port};
                bound = timing.cutoff - timing.guard;
                if (registered > bound) return Diagnostic{Error::Cutoff,t.id,b.port};
                visible = timing.visible;
            }
            if (visible > s->start) return Diagnostic{Error::NotVisible,t.id,b.port};
            earliest = std::max(earliest,visible);
            if (parent->second.slot) {
                auto& p = parent->second;
                if (!t.timeout.skip_on_degrade && p.slot->task.timeout.skip_on_degrade)
                    return Diagnostic{Error::InvalidGraph,t.id,"required input skipped on degrade: "+b.port};
                if (p.position >= entry.position)
                    return Diagnostic{Error::PlanMismatch,t.id,"non-topological slots"};
                p.latest = std::min(p.latest,bound - b.transfer - p.slot->task.budget);
            }

            const Stamp& x = out.stamp;
            if (!oldest) oldest = x;
            if (oldest->clock_epoch != x.clock_epoch)
                return Diagnostic{Error::ClockEpoch,t.id,b.port};
            if (oldest->calibration != x.calibration)
                return Diagnostic{Error::Calibration,t.id,b.port};
            if (b.max_age) {
                if (s->start - x.sampled > *b.max_age)
                    return Diagnostic{Error::Age,t.id,b.port};
                if (*b.max_age <= limit - x.sampled)
                    entry.latest = std::min(entry.latest,x.sampled + *b.max_age);
            }
            oldest->sampled = std::min(oldest->sampled,x.sampled);
            newest = std::max(newest,x.sampled);
        }
        std::optional<Time> end;
        if (t.end_to_end_us) {
            if (*t.end_to_end_us<=0) return Diagnostic{Error::InvalidTime,t.id,"end_to_end_us"};
            if (*t.end_to_end_us>limit-oldest->sampled)
                return Diagnostic{Error::Overflow,t.id,"end_to_end_us"};
            end = oldest->sampled+*t.end_to_end_us;
            if (s->finish>*end) return Diagnostic{Error::EndToEnd,t.id,"completion"};
            entry.latest = std::min(entry.latest,*end-t.budget);
        }
        if (s->end_to_end_deadline!=end)
            return Diagnostic{Error::PlanMismatch,t.id,"end-to-end deadline"};
        if (!t.source && t.max_skew && newest - oldest->sampled > *t.max_skew)
            return Diagnostic{Error::Skew,t.id,"input group"};
        if (s->start != earliest)
            return Diagnostic{Error::PlanMismatch,t.id,"unexplained delay in static plan"};
        entry.output = Output{t.output_type,s->finish,*oldest};
    }
    // Every local latest-start equation must hold, even when slack was understated.
    for (const auto& [id,item] : index)
        if (item.slot && item.latest != item.slot->latest_start)
            return Diagnostic{Error::InvalidSlack,item.slot->task.id,"successor or age bound"};
    for (const auto& worker : graph.cpu.workers)
        if (!lanes.count(worker.first)) return Diagnostic{Error::InvalidGraph,worker.first,"unknown worker lane"};
    if (stamps) {
        stamps->resize(slots.size());
        for (const auto* entry : chronological) (*stamps)[entry->position] = entry->output->stamp;
    }
    return std::nullopt;
}

std::optional<Diagnostic> validate_slots(const Graph& graph,const std::string& revision,
                                         const BoundaryState& boundary,const std::vector<Slot>& slots) {
    return inspect_slots(graph,revision,boundary,slots,nullptr);
}

std::optional<Diagnostic> detail::validate_stamps(const Graph& graph,const Plan& plan,
                                                  std::vector<Stamp>& stamps) {
    stamps.clear();
    if (!(graph.cpu==plan.cpu())) return Diagnostic{Error::PlanMismatch,{},"CPU schedule"};
    return inspect_slots(graph,plan.revision(),plan.boundary(),plan.slots(),&stamps);
}
}  // namespace andormu::edge
