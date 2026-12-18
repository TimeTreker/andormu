#include "stream_cut.hpp"
#include "hash.hpp"

namespace andormu::edge::detail {
namespace {
using ipc::wire::Reader;
using ipc::wire::Writer;
constexpr auto plain_cut = "cpu-cut-1";
constexpr auto guarded_cut = "cpu-cut-reconciled-1";

std::optional<StreamRecoveryPoint> header(Reader& r,std::uint64_t& signature) {
    const auto tag = r.string();
    if (tag!=plain_cut && tag!=guarded_cut) return {};
    auto identity = r.string();
    signature = r.get();
    const auto previous = get_run(r);
    const auto origin = r.time(), next = r.time();
    if (!r.valid || !previous.valid() || !origin || !next || origin>INT64_MAX-next) return {};
    return StreamRecoveryPoint{std::move(identity),previous,origin,next,tag==guarded_cut};
}

bool future(const StreamRecoveryPoint& point) {
    using namespace std::chrono;
    return point.origin_us+point.next_begin_us>
           duration_cast<microseconds>(steady_clock::now().time_since_epoch()).count();
}

std::uint64_t configuration(const Dag& dag,const ProcessLayout& layout) {
    // The caller also pins its implementation, codec and state schema.
    Hash h;
    auto first = expand(dag.graph,{0,dag.window_us});
    h.add(fingerprint(std::get<Plan>(compile(std::get<Graph>(first)))));
    h.add(dag.window_us);
    h.add(layout.slots);
    h.add(layout.slot_bytes);
    if (layout.planner_delay_us) {
        h.add("planner-delay-us");
        h.add(layout.planner_delay_us);
    }
    if (layout.planner_spacing_us) {
        h.add("planner-spacing-us");
        h.add(layout.planner_spacing_us);
    }
    if (layout.earliest_start_limit) h.add("stream-order-start-limit");
    if (layout.handoff_advance_us) {
        h.add("handoff-advance-us");
        h.add(layout.handoff_advance_us);
    }
    for (const auto& t : dag.graph.tasks) {
        h.add(t.path);
        h.add(dag.operators.at(t.path));
        h.add(layout.processes.at(t.lane));
        h.add(t.period);
        h.add(t.phase);
        h.add(t.first_tick);
        h.add(t.lane_rank);
        for (const auto& i : t.inputs) {
            h.add(i.edge.producer);
            h.add(i.lag);
        }
    }
    return h.value;
}

bool valid_state(const ipc::Packet& packet,const std::set<std::string>& names) {
    Reader r{packet};
    for (const auto& name : names) {
        if (r.string()!=name) return false;
        r.blob(ipc::max_packet);
    }
    return r.done();
}
}  // namespace

bool StreamCut::open(const StreamCheckpoint& options,const Dag& dag,const ProcessLayout& layout,
                     RunId run,const Rings& rings,BoundaryState& b,
                     std::map<std::string,Time>& expires,Exchange& pool) {
    identity = options.identity;
    guarded = bool(options.reconcile);
    if (identity.empty() || identity.size()>UINT16_MAX || options.directory.empty()) return false;
    signature = configuration(dag,layout);
    file = DurableFile::open(options.directory,!options.resume);
    if (!file) return false;
    if (!options.resume) return true;

    const auto bytes = file->load();
    Reader r{bytes};
    std::uint64_t stored = 0;
    const auto point = header(r,stored);
    if (!point || point->identity!=identity || stored!=signature ||
        point->reconciliation_required!=guarded || !future(*point)) return false;
    const auto prior = point->previous;
    if (run.session==prior.session || run.master_boot==prior.master_boot ||
        prior.epoch==UINT64_MAX || run.epoch!=prior.epoch+1) return false;
    origin = point->origin_us;
    b.at = point->next_begin_us;
    b.revision = dag.graph.revision;
    const auto phase = b.at%dag.window_us;
    if (phase && phase!=dag.window_us-layout.handoff_advance_us) return false;
    std::map<std::string,std::set<std::string>> nodes;
    for (const auto& t : dag.graph.tasks) {
        b.available[t.lane] = b.at;
        nodes[layout.processes.at(t.lane)].insert(t.path);
    }
    for (const auto& [key,names] : nodes) {
        if (r.string()!=key) return false;
        auto packet = r.blob(ipc::max_packet);
        if (!valid_state(packet,names)) return false;
        states.emplace(key,std::move(packet));
    }
    auto count = r.get();
    if (count>layout.slots) return false;
    std::map<std::string,std::pair<Time,ipc::Packet>> retained;
    for (; count; --count) {
        const auto id = r.string();
        PriorOutput output{r.string(),r.time(),{r.time(),r.get(),r.get()}};
        const auto until = r.time(), at = r.time();
        auto data = r.blob(layout.slot_bytes);
        if (!r.valid || data.empty() || at>b.at || until<=b.at || output.finish>b.at ||
            !b.outputs.emplace(id,std::move(output)).second) return false;
        expires.emplace(id,until);
        retained.emplace(id,std::make_pair(at,std::move(data)));
    }
    if (!r.done()) return false;
    pool.rotate(rings,b.outputs);
    for (const auto& [id,data] : retained)
        if (!pool.seed(id,data.first,data.second)) return false;
    // Check the actual durable cut, never the service's earlier observation.
    // A refusal leaves the checkpoint intact. Never authorize a dirty window.
    try {
        return (!guarded || options.reconcile(*point)) && future(*point);
    } catch (...) {
        return false;
    }
}

bool StreamCut::prepare(const std::string& process,const OperatorRegistry::Nodes& nodes) const {
    const auto it = states.find(process);
    if (origin && it==states.end()) return false;
    const ipc::Packet empty;
    Reader r{origin ? it->second : empty};
    for (const auto& [name,op] : nodes) {
        auto* node = dynamic_cast<Checkpointable*>(op);
        if (!node) return false;
        if (origin && (r.string()!=name || !node->restore(r.blob(ipc::max_packet)))) return false;
    }
    return r.done();
}

bool StreamCut::reply(const ipc::Channel& channel,RunId run,const OperatorRegistry::Nodes& nodes) const {
    Writer body;
    for (const auto& [key,node] : nodes) {
        auto state = dynamic_cast<Checkpointable&>(*node).checkpoint();
        if (!state) return false;
        body.string(key);
        body.blob(*state);
        if (!body.valid) return false;
    }
    Writer w;
    put_run(w,run);
    w.blob(body.bytes);
    return w.valid && channel.send_packet(w.bytes)==ipc::Status::Ok;
}

bool StreamCut::begin(RunId run) {
    // Destroy the previous restore point before any new work is permitted.
    // An interrupted, potentially effectful window must never be replayed.
    Writer w;
    w.string("cpu-in-flight-1");
    put_run(w,run);
    return file->save(w);
}

bool StreamCut::commit(const DeploymentReport& frame,const std::vector<ipc::Channel>& links,
                       RunId run,Time start,const BoundaryState& b,
                       const std::map<std::string,Time>& expires,const Exchange& pool,
                       std::chrono::milliseconds timeout) {
    Writer w(DurableFile::limit);
    w.string(guarded ? guarded_cut : plain_cut);
    w.string(identity);
    w.put(signature);
    put_run(w,run);
    w.time(start);
    w.time(b.at);
    for (const auto& link : links)
        if (link.send_packet({3})!=ipc::Status::Ok) return false;
    const auto deadline = std::chrono::steady_clock::now()+timeout;
    for (std::size_t i=0; i<links.size(); ++i) {
        ipc::Packet packet;
        const auto left = std::chrono::duration_cast<std::chrono::milliseconds>(
            deadline-std::chrono::steady_clock::now());
        if (left.count()<=0 ||
            links[i].receive_packet(frame.children.at(i+1),packet,left)!=ipc::Status::Ok) return false;
        Reader r{packet};
        if (!(get_run(r)==run)) return false;
        auto state = r.blob(ipc::max_packet);
        if (!r.done() || state.empty()) return false;
        w.string(frame.names.at(i+1));
        w.blob(state);
    }
    w.put(b.outputs.size());
    for (const auto& [id,v] : b.outputs) {
        const auto at = pool.published(id);
        if (!at || *at>b.at) return false;
        w.string(id);
        w.string(v.type);
        w.time(v.finish);
        w.time(v.stamp.sampled);
        w.put(v.stamp.clock_epoch);
        w.put(v.stamp.calibration);
        w.time(expires.at(id));
        w.time(*at);
        w.blob(pool.copy(id));
        if (!w.valid) return false;
    }
    return file->save(w);
}
}  // namespace andormu::edge::detail

namespace andormu::edge {
std::optional<StreamRecoveryPoint> inspect_stream_checkpoint(const std::string& directory) {
    auto file = detail::DurableFile::inspect(directory);
    if (!file) return {};
    const auto bytes = file->load();
    ipc::wire::Reader r{bytes};
    std::uint64_t signature = 0;
    return detail::header(r,signature);
}
}  // namespace andormu::edge
