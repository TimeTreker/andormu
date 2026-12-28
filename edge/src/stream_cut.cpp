#include "stream_cut.hpp"
#include "hash.hpp"
#include <algorithm>
#include <cstring>
#include <cerrno>
#include <poll.h>

namespace andormu::edge::detail {
namespace {
using ipc::wire::Reader;
using ipc::wire::Writer;
constexpr auto plain_cut = "cpu-cut-1";
constexpr auto guarded_cut = "cpu-cut-reconciled-1";

std::optional<StreamRecoveryPoint> header(Reader& r,std::uint64_t& signature,bool& padded) {
    const auto tag = r.string();
    const bool fixed = tag=="cpu-cut-2" || tag=="cpu-cut-reconciled-2";
    const bool sized = tag=="cpu-cut-3" || tag=="cpu-cut-reconciled-3";
    padded = fixed || sized;
    if ((fixed && r.bytes.size()!=DurableFile::window_bytes) ||
        (sized && r.bytes.size()==DurableFile::window_bytes) ||
        (!padded && tag!=plain_cut && tag!=guarded_cut)) return {};
    auto identity = r.string();
    signature = r.get();
    const auto previous = get_run(r);
    const auto origin = r.time(), next = r.time();
    if (!r.valid || !previous.valid() || !origin || !next || origin>INT64_MAX-next) return {};
    return StreamRecoveryPoint{std::move(identity),previous,origin,next,
                               tag==guarded_cut || tag=="cpu-cut-reconciled-2" ||
                               tag=="cpu-cut-reconciled-3"};
}

Time now_us() {
    using namespace std::chrono;
    return duration_cast<microseconds>(steady_clock::now().time_since_epoch()).count();
}

bool future(const StreamRecoveryPoint& point) {
    return point.origin_us+point.next_begin_us>now_us();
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
    if (!layout.stream_wake_pair.empty()) {
        h.add("stream-wake-pair");
        for (const auto& lane : layout.stream_wake_pair) h.add(lane);
        if (layout.deferred_pair) h.add("deferred-pair-signals");
        if (layout.timed_pair) h.add("timed-pair-mailboxes");
    }
    if (!layout.stream_prepare_order.empty()) {
        h.add("stream-prepare-order");
        h.add(layout.stream_prepare_order.size());
        for (const auto& process : layout.stream_prepare_order) h.add(process);
    }
    if (!layout.stream_tiebreak_lanes.empty()) {
        h.add("stream-tiebreak-lanes");
        h.add(layout.stream_tiebreak_lanes.size());
        for (const auto& lane : layout.stream_tiebreak_lanes) h.add(lane);
    }
    if (!layout.restore_wait_cpus.empty()) {
        h.add("restore-wait-cpus");
        h.add(layout.restore_wait_cpus.size());
        for (const auto& [process,cpu] : layout.restore_wait_cpus) {
            h.add(process);
            h.add(cpu);
        }
    }
    if (!layout.process_cpus.empty()) {
        h.add("process-cpus");
        h.add(layout.process_cpus.size());
        for (const auto& [process,cpus] : layout.process_cpus) {
            h.add(process);
            h.add(cpus.size());
            for (int cpu : cpus) h.add(cpu);
        }
    }
    if (!layout.stream_lane_cpus.empty()) {
        h.add("stream-lane-cpus");
        h.add(layout.stream_lane_cpus.size());
        for (const auto& [lane,cpus] : layout.stream_lane_cpus) {
            h.add(lane);
            h.add(cpus.size());
            for (int cpu : cpus) h.add(cpu);
        }
    }
    if (layout.stream_master_cpu) {
        h.add("stream-master-cpu");
        h.add(*layout.stream_master_cpu);
    }
    if (!layout.stream_master_cpus.empty()) {
        h.add("stream-master-cpus");
        h.add(layout.stream_master_cpus.size());
        for (int cpu : layout.stream_master_cpus) h.add(cpu);
        if (layout.stream_share_master_cpus) h.add("shared-dispatcher-cpus");
        if (layout.stream_master_only) h.add("master-only-cpus");
        if (layout.stream_place_master_planner) h.add("master-planner-cpus");
        if (!layout.stream_exclude_dispatcher_lanes.empty()) {
            h.add("exclude-shared-dispatcher-cpus");
            h.add(layout.stream_exclude_dispatcher_lanes.size());
            for (const auto& lane : layout.stream_exclude_dispatcher_lanes) h.add(lane);
        }
        if (!layout.stream_shared_dispatchers.empty()) {
            h.add("shared-dispatcher-subset");
            h.add(layout.stream_shared_dispatchers.size());
            for (const auto& process : layout.stream_shared_dispatchers) h.add(process);
        }
        h.add(layout.stream_separate_dispatchers.size());
        for (const auto& process : layout.stream_separate_dispatchers) h.add(process);
    }
    if (layout.stream_register_poll_us) {
        h.add("stream-register-poll-us");
        h.add(layout.stream_register_poll_us);
        if (layout.register_poll_after_first) h.add("poll-after-first-register");
    }
    if (layout.stream_ready_poll_us) {
        h.add("stream-ready-poll-us");
        h.add(layout.stream_ready_poll_us);
        if (layout.ready_poll_after_load) h.add("poll-after-load");
    }
    if (layout.stream_stop_poll_us) {
        h.add("stream-stop-poll-us");
        h.add(layout.stream_stop_poll_us);
    }
    if (!layout.stream_notify_after_ready.empty()) {
        h.add("stream-notify-after-ready");
        h.add(layout.stream_notify_after_ready.size());
        for (const auto& process : layout.stream_notify_after_ready) h.add(process);
    }
    if (!layout.stream_start_on_dispatch.empty()) {
        h.add("stream-start-on-dispatch");
        h.add(layout.stream_start_on_dispatch.size());
        for (const auto& process : layout.stream_start_on_dispatch) h.add(process);
    }
    if (layout.stream_prepare_poll_us) {
        h.add("stream-prepare-poll-us");
        h.add(layout.stream_prepare_poll_us);
        h.add(layout.stream_prepare_lead_us);
        h.add(layout.stream_prepare_poll_processes.size());
        for (const auto& process : layout.stream_prepare_poll_processes) h.add(process);
    }
    if (layout.stream_load_poll_us) {
        h.add("stream-load-poll-us");
        h.add(layout.stream_load_poll_us);
        if (!layout.stream_load_poll_processes.empty()) {
            h.add("stream-load-poll-processes");
            h.add(layout.stream_load_poll_processes.size());
            for (const auto& process : layout.stream_load_poll_processes) h.add(process);
        }
    }
    if (layout.checkpoint_planner_per_window) h.add("checkpoint-planner-per-window");
    if (layout.checkpoint_lanes_per_window) h.add("checkpoint-lanes-per-window");
    if (layout.checkpoint_worker_planner_per_window) h.add("checkpoint-worker-planner-per-window");
    if (!layout.checkpoint_stage_cycle_us.empty()) {
        h.add("checkpoint-stage-cycle-us");
        h.add(layout.checkpoint_stage_cycle_us.size());
        for (const auto offset : layout.checkpoint_stage_cycle_us) h.add(offset);
    }
    if (layout.checkpoint_stage_us) {
        h.add("checkpoint-stage-us");
        h.add(layout.checkpoint_stage_us);
    }
    if (layout.checkpoint_reserve_us) {
        h.add("checkpoint-reserve-us");
        h.add(layout.checkpoint_reserve_us);
    }
    const auto priorities = layout.receipt_lanes();
    if (!priorities.empty()) {
        // Keep both spellings of a single lane compatible with old cuts.
        if (priorities.size()==1) {
            h.add("stream-receipt-lane");
            h.add(*priorities.begin());
        } else {
            h.add("stream-receipt-lanes");
            h.add(priorities.size());
            for (const auto& lane : priorities) h.add(lane);
        }
        h.add(layout.receipt_poll_us);
        if (layout.release_mailbox_after_scheduler) h.add("receipt-mailbox-after-scheduler");
        if (layout.release_only_on_timer) h.add("receipt-mailbox-timed-only");
        if (layout.release_only_on_signal) h.add("receipt-mailbox-signaled-only");
        if (layout.release_source_peers) h.add("source-peer-after-scheduler");
        if (!layout.stream_peer_timer_lane.empty()) {
            h.add("coincident-peer-timer");
            h.add(layout.stream_peer_timer_lane);
        }
        if (layout.receipt_park_spin_us) {
            h.add("receipt-park-spin-us");
            h.add(layout.receipt_park_spin_us);
        }
        if (layout.receipt_post_spin_us) {
            h.add("receipt-post-spin-us");
            h.add(layout.receipt_post_spin_us);
        }
        if (layout.poll_after_claim) h.add("receipt-poll-after-claim");
        if (layout.poll_other_cpu) h.add("receipt-poll-different-cpu");
        if (layout.receipt_wake==ReceiptWake::Unlocked) h.add("unlocked-receipt-wake");
        if (layout.receipt_wake==ReceiptWake::Timer) h.add("timed-receipt-wake");
        if (layout.receipt_timer_spin_us) {
            h.add("receipt-timer-spin-us");
            h.add(layout.receipt_timer_spin_us);
        }
        if (layout.receipt_timer_lead_us) {
            h.add("receipt-timer-lead-us");
            h.add(layout.receipt_timer_lead_us);
        }
    }
    if (layout.interior_poll_us) {
        h.add("interior-poll-us");
        h.add(layout.interior_poll_us);
        if (layout.interior_poll_single) h.add("single-release-only");
    }
    if (!layout.interior_poll_lanes.empty()) {
        h.add("interior-poll-lanes");
        h.add(layout.interior_poll_lanes.size());
        for (const auto& lane : layout.interior_poll_lanes) h.add(lane);
    }
    if (layout.unlock_intent_notify) h.add("unlock-intent-notify");
    if (layout.intent_poll_us) {
        h.add("intent-poll-us");
        h.add(layout.intent_poll_us);
        if (layout.pause_intent) h.add("pause-intent-poll");
        if (layout.hint_before_collect) h.add("intent-before-collect");
        if (layout.hint_before_seal) h.add("intent-before-seal");
    }
    if (layout.restore_poll_us) {
        h.add("restore-poll-us");
        h.add(layout.restore_poll_us);
    }
    const auto restore_reply = layout.restore_reply_poll_us.value_or(layout.restore_poll_us);
    if (restore_reply!=layout.restore_poll_us) {
        h.add("restore-reply-poll-us");
        h.add(restore_reply);
    }
    if (layout.checkpoint_poll_us) {
        h.add("checkpoint-poll-us");
        h.add(layout.checkpoint_poll_us);
    }
    // An explicit copy of the existing budget remains wire-compatible.
    const auto reply_poll = layout.checkpoint_reply_poll_us.value_or(layout.checkpoint_poll_us);
    if (reply_poll!=layout.checkpoint_poll_us) {
        h.add("checkpoint-reply-poll-us");
        h.add(reply_poll);
    }
    if (layout.checkpoint_direct_4k) h.add("checkpoint-direct-4k");
    if (layout.checkpoint_precreate) h.add("checkpoint-precreate");
    if (layout.checkpoint_sealed_4k) h.add("checkpoint-sealed-4k");
    if (layout.prelink_intent) h.add("prelink-sealed-intent");
    if (layout.paired_intent_prewrite) h.add("paired-sealed-intent-prewrite");
    if (layout.rewrite_primary_intent) h.add("primary-intent-reuse-4k");
    if (layout.direct_intent_prewrite) h.add("direct-sealed-intent-prewrite");
    if (layout.standby_rewrite_4k) h.add("standby-intent-rewrite-4k");
    if (layout.standby_presync) h.add("standby-directory-on-commit");
    if (layout.standby_image_presync) h.add("standby-image-on-commit");
    if (layout.parallel_standby_sync) h.add("standby-parallel-barriers");
    if (layout.standby_sync_during_release) h.add("standby-sync-during-release");
    if (layout.checkpoint_reserve_bytes) {
        h.add("checkpoint-reserve-bytes");
        h.add(layout.checkpoint_reserve_bytes);
    }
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

bool valid_state(Reader r,const std::set<std::string>& names) {
    for (const auto& name : names) {
        if (r.string()!=name) return false;
        r.blob_view(ipc::max_packet);
    }
    return r.done();
}
}  // namespace

RestoreFrame::RestoreFrame(RunId id) : run(id) {
    frame.bytes.reserve(ipc::max_packet);
    put_run(frame,run);
}

bool RestoreFrame::fill(ipc::wire::Blob state,const std::set<std::string>& names) {
    if (ready || !run.valid() || !state.size || names.empty() || !frame.valid) return false;
    frame.blob(state.data,state.size);
    if (!frame.valid) return false;
    Reader reader{frame.bytes};
    if (!(get_run(reader)==run) || reader.get()!=state.size || !valid_state(reader,names)) {
        frame.valid = false;
        return false;
    }
    ready = true;
    return true;
}

ipc::Packet StreamCut::preview(RunId run,Time start,const BoundaryState& b,
                               const std::map<std::string,Time>& expires) const {
    Writer w;
    w.string("cpu-preview-1");
    w.string(identity);
    w.put(signature);
    w.put(guarded,1);
    put_run(w,run);
    w.time(start);
    w.time(b.at);
    w.put(b.outputs.size());
    for (const auto& [id,v] : b.outputs) {
        w.string(id);
        w.string(v.type);
        w.time(v.finish);
        w.time(v.stamp.sampled);
        w.put(v.stamp.clock_epoch);
        w.put(v.stamp.calibration);
        w.time(expires.at(id));
        if (!w.valid) return {};
    }
    return w.valid ? std::move(w.bytes) : ipc::Packet{};
}

bool StreamCut::open(const StreamCheckpoint& options,const Dag& dag,const ProcessLayout& layout,
                     RunId run,const Rings& rings,BoundaryState& b,
                     std::map<std::string,Time>& expires,Exchange& pool,const StreamStandby* hot) {
    identity = options.identity;
    guarded = bool(options.reconcile);
    poll_us = layout.checkpoint_reply_poll_us.value_or(layout.checkpoint_poll_us);
    direct_4k = layout.checkpoint_direct_4k;
    precreate = layout.checkpoint_precreate;
    sealed = layout.checkpoint_sealed_4k;
    presync_page = layout.standby_image_presync;
    rewrite_page = layout.standby_rewrite_4k;
    prelink_intent = layout.prelink_intent;
    paired_intent_prewrite = layout.paired_intent_prewrite;
    direct_intent_prewrite = layout.direct_intent_prewrite;
    rewrite_primary_intent = layout.rewrite_primary_intent;
    defer_marker_reclaim = options.defer_marker_reclaim;
    defer_checkpoint_reclaim = options.defer_checkpoint_reclaim;
    if (layout.checkpoint_reserve_bytes)
        body_bytes = layout.checkpoint_reserve_bytes-DurableFile::envelope_bytes;
    if (identity.empty() || identity.size()>UINT16_MAX || options.directory.empty() ||
        (options.expected && !options.resume)) return false;
    signature = configuration(dag,layout);
    if (options.resume) for (const auto& t : dag.graph.tasks)
        nodes_by_process[layout.processes.at(t.lane)].insert(t.path);
    if (hot) {
        const auto& prior = hot->previous;
        if (!options.resume || !hot->await_release || !prior.valid() ||
            prior.session==run.session || prior.master_boot==run.master_boot ||
            prior.epoch==UINT64_MAX || run.epoch!=prior.epoch+1 ||
            hot->preview.size()>ipc::max_packet) return false;
        Reader r{hot->preview};
        if (r.string()!="cpu-preview-1" || r.string()!=identity || r.get()!=signature ||
            r.get(1)!=guarded || !(get_run(r)==prior)) return false;
        origin = r.time();
        b.at = r.time();
        const auto phase = b.at%dag.window_us;
        if (!origin || !b.at || origin>INT64_MAX-b.at ||
            (phase && phase!=dag.window_us-layout.handoff_advance_us) ||
            !future({identity,prior,origin,b.at,guarded})) return false;
        if (options.expected && !(*options.expected==StreamRecoveryPoint{identity,prior,origin,b.at,guarded}))
            return false;
        b.revision = dag.graph.revision;
        expected_boundary = b.at;
        restore_poll_us = layout.restore_poll_us;
        restore_reply_poll_us = layout.restore_reply_poll_us.value_or(restore_poll_us);
        for (const auto& t : dag.graph.tasks) b.available[t.lane] = b.at;
        auto count = r.get();
        if (count>layout.slots) return false;
        for (; count; --count) {
            const auto begin = r.pos;
            auto id = r.string();
            PriorOutput output{r.string(),r.time(),{r.time(),r.get(),r.get()}};
            auto until = r.time();
            if (!r.valid || until<=b.at || output.finish>b.at ||
                !b.outputs.emplace(id,std::move(output)).second) return false;
            expires.emplace(id,until);
            expected.push_back({std::move(id),ipc::Packet(r.bytes.begin()+begin,r.bytes.begin()+r.pos)});
        }
        if (!r.done()) return false;
        file = DurableFile::standby(options.directory);
        standby = true;
        return bool(file);
    }
    file = DurableFile::open(options.directory,!options.resume);
    if (!file) return false;
    if (!options.resume) return true;
    return recover(options,dag,layout,run,rings,b,expires,pool,nullptr);
}

bool StreamCut::sync_standby(SyncTimes* times) {
    return standby && file->presync_directory(times,presync_page,sync_partner);
}

void StreamCut::record_presync(TakeoverTrace& trace,const SyncTimes& times) {
    const auto& f = times.file_span;
    const auto& d = times.directory_span;
    trace.presync_image_begin = f.begin;
    trace.presync_directory_end = d.end;
    trace.presync_begin = f.begin ? std::min(f.begin,d.begin) : d.begin;
    trace.presync_image_end = f.end;
    trace.presync_directory_begin = d.begin;
    trace.presync_end = std::max(f.end,d.end);
}

bool StreamCut::presync_directory(TakeoverTrace* trace) {
    SyncTimes times;
    if (!sync_standby(trace ? &times : nullptr)) return false;
    if (trace) record_presync(*trace,times);
    return true;
}

bool StreamCut::promote(const StreamHooks& hooks,const Dag& dag,const ProcessLayout& layout,
                        RunId run,const Rings& rings,Exchange& pool) {
    if (!standby) return false;
    PromotionTimes times;
    auto* trace = hooks.takeover_trace;
    const bool acquired = file->promote(trace ? &times : nullptr);
    if (trace) {
        trace->locked = times.locked;
        trace->syncing = times.syncing;
        trace->synced = times.synced;
        trace->reused_directory_sync = times.reused;
        const auto& s = times.directory_span;
        trace->directory_activity = {s.cpu_ns,s.voluntary,s.involuntary};
    }
    // The authenticated preview can only veto a late attempt. Preserve the
    // lease and directory barrier, then avoid reading up to 8 MiB for a cut
    // that already cannot activate. A timely attempt still needs full recovery.
    if (!acquired || now_us()>=origin+expected_boundary) return false;
    BoundaryState actual;
    std::map<std::string,Time> expires;
    if (!recover(*hooks.checkpoint,dag,layout,run,rings,actual,expires,pool,&*hooks.standby,trace))
        return false;
    if (!pool.seal_restore()) return false;
    standby = false;
    return true;
}

bool StreamCut::recover(const StreamCheckpoint& options,const Dag& dag,const ProcessLayout& layout,
                        RunId run,const Rings& rings,BoundaryState& b,
                        std::map<std::string,Time>& expires,Exchange& pool,const StreamStandby* hot,
                        TakeoverTrace* trace) {
    SyncTimes::Span image;
    auto* timing = trace ? &image : nullptr;
    auto load = [&] {
        if (hot && rewrite_page) return file->load_for_rewrite(run,std::move(load_buffer),timing);
        if (hot && presync_page) return file->load_promoted_page(std::move(load_buffer),timing);
        return file->load(DurableFile::limit,{},std::move(load_buffer),sealed,timing);
    };
    const auto bytes = load();
    if (trace && !bytes.empty()) {
        trace->load_image_begin = image.begin;
        trace->load_image_end = image.end;
        trace->loaded = now_us();
    }
    Reader r{bytes};
    std::uint64_t stored = 0;
    bool padded = false;
    const auto point = header(r,stored,padded);
    if (!point || (padded && bytes.size()!=body_bytes) || point->identity!=identity || stored!=signature ||
        point->reconciliation_required!=guarded || !future(*point) ||
        (options.expected && !(*options.expected==*point))) return false;
    const auto prior = point->previous;
    if (run.session==prior.session || run.master_boot==prior.master_boot ||
        prior.epoch==UINT64_MAX || run.epoch!=prior.epoch+1) return false;
    if (hot && (!(prior==hot->previous) || point->origin_us!=origin ||
                point->next_begin_us!=expected_boundary)) return false;
    origin = point->origin_us;
    b.at = point->next_begin_us;
    b.revision = dag.graph.revision;
    const auto phase = b.at%dag.window_us;
    if (phase && phase!=dag.window_us-layout.handoff_advance_us) return false;
    if (!hot) for (const auto& t : dag.graph.tasks) b.available[t.lane] = b.at;
    for (const auto& [key,names] : nodes_by_process) {
        if (r.string()!=key) return false;
        if (hot) {
            const auto state = r.blob_view(ipc::max_packet);
            auto it = frames.find(key);
            if (!r.valid || it==frames.end() || !it->second.fill(state,names)) return false;
        } else {
            auto packet = r.blob(ipc::max_packet);
            if (!valid_state(Reader{packet},names)) return false;
            states.emplace(key,std::move(packet));
        }
    }
    auto count = r.get();
    if (count>layout.slots || (hot && count!=expected.size())) return false;
    // Both paths copy payloads directly from the verified image to the
    // private pool. No view outlives bytes or escapes into a worker.
    std::map<std::string,std::pair<Time,ipc::wire::Blob>> retained;
    if (hot) {
        // Only this private pool is seeded. Workers cannot see a partial
        // restore: any mismatch terminates preparation without Activate.
        for (const auto& entry : expected) {
            if (entry.prefix.size()>bytes.size()-r.pos ||
                !std::equal(entry.prefix.begin(),entry.prefix.end(),bytes.begin()+r.pos)) return false;
            r.pos += entry.prefix.size();
            const auto at = r.time();
            const auto data = r.blob_view(layout.slot_bytes);
            if (!r.valid || at>b.at || !pool.seed(entry.id,at,data)) return false;
        }
        count = 0;
    }
    for (; count; --count) {
        const auto id = r.string();
        PriorOutput output{r.string(),r.time(),{r.time(),r.get(),r.get()}};
        const auto until = r.time(), at = r.time();
        const auto data = r.blob_view(layout.slot_bytes);
        if (!r.valid || !data.size || at>b.at || until<=b.at || output.finish>b.at ||
            !b.outputs.emplace(id,std::move(output)).second) return false;
        expires.emplace(id,until);
        retained.emplace(id,std::make_pair(at,data));
    }
    if (padded) {
        if (!r.valid) return false;
        static constexpr std::uint8_t zeros[256]{};
        while (r.pos<bytes.size()) {
            const auto n = std::min(sizeof(zeros),bytes.size()-r.pos);
            if (std::memcmp(bytes.data()+r.pos,zeros,n)) return false;
            r.pos += n;
        }
    } else if (!r.done()) return false;
    if (!hot) pool.rotate(rings,b.outputs);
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

static bool initialize(const OperatorRegistry::Nodes& nodes,Reader r,
                       bool restore,bool prebind) {
    for (const auto& [name,op] : nodes) {
        auto* node = dynamic_cast<Checkpointable*>(op);
        if (!node || (prebind && !node->can_prebind())) return false;
        if (restore) {
            if (r.string()!=name) return false;
            auto bytes = r.blob(ipc::max_packet);
            if (!r.valid || !node->restore(bytes)) return false;
        }
    }
    return r.done();
}

bool StreamCut::prepare(const std::string& process,const OperatorRegistry::Nodes& nodes) const {
    if (!origin || standby) return initialize(nodes,Reader{ipc::Packet{}},false,standby);
    const auto it = states.find(process);
    return it!=states.end() && initialize(nodes,Reader{it->second},true,false);
}

// A private, credential-checked subprotocol between Ready and Activate.
bool StreamCut::receive_restore(const ipc::Channel& link,pid_t parent,ipc::Packet& packet,
                                std::chrono::milliseconds timeout) const {
    if (!standby) return false;
    // The preview fixes an absolute polling interval, never a right to
    // restore. An earlier message must still wake us and pass credentials.
    const auto status = restore_poll_us ?
        receive_with_poll(link,parent,packet,std::chrono::steady_clock::now()+timeout,
                           origin+expected_boundary-restore_poll_us,restore_poll_us) :
        link.receive_packet(parent,packet,timeout);
    return status==ipc::Status::Ok;
}

bool StreamCut::apply_restore(const ipc::Channel& link,const ipc::Packet& packet,RunId run,
                              const OperatorRegistry::Nodes& nodes) const {
    if (!standby) return false;
    Reader r{packet};
    if (!(get_run(r)==run)) return false;
    const auto size = r.get();
    if (!r.valid || !size || size!=packet.size()-r.pos) return false;
    // The outer datagram is already bounded by max_packet. Restore from
    // its checked suffix without duplicating the complete process state.
    return initialize(nodes,r,true,true) && link.send_packet({5})==ipc::Status::Ok;
}

bool StreamCut::distribute(const DeploymentReport& frame,const std::vector<ipc::Channel>& links,
                           RunId run,std::chrono::milliseconds timeout,TakeoverTrace* trace) const {
    using namespace std::chrono;
    if (standby || !file->owned() || frames.size()!=links.size()) return false;
    const auto deadline = steady_clock::now()+timeout;
    for (std::size_t i=0; i<links.size(); ++i) {
        const auto* packet = frames.at(frame.names.at(i+1)).packet(run);
        if (!packet || links[i].send_packet(*packet)!=ipc::Status::Ok) return false;
        if (trace) trace->restore_sent.at(i) = now_us();
    }
    ipc::Packet ack;
    for (std::size_t i=0; i<links.size(); ++i) {
        const auto left = ceil<milliseconds>(deadline-steady_clock::now());
        if (left.count()<=0) return false;
        const auto peer = frame.children.at(i+1);
        // Waiting for replies starts only after promotion. Use one absolute
        // interval for every peer, even if workers parked through the exit.
        const auto status = restore_reply_poll_us ?
            receive_with_poll(links[i],peer,ack,deadline,origin+expected_boundary-restore_reply_poll_us,
                               restore_reply_poll_us) :
            links[i].receive_packet(peer,ack,left);
        if (status!=ipc::Status::Ok || ack.size()!=1 || ack.front()!=5) return false;
        if (trace) trace->restore_acked.at(i) = now_us();
    }
    return true;
}

bool StreamCut::reply(const ipc::Channel& channel,RunId run,const OperatorRegistry::Nodes& nodes) const {
    // Encode directly into the authenticated reply. Its outer length is
    // known only after the last variable-sized operator snapshot.
    Writer w;
    w.bytes.reserve(256);
    put_run(w,run);
    const auto size_at = w.bytes.size();
    w.put(0);
    const auto begin = w.bytes.size();
    for (const auto& [key,node] : nodes) {
        auto state = dynamic_cast<Checkpointable&>(*node).checkpoint();
        if (!state) return false;
        w.string(key);
        w.blob(*state);
        if (!w.valid) return false;
    }
    if (w.bytes.size()==begin) return false;
    auto size = w.bytes.size()-begin;
    for (auto i=begin; i>size_at; size>>=8)
        w.bytes[--i] = static_cast<std::uint8_t>(size);
    return channel.send_packet(w.bytes)==ipc::Status::Ok;
}

static ipc::wire::Writer intent(RunId run,bool sealed) {
    if (sealed) return DurableFile::page_marker(run);
    Writer w;
    w.string("cpu-in-flight-1");
    put_run(w,run);
    return w;
}

bool StreamCut::stage_intent(RunId run) {
    if (!standby || prepared_intent) return false;
    prepared_intent.emplace(run,intent(run,sealed));
    if (!rewrite_page && !file->prewrite(prepared_intent->second,direct_intent_prewrite)) return false;
    for (const auto& process : nodes_by_process) frames.try_emplace(process.first,run);
    // Fault in private pages after fork, before Ready. Never read the image
    // before promotion. Larger records still use the normal bounded resize.
    load_buffer.resize(std::min(body_bytes,DurableFile::window_bytes)+DurableFile::envelope_bytes);
    return true;
}

bool StreamCut::stage_next_intent(RunId run,StageTimes* times,bool allow_following) {
    if (standby || prepared_intent || run.version==UINT64_MAX) return false;
    ++run.version;
    // Keep the exact writer through the drain. In particular, do not
    // allocate and zero another page between Prepare and directory sync.
    auto marker = intent(run,sealed);
    bool staged;
    if (rewrite_primary_intent) staged = file->stage_marker_reuse(run,times);
    else if (paired_intent_prewrite) staged = file->stage_marker_pair(run,times,allow_following);
    else staged = file->stage_next_intent(marker,body_bytes,times,direct_4k,direct_intent_prewrite);
    if (staged) prepared_intent.emplace(run,std::move(marker));
    return staged;
}

bool StreamCut::reserve_window(RunId run,StageTimes* times) {
    if (sealed) return file->reserve_marker(run,prelink_intent);
    return file->reserve_window(defer_marker_reclaim,times,precreate);
}

bool StreamCut::begin(RunId run,SyncTimes* times) {
    // Destroy the previous restore point before any new work is permitted.
    // An interrupted, potentially effectful window must never be replayed.
    // Consume a staged marker once, after seal or promotion. DurableFile
    // still compares every byte and enforces ownership and the applicable barrier.
    if (prepared_intent) {
        if (standby || !(prepared_intent->first==run) ||
            !file->save(prepared_intent->second,times,defer_checkpoint_reclaim)) return false;
        prepared_intent.reset();
        return true;
    }
    return file->save(intent(run,sealed),times,defer_checkpoint_reclaim);
}

ipc::Status receive_with_poll(const ipc::Channel& channel,pid_t peer,ipc::Packet& packet,
                               std::chrono::steady_clock::time_point deadline,Time at,Time budget) {
    using namespace std::chrono;
    if (peer<=0 || at<0 || budget<1 || budget>1000) return ipc::Status::Invalid;
    if (channel.fd()<0) return ipc::Status::Lost;
    const Time stop = duration_cast<microseconds>(deadline.time_since_epoch()).count();
    for (;;) {
        const Time now = now_us();
        if (now>=stop) return ipc::Status::Timeout;
        if (now>=at && now-at<budget) {
            const auto status = channel.receive_packet(peer,packet,0ms);
            if (status!=ipc::Status::Timeout) return status;
            continue;
        }
        // Park before the window or after its one bounded polling interval.
        // A signal or early arrival never creates a new timeout or poll budget.
        const Time wait = (now<at ? std::min(at,stop) : stop)-now;
        const timespec delay{wait/1000000,(wait%1000000)*1000};
        pollfd source{channel.fd(),POLLIN,0};
        const auto ready = ppoll(&source,1,&delay,nullptr);
        if (ready<0 && errno!=EINTR) return ipc::Status::Lost;
        if (ready>0) {
            if (now_us()>=stop) return ipc::Status::Timeout;
            const auto status = channel.receive_packet(peer,packet,0ms);
            if (status!=ipc::Status::Timeout) return status;
        }
    }
}

bool StreamCut::commit(const DeploymentReport& frame,const std::vector<ipc::Channel>& links,
                       RunId run,Time start,const BoundaryState& b,
                       const std::map<std::string,Time>& expires,const Exchange& pool,
                       std::chrono::milliseconds timeout,CommitTrace* trace,
                       const DurableFile::SealHint& hint) {
    using namespace std::chrono;
    auto now = [] { return duration_cast<microseconds>(steady_clock::now().time_since_epoch()).count(); };
    if (trace) trace->collecting = now();
    // Drain, timing, coverage and staging are already confirmed. Start
    // every worker snapshot before allocating and encoding the master cut.
    // All replies share a single budget, regardless of worker count.
    const auto polling_from = poll_us ? now() : 0;
    const ipc::Packet request{3};
    for (const auto& link : links)
        if (link.send_packet(request)!=ipc::Status::Ok) return false;
    const auto deadline = steady_clock::now()+timeout;
    Writer w(DurableFile::limit);
    w.bytes.reserve(std::min(body_bytes,DurableFile::window_bytes));
    w.string(guarded ? guarded_cut : plain_cut);
    const auto version = w.bytes.size()-1;
    w.string(identity);
    w.put(signature);
    put_run(w,run);
    w.time(start);
    w.time(b.at);
    // Encode retained generations while workers snapshot their operators.
    // This is a drain barrier: the bytes cannot change or be reused here.
    const auto state_offset = w.bytes.size();
    w.put(b.outputs.size());
    for (const auto& [id,v] : b.outputs) {
        w.string(id);
        w.string(v.type);
        w.time(v.finish);
        w.time(v.stamp.sampled);
        w.put(v.stamp.clock_epoch);
        w.put(v.stamp.calibration);
        w.time(expires.at(id));
        if (!w.valid || !pool.append_checkpoint(w,id,b.at)) return false;
    }
    if (!w.valid) return false;
    Writer states_body(DurableFile::limit-w.bytes.size());
    states_body.bytes.reserve(std::min(states_body.capacity,256*links.size()));
    ipc::Packet packet;
    for (std::size_t i=0; i<links.size(); ++i) {
        const auto left = std::chrono::duration_cast<std::chrono::milliseconds>(
            deadline-std::chrono::steady_clock::now());
        if (left.count()<=0) return false;
        const auto peer = frame.children.at(i+1);
        const auto status = poll_us ? receive_with_poll(links[i],peer,packet,deadline,polling_from,poll_us)
                                    : links[i].receive_packet(peer,packet,left);
        if (status!=ipc::Status::Ok) return false;
        Reader r{packet};
        if (!(get_run(r)==run)) return false;
        const auto size = r.get();
        if (!r.valid || !size || size>ipc::max_packet || size!=packet.size()-r.pos) return false;
        states_body.string(frame.names.at(i+1));
        states_body.blob(packet.data()+r.pos,packet.size()-r.pos);
        if (!states_body.valid) return false;
    }
    // Preserve the canonical v1/v2 layout and combined image limit.
    w.bytes.insert(w.bytes.begin()+state_offset,states_body.bytes.begin(),states_body.bytes.end());
    // The legacy fixed body uses v2. Custom-sized v3 cuts must match the
    // configured length at recovery. Larger records use exact v1 as before.
    const auto payload = w.bytes.size();
    const auto reserved = file->reserved() ? body_bytes+DurableFile::envelope_bytes : 0;
    bool implicit = false;
    if (reserved && payload<body_bytes) {
        w.bytes[version] = body_bytes==DurableFile::window_bytes ? '2' : '3';
        implicit = body_bytes-w.bytes.size()>=4096;
        if (!implicit) w.bytes.resize(body_bytes);
    }
    if (trace) trace->saving = now();
    SyncTimes times;
    auto* sample = trace ? &times : nullptr;
    const bool ok = implicit ? file->save_padded_window(w,sample) : file->save_window(w,sample,hint);
    if (!trace) return ok;
    if (ok) {
        trace->durable = now();
        trace->image = {payload,reserved,std::max(reserved,payload+DurableFile::envelope_bytes),
                        times.written_bytes,times.blocks_before,times.blocks_after};
    }
    trace->file_sync_us = duration_cast<microseconds>(times.file).count();
    trace->directory_sync_us = duration_cast<microseconds>(times.directory).count();
    const auto& f = times.file_span;
    const auto& d = times.directory_span;
    const auto& seal = times.seal_span;
    trace->seal_sync_us = duration_cast<microseconds>(times.seal).count();
    trace->checkpoint_sync = {f.begin,f.end,d.begin,d.end,
                              {f.cpu_ns,f.voluntary,f.involuntary},
                              {d.cpu_ns,d.voluntary,d.involuntary},seal.begin,seal.end,
                              {seal.cpu_ns,seal.voluntary,seal.involuntary},times.body_begin,times.body_end};
    return ok;
}
}  // namespace andormu::edge::detail

namespace andormu::edge {
std::optional<StreamRecoveryPoint> inspect_stream_checkpoint(const std::string& directory) {
    auto file = detail::DurableFile::inspect(directory);
    if (!file) return {};
    const auto bytes = file->load();
    ipc::wire::Reader r{bytes};
    std::uint64_t signature = 0;
    bool padded = false;
    return detail::header(r,signature,padded);
}
}  // namespace andormu::edge
