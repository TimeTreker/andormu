#include "andormu/edge/deployment.hpp"
#include "andormu/edge/validator.hpp"
#include "andormu/edge/yaml.hpp"
#include "exchange.hpp"
#include "master_window.hpp"
#include "image_lock.hpp"
#include "validated_stamps.hpp"
#include "worker_window.hpp"
#include "rolling_team.hpp"
#include "cpu_wait.hpp"
#include "thread_reading.hpp"
#include "stream_cut.hpp"

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <climits>
#include <csignal>
#include <limits>
#include <poll.h>
#include <string_view>
#include <sched.h>
#include <sys/mman.h>
#include <sys/prctl.h>
#include <sys/random.h>
#include <sys/syscall.h>
#include <sys/wait.h>
#include <thread>
#include <utility>
#include <unistd.h>

namespace andormu::edge {
namespace {
using namespace std::chrono;
using namespace yaml;
constexpr auto lead = 50ms;

Time now_us() {
    return duration_cast<microseconds>(steady_clock::now().time_since_epoch()).count();
}

ipc::Packet committed(RunId prior) {
    ipc::wire::Writer w;
    w.string("cpu-committed-1");
    detail::put_run(w,prior);
    return std::move(w.bytes);
}

// One direct handoff, one optional hint. The sender may exit before
// sending it. Invalid credentials or a different run are not a lost hint.
enum class CommitNotice { Absent, Valid, Invalid };
CommitNotice direct_notice(const StreamStandby& hot,ipc::Channel& channel,Time at,milliseconds timeout) {
    const auto left = ceil<milliseconds>(microseconds(at-now_us()));
    if (left<=0ms) return CommitNotice::Absent; // the original activation guard will reject
    ipc::Packet notice;
    const auto status = channel.receive_packet(hot.primary,notice,std::min(left,timeout));
    if (status==ipc::Status::Lost || status==ipc::Status::Timeout) return CommitNotice::Absent;
    if (status!=ipc::Status::Ok || notice!=committed(hot.previous)) return CommitNotice::Invalid;
    return now_us()>=at ? CommitNotice::Absent : CommitNotice::Valid;
}

ipc::Packet withdraw(RunId prior) {
    ipc::wire::Writer w;
    w.string("cpu-withdraw-1");
    detail::put_run(w,prior);
    return std::move(w.bytes);
}

bool valid_pair(const StreamCoverage& pair) {
    for (const auto& p : pair.slots)
        if (p.pid<=0 || p.pid==getpid() || p.channel.fd()<0) return false;
    return pair.slots[0].pid!=pair.slots[1].pid &&
           pair.slots[0].channel.fd()!=pair.slots[1].channel.fd();
}

// After Ready the opposite lane is still armed. Withdrawal is queued on
// its sequenced connection before the new cut can become recoverable.
bool covered(const StreamCoverage& pair,Time index,RunId run,const ipc::Packet& preview) {
    const auto& current = pair.slots[index%2];
    ipc::Packet ack;
    if (current.channel.receive_packet(current.pid,ack,0ms)!=ipc::Status::Ok ||
        ack!=preview) return false;
    pollfd fd{current.channel.fd(),POLLIN,0};
    if (poll(&fd,1,0)!=0) return false; // duplicate acknowledgement or peer loss
    if (!index) return true;
    --run.version;
    return pair.slots[1-index%2].channel.send_packet(withdraw(run))==ipc::Status::Ok;
}

struct Slice {
    std::string name;
    std::set<std::string> lanes;
    Graph graph;
    Plan plan;
    std::map<std::string,std::size_t> trace_index{};
};

// Each child writes only its own slice. The parent reads after waitpid
// or the authenticated stream drain and before the next window command.
template<class Sample>
class PhaseBuffer {
    Sample* cells = nullptr;
    std::size_t bytes;
public:
    explicit PhaseBuffer(std::size_t count) : bytes(count*sizeof(Sample)) {
        if (!count) return;
        void* data = mmap(nullptr,bytes,PROT_READ|PROT_WRITE,MAP_SHARED|MAP_ANONYMOUS,-1,0);
        if (data==MAP_FAILED) throw std::runtime_error("trace mapping unavailable");
        cells = new (data) Sample[count]{};
    }
    PhaseBuffer(const PhaseBuffer&) = delete;
    PhaseBuffer& operator=(const PhaseBuffer&) = delete;
    ~PhaseBuffer() { if (cells) munmap(cells,bytes); }
    Sample* data() { return cells; }
};

// Advanced drain boundaries still count as complete logical windows.
Time window_index(Time begin,Time width) {
    return begin/width+(begin%width!=0);
}

std::optional<Diagnostic> placement(const Dag& dag,const ProcessLayout& layout) {
    if (layout.revision!=dag.graph.revision)
        return Diagnostic{Error::InvalidGraph,{},"process revision mismatch"};
    // A recreated thread inherits the dispatcher's *current* scheduling
    // context. Do not silently narrow its mask or inherit RT priority.
    const bool placed_dispatchers = dag.graph.cpu.dispatcher || layout.stream_master_cpu ||
                                    (!layout.stream_master_cpus.empty() && !layout.stream_master_only);
    if (!layout.process_cpus.empty() && (layout.stream_master_cpu ||
        (!layout.stream_master_cpus.empty() && !layout.stream_master_only)))
        return Diagnostic{Error::InvalidProgram,{},"process CPU sets require independent dispatcher placement"};
    if (layout.stream_place_master_planner && !layout.stream_master_only)
        return Diagnostic{Error::InvalidProgram,{},"planner placement requires a Master-only CPU set"};
    if (layout.stream_master_only && (layout.stream_master_cpus.empty() || layout.stream_share_master_cpus ||
        !layout.stream_separate_dispatchers.empty() || !layout.stream_shared_dispatchers.empty()))
        return Diagnostic{Error::InvalidProgram,{},"master_only requires only a stream Master CPU set"};
    if (layout.checkpoint_worker_planner_per_window && placed_dispatchers)
        return Diagnostic{Error::InvalidProgram,{},"per-window worker planner needs unplaced dispatchers"};
    if (layout.checkpoint_lanes_per_window &&
        (placed_dispatchers || !layout.stream_notify_after_ready.empty() || !layout.stream_start_on_dispatch.empty()))
        return Diagnostic{Error::InvalidProgram,{},"per-window lanes need unplaced dispatchers and cold Ready"};
    if (layout.finite_activation_lead_ms<1 || layout.finite_activation_lead_ms>50)
        return Diagnostic{Error::InvalidProgram,{},"finite activation lead must be 1..50 ms"};
    if (layout.handoff_advance_us<0 || layout.handoff_advance_us>=dag.window_us ||
        layout.handoff_advance_us>INT64_MAX-dag.window_us)
        return Diagnostic{Error::InvalidProgram,{},"handoff advance outside window"};
    if (auto cpu = layout.stream_master_cpu) {
        if (*cpu<0 || *cpu>=CPU_SETSIZE || (dag.graph.cpu.dispatcher && dag.graph.cpu.dispatcher->cpu==cpu))
            return Diagnostic{Error::InvalidProgram,{},"invalid or conflicting stream Master CPU"};
    }
    if ((layout.stream_master_cpu && !layout.stream_master_cpus.empty()) ||
        (!layout.stream_separate_dispatchers.empty() && layout.stream_master_cpus.empty()))
        return Diagnostic{Error::InvalidProgram,{},"invalid stream Master CPU set configuration"};
    if (!layout.stream_shared_dispatchers.empty() && !layout.stream_share_master_cpus)
        return Diagnostic{Error::InvalidProgram,{},"shared dispatcher subset requires shared placement"};
    if (layout.stream_share_master_cpus &&
        (layout.stream_master_cpus.empty() || !layout.stream_separate_dispatchers.empty() ||
         (dag.graph.cpu.dispatcher && dag.graph.cpu.dispatcher->cpu)))
        return Diagnostic{Error::InvalidProgram,{},"shared stream CPUs require one unambiguous dispatcher mask"};
    for (int cpu : layout.stream_master_cpus)
        if (cpu<0 || cpu>=CPU_SETSIZE ||
            (!layout.stream_master_only && dag.graph.cpu.dispatcher && dag.graph.cpu.dispatcher->cpu==cpu))
            return Diagnostic{Error::InvalidProgram,{},"invalid or conflicting CPU in stream Master set"};
    const auto shortest = dag.window_us-layout.handoff_advance_us;
    if (layout.planner_delay_us<0 || layout.planner_delay_us>=shortest)
        return Diagnostic{Error::InvalidProgram,{},"planner delay outside window"};
    if (layout.register_poll_after_first && !layout.stream_register_poll_us)
        return Diagnostic{Error::InvalidProgram,{},"first Register polling requires a positive budget"};
    if (layout.stream_register_poll_us<0 || layout.stream_register_poll_us>1000 ||
        layout.stream_register_poll_us>=shortest)
        return Diagnostic{Error::InvalidProgram,{},"stream Register polling outside window"};
    if (layout.ready_poll_after_load && !layout.stream_ready_poll_us)
        return Diagnostic{Error::InvalidProgram,{},"loaded polling requires a positive Ready budget"};
    if (layout.ready_poll_after_load && !std::atomic<std::uint64_t>::is_always_lock_free)
        return Diagnostic{Error::WorkerUnavailable,{},"Load observations require lock-free version stamps"};
    if (layout.stream_ready_poll_us<0 || layout.stream_ready_poll_us>1000 || layout.stream_ready_poll_us>=shortest)
        return Diagnostic{Error::InvalidProgram,{},"stream Ready polling outside window"};
    if (layout.stream_stop_poll_us<0 || layout.stream_stop_poll_us>1000 || layout.stream_stop_poll_us>=shortest)
        return Diagnostic{Error::InvalidProgram,{},"stream Stop polling outside window"};
    if (layout.stream_prepare_poll_us<0 || layout.stream_prepare_poll_us>1000 ||
        layout.stream_prepare_poll_us>=shortest || layout.stream_prepare_lead_us<0 ||
        layout.stream_prepare_lead_us>=shortest ||
        (!layout.stream_prepare_poll_us &&
         (layout.stream_prepare_lead_us || !layout.stream_prepare_poll_processes.empty())))
        return Diagnostic{Error::InvalidProgram,{},"invalid stream Prepare polling window"};
    if (layout.stream_load_poll_us<0 || layout.stream_load_poll_us>1000 || layout.stream_load_poll_us>=shortest)
        return Diagnostic{Error::InvalidProgram,{},"stream Load polling outside window"};
    if (layout.interior_poll_us<0 || layout.interior_poll_us>1000 || layout.interior_poll_us>=shortest)
        return Diagnostic{Error::InvalidProgram,{},"interior polling outside window"};
    if (layout.interior_poll_single && !layout.interior_poll_us)
        return Diagnostic{Error::InvalidProgram,{},"single release polling needs a positive interior_poll_us"};
    if (layout.standby_sync_during_release && (!layout.standby_presync || layout.parallel_standby_sync))
        return Diagnostic{Error::InvalidProgram,{},"during_release requires serial commit barriers"};
    if (layout.parallel_standby_sync && !layout.standby_image_presync)
        return Diagnostic{Error::InvalidProgram,{},"parallel standby sync requires image presync"};
    if (layout.standby_rewrite_4k && (!layout.checkpoint_sealed_4k || layout.standby_image_presync))
        return Diagnostic{Error::InvalidProgram,{},"standby rewrite requires sealed_4k and image sync on promotion"};
    if (layout.standby_image_presync && !(layout.standby_presync && layout.checkpoint_sealed_4k))
        return Diagnostic{Error::InvalidProgram,{},"standby image presync requires sealed_4k and directory presync"};
    if (layout.rewrite_primary_intent && (!layout.checkpoint_sealed_4k || layout.prelink_intent ||
        layout.paired_intent_prewrite || layout.direct_intent_prewrite))
        return Diagnostic{Error::InvalidProgram,{},"intent reuse requires sealed_4k without prelink or prewrite"};
    if (layout.direct_intent_prewrite && (!layout.checkpoint_sealed_4k || layout.paired_intent_prewrite))
        return Diagnostic{Error::InvalidProgram,{},"direct intent requires one sealed_4k page"};
    if (layout.paired_intent_prewrite && !layout.checkpoint_sealed_4k)
        return Diagnostic{Error::InvalidProgram,{},"paired intent prewrite requires sealed_4k"};
    if (layout.prelink_intent && !layout.checkpoint_sealed_4k)
        return Diagnostic{Error::InvalidProgram,{},"early intent linking requires sealed_4k"};
    if (layout.hint_before_seal && (!layout.checkpoint_sealed_4k || layout.hint_before_collect))
        return Diagnostic{Error::InvalidProgram,{},"before_seal needs sealed_4k and a single hint phase"};
    if (layout.intent_poll_us<0 || layout.intent_poll_us>1000 || layout.intent_poll_us>=shortest ||
        ((layout.pause_intent || layout.hint_before_collect || layout.hint_before_seal) && !layout.intent_poll_us) ||
        (layout.intent_poll_us && layout.checkpoint_planner_per_window))
        return Diagnostic{Error::InvalidProgram,{},"intent polling needs a persistent planner and 0..1000 us inside the window"};
    if (layout.restore_poll_us<0 || layout.restore_poll_us>1000 || layout.restore_poll_us>=shortest)
        return Diagnostic{Error::InvalidProgram,{},"restore polling outside window"};
    if (auto poll = layout.restore_reply_poll_us; poll && (*poll<0 || *poll>1000 || *poll>=shortest))
        return Diagnostic{Error::InvalidProgram,{},"restore reply polling outside window"};
    if (layout.checkpoint_poll_us<0 || layout.checkpoint_poll_us>1000 || layout.checkpoint_poll_us>=shortest)
        return Diagnostic{Error::InvalidProgram,{},"checkpoint polling outside window"};
    if (auto poll = layout.checkpoint_reply_poll_us; poll && (*poll<0 || *poll>1000 || *poll>=shortest))
        return Diagnostic{Error::InvalidProgram,{},"checkpoint reply polling outside window"};
    const auto& cycle = layout.checkpoint_stage_cycle_us;
    if (!cycle.empty() && layout.checkpoint_stage_us)
        return Diagnostic{Error::InvalidProgram,{},"conflicting checkpoint staging policies"};
    for (const auto offset : cycle)
        if (offset<=0 || offset<layout.planner_delay_us || offset>=shortest ||
            (layout.checkpoint_reserve_us && offset>=layout.checkpoint_reserve_us))
            return Diagnostic{Error::InvalidProgram,{},"checkpoint cycle outside planning window"};
    if (layout.checkpoint_stage_us && (layout.checkpoint_stage_us<layout.planner_delay_us ||
                                      layout.checkpoint_stage_us>=shortest))
        return Diagnostic{Error::InvalidProgram,{},"checkpoint staging outside planning window"};
    if (layout.checkpoint_reserve_us &&
        (layout.checkpoint_reserve_us<=std::max(layout.planner_delay_us,layout.checkpoint_stage_us) ||
         layout.checkpoint_reserve_us>=shortest))
        return Diagnostic{Error::InvalidProgram,{},"checkpoint reservation outside planning window"};
    if (int(layout.checkpoint_direct_4k)+layout.checkpoint_precreate+layout.checkpoint_sealed_4k>1)
        return Diagnostic{Error::InvalidProgram,{},"conflicting checkpoint I/O modes"};
    if ((layout.checkpoint_direct_4k || layout.checkpoint_sealed_4k) &&
        layout.checkpoint_reserve_bytes!=detail::DurableFile::direct_bytes)
        return Diagnostic{Error::InvalidProgram,{},"single-page I/O requires 4096 reserved bytes"};
    if (layout.checkpoint_reserve_bytes &&
        (layout.checkpoint_reserve_bytes<=detail::DurableFile::envelope_bytes ||
         layout.checkpoint_reserve_bytes>detail::DurableFile::limit+detail::DurableFile::envelope_bytes))
        return Diagnostic{Error::Capacity,{},"checkpoint reservation outside file bounds"};
    if (layout.slots>100000 || layout.slot_bytes>1048576 || bool(layout.slots)!=bool(layout.slot_bytes) ||
        layout.slots*(layout.slot_bytes+128)>64*1024*1024)
        return Diagnostic{Error::Capacity,{},"invalid pool or over 64 MiB"};
    std::set<std::string> lanes,names;
    for (const auto& t : dag.graph.tasks) {
        auto it = layout.processes.find(t.lane);
        if (it==layout.processes.end() || it->second.empty())
            return Diagnostic{Error::InvalidProgram,t.path,"unassigned lane "+t.lane};
        lanes.insert(t.lane);
        names.insert(it->second);
    }
    if (lanes.size()!=layout.processes.size() || names.empty() || names.size()>16)
        return Diagnostic{Error::InvalidProgram,{},"unknown lane or process count outside 1..16"};
    for (const auto& [process,cpus] : layout.process_cpus) {
        if (!names.count(process) || cpus.empty() ||
            *cpus.begin()<0 || *cpus.rbegin()>=CPU_SETSIZE)
            return Diagnostic{Error::InvalidProgram,process,"invalid process CPU set"};
        const auto& dispatcher = dag.graph.cpu.dispatcher;
        const auto restore = layout.restore_wait_cpus.find(process);
        if ((dispatcher && dispatcher->cpu && !cpus.count(*dispatcher->cpu)) ||
            (restore!=layout.restore_wait_cpus.end() && !cpus.count(restore->second)))
            return Diagnostic{Error::InvalidProgram,process,"dispatcher or restore CPU outside process set"};
        for (const auto& [lane,owner] : layout.processes) {
            if (owner!=process) continue;
            const auto worker = dag.graph.cpu.workers.find(lane);
            const auto mask = layout.stream_lane_cpus.find(lane);
            if ((worker!=dag.graph.cpu.workers.end() && worker->second.cpu && !cpus.count(*worker->second.cpu)) ||
                (mask!=layout.stream_lane_cpus.end() &&
                 !std::includes(cpus.begin(),cpus.end(),mask->second.begin(),mask->second.end())))
                return Diagnostic{Error::InvalidProgram,lane,"worker CPU outside process set"};
        }
    }
    for (const auto* subset : {&layout.stream_separate_dispatchers,&layout.stream_shared_dispatchers})
        for (const auto& process : *subset)
            if (!names.count(process))
                return Diagnostic{Error::InvalidProgram,process,"unknown dispatcher process"};
    for (const auto& [process,cpu] : layout.restore_wait_cpus) {
        if (!names.count(process) || cpu<0 || cpu>=CPU_SETSIZE || placed_dispatchers)
            return Diagnostic{Error::InvalidProgram,process,"restore wait requires a known unplaced dispatcher and CPU"};
    }
    for (const auto& [lane,cpus] : layout.stream_lane_cpus) {
        const auto worker = dag.graph.cpu.workers.find(lane);
        if (!lanes.count(lane) || cpus.empty() || layout.stream_exclude_dispatcher_lanes.count(lane) ||
            (worker!=dag.graph.cpu.workers.end() && worker->second.cpu))
            return Diagnostic{Error::InvalidProgram,lane,"expected one CPU placement per known stream lane"};
        for (int cpu : cpus)
            if (cpu<0 || cpu>=CPU_SETSIZE)
                return Diagnostic{Error::InvalidProgram,lane,"invalid stream lane CPU"};
    }
    for (const auto& lane : layout.stream_exclude_dispatcher_lanes) {
        if (!layout.stream_share_master_cpus || !lanes.count(lane) ||
            (!layout.stream_shared_dispatchers.empty() &&
             !layout.stream_shared_dispatchers.count(layout.processes.at(lane))))
            return Diagnostic{Error::InvalidProgram,lane,"worker exclusion needs a shared dispatcher in its domain"};
        const auto worker = dag.graph.cpu.workers.find(lane);
        if (worker!=dag.graph.cpu.workers.end() && worker->second.cpu &&
            layout.stream_master_cpus.count(*worker->second.cpu))
            return Diagnostic{Error::InvalidProgram,lane,"worker pinned to excluded dispatcher CPU"};
    }
    for (const auto& process : layout.stream_load_poll_processes)
        if (!layout.stream_load_poll_us || !names.count(process))
            return Diagnostic{Error::InvalidProgram,process,"Load polling needs a positive budget and known processes"};
    for (const auto& process : layout.stream_prepare_poll_processes)
        if (!names.count(process))
            return Diagnostic{Error::InvalidProgram,process,"unknown Prepare polling process"};
    for (const auto& process : layout.stream_notify_after_ready)
        if (!names.count(process))
            return Diagnostic{Error::InvalidProgram,process,"unknown worker notification process"};
    for (const auto& process : layout.stream_start_on_dispatch)
        if (!names.count(process) || layout.stream_notify_after_ready.count(process))
            return Diagnostic{Error::InvalidProgram,process,"unknown or conflicting first-dispatch process"};
    if (!layout.stream_prepare_order.empty() &&
        (layout.stream_prepare_order.size()!=names.size() ||
         std::set<std::string>(layout.stream_prepare_order.begin(),layout.stream_prepare_order.end())!=names))
        return Diagnostic{Error::InvalidProgram,{},"stream_prepare_order must list every process exactly once"};
    for (const auto& lane : layout.interior_poll_lanes)
        if (!layout.interior_poll_us || !lanes.count(lane))
            return Diagnostic{Error::InvalidProgram,lane,"interior polling needs a positive budget and known lanes"};
    if (!layout.stream_receipt_lane.empty() && !layout.stream_receipt_lanes.empty())
        return Diagnostic{Error::InvalidProgram,{},"use one receipt lane setting"};
    const auto priorities = layout.receipt_lanes();
    if (layout.receipt_poll_us<0 || layout.receipt_poll_us>1000 ||
        layout.receipt_poll_us>=shortest || (layout.receipt_poll_us && priorities.empty()))
        return Diagnostic{Error::InvalidProgram,{},"receipt polling needs a lane and 0..1000 us inside the window"};
    if (layout.receipt_post_spin_us<0 || layout.receipt_post_spin_us>1000 ||
        layout.receipt_post_spin_us>=shortest || (layout.receipt_post_spin_us && priorities.empty()))
        return Diagnostic{Error::InvalidProgram,{},"receipt post spin needs a lane and 0..1000 us inside the window"};
    if (layout.receipt_park_spin_us<0 || layout.receipt_park_spin_us>1000 ||
        layout.receipt_park_spin_us>=shortest ||
        (layout.receipt_park_spin_us && (priorities.empty() || layout.receipt_poll_us)))
        return Diagnostic{Error::InvalidProgram,{},"receipt park needs a lane, no receipt polling and 0..1000 us inside the window"};
    if (layout.poll_other_cpu && !layout.poll_after_claim)
        return Diagnostic{Error::InvalidProgram,{},"different CPU polling requires a claim"};
    if (layout.poll_after_claim && !layout.receipt_poll_us)
        return Diagnostic{Error::InvalidProgram,{},"claimed polling needs a positive receipt_poll_us"};
    if (layout.receipt_wake!=ReceiptWake::Locked && layout.receipt_wake!=ReceiptWake::Unlocked &&
        layout.receipt_wake!=ReceiptWake::Timer)
        return Diagnostic{Error::InvalidProgram,{},"unknown receipt wake policy"};
    if (layout.receipt_wake!=ReceiptWake::Locked && priorities.empty())
        return Diagnostic{Error::InvalidProgram,{},"wake policy requires a receipt lane"};
    if (layout.release_source_peers && priorities.empty())
        return Diagnostic{Error::InvalidProgram,{},"peer release requires a receipt lane"};
    if ((layout.release_only_on_timer || layout.release_only_on_signal) &&
        (!layout.release_mailbox_after_scheduler || layout.receipt_wake!=ReceiptWake::Timer ||
         (layout.release_only_on_timer && layout.release_only_on_signal)))
        return Diagnostic{Error::InvalidProgram,{},"select one mailbox condition with a receipt timer and deferred release"};
    if (layout.release_mailbox_after_scheduler &&
        (priorities.empty() || layout.receipt_wake==ReceiptWake::Unlocked))
        return Diagnostic{Error::InvalidProgram,{},"late mailbox release needs a locked or timed receipt lane"};
    if (layout.receipt_timer_spin_us<0 || layout.receipt_timer_spin_us>1000 ||
        layout.receipt_timer_spin_us>=shortest || (layout.receipt_timer_spin_us &&
        layout.receipt_wake!=ReceiptWake::Timer))
        return Diagnostic{Error::InvalidProgram,{},"timer spin needs a receipt timer and 0..1000 us inside the window"};
    if (layout.receipt_timer_lead_us<0 || layout.receipt_timer_lead_us>1000 ||
        layout.receipt_timer_lead_us>=shortest || (layout.receipt_timer_lead_us && layout.receipt_wake!=ReceiptWake::Timer))
        return Diagnostic{Error::InvalidProgram,{},"receipt lead needs timer wake and 0..1000 us inside the window"};
    if (layout.receipt_wake==ReceiptWake::Timer && dag.graph.cpu.adaptive_wait &&
        dag.graph.cpu.adaptive_wait->max_polling_workers && !dag.graph.cpu.adaptive_wait->window_release_only)
        return Diagnostic{Error::InvalidProgram,{},"receipt timer conflicts with interior adaptive worker polling"};
    // Count pre-release and post-release polling against one bounded interval.
    const auto timer_span = layout.receipt_timer_lead_us+layout.receipt_timer_spin_us;
    if (timer_span>1000 || timer_span>=shortest)
        return Diagnostic{Error::InvalidProgram,{},"receipt timer lead plus spin exceeds the window or 1000 us"};
    std::set<std::string> priority_domains;
    for (const auto& lane : priorities) {
        if (!lanes.count(lane) || !priority_domains.insert(layout.processes.at(lane)).second)
            return Diagnostic{Error::InvalidProgram,lane,"expected one known receipt lane per selected process"};
        for (const auto& t : dag.graph.tasks)
            if (t.lane==lane && (!t.source || !t.inputs.empty()))
                return Diagnostic{Error::InvalidProgram,t.path,"receipt priority requires a source lane"};
    }
    const auto& peer = layout.stream_peer_timer_lane;
    if (!peer.empty()) {
        if (layout.receipt_wake!=ReceiptWake::Timer || !lanes.count(peer) ||
            priorities.count(peer) || layout.release_source_peers ||
            !priority_domains.count(layout.processes.at(peer)))
            return Diagnostic{Error::InvalidProgram,{},"peer timer needs another independent source in the receipt process"};
        for (const auto& t : dag.graph.tasks)
            if (t.lane==peer && (!t.source || !t.inputs.empty()))
                return Diagnostic{Error::InvalidProgram,t.path,"peer timer requires a source lane"};
    }
    const auto& pair = layout.stream_wake_pair;
    if ((layout.deferred_pair || layout.timed_pair) && pair.empty())
        return Diagnostic{Error::InvalidProgram,{},"wake mode requires a source pair"};
    if (layout.deferred_pair && layout.timed_pair)
        return Diagnostic{Error::InvalidProgram,{},"conflicting wake pair modes"};
    if (!pair.empty()) {
        if (pair.size()!=2 || pair[0]==pair[1] || !lanes.count(pair[0]) || !lanes.count(pair[1]) ||
            layout.processes.at(pair[0])!=layout.processes.at(pair[1]) ||
            (dag.graph.cpu.adaptive_wait && dag.graph.cpu.adaptive_wait->max_polling_workers))
            return Diagnostic{Error::InvalidProgram,{},"wake pair needs two blocking lanes in one process"};
        if (pair[0]==peer || pair[1]==peer)
            return Diagnostic{Error::InvalidProgram,{},"peer timer conflicts with a wake pair"};
        if ((layout.receipt_wake!=ReceiptWake::Locked || layout.release_mailbox_after_scheduler) &&
            (priorities.count(pair[0]) || priorities.count(pair[1])))
            return Diagnostic{Error::InvalidProgram,{},"wake policy requires an independent receipt lane"};
        for (const auto& t : dag.graph.tasks)
            if ((t.lane==pair[0] || t.lane==pair[1]) && (!t.source || !t.inputs.empty()))
                return Diagnostic{Error::InvalidProgram,t.path,"wake pair requires source lanes"};
    }
    if (!layout.earliest_start_limit && !layout.stream_tiebreak_lanes.empty())
        return Diagnostic{Error::InvalidProgram,{},"stream_tiebreak_lanes requires start_limit"};
    for (const auto& lane : layout.stream_tiebreak_lanes)
        if (!lanes.erase(lane))
            return Diagnostic{Error::InvalidProgram,lane,"unknown or repeated tiebreak lane"};
    if (layout.planner_spacing_us<0 || layout.planner_spacing_us>
        (shortest-1-layout.planner_delay_us)/static_cast<Time>(names.size()))
        return Diagnostic{Error::InvalidProgram,{},"planner spacing outside window"};
    return {};
}

// All processes derive the same bounded window from the immutable template.
// Nominal carry-in is used only by the compiler. Both runtime observers
// independently require the corresponding committed shared generation.
struct StreamPlan {
    BoundaryState boundary;
    Time remaining = 0; // zero means unbounded. Copied at fork, advanced only by the planner.
    detail::Rings rings;
    detail::Routes banks;
    std::map<std::string,Time> expires;
    detail::Outputs required;
    bool retain_for_cut = false;
    Time last_release = 0;
    bool audit = false, bindings = false;
    std::vector<LocalInput> local_inputs;
    std::vector<RemoteInput> inputs;
    std::map<std::string,Time> origins;

    Time horizon(const Dag& dag,const ProcessLayout& layout) const {
        // Only interior boundaries move. On resume the durable cut may be
        // either an interior boundary or the exact end of a finite launch.
        const auto carried = boundary.at%dag.window_us ? layout.handoff_advance_us : 0;
        return dag.window_us+carried-(remaining==1 ? 0 : layout.handoff_advance_us);
    }

    std::optional<Diagnostic> configure(const Dag& dag,const ProcessLayout& layout) {
        const auto shortest = dag.window_us-layout.handoff_advance_us;
        std::map<std::string,const PeriodicTask*> paths;
        std::map<std::string,std::set<std::string>> readers;
        for (const auto& t : dag.graph.tasks) {
            if (t.period>dag.window_us || t.end_tick || t.phase>=shortest ||
                t.first_tick>(shortest-1-t.phase)/t.period)
                return Diagnostic{Error::InvalidProgram,t.path,"stream requires every lane in every window"};
            paths.emplace(t.path,&t);
        }
        for (const auto& t : dag.graph.tasks) for (const auto& input : t.inputs) {
            const auto& name = input.edge.producer;
            const auto period = paths.at(name)->period;
            const auto offset = input.edge.timing ? input.edge.timing->visible : 0;
            if (input.lag>=(INT64_MAX-offset)/period)
                return Diagnostic{Error::Overflow,t.path,"retention"};
            auto& ring = rings[name];
            ring.period = period;
            ring.retention = std::max(ring.retention,offset+(input.lag+1)*period);
            readers[name].insert(layout.processes.at(t.lane));
        }
        for (auto& [key,ring] : rings) {
            const auto& producer = *paths.at(key);
            const auto current = detail::window_releases(dag.window_us,layout.handoff_advance_us,
                                                         ring.period,producer.phase);
            const auto previous = (ring.retention-1)/ring.period+1;
            if (current>100000 || previous>100000 ||
                static_cast<std::size_t>(current+previous)>layout.slots-banks.size())
                return Diagnostic{Error::Capacity,key,"stream pool smaller than live version bound"};
            ring.count = static_cast<std::size_t>(current+previous);
            ring.writer = layout.processes.at(producer.lane);
            for (std::size_t i=0; i<ring.count; ++i)
                banks.emplace(key+"/"+std::to_string(i),detail::Route{ring.writer,readers.at(key),{}});
        }
        return {};
    }

    void advance(const Dag& dag,const Plan& plan,detail::Outputs values,Time end) {
        required = std::move(values);
        for (auto it=expires.begin(); it!=expires.end();) {
            if (it->second>end) { ++it; continue; }
            boundary.outputs.erase(it->first);
            it = expires.erase(it);
        }
        last_release = boundary.at;
        for (const auto& s : plan.slots()) {
            last_release = std::max(last_release,s.start);
            const auto& t = s.task;
            const auto it = rings.find(t.id.substr(0,t.id.rfind('/')));
            if (it==rings.end()) continue;
            const auto keep = it->second.retention;
            const auto until = t.release>INT64_MAX-keep ? INT64_MAX : t.release+keep;
            if (until<=end) continue;
            expires.emplace(t.id,until);
            boundary.outputs.emplace(t.id,required.at(t.id));
        }
        // A long lag can keep outputs live even in a window with no reader.
        if (retain_for_cut) required.insert(boundary.outputs.begin(),boundary.outputs.end());
        boundary.at = end;
        if (remaining) --remaining;
        boundary.revision = dag.graph.revision;
        for (const auto& t : dag.graph.tasks) boundary.available[t.lane] = end;
    }
};

Result<std::vector<Slice>> partition(const Dag& dag,const ProcessLayout& layout,Time horizon,
                                     detail::Routes& routes,StreamPlan* stream=nullptr,
                                     const std::string& local={},LaunchTrace* launch=nullptr) {
    const auto begin = stream ? stream->boundary.at : 0;
    if (begin>INT64_MAX-horizon) return Diagnostic{Error::Overflow,{},"stream end"};
    auto all = stream ? expand(dag.graph,{begin,begin+horizon},stream->boundary)
                      : expand(dag.graph,{0,horizon});
    if (auto* d = std::get_if<Diagnostic>(&all)) return *d;
    if (launch) launch->expanded = now_us();
    auto full = compile(std::get<Graph>(all));
    if (auto* d = std::get_if<Diagnostic>(&full)) return *d;
    const auto& original = std::get<Plan>(full);
    // The independent chronological validation already checks every
    // nominal arrival. Reuse its origins by original slot position, never
    // as evidence that a runtime publication actually arrived.
    std::vector<Stamp> stamps;
    if (auto d = detail::validate_stamps(std::get<Graph>(all),original,stamps)) return *d;
    if (launch) launch->planned = now_us();
    std::map<std::string,Graph> parts;
    std::map<std::string_view,std::size_t> slots;
    detail::Outputs nominal;
    if (stream) nominal = original.boundary().outputs;
    for (std::size_t i=0; i<original.slots().size(); ++i) {
        const auto& slot = original.slots()[i];
        const auto& t = slot.task;
        if (stream && slot.finish>begin+horizon)
            return Diagnostic{Error::InvalidBoundary,t.id,"reservation crosses stream window"};
        slots.emplace(t.id,i);
        if (stream) {
            nominal.emplace(t.id,PriorOutput{t.output_type,slot.finish,stamps[i]});
            if (stream->audit && t.end_to_end_us)
                stream->origins.emplace(t.id,stamps[i].sampled);
        }
        const auto& process = layout.processes.at(t.lane);
        // Compute the complete global order and nominal input history everywhere.
        // Only the Master needs to materialize every worker's executable slice.
        if (!local.empty() && local!=process) continue;
        auto& part = parts[process];
        part.revision = dag.graph.revision;
        if (begin) {
            part.boundary.at = begin;
            part.boundary.revision = part.revision;
            part.boundary.available[t.lane] = begin;
        }
        part.tasks.push_back(t);
        for (const auto& input : t.inputs) {
            if (stream && stream->audit) {
                const auto path = input.producer.substr(0,input.producer.rfind('/'));
                if (stream->rings.at(path).writer!=process) {
                    const auto limit = input.timing ?
                        std::min(slot.start,input.timing->cutoff-1) : slot.start;
                    stream->inputs.push_back({t.id,input.port,input.producer,limit-input.transfer});
                } else if (stream->bindings) {
                    stream->local_inputs.push_back({t.id,input.port,input.producer});
                }
            }
            if (original.boundary().outputs.count(input.producer)) {
                part.boundary.outputs.emplace(input.producer,original.boundary().outputs.at(input.producer));
                continue;
            }
            const auto position = slots.at(input.producer);
            const auto& source = original.slots()[position];
            const auto& writer = layout.processes.at(source.task.lane);
            if (writer==process) continue;
            const PriorOutput expected{source.task.output_type,source.finish,stamps[position]};
            part.boundary.revision = part.revision;
            part.boundary.remote.emplace(input.producer,expected);
            // The stream has already reserved the complete bounded ring set.
            if (!stream) {
                auto& route = routes.try_emplace(input.producer,detail::Route{writer,{},expected}).first->second;
                route.readers.insert(process);
                if (routes.size()>layout.slots)
                    return Diagnostic{Error::Capacity,t.id,"insufficient shared pool slots"};
            }
        }
    }
    if (parts.size()>1 && dag.graph.cpu.admission)
        return Diagnostic{Error::InvalidProgram,{},"global CPU admission cannot be divided"};
    std::vector<Slice> slices;
    for (auto& [key,graph] : parts) {
        std::set<std::string> lanes;
        graph.cpu = dag.graph.cpu;
        for (const auto& [lane,owner] : layout.processes) {
            if (owner!=key) graph.cpu.workers.erase(lane);
            else lanes.insert(lane);
        }
        if (lanes.size()>CpuProgram{}.max_workers)
            return Diagnostic{Error::Capacity,key,"worker capacity"};
        auto compiled = compile(graph);
        if (auto* d = std::get_if<Diagnostic>(&compiled)) return *d;
        auto& plan = std::get<Plan>(compiled);
        if (auto d = validate(graph,plan)) return *d;
        for (const auto& s : plan.slots()) {
            const auto& target = original.slots()[slots.at(s.task.id)];
            if (s.start!=target.start || s.finish!=target.finish || s.sequence!=target.sequence ||
                s.end_to_end_deadline!=target.end_to_end_deadline)
                return Diagnostic{Error::PlanMismatch,s.task.id,"slice differs from global reservation"};
        }
        slices.push_back({key,std::move(lanes),std::move(graph),std::move(plan)});
    }
    if (stream) stream->advance(dag,original,std::move(nominal),begin+horizon);
    return slices;
}

struct StreamIntent {
    detail::StreamCut& cut;
    RunId run;
    CommitTrace* trace;
    bool final_window = false;

    bool publish() const {
        if (!trace) return cut.begin(run);
        trace->intent_started = now_us();
        detail::SyncTimes times;
        if (!cut.begin(run,&times)) return false;
        trace->intent_durable = now_us();
        trace->intent_file_sync_us = duration_cast<microseconds>(times.file).count();
        trace->intent_directory_sync_us = duration_cast<microseconds>(times.directory).count();
        const auto& f = times.file_span;
        const auto& d = times.directory_span;
        trace->intent_sync = {f.begin,f.end,d.begin,d.end,
                              {f.cpu_ns,f.voluntary,f.involuntary},
                              {d.cpu_ns,d.voluntary,d.involuntary}};
        return true;
    }
};

// Own only metadata from an observed, drained frame. No operator, grant,
// channel, lease or shared generation needs this storage to stay alive.
struct RetiredFrame {
    RuntimeReport report;
    std::vector<RemoteInput> inputs;
    std::map<std::string,Time> origins;
    std::unique_ptr<detail::StreamMaster> master;
};

// The planner owns the nominal boundary from request() until take().
// It builds a private successor index and optionally validates the next
// Master window. take() runs at a drain barrier, before the next request.
class Lookahead final : public detail::SyncPartner {
    using Frame = Result<std::vector<Slice>>;
    using Check = std::function<std::optional<Diagnostic>(std::vector<Slice>&)>;
    const Dag& dag;
    const ProcessLayout& layout;
    StreamPlan& plan;
    detail::Exchange& exchange;
    const std::string local;
    const Time delay;
    const bool per_window;
    CommitTrace::PlannerExit* const exit_trace;
    std::mutex mutex;
    std::condition_variable changed;
    std::optional<Frame> pending;
    std::exception_ptr fault;
    bool requested = false, closing = false, needed = false;
    std::function<bool()> stage;
    Check check;
    std::unique_ptr<RetiredFrame> discard;
    bool staged = false;
    std::optional<StreamIntent> intent;
    std::atomic<Time> intent_until{0}; // wake hint only, never carries a job
    bool polling_intent = false; // under mutex, planner cannot park until it checks intent
    CommitTrace::IntentHint hint{}; // under mutex, never writes into a caller's trace
    bool published = false;
    detail::StreamCut* standby_cut = nullptr;
    const detail::StandbyBarriers* barriers = nullptr;
    bool directory_ok = false;
    bool syncing = false, sync_ok = false;
    std::optional<detail::SyncTimes> sync_times;
    steady_clock::time_point earliest{}, storage_at{}, reserve_at{};
    std::thread thread;

    // Only the owning dispatcher manages the thread handle. A rolling
    // intent and the subsequent plan may use the same new thread.
    void ensure_thread() {
        if (thread.joinable()) return;
        if (!exit_trace) {
            thread = std::thread(&Lookahead::work,this);
            return;
        }
        thread = std::thread([this] {
            work();
            exit_trace->returned = now_us();
            exit_trace->tid = static_cast<pid_t>(syscall(SYS_gettid));
        });
    }
    void join_thread() {
        const auto joining = exit_trace ? now_us() : 0;
        thread.join();
        if (exit_trace) {
            exit_trace->joined = now_us();
            exit_trace->joining = joining;
        }
    }
    void await_frame(std::unique_lock<std::mutex>& lock) {
        if (!pending && (delay || storage_at!=steady_clock::time_point{} ||
                         reserve_at!=steady_clock::time_point{})) {
            needed = true;
            changed.notify_one();
        }
        changed.wait(lock,[&]{return pending || fault;});
    }

    // Only the planner calls this. The dispatcher cannot replace this
    // request until the planner hands back the completed frame.
    bool await_storage(steady_clock::time_point at) {
        if (at==steady_clock::time_point{}) return true;
        std::unique_lock lock(mutex);
        changed.wait_until(lock,at,[&]{return closing || needed;});
        return !closing;
    }

    void work() {
        try {
            std::unique_lock lock(mutex);
            for (;;) {
                changed.wait(lock,[&]{
                    return requested || intent || closing || barriers || syncing || intent_until.load(std::memory_order_relaxed);
                });
                if (closing) return;
                if (syncing) {
                    lock.unlock();
                    const bool ok = standby_cut->sync_standby(sync_times ? &*sync_times : nullptr);
                    lock.lock();
                    sync_ok = ok;
                    syncing = false;
                    changed.notify_one();
                    continue;
                }
                if (barriers) {
                    const auto* job = barriers;
                    lock.unlock();
                    const bool ok = job->directory();
                    lock.lock();
                    directory_ok = ok;
                    barriers = nullptr;
                    changed.notify_one();
                    continue;
                }
                if (const auto until = intent_until.load(std::memory_order_relaxed)) {
                    // The observer and stop check can still veto this handoff.
                    // Only take() can install an actual publication under mutex.
                    polling_intent = true;
                    if (hint.issued) hint.entered = now_us();
                    lock.unlock();
                    while (intent_until.load(std::memory_order_relaxed) && now_us()<until) {
                        if (layout.pause_intent) detail::pause_worker();
                        else std::this_thread::yield();
                    }
                    lock.lock();
                    polling_intent = false;
                    intent_until.store(0,std::memory_order_relaxed);
                    if (closing) return;
                    if (!intent) {
                        if (hint.issued) hint.parked = now_us();
                        continue;
                    }
                }
                if (intent) {
                    // Between take() and the next request() the planner is
                    // idle. Only this thread touches the durable file until
                    // the Master observes completion under the same mutex.
                    const auto job = *intent;
                    lock.unlock();
                    const bool ok = job.publish();
                    lock.lock();
                    published = ok;
                    intent.reset();
                    changed.notify_one();
                    // A finite last window has no successor to prepare.
                    // Leave now, while workers still have the window to run.
                    // The guard still checks publication and the dispatcher
                    // still joins this exact thread before collection.
                    if (per_window && job.final_window) {
                        if (exit_trace) exit_trace->final_intent = true;
                        return;
                    }
                    continue;
                }
                requested = false;
                // Keep optional planning work away from a simultaneous release.
                // A drained window can ask for its successor immediately.
                if (earliest!=steady_clock::time_point{}) {
                    changed.wait_until(lock,earliest,[&]{return closing || needed;});
                    if (closing) return;
                }
                lock.unlock();
                discard.reset();
                detail::Routes routes;
                auto next = partition(dag,layout,plan.horizon(dag,layout),routes,&plan,local);
                if (std::holds_alternative<std::vector<Slice>>(next))
                    exchange.prepare_next(plan.rings,plan.required);
                auto validate = [&] {
                    if (!check) return;
                    if (auto* slices = std::get_if<std::vector<Slice>>(&next))
                        if (auto issue = check(*slices)) next = std::move(*issue);
                };
                // Prepare the inert successor while waiting for a scheduled
                // prewrite. It holds silent duplicates only. Never send Load
                // or publish intent here, even when the current drain is late.
                const bool scheduled = storage_at!=steady_clock::time_point{};
                if (scheduled) validate();
                // A successor diagnostic still belongs to take(). The
                // incumbent needs its own storage to commit the current cut.
                const bool ok = !stage || stage();
                if (ok && !scheduled) validate();
                lock.lock();
                staged = ok;
                pending.emplace(std::move(next));
                changed.notify_one();
                if (per_window) return;
            }
        } catch (...) {
            std::lock_guard lock(mutex);
            fault = std::current_exception();
            changed.notify_one();
        }
    }
public:
    Lookahead(const Dag& d,const ProcessLayout& p,StreamPlan& state,detail::Exchange& pool,
              CommitTrace::PlannerExit* trace=nullptr,std::string process={},Time domain=0,
              bool checkpoint_worker=false)
        : dag(d),layout(p),plan(state),exchange(pool),local(std::move(process)),
          delay(p.planner_delay_us+domain*p.planner_spacing_us),
          per_window(domain ? checkpoint_worker && p.checkpoint_worker_planner_per_window
                            : state.retain_for_cut && p.checkpoint_planner_per_window),
          exit_trace(per_window ? trace : nullptr) {
        if (!per_window) ensure_thread();
    }
    ~Lookahead() {
        stop();
        if (standby_cut) standby_cut->sync_partner = nullptr;
    }
    void prepare_presync(detail::StreamCut& cut) {
        // Workers have forked. A per-window planner can also start before
        // standby Ready and serve its first real plan after promotion.
        ensure_thread();
        standby_cut = &cut;
        if (layout.parallel_standby_sync) cut.sync_partner = this;
    }
    // Only the planner touches the pinned file until both operations finish.
    // All job storage outlives stop(), including if the supervisor throws.
    bool sync_during_release(const StreamStandby& hot,TakeoverTrace* trace) {
        std::unique_lock lock(mutex);
        const bool available = standby_cut && !closing && !requested && !pending && !intent &&
                               !barriers && !syncing && !fault;
        if (available) {
            if (trace) {
                sync_times.emplace();
                trace->presync_queued = now_us();
            }
            syncing = true;
            changed.notify_one();
        }
        lock.unlock();
        const bool released = hot.await_release();
        if (!available) return false;
        lock.lock();
        changed.wait(lock,[&]{ return !syncing || fault; });
        if (fault || !sync_ok) return false;
        if (trace) {
            detail::StreamCut::record_presync(*trace,*sync_times);
            trace->presync_joined = now_us();
        }
        return released;
    }
    bool run(const detail::StandbyBarriers& job) noexcept override {
        std::unique_lock lock(mutex);
        if (!standby_cut || closing || requested || pending || intent || barriers || fault) return false;
        barriers = &job;
        changed.notify_one();
        lock.unlock();
        const bool image_ok = job.image();
        lock.lock();
        // Join on both outcomes. Descriptor close and promotion must never
        // race a directory sync still running on the idle planner.
        changed.wait(lock,[&]{return !barriers || fault;});
        return !fault && image_ok && directory_ok;
    }
    // Only the owning dispatcher manages this handle. A per-window planner is
    // joined before collection, even if its job has already returned.
    bool joined() const { return !thread.joinable(); }
    void stop() {
        if (!thread.joinable()) return;
        {
            std::lock_guard lock(mutex);
            closing = true;
            intent_until.store(0,std::memory_order_relaxed);
        }
        changed.notify_one();
        join_thread();
    }
    bool await_staging(detail::StreamCut& cut) {
        // Only an incumbent with a durable intent reaches this job. Drop
        // the previous inode references while there is still planning time.
        if (storage_at==steady_clock::time_point{}) return true;
        return cut.release_retired() && await_storage(storage_at);
    }
    bool await_reservation() { return await_storage(reserve_at); }
    void sample_hint(CommitTrace& trace) {
        std::lock_guard lock(mutex);
        trace.retiring_hint = hint;
        trace.hint_sampled = now_us();
    }
    void anticipate_intent(Time origin,Time boundary,bool trace) {
        const auto now = now_us();
        if (boundary>INT64_MAX-origin) return;
        const auto deadline = origin+boundary;
        if (deadline<=now) return;
        {
            std::lock_guard lock(mutex);
            const auto until = now+std::min(layout.intent_poll_us,deadline-now);
            if (trace) hint = {now,until};
            intent_until.store(until,std::memory_order_relaxed);
        }
        changed.notify_one();
    }
    bool await_intent() {
        std::unique_lock lock(mutex);
        changed.wait(lock,[&]{return !intent || fault;});
        return !fault && published;
    }
    void request(Time origin,Time begin,std::function<bool()> storage = {},Check inspect = {},
                 std::unique_ptr<RetiredFrame> retired = {}) {
        std::lock_guard lock(mutex);
        stage = std::move(storage);
        check = std::move(inspect);
        discard = std::move(retired);
        earliest = {};
        storage_at = {};
        reserve_at = {};
        needed = false;
        Time offset = stage ? layout.checkpoint_stage_us : 0;
        if (stage && !layout.checkpoint_stage_cycle_us.empty()) {
            const auto& cycle = layout.checkpoint_stage_cycle_us;
            offset = cycle[window_index(begin,dag.window_us)%cycle.size()];
        }
        const auto reserve = stage ? layout.checkpoint_reserve_us : 0;
        if (origin && (delay || offset || reserve)) {
            const auto limit = duration_cast<microseconds>(steady_clock::duration::max()).count();
            if (begin>limit-origin || std::max({delay,offset,reserve})>limit-origin-begin)
                throw std::overflow_error("planner horizon");
            if (delay) earliest = steady_clock::time_point(microseconds(origin+begin+delay));
            if (offset || reserve) storage_at = steady_clock::time_point(microseconds(origin+begin+offset));
            if (reserve) reserve_at = steady_clock::time_point(microseconds(origin+begin+reserve));
        }
        ensure_thread();
        requested = true;
        changed.notify_one();
    }
    bool finish_plan() {
        std::unique_lock lock(mutex);
        await_frame(lock);
        if (fault || !staged) return false;
        if (per_window) {
            // The completed frame remains owned here until take(). Join
            // before collection, outside the lock used by the planner.
            lock.unlock();
            join_thread();
        }
        return true;
    }
    Frame take(std::optional<StreamIntent> publish = {}) {
        std::unique_lock lock(mutex);
        await_frame(lock);
        if (fault) std::rethrow_exception(fault);
        auto next = std::move(*pending);
        pending.reset();
        if (std::holds_alternative<std::vector<Slice>>(next)) {
            exchange.activate_next();
            // The previous observer and stop check have returned and all
            // prepare commands succeeded. Start the marker before copying
            // the checkpoint boundary. The guard still joins it before use.
            if (publish) {
                if (requested || intent) throw std::logic_error("planner unavailable for intent");
                published = false;
                intent.emplace(*publish);
                if (intent->trace) {
                    intent->trace->intent_queued = now_us();
                    intent->trace->intent_hint = hint;
                }
                hint = {};
                ensure_thread();
                // End the hint only once the job is in place. An active
                // poller must reacquire this mutex and inspect it even if
                // its clock expires concurrently. All other planners,
                // including a hinted but still parked one, need a signal.
                intent_until.store(0,std::memory_order_relaxed);
                const bool notify = !polling_intent;
                if (auto* trace = intent->trace) {
                    using Wake = CommitTrace::IntentWake;
                    trace->intent_wake = !notify ? Wake::Polling :
                                         layout.unlock_intent_notify ? Wake::Unlocked : Wake::Locked;
                }
                if (notify) {
                    // The job and its predicate are already visible under
                    // mutex. Do not touch planner-owned state after unlock.
                    if (layout.unlock_intent_notify) lock.unlock();
                    changed.notify_one();
                }
            }
        }
        return next;
    }
};

class Children {
    std::vector<pid_t> pids;

    static pid_t wait(pid_t pid,int& status,int flags) {
        pid_t rc;
        do { rc = waitpid(pid,&status,flags); } while (rc<0 && errno==EINTR);
        return rc;
    }
    static void await_exit(pid_t pid,steady_clock::time_point deadline) {
#ifdef SYS_pidfd_open
        const int fd = static_cast<int>(syscall(SYS_pidfd_open,pid,0));
        if (fd>=0) {
            pollfd event{fd,POLLIN,0};
            for (;;) {
                const auto left = ceil<milliseconds>(deadline-steady_clock::now()).count();
                if (left<=0 || poll(&event,1,static_cast<int>(left))>=0 || errno!=EINTR) break;
            }
            close(fd);
            return;
        }
#endif
        // Kernels without pidfds retain a bounded wait for this child only.
        std::this_thread::sleep_until(std::min(deadline,steady_clock::now()+100us));
    }
public:
    explicit Children(std::size_t n) { pids.reserve(n); }
    void add(pid_t pid) { pids.push_back(pid); }
    bool finish(milliseconds grace) {
        const auto deadline = steady_clock::now()+grace;
        bool clean = true;
        for (auto& pid : pids) {
            int status = 0;
            auto rc = wait(pid,status,WNOHANG);
            while (!rc && steady_clock::now()<deadline) {
                await_exit(pid,deadline);
                rc = wait(pid,status,WNOHANG);
            }
            if (rc!=pid || !WIFEXITED(status) || WEXITSTATUS(status)!=0) clean = false;
            // Send cancellation to all remaining children before waiting
            // for any one of them. Never signal a reaped or unrelated PID.
            if (!rc) kill(pid,SIGKILL);
            else pid = 0;
        }
        for (auto pid : pids) if (pid) {
            int status = 0;
            wait(pid,status,0);
        }
        pids.clear();
        return clean;
    }
    ~Children() { finish(0ms); }
};

std::optional<Diagnostic> bind_slice(CpuProgram& program,const Slice& slice,
                                     const OperatorRegistry::Binder& bind,detail::Exchange* exchange) {
    program.exchange = exchange;
    for (const auto& task : slice.graph.tasks) {
        program.cpu_lanes.insert(task.lane);
        auto fn = bind(task);
        if (!fn) return Diagnostic{Error::InvalidProgram,task.id,"empty callback"};
        const auto& b = slice.graph.boundary;
        for (const auto& input : task.inputs) {
            if (b.remote.count(input.producer) || b.outputs.count(input.producer)) {
                fn = exchange->wrap(std::move(fn));
                break;
            }
        }
        program.callbacks.emplace(task.id,std::move(fn));
    }
    return {};
}

std::optional<Diagnostic> execute_slice(ipc::Channel channel,pid_t parent,RunId run,Owner owner,
                                       Slice& slice,const OperatorRegistry::Binder& bind,
                                       milliseconds timeout,detail::Exchange* exchange,DispatchPhase* trace) {
    CpuProgram program;
    if (auto issue = bind_slice(program,slice,bind,exchange)) return issue;
    auto report = serve_cpu(std::move(channel),parent,run,owner,std::move(slice.graph),
                            std::move(slice.plan),std::move(program),timeout);
    if (report.status!=ipc::Status::Ok || !report.execution ||
        !std::holds_alternative<CpuReport>(*report.execution))
        return Diagnostic{Error::WorkerUnavailable,slice.name,"supervision failed"};
    if (trace) {
        for (const auto& record : std::get<CpuReport>(*report.execution).records)
            trace[slice.trace_index.at(record.task)] =
                {record.decision,record.retired,record.dispatched,{}};
    }
    return {};
}

int worker(ipc::Channel channel,pid_t parent,RunId run,Owner owner,Slice& slice,
           const OperatorRegistry& registry,milliseconds timeout,const Dag& dag,
           detail::Exchange* exchange,DispatchPhase* trace) {
    if (prctl(PR_SET_PDEATHSIG,SIGKILL)<0 || getppid()!=parent) return 1;
    if (exchange) exchange->restrict_to(slice.name);
    auto d = registry.execute(dag,[&](const auto& bind) -> std::optional<Diagnostic> {
        return execute_slice(std::move(channel),parent,run,owner,slice,bind,timeout,exchange,trace);
    },slice.lanes);
    return d ? 1 : 0;
}

// Linux thread affinity only. The stream launcher is also the Master
// dispatcher. Narrow it after fork, never before its workers inherit the
// launch mask. Verify both installation and restoration, including errors.
class MasterPlacement {
    cpu_set_t inherited{}, selected{};
    bool changed = false;

    static cpu_set_t mask(const ProcessLayout& layout) {
        cpu_set_t result{};
        if (layout.stream_master_cpu) CPU_SET(*layout.stream_master_cpu,&result);
        for (int cpu : layout.stream_master_cpus) CPU_SET(cpu,&result);
        return result;
    }

    static bool current(cpu_set_t& mask) {
        return sched_getaffinity(0,sizeof(mask),&mask)==0;
    }
    static bool apply(const cpu_set_t& wanted) {
        cpu_set_t actual{};
        return sched_setaffinity(0,sizeof(wanted),&wanted)==0 &&
               current(actual) && CPU_EQUAL(&actual,&wanted);
    }
public:
    MasterPlacement() = default;
    MasterPlacement(const MasterPlacement&) = delete;
    MasterPlacement& operator=(const MasterPlacement&) = delete;
    ~MasterPlacement() { restore(); }

    static std::optional<Diagnostic> check_children(const ProcessLayout& layout) {
        if (layout.process_cpus.empty()) return {};
        cpu_set_t allowed{};
        if (!current(allowed))
            return Diagnostic{Error::WorkerUnavailable,{},"cannot read launcher CPU set"};
        for (const auto& [process,cpus] : layout.process_cpus)
            for (int cpu : cpus) if (!CPU_ISSET(cpu,&allowed))
                return Diagnostic{Error::WorkerUnavailable,process,"process CPU outside launcher set"};
        return {};
    }

    static bool place_child(const ProcessLayout& layout,const std::string& process) {
        auto it = layout.process_cpus.find(process);
        if (it==layout.process_cpus.end()) return true;
        cpu_set_t allowed{}, wanted{};
        if (!current(allowed)) return false;
        for (int cpu : it->second) {
            if (!CPU_ISSET(cpu,&allowed)) return false;
            CPU_SET(cpu,&wanted);
        }
        return apply(wanted);
    }

    bool available(const ProcessLayout& layout) {
        selected = mask(layout);
        cpu_set_t intersection{};
        if (!current(inherited)) return false;
        CPU_AND(&intersection,&inherited,&selected);
        return CPU_EQUAL(&intersection,&selected) &&
               (layout.stream_master_only ||
                (layout.stream_share_master_cpus && layout.stream_exclude_dispatcher_lanes.empty()) ||
                !CPU_EQUAL(&selected,&inherited));
    }
    bool enter_wait(int cpu) {
        if (cpu<0 || cpu>=CPU_SETSIZE || !current(inherited) || !CPU_ISSET(cpu,&inherited)) return false;
        CPU_ZERO(&selected);
        CPU_SET(cpu,&selected);
        return enter();
    }
    bool enter() {
        cpu_set_t allowed{};
        if (!current(allowed) || !CPU_EQUAL(&allowed,&inherited)) return false;
        changed = true;
        return apply(selected);
    }
    bool restore() {
        if (changed && !apply(inherited)) return false;
        changed = false;
        return true;
    }
    // Run after launching workers and lookahead. Never expand the child
    // dispatcher's current mask or overwrite an explicit dispatcher CPU.
    static bool place_dispatcher(const ProcessLayout& layout,const std::string& process) {
        if (layout.stream_master_only || (!layout.stream_master_cpu && layout.stream_master_cpus.empty())) return true;
        const auto& targets = layout.stream_share_master_cpus ?
            layout.stream_shared_dispatchers : layout.stream_separate_dispatchers;
        // Unselected domains retain their full inherited mask, including
        // the Master CPUs. Selecting a subset does not reserve those CPUs.
        if (!targets.empty() && !targets.count(process)) return true;
        cpu_set_t allowed{}, overlap{}, remaining{};
        if (!current(allowed)) return false;
        const auto selected = mask(layout);
        CPU_AND(&overlap,&allowed,&selected);
        if (layout.stream_share_master_cpus)
            return CPU_EQUAL(&overlap,&selected) && apply(selected);
        if (!CPU_COUNT(&overlap)) return true;
        CPU_XOR(&remaining,&allowed,&overlap);
        return CPU_COUNT(&remaining)>0 && apply(remaining);
    }
};

int stream_worker(ipc::Channel channel,pid_t parent,RunId run,Owner owner,Slice& initial,
                  const OperatorRegistry& registry,milliseconds timeout,const Dag& dag,
                  const ProcessLayout& layout,StreamPlan& plan,detail::Exchange& exchange,
                  const std::optional<detail::StreamCut>& cut,OpeningTrace* opening,OpeningHandoff* handoffs,
                  std::size_t capacity,bool audit_activity,bool audit_dispatch,bool audit_locks,
                  bool audit_worker_queue,detail::LoadNotice* load_notice,
                  WorkerStop* stop_trace,std::uint64_t sample_stop_version) {
    if (prctl(PR_SET_PDEATHSIG,SIGKILL)<0 || getppid()!=parent) return 1;
    exchange.restrict_to(initial.name);
    const auto execute = [&](const OperatorRegistry::Binder& bind,
                             const OperatorRegistry::Nodes& nodes) -> std::optional<Diagnostic> {
        TemplateGraph local{dag.graph.revision,{},dag.graph.cpu};
        for (const auto& t : dag.graph.tasks)
            if (initial.lanes.count(t.lane)) local.tasks.push_back(t);
        std::optional<detail::ThreadQueue> queue;
        if (audit_worker_queue) queue.emplace();
        detail::CpuRotation rotation;
        if (queue) {
            rotation.queue = &*queue;
            if (audit_dispatch) rotation.polling.queue_sample = [&queue] { return queue->sample(); };
        }
        rotation.control_check = exchange.control_check();
        rotation.load_notice = load_notice;
        rotation.audit_bindings = plan.bindings;
        rotation.polling.receipt_trace = exchange.receipt_trace();
        rotation.polling.opening = opening;
        rotation.polling.handoffs = handoffs;
        rotation.polling.audit_activity = audit_activity;
        rotation.polling.audit_dispatch = audit_dispatch;
        rotation.polling.audit_locks = audit_locks;
        rotation.polling.interior_poll_us = layout.interior_poll_us;
        rotation.polling.interior_poll_lanes = layout.interior_poll_lanes;
        rotation.polling.interior_poll_single = layout.interior_poll_single;
        rotation.polling.handoff_capacity = capacity;
        rotation.polling.earliest_start_limit = layout.earliest_start_limit;
        rotation.polling.wake_pair = layout.stream_wake_pair;
        rotation.polling.deferred_pair = layout.deferred_pair;
        rotation.polling.timed_pair = layout.timed_pair;
        // Each domain owns an independent scheduler, mailbox and timer.
        for (const auto& lane : layout.receipt_lanes())
            if (initial.lanes.count(lane)) rotation.polling.receipt_lane = lane;
        if (initial.lanes.count(layout.stream_peer_timer_lane))
            rotation.polling.peer_timer_lane = layout.stream_peer_timer_lane;
        rotation.polling.receipt_poll_us = layout.receipt_poll_us;
        rotation.polling.receipt_post_spin_us = layout.receipt_post_spin_us;
        rotation.polling.receipt_park_spin_us = layout.receipt_park_spin_us;
        rotation.polling.defer_timed_mailbox = layout.release_mailbox_after_scheduler && !layout.release_only_on_signal;
        rotation.polling.defer_signaled_mailbox = layout.release_mailbox_after_scheduler && !layout.release_only_on_timer;
        rotation.polling.release_source_peers = layout.release_source_peers;
        rotation.polling.poll_after_claim = layout.poll_after_claim;
        rotation.polling.poll_other_cpu = layout.poll_other_cpu;
        rotation.polling.receipt_wake = layout.receipt_wake;
        rotation.polling.receipt_timer_lead_us = layout.receipt_timer_lead_us;
        rotation.polling.receipt_timer_spin_us = layout.receipt_timer_spin_us;
        for (std::size_t i=0; i<layout.stream_tiebreak_lanes.size(); ++i)
            rotation.polling.tiebreak_ranks.emplace(layout.stream_tiebreak_lanes[i],i);
        if (cut) {
            rotation.origin = cut->origin;
            if (cut->waiting()) rotation.restore = [&] {
                // Only narrow this dispatcher after Ready, when all execution
                // threads already exist. Restore before callbacks or ACK.
                MasterPlacement wait_mask;
                const auto cpu = layout.restore_wait_cpus.find(initial.name);
                if (cpu!=layout.restore_wait_cpus.end() && !wait_mask.enter_wait(cpu->second)) return false;
                ipc::Packet packet;
                const bool received = cut->receive_restore(channel,parent,packet,timeout);
                return wait_mask.restore() && received && cut->apply_restore(channel,packet,run,nodes);
            };
            if (!cut->prepare(initial.name,nodes) || channel.send_packet({4})!=ipc::Status::Ok)
                return Diagnostic{Error::CallbackFailed,initial.name,"operator restore rejected"};
        }
        const bool renew = cut && layout.checkpoint_lanes_per_window;
        auto start_lanes = [&]() -> std::optional<Diagnostic> {
            using Mask = detail::WindowTeam::CpuMask;
            auto& team = rotation.team;
            if (auto d = team.start(local,layout.stream_notify_after_ready.count(initial.name)!=0,
                                    layout.stream_start_on_dispatch.count(initial.name)!=0,renew)) return d;
            // Every new thread starts parked. Verify its mask before any
            // assignment, including when a checkpoint retires the old team.
            for (const auto& [lane,cpus] : layout.stream_lane_cpus)
                if (initial.lanes.count(lane))
                    if (auto d = team.place_worker(lane,cpus,Mask::Include)) return d;
            for (const auto& lane : layout.stream_exclude_dispatcher_lanes)
                if (initial.lanes.count(lane))
                    if (auto d = team.place_worker(lane,layout.stream_master_cpus,Mask::Exclude)) return d;
            return {};
        };
        if (auto d = start_lanes()) return d;
        // Admission must sample the dispatcher's current CPU set. A cold-only
        // operator must never bind before its checkpoint state is settled.
        bool prebind = !dag.graph.cpu.admission;
        bool checkpoint_bound = cut.has_value();
        if (cut) for (const auto& [name,node] : nodes) {
            const auto* state = dynamic_cast<const Checkpointable*>(node);
            if (!state || !state->can_prebind()) prebind = false;
            if (!state || !state->can_checkpoint_bound()) checkpoint_bound = false;
        }
        auto prepare = [&](detail::WorkerWindow& window,RunId id,Slice& slice)
                -> std::optional<Diagnostic> {
            if (slice.name!=initial.name || slice.lanes!=initial.lanes)
                return Diagnostic{Error::PlanMismatch,initial.name,"changed placement"};
            CpuProgram program;
            if (auto d = bind_slice(program,slice,bind,&exchange)) return d;
            return window.prepare(id,owner,std::move(slice.graph),std::move(slice.plan),
                                  std::move(program),rotation.polling);
        };
        // Join the planner before destroying its private callbacks, polling
        // rotation or operator session, including on stop and channel loss.
        std::unique_ptr<detail::WorkerWindow> successor;
        Lookahead ahead(dag,layout,plan,exchange,nullptr,initial.name,static_cast<Time>(owner.domain),
                        cut.has_value());
        if (!MasterPlacement::place_dispatcher(layout,initial.name))
            return Diagnostic{Error::WorkerUnavailable,initial.name,"cannot place stream dispatcher"};
        const bool poll_prepare = layout.stream_prepare_poll_us &&
            (layout.stream_prepare_poll_processes.empty() ||
             layout.stream_prepare_poll_processes.count(initial.name));
        const auto load_budget = (layout.stream_load_poll_processes.empty() ||
                                  layout.stream_load_poll_processes.count(initial.name))
                                     ? layout.stream_load_poll_us : 0;
        bool expecting_successor = false;
        auto begin = initial.plan.boundary().at;
        bool first = true;
        steady_clock::time_point served;
        detail::ThreadReading before;
        bool measured = false;
        for (;;) {
            ipc::Packet command;
            if (opening) {
                auto& sample = rotation.preparation;
                sample = {};
                detail::ThreadReading after;
                const bool sampled = measured && after.sample();
                const auto waiting = steady_clock::now();
                sample.waiting = duration_cast<microseconds>(waiting.time_since_epoch()).count();
                if (!first) {
                    sample.previous_served = duration_cast<microseconds>(served.time_since_epoch()).count();
                    sample.previous_stop = rotation.last_stop;
                    sample.previous_close = rotation.last_close;
                    if (sampled) after.record(before,duration_cast<nanoseconds>(waiting-served).count(),sample);
                }
            }
            // Never spin for initial startup, restore or a terminal Stop.
            // All deadlines use the established epoch, even after preemption.
            auto received = ipc::Status::Invalid;
            if (poll_prepare && expecting_successor) {
                if (begin<layout.stream_prepare_lead_us || rotation.origin>INT64_MAX-begin)
                    return Diagnostic{Error::Overflow,initial.name,"stream Prepare poll time"};
                const auto at = rotation.origin+begin-layout.stream_prepare_lead_us;
                received = detail::receive_with_poll(channel,parent,command,steady_clock::now()+timeout,
                                                     at,layout.stream_prepare_poll_us);
            } else received = channel.receive_packet(parent,command,timeout);
            if (received!=ipc::Status::Ok)
                return Diagnostic{Error::WorkerUnavailable,initial.name,"lost stream owner"};
            if (command==ipc::Packet{0}) return {};
            if (command!=ipc::Packet{1} && command!=ipc::Packet{2})
                return Diagnostic{Error::InvalidProgram,initial.name,"unknown stream command"};
            if (opening) rotation.prepare_received = now_us();
            rotation.load_poll_us = first ? 0 : load_budget;
            std::vector<Slice> next;
            Slice* slice = &initial;
            if (!first) {
                if (run.version==UINT64_MAX) return Diagnostic{Error::Overflow,{},"stream version"};
                ++run.version;
                auto result = ahead.take();
                if (auto* d = std::get_if<Diagnostic>(&result)) return *d;
                next = std::get<std::vector<Slice>>(std::move(result));
                if (next.size()!=1)
                    return Diagnostic{Error::PlanMismatch,initial.name,"missing local slice"};
                slice = &next.front();
                if (renew) {
                    if (auto d = start_lanes()) return d;
                }
            }
            if (opening) rotation.preparation.planned = now_us();
            if (first) exchange.rotate(plan.rings,plan.required);
            first = false;
            auto current = std::move(successor);
            if (!current) {
                current = std::make_unique<detail::WorkerWindow>();
                if (auto d = prepare(*current,run,*slice)) return d;
            }
            const auto end = plan.boundary.at;
            // Copy this window's global release before the planner advances.
            const auto last_release = plan.last_release;
            expecting_successor = command[0]==1;
            if (expecting_successor) {
                if (!prebind || rotation.restore) ahead.request(rotation.origin,begin);
                else ahead.request(rotation.origin,begin,{},[&prepare,&successor,run](
                        std::vector<Slice>& parts) -> std::optional<Diagnostic> {
                    if (run.version==UINT64_MAX || parts.size()!=1)
                        return Diagnostic{Error::PlanMismatch,{},"invalid worker successor"};
                    auto id = run;
                    ++id.version;
                    successor = std::make_unique<detail::WorkerWindow>();
                    return prepare(*successor,id,parts.front());
                });
            }
            rotation.stop_trace = run.version==sample_stop_version ? stop_trace : nullptr;
            auto report = current->serve(channel.duplicate(),parent,run,owner,begin,timeout,rotation);
            if (report.status!=ipc::Status::Ok || !report.execution ||
                !std::holds_alternative<CpuReport>(*report.execution))
                return Diagnostic{Error::WorkerUnavailable,initial.name,"supervision failed"};
            if (opening) {
                served = steady_clock::now();
                measured = before.sample();
            }
            // A lane may have returned after its last receipt. Join every
            // lane (including unused ones) before exposing operator state.
            if (renew) rotation.team.retire();
            if (!checkpoint_bound) {
                current.reset();
                report.execution.reset();
            }
            if (cut) {
                // Leave the successor inert until Prepare. Joining here also
                // finishes any prebinding before the checkpoint callback.
                if (layout.checkpoint_worker_planner_per_window && expecting_successor &&
                    !ahead.finish_plan())
                    return Diagnostic{Error::WorkerUnavailable,initial.name,"worker planning failed"};
                // Stop acknowledges a local drain. Only the authenticated
                // request after the global barrier authorizes a snapshot.
                auto status = ipc::Status::Invalid;
                if (!layout.checkpoint_poll_us) status = channel.receive_packet(parent,command,timeout);
                else if (last_release<=INT64_MAX-rotation.origin)
                    status = detail::receive_with_poll(channel,parent,command,steady_clock::now()+timeout,
                                                        rotation.origin+last_release,layout.checkpoint_poll_us);
                if (status!=ipc::Status::Ok || command!=ipc::Packet{3})
                    return Diagnostic{Error::WorkerUnavailable,initial.name,"missing checkpoint request"};
                if (rotation.stop_trace) rotation.stop_trace->checkpoint_us = now_us();
                if (!cut->reply(channel,run,nodes))
                    return Diagnostic{Error::CallbackFailed,initial.name,"operator checkpoint rejected"};
            }
            begin = end;
        }
    };
    return registry.execute_session(dag,execute,initial.lanes) ? 1 : 0;
}
}  // namespace

Result<ProcessLayout> load_processes(const Dag& dag,std::istream& in) {
    try {
        auto doc = document(in,"Processes");
        ProcessLayout layout{name(doc["name"])+"@"+name(doc["revision"]),{}};
        fields(doc["spec"],{"processes","pool","finite_activation_lead_ms","planner_delay_us","planner_spacing_us","stream_order",
                            "stream_wake_pair","stream_tiebreak_lanes","stream_prepare_order","handoff_advance_us","checkpoint_stage_us","checkpoint_reserve_us",
                            "checkpoint_stage_cycle_us","checkpoint_reserve_bytes","checkpoint_poll_us","checkpoint_planner","checkpoint_lanes",
                            "checkpoint_worker_planner","checkpoint_reply_poll_us",
                            "restore_poll_us","restore_reply_poll_us","restore_wait_cpus","checkpoint_io","interior_poll_us",
                            "standby_directory_sync","standby_image_sync","standby_sync_order","standby_intent",
                            "stream_prepare_poll_us","stream_prepare_lead_us","stream_prepare_poll_processes",
                            "stream_load_poll_us","stream_load_poll_processes","stream_stop_poll_us","stream_master_cpu","stream_ready_poll_us",
                            "stream_ready_poll_start","stream_register_poll_us","stream_register_poll_start",
                            "stream_master_cpus","stream_separate_dispatchers",
                            "stream_notify_after_ready","stream_start_on_dispatch","stream_dispatcher_placement","stream_shared_dispatchers",
                            "stream_exclude_dispatcher_lanes","stream_lane_cpus","process_cpus",
                            "stream_receipt_lane","stream_receipt_lanes","receipt_poll_us","receipt_poll_start","receipt_post_spin_us","receipt_park_spin_us",
                            "receipt_mailbox_release","peer_mailbox_release","stream_peer_timer_lane","intent_link","intent_prewrite",
                            "interior_poll_lanes","interior_poll_scope","intent_poll_us","intent_poll_mode","intent_wake","intent_poll_start",
                            "stream_receipt_wake","receipt_timer_lead_us","receipt_timer_spin_us","stream_wake_pair_mode"});
        if (auto intent = doc["spec"]["standby_intent"]) {
            const auto policy = name(intent);
            if (policy!="replace" && policy!="rewrite_4k")
                return Diagnostic{Error::InvalidProgram,{},"unknown standby_intent"};
            layout.standby_rewrite_4k = policy=="rewrite_4k";
        }
        if (auto sync = doc["spec"]["standby_directory_sync"]) {
            const auto policy = name(sync);
            if (policy!="on_commit" && policy!="on_promotion")
                return Diagnostic{Error::InvalidProgram,{},"unknown standby_directory_sync"};
            layout.standby_presync = policy=="on_commit";
        }
        if (auto sync = doc["spec"]["standby_image_sync"]) {
            const auto policy = name(sync);
            if (policy!="on_commit" && policy!="on_promotion")
                return Diagnostic{Error::InvalidProgram,{},"unknown standby_image_sync"};
            layout.standby_image_presync = policy=="on_commit";
        }
        if (auto order = doc["spec"]["standby_sync_order"]) {
            const auto policy = name(order);
            if (policy!="serial" && policy!="parallel" && policy!="during_release")
                return Diagnostic{Error::InvalidProgram,{},"unknown standby_sync_order"};
            layout.parallel_standby_sync = policy=="parallel";
            layout.standby_sync_during_release = policy=="during_release";
        }
        if (auto prewrite = doc["spec"]["intent_prewrite"]) {
            const auto policy = name(prewrite);
            if (policy!="single" && policy!="paired" && policy!="direct_4k" && policy!="reuse_4k")
                return Diagnostic{Error::InvalidProgram,{},"unknown intent_prewrite"};
            layout.paired_intent_prewrite = policy=="paired";
            layout.direct_intent_prewrite = policy=="direct_4k";
            layout.rewrite_primary_intent = policy=="reuse_4k";
        }
        if (auto link = doc["spec"]["intent_link"]) {
            const auto policy = name(link);
            if (policy!="publish" && policy!="reserve")
                return Diagnostic{Error::InvalidProgram,{},"unknown intent_link"};
            layout.prelink_intent = policy=="reserve";
        }
        if (auto io = doc["spec"]["checkpoint_io"]) {
            const auto policy = name(io);
            if (policy!="buffered" && policy!="direct_4k" && policy!="precreate" && policy!="sealed_4k")
                return Diagnostic{Error::InvalidProgram,{},"unknown checkpoint_io"};
            layout.checkpoint_direct_4k = policy=="direct_4k";
            layout.checkpoint_precreate = policy=="precreate";
            layout.checkpoint_sealed_4k = policy=="sealed_4k";
        }
        if (doc["spec"]["stream_receipt_lane"])
            layout.stream_receipt_lane = name(doc["spec"]["stream_receipt_lane"]);
        if (auto lanes = doc["spec"]["stream_receipt_lanes"]) {
            if (!lanes.IsSequence() || !lanes.size() || lanes.size()>dag.graph.tasks.size())
                return Diagnostic{Error::InvalidProgram,{},"expected a nonempty list of receipt lanes"};
            for (const auto& lane : lanes)
                if (!layout.stream_receipt_lanes.insert(name(lane)).second)
                    return Diagnostic{Error::InvalidProgram,{},"duplicate receipt lane"};
        }
        if (doc["spec"]["stream_peer_timer_lane"])
            layout.stream_peer_timer_lane = name(doc["spec"]["stream_peer_timer_lane"]);
        if (auto release = doc["spec"]["peer_mailbox_release"]) {
            const auto policy = name(release);
            if (policy!="immediate" && policy!="after_scheduler")
                return Diagnostic{Error::InvalidProgram,{},"unknown peer_mailbox_release"};
            layout.release_source_peers = policy=="after_scheduler";
        }
        if (auto release = doc["spec"]["receipt_mailbox_release"]) {
            const auto policy = name(release);
            layout.release_only_on_timer = policy=="after_scheduler_if_timed";
            layout.release_only_on_signal = policy=="after_scheduler_if_signaled";
            layout.release_mailbox_after_scheduler = policy=="after_scheduler" || layout.release_only_on_timer ||
                                                     layout.release_only_on_signal;
            if (!layout.release_mailbox_after_scheduler && policy!="immediate")
                return Diagnostic{Error::InvalidProgram,{},"unknown receipt_mailbox_release"};
        }
        if (auto wake = doc["spec"]["stream_receipt_wake"]) {
            const auto policy = name(wake);
            if (policy=="unlocked") layout.receipt_wake = ReceiptWake::Unlocked;
            else if (policy=="timer") layout.receipt_wake = ReceiptWake::Timer;
            else if (policy!="locked") return Diagnostic{Error::InvalidProgram,{},"unknown stream_receipt_wake"};
        }
        if (doc["spec"]["receipt_timer_spin_us"])
            layout.receipt_timer_spin_us = number(doc["spec"],"receipt_timer_spin_us");
        if (doc["spec"]["receipt_timer_lead_us"])
            layout.receipt_timer_lead_us = number(doc["spec"],"receipt_timer_lead_us");
        if (doc["spec"]["receipt_park_spin_us"])
            layout.receipt_park_spin_us = number(doc["spec"],"receipt_park_spin_us");
        if (doc["spec"]["receipt_post_spin_us"])
            layout.receipt_post_spin_us = number(doc["spec"],"receipt_post_spin_us");
        if (doc["spec"]["receipt_poll_us"])
            layout.receipt_poll_us = number(doc["spec"],"receipt_poll_us");
        if (auto start = doc["spec"]["receipt_poll_start"]) {
            const auto policy = name(start);
            if (policy!="dispatch" && policy!="claimed" && policy!="different_cpu")
                return Diagnostic{Error::InvalidProgram,{},"expected dispatch, claimed or different_cpu for receipt_poll_start"};
            layout.poll_other_cpu = policy=="different_cpu";
            layout.poll_after_claim = policy!="dispatch";
        }
        if (doc["spec"]["interior_poll_us"])
            layout.interior_poll_us = number(doc["spec"],"interior_poll_us");
        if (auto scope = doc["spec"]["interior_poll_scope"]) {
            const auto policy = name(scope);
            if (policy!="all" && policy!="single")
                return Diagnostic{Error::InvalidProgram,{},"expected all or single for interior_poll_scope"};
            layout.interior_poll_single = policy=="single";
        }
        if (doc["spec"]["intent_poll_us"])
            layout.intent_poll_us = number(doc["spec"],"intent_poll_us");
        if (auto wake = doc["spec"]["intent_wake"]) {
            const auto policy = name(wake);
            if (policy!="locked" && policy!="unlocked")
                return Diagnostic{Error::InvalidProgram,{},"expected locked or unlocked for intent_wake"};
            layout.unlock_intent_notify = policy=="unlocked";
        }
        if (auto start = doc["spec"]["intent_poll_start"]) {
            const auto policy = name(start);
            if (policy!="after_commit" && policy!="before_collect" && policy!="before_seal")
                return Diagnostic{Error::InvalidProgram,{},"unknown intent_poll_start"};
            layout.hint_before_seal = policy=="before_seal";
            layout.hint_before_collect = policy=="before_collect";
        }
        if (auto mode = doc["spec"]["intent_poll_mode"]) {
            const auto policy = name(mode);
            if (policy!="yield" && policy!="pause")
                return Diagnostic{Error::InvalidProgram,{},"expected yield or pause for intent_poll_mode"};
            layout.pause_intent = policy=="pause";
        }
        if (doc["spec"]["restore_poll_us"])
            layout.restore_poll_us = number(doc["spec"],"restore_poll_us");
        if (doc["spec"]["restore_reply_poll_us"])
            layout.restore_reply_poll_us = number(doc["spec"],"restore_reply_poll_us");
        auto lifetime = [&](const char* key,bool& retire) {
            const auto setting = doc["spec"][key];
            if (!setting) return true;
            const auto policy = name(setting);
            if (policy!="persistent" && policy!="per_window") return false;
            retire = policy=="per_window";
            return true;
        };
        if (!lifetime("checkpoint_lanes",layout.checkpoint_lanes_per_window))
            return Diagnostic{Error::InvalidProgram,{},"unknown checkpoint_lanes"};
        if (!lifetime("checkpoint_worker_planner",layout.checkpoint_worker_planner_per_window))
            return Diagnostic{Error::InvalidProgram,{},"unknown checkpoint_worker_planner"};
        if (!lifetime("checkpoint_planner",layout.checkpoint_planner_per_window))
            return Diagnostic{Error::InvalidProgram,{},"unknown checkpoint_planner"};
        if (doc["spec"]["checkpoint_poll_us"])
            layout.checkpoint_poll_us = number(doc["spec"],"checkpoint_poll_us");
        if (doc["spec"]["checkpoint_reply_poll_us"])
            layout.checkpoint_reply_poll_us = number(doc["spec"],"checkpoint_reply_poll_us");
        if (doc["spec"]["checkpoint_reserve_bytes"]) {
            const auto bytes = number(doc["spec"],"checkpoint_reserve_bytes");
            if (static_cast<std::uint64_t>(bytes)>SIZE_MAX)
                return Diagnostic{Error::Capacity,{},"checkpoint reservation overflow"};
            layout.checkpoint_reserve_bytes = static_cast<std::size_t>(bytes);
        }
        if (auto cycle = doc["spec"]["checkpoint_stage_cycle_us"]) {
            if (!cycle.IsSequence() || !cycle.size() || doc["spec"]["checkpoint_stage_us"])
                return Diagnostic{Error::InvalidProgram,{},"expected a nonempty stage cycle instead of checkpoint_stage_us"};
            for (const auto& offset : cycle)
                layout.checkpoint_stage_cycle_us.push_back(integer(offset,"checkpoint_stage_cycle_us",1));
        }
        if (doc["spec"]["checkpoint_stage_us"])
            layout.checkpoint_stage_us = number(doc["spec"],"checkpoint_stage_us");
        if (doc["spec"]["checkpoint_reserve_us"])
            layout.checkpoint_reserve_us = number(doc["spec"],"checkpoint_reserve_us");
        if (doc["spec"]["handoff_advance_us"])
            layout.handoff_advance_us = number(doc["spec"],"handoff_advance_us");
        if (auto order = doc["spec"]["stream_order"]) {
            const auto key = name(order);
            if (key!="task_id" && key!="start_limit")
                return Diagnostic{Error::InvalidProgram,{},"unknown stream_order"};
            layout.earliest_start_limit = key=="start_limit";
        }
        if (auto lanes = doc["spec"]["stream_wake_pair"]) {
            if (!lanes.IsSequence() || lanes.size()!=2)
                return Diagnostic{Error::InvalidProgram,{},"expected two source lanes"};
            for (const auto& lane : lanes) layout.stream_wake_pair.push_back(name(lane));
        }
        if (auto mode = doc["spec"]["stream_wake_pair_mode"]) {
            const auto policy = name(mode);
            if (layout.stream_wake_pair.empty() || (policy!="shared" && policy!="deferred" && policy!="timer"))
                return Diagnostic{Error::InvalidProgram,{},"expected shared, deferred or timer with stream_wake_pair"};
            layout.deferred_pair = policy=="deferred";
            layout.timed_pair = policy=="timer";
        }
        if (auto lanes = doc["spec"]["stream_exclude_dispatcher_lanes"]) {
            if (!lanes.IsSequence() || !lanes.size() || lanes.size()>dag.graph.tasks.size())
                return Diagnostic{Error::InvalidProgram,{},"expected nonempty dispatcher exclusion lanes"};
            for (const auto& lane : lanes)
                if (!layout.stream_exclude_dispatcher_lanes.insert(name(lane)).second)
                    return Diagnostic{Error::InvalidProgram,{},"repeated dispatcher exclusion lane"};
        }
        if (auto lanes = doc["spec"]["interior_poll_lanes"]) {
            if (!lanes.IsSequence() || !lanes.size() || lanes.size()>dag.graph.tasks.size())
                return Diagnostic{Error::InvalidProgram,{},"expected nonempty interior polling lanes"};
            for (const auto& lane : lanes)
                if (!layout.interior_poll_lanes.insert(name(lane)).second)
                    return Diagnostic{Error::InvalidProgram,{},"repeated interior polling lane"};
        }
        if (auto order = doc["spec"]["stream_prepare_order"]) {
            if (!order.IsSequence() || !order.size() || order.size()>16)
                return Diagnostic{Error::InvalidProgram,{},"expected one to sixteen process names"};
            for (const auto& process : order) layout.stream_prepare_order.push_back(name(process));
        }
        if (auto lanes = doc["spec"]["stream_tiebreak_lanes"]) {
            if (!lanes.IsSequence() || !lanes.size() || lanes.size()>dag.graph.tasks.size())
                return Diagnostic{Error::InvalidProgram,{},"expected nonempty subset of lanes"};
            for (const auto& lane : lanes) layout.stream_tiebreak_lanes.push_back(name(lane));
        }
        if (auto waits = doc["spec"]["restore_wait_cpus"]) {
            if (!waits.IsMap() || !waits.size() || waits.size()>16)
                return Diagnostic{Error::InvalidProgram,{},"expected nonempty restore wait CPU map"};
            for (const auto& entry : waits) {
                const auto process = name(entry.first);
                const auto cpu = integer(entry.second,"restore_wait_cpus",0);
                if (cpu>=CPU_SETSIZE || !layout.restore_wait_cpus.emplace(process,static_cast<int>(cpu)).second)
                    return Diagnostic{Error::InvalidProgram,process,"invalid CPU or duplicate restore process"};
            }
        }
        for (const auto key : {"stream_lane_cpus","process_cpus"}) {
            const auto masks = doc["spec"][key];
            if (!masks) continue;
            auto& destination = std::string_view(key)=="process_cpus" ? layout.process_cpus : layout.stream_lane_cpus;
            if (!masks.IsMap() || !masks.size() || masks.size()>dag.graph.tasks.size())
                return Diagnostic{Error::InvalidProgram,{},"expected nonempty CPU map"};
            for (const auto& item : masks) {
                const auto target = name(item.first);
                const auto cpus = item.second;
                auto [it,added] = destination.try_emplace(target);
                if (!added || !cpus.IsSequence() || !cpus.size() || cpus.size()>CPU_SETSIZE)
                    return Diagnostic{Error::InvalidProgram,target,"expected unique name and nonempty CPU list"};
                for (const auto& value : cpus) {
                    const auto cpu = integer(value,key,0);
                    if (cpu>=CPU_SETSIZE || !it->second.insert(static_cast<int>(cpu)).second)
                        return Diagnostic{Error::InvalidProgram,target,"invalid or repeated CPU"};
                }
            }
        }
        if (auto cpus = doc["spec"]["stream_master_cpus"]) {
            if (!cpus.IsSequence() || !cpus.size() || cpus.size()>CPU_SETSIZE)
                return Diagnostic{Error::InvalidProgram,{},"expected a nonempty stream Master CPU list"};
            for (const auto& value : cpus) {
                const auto cpu = integer(value,"stream_master_cpus",0);
                if (cpu>=CPU_SETSIZE || !layout.stream_master_cpus.insert(static_cast<int>(cpu)).second)
                    return Diagnostic{Error::InvalidProgram,{},"invalid or duplicate stream Master CPU"};
            }
        }
        if (auto policy = doc["spec"]["stream_dispatcher_placement"]) {
            const auto mode = name(policy);
            layout.stream_place_master_planner = mode=="master_with_planner";
            layout.stream_master_only = mode=="master_only" || layout.stream_place_master_planner;
            if (layout.stream_master_cpus.empty() || (mode!="shared" && mode!="separate" && !layout.stream_master_only))
                return Diagnostic{Error::InvalidProgram,{},"expected shared, separate, master_only or master_with_planner with stream_master_cpus"};
            layout.stream_share_master_cpus = mode=="shared";
        }
        for (const auto& [key,names] : {
                std::pair{"stream_separate_dispatchers",&layout.stream_separate_dispatchers},
                std::pair{"stream_shared_dispatchers",&layout.stream_shared_dispatchers},
                std::pair{"stream_prepare_poll_processes",&layout.stream_prepare_poll_processes},
                std::pair{"stream_load_poll_processes",&layout.stream_load_poll_processes},
                std::pair{"stream_notify_after_ready",&layout.stream_notify_after_ready},
                std::pair{"stream_start_on_dispatch",&layout.stream_start_on_dispatch}}) {
            const auto processes = doc["spec"][key];
            if (!processes) continue;
            if (!processes.IsSequence() || !processes.size() || processes.size()>16)
                return Diagnostic{Error::InvalidProgram,key,"expected a nonempty process list"};
            for (const auto& value : processes)
                if (!names->insert(name(value)).second)
                    return Diagnostic{Error::InvalidProgram,key,"duplicate process"};
        }
        if (doc["spec"]["stream_master_cpu"]) {
            const auto cpu = number(doc["spec"],"stream_master_cpu");
            if (cpu<0 || cpu>=CPU_SETSIZE)
                return Diagnostic{Error::InvalidProgram,{},"stream Master CPU out of range"};
            layout.stream_master_cpu = static_cast<int>(cpu);
        }
        if (doc["spec"]["stream_ready_poll_start"]) {
            const auto mode = name(doc["spec"]["stream_ready_poll_start"]);
            if (mode!="registered" && mode!="loaded")
                return Diagnostic{Error::InvalidProgram,{},"unknown stream_ready_poll_start"};
            layout.ready_poll_after_load = mode=="loaded";
        }
        if (doc["spec"]["stream_register_poll_start"]) {
            const auto mode = name(doc["spec"]["stream_register_poll_start"]);
            if (mode!="supervision" && mode!="first")
                return Diagnostic{Error::InvalidProgram,{},"unknown stream_register_poll_start"};
            layout.register_poll_after_first = mode=="first";
        }
        if (doc["spec"]["stream_register_poll_us"])
            layout.stream_register_poll_us = number(doc["spec"],"stream_register_poll_us");
        if (doc["spec"]["stream_ready_poll_us"])
            layout.stream_ready_poll_us = number(doc["spec"],"stream_ready_poll_us");
        if (doc["spec"]["stream_stop_poll_us"])
            layout.stream_stop_poll_us = number(doc["spec"],"stream_stop_poll_us");
        if (doc["spec"]["stream_prepare_poll_us"])
            layout.stream_prepare_poll_us = number(doc["spec"],"stream_prepare_poll_us");
        if (doc["spec"]["stream_prepare_lead_us"])
            layout.stream_prepare_lead_us = number(doc["spec"],"stream_prepare_lead_us");
        if (doc["spec"]["stream_load_poll_us"])
            layout.stream_load_poll_us = number(doc["spec"],"stream_load_poll_us");
        if (doc["spec"]["finite_activation_lead_ms"])
            layout.finite_activation_lead_ms = number(doc["spec"],"finite_activation_lead_ms",1);
        if (doc["spec"]["planner_delay_us"])
            layout.planner_delay_us = number(doc["spec"],"planner_delay_us");
        if (doc["spec"]["planner_spacing_us"])
            layout.planner_spacing_us = number(doc["spec"],"planner_spacing_us");
        if (auto pool = doc["spec"]["pool"]) {
            fields(pool,{"slots","slot_bytes"});
            layout.slots = static_cast<std::size_t>(number(pool,"slots",1));
            layout.slot_bytes = static_cast<std::size_t>(number(pool,"slot_bytes",1));
        }
        auto groups = doc["spec"]["processes"];
        fields(groups);
        for (const auto& entry : groups) {
            auto key = name(entry.first);
            if (!entry.second.IsSequence() || !entry.second.size())
                return Diagnostic{Error::InvalidProgram,key,"empty process"};
            for (const auto& lane : entry.second)
                if (!layout.processes.emplace(name(lane),key).second)
                    return Diagnostic{Error::DuplicateId,key,"lane already assigned"};
        }
        if (auto d = placement(dag,layout)) return *d;
        return layout;
    } catch (const std::exception& e) {
        return Diagnostic{Error::InvalidProgram,{},e.what()};
    }
}

Result<DeploymentReport> deploy(const Dag& dag,const OperatorRegistry& registry,
                                const ProcessLayout& layout,RunId run,Time windows,milliseconds timeout,
                                const PayloadCodec& codec,DispatchTrace* trace,
                                const std::function<bool()>& before_spawn) {
    DeploymentReport result;
    auto& launch = result.launch;
    launch.entered = now_us();
    const auto finite_lead = milliseconds(layout.finite_activation_lead_ms);
    if (trace) trace->clear();
    if (!run.valid() || windows<1 || dag.window_us<=0 ||
        windows>std::numeric_limits<Time>::max()/dag.window_us ||
        timeout<=finite_lead || timeout.count()>INT_MAX)
        return Diagnostic{Error::InvalidProgram,{},"deployment arguments"};
    if (auto d = placement(dag,layout)) return *d;
    if (auto d = MasterPlacement::check_children(layout)) return *d;
    if (auto d = registry.check(dag)) return *d;
    detail::Routes routes;
    launch.expanding = now_us();
    auto prepared = partition(dag,layout,windows*dag.window_us,routes,nullptr,{},&launch);
    launch.partitioned = now_us();
    if (auto* d = std::get_if<Diagnostic>(&prepared)) return *d;
    auto& slices = std::get<std::vector<Slice>>(prepared);
    const auto parent = getpid();
    try {
        std::unique_ptr<detail::Exchange> exchange;
        if (!routes.empty()) {
            if (!codec.encode || !codec.decode)
                return Diagnostic{Error::InvalidProgram,{},"missing shared payload codec"};
            exchange = std::make_unique<detail::Exchange>(routes,layout,codec,run);
        }
        result.end_us = windows*dag.window_us;
        std::vector<std::string> ids;
        if (trace) for (auto& slice : slices) {
            for (const auto& slot : slice.plan.slots()) {
                slice.trace_index.emplace(slot.task.id,ids.size());
                ids.push_back(slot.task.id);
            }
        }
        PhaseBuffer<DispatchPhase> phases(ids.size());
        Children children(slices.size());
        std::vector<CpuDomain> domains;
        if (before_spawn && !before_spawn())
            return Diagnostic{Error::WorkerUnavailable,{},"launch not authorized"};
        launch.spawning = now_us();
        for (auto& slice : slices) {
            auto [a,b] = ipc::Channel::pair();
            Owner owner{domains.size()+1,run.session};
            const auto pid = fork();
            if (pid<0) return Diagnostic{Error::WorkerUnavailable,slice.name,"fork failed"};
            if (!pid) {
                a.close();
                domains.clear();
                if (!MasterPlacement::place_child(layout,slice.name)) _exit(1);
                try { _exit(worker(std::move(b),parent,run,owner,slice,registry,timeout,dag,
                                   exchange.get(),phases.data())); }
                catch (...) { _exit(1); }
            }
            children.add(pid);
            result.names.emplace(owner.domain,slice.name);
            result.children.emplace(owner.domain,pid);
            domains.push_back({owner,pid,std::move(a),std::move(slice.graph),std::move(slice.plan),
                               exchange.get()});
        }
        if (exchange) exchange->restrict_to({});
        launch.spawned = now_us();
        result.runtime = RuntimeMaster(run).run(std::move(domains),timeout,finite_lead);
        // For a fresh finite launch the Master fixes activation at the
        // last Ready plus lead. Reuse that exact sample, without a new IPC.
        if (result.runtime.activation)
            launch.ready = result.runtime.activation-duration_cast<microseconds>(finite_lead).count();
        result.clean_exit = children.finish(timeout);
        if (trace && result.clean_exit && result.runtime.status==ipc::Status::Ok) {
            for (std::size_t i=0; i<ids.size(); ++i) {
                auto& phase = phases.data()[i];
                if (routes.count(ids[i])) phase.published = exchange->published(ids[i]);
                trace->emplace(ids[i],phase);
            }
        }
        return result;
    } catch (const std::exception& e) {
        return Diagnostic{Error::WorkerUnavailable,{},e.what()};
    }
}

// Monotonic stamps only. Neither a full storage trace nor a history is
// required to distinguish late preparation from a blocked activation.
struct HandoffTimes {
    Time collecting = 0, committed = 0, preparing = 0, joined = 0;
    std::optional<DeploymentReport::CheckpointTiming> previous{};
};

// Preserve one representative occurrence through both service relays.
// Prefer a measured violation over a downstream cancellation, then the
// earliest planned occurrence. This ordering does not establish causality.
static void describe_rejection(Diagnostic& issue,const DeploymentReport& frame,Time index,RunId run,
                               const HandoffTimes& handoff_times) {
    const ipc::Progress* sample = nullptr;
    const TimingEvent* event = nullptr;
    std::uint64_t domain = 0;
    for (const auto& [id,d] : frame.runtime.domains) {
        for (const auto& [task,record] : d.records) {
            const auto it = d.timing.find(task);
            const auto* candidate = it==d.timing.end() || it->second.empty() ? nullptr : &it->second.front();
            if (!candidate && (event || record.outcome==CpuOutcome::Completed)) continue;
            if (sample && bool(event)==bool(candidate) && sample->planned<=record.planned) continue;
            sample = &record;
            event = candidate;
            domain = id;
        }
    }
    auto& text = issue.detail;
    text += " window="+std::to_string(index)+" epoch="+std::to_string(run.epoch)+
            " version="+std::to_string(run.version)+" begin_us="+std::to_string(frame.begin_us);
    if (!sample) return;
    text += " domain="+std::to_string(domain)+" planned_us="+std::to_string(sample->planned);
    if (sample->started) text += " started_us="+std::to_string(*sample->started);
    if (sample->finished) text += " finished_us="+std::to_string(*sample->finished);
    const auto sent = frame.runtime.domains.at(domain).activate_sending_us;
    if (sent && frame.runtime.activation)
        text += " activate_lead_us="+std::to_string(frame.runtime.activation-sent);
    if (handoff_times.previous) {
        const auto& t = *handoff_times.previous;
        text += " previous_collect_us="+std::to_string(t.collect_us)+
                " previous_save_us="+std::to_string(t.save_us)+
                " previous_file_sync_us="+std::to_string(t.file_sync_us)+
                " previous_dir_sync_us="+std::to_string(t.directory_sync_us)+
                " previous_seal_sync_us="+std::to_string(t.seal_sync_us);
    }
    if (frame.runtime.activation && handoff_times.joined) {
        Time ready = 0;
        for (const auto& item : frame.runtime.domains)
            ready = std::max(ready,item.second.ready_received_us);
        text += " previous_cut_us="+std::to_string(handoff_times.committed-handoff_times.collecting)+
                " after_cut_us="+std::to_string(handoff_times.preparing-handoff_times.committed)+
                " prepare_lead_us="+std::to_string(frame.runtime.activation-handoff_times.preparing)+
                " ready_lead_us="+std::to_string(frame.runtime.activation-ready)+
                " joined_lead_us="+std::to_string(frame.runtime.activation-handoff_times.joined);
    }
    // Use the same occurrence as the reported violation. All dispatch
    // times below are relative to this window, including interior releases.
    const auto opening = frame.openings.find(domain);
    if (opening!=frame.openings.end()) {
        const auto& o = opening->second;
        const auto epoch = frame.runtime.activation;
        if (o.activate_received) text += " received_us="+std::to_string(o.activate_received-epoch);
        if (o.returned) text += " opening_return_us="+std::to_string(o.returned-epoch);
    }
    const auto found = frame.handoffs.find(sample->task);
    if (found!=frame.handoffs.end()) {
        const auto& h = found->second;
        using Kind = OpeningHandoff::Wait::Kind;
        if (h.wait.kind!=Kind::None) {
            text += " wait=";
            text += h.wait.kind==Kind::Timeout ? "timeout" : h.wait.kind==Kind::Wake ? "wake" : "poll";
            text += " wait_begin_us="+std::to_string(h.wait.begin)+
                    " wait_until_us="+std::to_string(h.wait.until)+
                    " wait_return_us="+std::to_string(h.wait.returned);
            if (h.wait.begin_cpu>=0 && h.wait.end_cpu>=0)
                text += " wait_begin_cpu="+std::to_string(h.wait.begin_cpu)+
                        " wait_end_cpu="+std::to_string(h.wait.end_cpu);
            if (h.wait.queue_ns>=0) text += " wait_queue_ns="+std::to_string(h.wait.queue_ns);
        }
        if (h.checking>=0 && h.checked>=h.checking) {
            text += " checking_us="+std::to_string(h.checking)+
                    " checked_us="+std::to_string(h.checked);
            if (h.supervision.cpu_ns>=0)
                text += " check_cpu_ns="+std::to_string(h.supervision.cpu_ns)+
                        " check_voluntary="+std::to_string(h.supervision.voluntary)+
                        " check_involuntary="+std::to_string(h.supervision.involuntary);
        }
        if (h.decision>=0) text += " decision_us="+std::to_string(h.decision);
        if (h.dispatched>=0) text += " dispatched_us="+std::to_string(h.dispatched);
        const auto& e = h.execution;
        if (e.begin>=0 && e.end>=e.begin) {
            text += " callback_begin_us="+std::to_string(e.begin)+
                    " callback_end_us="+std::to_string(e.end)+
                    " posting_us="+std::to_string(e.posting);
            const auto& a = e.activity;
            if (a.cpu_ns>=0)
                text += " callback_cpu_ns="+std::to_string(a.cpu_ns)+
                        " callback_voluntary="+std::to_string(a.voluntary)+
                        " callback_involuntary="+std::to_string(a.involuntary);
            if (a.minor_faults>=0 && a.major_faults>=0)
                text += " minor_faults="+std::to_string(a.minor_faults)+
                        " major_faults="+std::to_string(a.major_faults);
        }
    }
    if (sample->issue) text += " issue="+std::to_string(static_cast<unsigned>(*sample->issue));
    if (sample->issue==Error::MissedSlot)
        text += sample->finished ? " missed_at=worker" : " missed_at=dispatcher";
    if (event) {
        text += " constraint=";
        text += timing_names.at(static_cast<std::size_t>(event->constraint));
        text += " limit_us="+std::to_string(event->limit)+" observed_us="+std::to_string(event->observed)+
                " in_flight="+std::to_string(event->in_flight);
    }
    issue.task = sample->task;
}

static Result<StreamReport> run_stream_with_placement(MasterPlacement& placement_guard,
                                       const Dag& dag,const OperatorRegistry& registry,
                                       const ProcessLayout& layout,RunId run,Time windows,
                                       const PayloadCodec& codec,StreamHooks hooks,milliseconds timeout,
                                       std::optional<detail::StreamCut>& cut) {
    if (hooks.takeover_trace) *hooks.takeover_trace = {};
    if (hooks.rejected_timing) hooks.rejected_timing->reset();
    if (hooks.commit_trace) *hooks.commit_trace = {};
    if (!run.valid() || windows<0 || dag.window_us<=0 || windows>INT64_MAX/dag.window_us ||
        (windows && static_cast<std::uint64_t>(windows-1)>UINT64_MAX-run.version) ||
        timeout<=lead || timeout.count()>INT_MAX)
        return Diagnostic{Error::InvalidProgram,{},"stream arguments"};
    if (auto d = placement(dag,layout)) return *d;
    if (auto d = MasterPlacement::check_children(layout)) return *d;
    // Reject unreachable worker masks before staging a checkpoint or
    // invoking any operator. Each parked thread verifies its own mask too.
    if (!layout.stream_lane_cpus.empty() || !layout.restore_wait_cpus.empty()) {
        cpu_set_t allowed{};
        if (sched_getaffinity(0,sizeof(allowed),&allowed))
            return Diagnostic{Error::WorkerUnavailable,{},"cannot read stream launcher CPU set"};
        for (const auto& [process,cpu] : layout.restore_wait_cpus)
            if (!CPU_ISSET(cpu,&allowed))
                return Diagnostic{Error::WorkerUnavailable,process,"restore wait CPU outside launcher set"};
        for (const auto& [lane,cpus] : layout.stream_lane_cpus)
            for (int cpu : cpus) if (!CPU_ISSET(cpu,&allowed))
                return Diagnostic{Error::WorkerUnavailable,lane,"stream lane CPU outside launcher set"};
    }
    const bool place_master = layout.stream_master_cpu || !layout.stream_master_cpus.empty();
    if (place_master && !placement_guard.available(layout))
        return Diagnostic{Error::WorkerUnavailable,{},"unavailable stream Master or dispatcher CPU set"};
    if (auto d = registry.check(dag)) return *d;
    StreamPlan plan;
    if (hooks.coverage && (hooks.standby || hooks.offer || !valid_pair(*hooks.coverage) ||
        dag.window_us>=duration_cast<microseconds>(timeout-lead).count()/2))
        return Diagnostic{Error::InvalidProgram,{},"invalid standby pair"};
    if (hooks.commit_notices && (!layout.standby_presync || hooks.commit_notices->fd()<0 ||
        (hooks.standby ? hooks.offer || hooks.standby->primary<=0 || hooks.standby->primary==getpid()
                       : !hooks.offer)))
        return Diagnostic{Error::InvalidProgram,{},"invalid direct standby channel"};
    if (hooks.sample_stop_version && !hooks.checkpoint)
        return Diagnostic{Error::InvalidProgram,{},"worker Stop trace needs a checkpoint reply"};
    if ((hooks.standby || hooks.offer || hooks.coverage) && !hooks.checkpoint)
        return Diagnostic{Error::InvalidProgram,{},"standby requires a durable stream"};
    if (auto d = plan.configure(dag,layout)) return *d;
    if (hooks.audit_locks) hooks.audit_receipts = true;
    if (hooks.audit_receipts) {
        // One extra cache line after each payload. Include alignment in
        // the existing conservative 64 MiB pool bound.
        if (layout.slots*(layout.slot_bytes+192)>64*1024*1024)
            return Diagnostic{Error::Capacity,{},"receipt audit exceeds pool bound"};
        hooks.audit_publications = true;
    }
    if (!plan.banks.empty() && (!codec.encode || !codec.decode))
        return Diagnostic{Error::InvalidProgram,{},"missing stream codec"};
    const auto parent = getpid();
    try {
        detail::Exchange exchange(plan.banks,layout,codec,run,hooks.audit_receipts);
        if (hooks.audit_publications) exchange.audit_publications();
        const auto* hot = hooks.standby ? &*hooks.standby : nullptr;
        if (hooks.checkpoint && !cut.emplace().open(*hooks.checkpoint,dag,layout,run,plan.rings,
                                                    plan.boundary,plan.expires,exchange,hot))
            return Diagnostic{Error::InvalidBoundary,{},"stream checkpoint unavailable or unsafe"};
        const auto start = plan.boundary.at;
        const auto base = window_index(start,dag.window_us);
        if (windows>INT64_MAX/dag.window_us-base)
            return Diagnostic{Error::Overflow,{},"restored stream end"};
        detail::Routes routes;
        plan.bindings = hooks.audit_bindings;
        plan.audit = hooks.audit_inputs || hooks.audit_publications || plan.bindings;
        plan.retain_for_cut = cut.has_value();
        plan.remaining = windows;
        const auto carry = hot ? plan.boundary.outputs : detail::Outputs{};
        auto prepared = partition(dag,layout,plan.horizon(dag,layout),routes,&plan);
        if (auto* d = std::get_if<Diagnostic>(&prepared)) return *d;
        // The first hot index must also cover long-lag carry with no reader.
        if (hot) plan.required.insert(carry.begin(),carry.end());
        auto& slices = std::get<std::vector<Slice>>(prepared);
        StreamReport total;
        total.pool_slots = plan.banks.size();
        DeploymentReport frame;
        struct alignas(64) OpeningCell { OpeningTrace sample; };
        const bool trace_commands = hooks.audit_handoffs || hooks.audit_activity || hooks.audit_dispatch;
        const bool trace_openings = hooks.audit_openings || hooks.audit_master_queue || hooks.audit_worker_queue;
        PhaseBuffer<OpeningCell> openings(trace_openings || trace_commands ? slices.size() : 0);
        // Keep disjoint writable slices. The opening needs one cell per lane.
        // A full trace must also fit the extended last window, before fork.
        std::vector<std::size_t> offsets;
        if (trace_commands) {
            offsets.push_back(0);
            for (const auto& slice : slices) {
                auto end = offsets.back();
                if (hooks.audit_dispatch) {
                    for (const auto& t : dag.graph.tasks) if (slice.lanes.count(t.lane)) {
                        const auto n = detail::window_releases(dag.window_us,layout.handoff_advance_us,
                                                               t.period,t.phase);
                        if (n>100000 || static_cast<std::size_t>(n)>100000-end)
                            return Diagnostic{Error::Capacity,t.path,"dispatch audit exceeds window bound"};
                        end += n;
                    }
                } else end += slice.lanes.size();
                offsets.push_back(end);
            }
        }
        PhaseBuffer<WorkerStop> stops(hooks.sample_stop_version ? slices.size() : 0);
        PhaseBuffer<detail::LoadNotice> loads(layout.ready_poll_after_load ? slices.size() : 0);
        PhaseBuffer<OpeningHandoff> handoffs(offsets.empty() ? 0 : offsets.back());
        Children children(slices.size());
        std::vector<ipc::Channel> links;
        for (auto& slice : slices) {
            auto [a,b] = ipc::Channel::pair();
            Owner owner{links.size()+1,run.session};
            const auto pid = fork();
            if (pid<0) return Diagnostic{Error::WorkerUnavailable,slice.name,"fork failed"};
            if (!pid) {
                a.close();
                links.clear();
                if (!MasterPlacement::place_child(layout,slice.name)) _exit(1);
                if (hooks.commit_notices) hooks.commit_notices->close();
                if (hooks.coverage)
                    for (auto& peer : hooks.coverage->slots) peer.channel.close();
                plan.audit = false;
                plan.retain_for_cut = false;
                plan.inputs.clear();
                plan.local_inputs.clear();
                plan.origins.clear();
                // mlock is not inherited across fork.
                if (!detail::lock_startup_image(hooks.worker_image_lock_bytes)) _exit(1);
                try { _exit(stream_worker(std::move(b),parent,run,owner,slice,registry,timeout,
                                          dag,layout,plan,exchange,cut,
                                          openings.data() ? &openings.data()[owner.domain-1].sample : nullptr,
                                          handoffs.data() ? handoffs.data()+offsets.at(owner.domain-1) : nullptr,
                                          trace_commands ? offsets.at(owner.domain)-offsets.at(owner.domain-1) : 0,
                                          hooks.audit_activity,hooks.audit_dispatch,hooks.audit_locks,
                                          hooks.audit_worker_queue,
                                          loads.data() ? &loads.data()[owner.domain-1] : nullptr,
                                          stops.data() ? &stops.data()[owner.domain-1] : nullptr,
                                          hooks.sample_stop_version)); }
                catch (...) { _exit(1); }
            }
            children.add(pid);
            frame.names.emplace(owner.domain,slice.name);
            frame.children.emplace(owner.domain,pid);
            links.push_back(std::move(a));
        }
        if (!hot) exchange.restrict_to({});
        else if (!cut->stage_intent(run))
            return Diagnostic{Error::WorkerUnavailable,{},"standby intent staging failed"};
        if (cut) for (std::size_t i=0; i<links.size(); ++i) {
            ipc::Packet ready;
            if (links[i].receive_packet(frame.children.at(i+1),ready,timeout)!=ipc::Status::Ok ||
                ready!=ipc::Packet{4})
                return Diagnostic{Error::CallbackFailed,frame.names.at(i+1),"operator restore failed"};
        }
        // Only immutable membership and descriptor numbers are shared with
        // the planner. Its duplicates remain silent until the next drain.
        const auto make_domains = [&frame,&links,&exchange,session=run.session](
                std::vector<Slice>& parts,std::vector<CpuDomain>& domains) -> std::optional<Diagnostic> {
            if (parts.size()!=links.size())
                return Diagnostic{Error::PlanMismatch,{},"changed stream membership"};
            domains.reserve(links.size());
            for (std::size_t i=0; i<links.size(); ++i) {
                auto& slice = parts[i];
                Owner owner{i+1,session};
                if (frame.names.at(i+1)!=slice.name)
                    return Diagnostic{Error::PlanMismatch,slice.name,"changed process"};
                domains.push_back({owner,frame.children.at(i+1),links[i].duplicate(),
                                   std::move(slice.graph),std::move(slice.plan),&exchange});
            }
            return {};
        };
        // Resolve names once, before activation. Preserve domain IDs,
        // planner offsets, credential routing and the Ready/Activate order.
        std::array<std::size_t,16> prepare_order{};
        for (std::size_t pos=0; pos<layout.stream_prepare_order.size(); ++pos) {
            const auto& name = layout.stream_prepare_order[pos];
            auto found = std::find_if(frame.names.begin(),frame.names.end(),
                                      [&](const auto& item){ return item.second==name; });
            if (found==frame.names.end() || !found->first || found->first>links.size())
                return Diagnostic{Error::PlanMismatch,name,"missing stream preparation domain"};
            prepare_order[pos] = found->first-1;
        }
        std::optional<detail::ThreadQueue> queue;
        if (hooks.audit_master_queue) queue.emplace();
        std::unique_ptr<detail::StreamMaster> successor;
        std::unique_ptr<RetiredFrame> previous;
        // Outlive the planner even when timing rejection skips finish_plan().
        // Publish measurements to the caller only after the planner joins.
        struct Preparation {
            Time start = 0, reserving = 0, end = 0, prepared = 0;
            detail::StageTimes sync;
        } preparation;
        // Forked domains keep their launcher mask. Bind before creating a
        // persistent planner only when it should inherit the Master mask.
        if (layout.stream_place_master_planner && !placement_guard.enter())
            return Diagnostic{Error::WorkerUnavailable,{},"cannot set stream Master and planner CPUs"};
        // Separate storage lives through every join, including failure.
        // Publish the sample into the caller's trace only after joining.
        CommitTrace::PlannerExit planner_exit;
        Lookahead ahead(dag,layout,plan,exchange,hooks.commit_trace ? &planner_exit : nullptr);
        if (hot && (layout.parallel_standby_sync || (layout.standby_sync_during_release && hooks.commit_notices)))
            ahead.prepare_presync(*cut);
        if (place_master && !layout.stream_place_master_planner && !placement_guard.enter())
            return Diagnostic{Error::WorkerUnavailable,{},"cannot set stream Master CPU"};
        HandoffTimes handoff_times;
        Time origin = cut ? cut->origin : 0;
        while (!windows || total.windows<windows) {
            if (hooks.stop && hooks.stop()) { total.requested_stop = true; break; }
            if (hooks.commit_trace) *hooks.commit_trace = {};
            if (total.windows && run.version==UINT64_MAX)
                return Diagnostic{Error::Overflow,{},"stream version"};
            // A one-byte control command starts preparation only. Every
            // handoff still needs a new, credential-checked Activate frame.
            const bool more = !windows || total.windows+1<windows;
            auto* handoff = cut && total.windows ? hooks.commit_trace : nullptr;
            handoff_times.joined = 0; // A synchronous final marker has no join.
            if (cut && total.windows) handoff_times.preparing = now_us();
            if (handoff) handoff->preparing = handoff_times.preparing;
            if (openings.data()) frame.transition.preparing = now_us();
            Time sending[16]{}; // placement caps the process count before launch
            const bool reorder = total.windows && !layout.stream_prepare_order.empty();
            for (std::size_t pos=0; pos<links.size(); ++pos) {
                const auto i = reorder ? prepare_order[pos] : pos;
                if (openings.data()) {
                    frame.transition.prepare_order[pos] = i+1;
                    sending[i] = now_us();
                }
                if (links[i].send_packet({static_cast<std::uint8_t>(more ? 1 : 2)})!=ipc::Status::Ok)
                    return Diagnostic{Error::WorkerUnavailable,{},"stream preparation failed"};
            }
            if (handoff) handoff->prepare_sent = now_us();
            if (openings.data()) frame.transition.prepare_sent = now_us();
            // Only a continuing primary can publish while the Master
            // collects Ready. Fresh launches and recovery keep their order.
            // Reuse the persistent planner or the one needed by the next
            // plan. Don't create a final thread solely for a plain marker.
            const bool preview_needed = hooks.offer || hooks.coverage;
            const bool overlap = cut && total.windows &&
                (preview_needed || more || !layout.checkpoint_planner_per_window);
            if (total.windows) {
                ++run.version;
                std::optional<StreamIntent> publish;
                if (overlap) publish.emplace(StreamIntent{*cut,run,handoff,!more});
                auto next = ahead.take(publish);
                if (auto* d = std::get_if<Diagnostic>(&next)) return *d;
            }
            if (openings.data()) frame.transition.plan_taken = now_us();
            auto master = std::move(successor);
            if (total.windows && !master)
                return Diagnostic{Error::PlanMismatch,{},"missing prepared Master"};
            BoundaryState boundary;
            std::map<std::string,Time> expires;
            if (cut) {
                boundary = plan.boundary;
                expires = plan.expires;
            }
            if (!total.windows) {
                exchange.rotate(plan.rings,plan.required);
                if (hot && !exchange.prepare_restore(carry))
                    return Diagnostic{Error::InvalidBoundary,{},"invalid standby carry index"};
            }
            if (plan.audit) {
                frame.remote_inputs = std::exchange(plan.inputs,{});
                if (plan.bindings) frame.local_inputs = std::exchange(plan.local_inputs,{});
                frame.end_to_end_origins = std::exchange(plan.origins,{});
            }
            frame.begin_us = total.windows ? frame.end_us : start;
            frame.end_us = plan.boundary.at;
            const bool promoting = hot && !total.windows;
            auto plan_next = [&](Time timeline) {
                std::function<bool()> storage;
                const bool trace = cut && hooks.commit_trace;
                if (trace) preparation = {};
                const bool following = !windows || windows-total.windows>2;
                if (cut) storage = [&cut,run,&preparation,&ahead,trace,following] {
                    if (!ahead.await_staging(*cut)) return false;
                    if (run.version==UINT64_MAX) return true; // successor check reports overflow
                    auto* times = trace ? &preparation.sync : nullptr;
                    if (trace) preparation.start = now_us();
                    if (!cut->stage_next_intent(run,times,following) || !ahead.await_reservation()) return false;
                    if (trace) preparation.reserving = now_us();
                    const bool ok = cut->reserve_window(run,times);
                    if (trace) preparation.end = now_us();
                    return ok;
                };
                ahead.request(timeline,frame.begin_us,std::move(storage),
                    [&make_domains,&successor,&preparation,run,trace](std::vector<Slice>& parts) -> std::optional<Diagnostic> {
                        if (run.version==UINT64_MAX) return Diagnostic{Error::Overflow,{},"stream version"};
                        auto next = run;
                        ++next.version;
                        std::vector<CpuDomain> domains;
                        if (auto d = make_domains(parts,domains)) return d;
                        successor = std::make_unique<detail::StreamMaster>();
                        if (!successor->prepare(next,std::move(domains)))
                            return Diagnostic{Error::PlanMismatch,{},"invalid successor domains"};
                        if (trace) preparation.prepared = now_us();
                        return {};
                    },std::move(previous));
            };
            if (!master) {
                std::vector<CpuDomain> domains;
                if (auto d = make_domains(slices,domains)) return *d;
                master = std::make_unique<detail::StreamMaster>();
                if (!master->prepare(run,std::move(domains)))
                    return Diagnostic{Error::PlanMismatch,{},"invalid first domains"};
            }
            if (more && !cut) plan_next(origin);
            // A fresh primary does not yet know the first activation. For
            // an explicit staging offset, use the guard's fixed timeline
            // instead of silently issuing both writes before registration.
            const bool timed_first = cut && more && !origin &&
                                     (layout.checkpoint_stage_us || !layout.checkpoint_stage_cycle_us.empty() ||
                                      layout.checkpoint_reserve_us);
            const bool recovering = cut && start && !total.windows;
            if (recovering && origin+start<=now_us())
                return Diagnostic{Error::InvalidBoundary,{},"stream recovery boundary elapsed"};
            if (cut && !recovering && !overlap) {
                if (!StreamIntent{*cut,run,handoff}.publish())
                    return Diagnostic{Error::WorkerUnavailable,{},"stream intent not durable"};
                if (more && !timed_first) plan_next(origin);
            }
            std::optional<Diagnostic> refused;
            ipc::Packet preview;
            ActivationGuard arm;
            if (recovering || timed_first || overlap || preview_needed) arm = [&](Time at) {
                auto reject = [&](Error code,const char* detail) {
                    refused = Diagnostic{code,{},detail};
                    return ActivationDecision::Deny;
                };
                if (handoff) handoff->ready = now_us();
                // The rolling preview only reads immutable identity and our
                // private boundary. Encode it while the planner syncs the
                // marker. Keep every callback and send behind the join.
                if (overlap && preview_needed)
                    preview = cut->preview(run,at-frame.begin_us,boundary,expires);
                if (overlap && !ahead.await_intent())
                    return reject(Error::WorkerUnavailable,"stream intent not durable");
                if (overlap) handoff_times.joined = now_us();
                if (promoting) {
                    auto* trace = hooks.takeover_trace;
                    if (trace) trace->prepared = now_us();
                    const auto notice = hooks.commit_notices
                        ? direct_notice(*hot,*hooks.commit_notices,at,timeout) : CommitNotice::Absent;
                    // Even a failed barrier must not bypass the supervisor's
                    // release check. A missing hint leaves the normal sync intact.
                    bool accepted;
                    if (notice==CommitNotice::Valid && layout.standby_sync_during_release) {
                        accepted = ahead.sync_during_release(*hot,trace);
                    } else {
                        const bool synced = notice==CommitNotice::Absent ||
                            (notice==CommitNotice::Valid && cut->presync_directory(trace));
                        accepted = hot->await_release() && synced;
                    }
                    if (!accepted)
                        return reject(Error::InvalidBoundary,"standby release or directory sync denied");
                    if (hooks.commit_notices) {
                        // Once the prior group is gone there can be no new
                        // sender. Reject extra packets already in the queue.
                        ipc::Packet extra;
                        const auto status = hooks.commit_notices->receive_packet(hot->primary,extra,0ms);
                        if (status!=ipc::Status::Lost && status!=ipc::Status::Timeout)
                            return reject(Error::InvalidBoundary,"unexpected standby commit notice");
                    }
                    const auto released = now_us();
                    if (trace) trace->released = released;
                    if (released>=at || !cut->promote(hooks,dag,layout,run,plan.rings,exchange))
                        return reject(Error::InvalidBoundary,"standby release or checkpoint rejected");
                    if (trace) trace->verified = now_us();
                    if (!cut->distribute(frame,links,run,timeout,trace))
                        return reject(Error::CallbackFailed,"standby operator restore rejected");
                    const auto restored = now_us();
                    if (trace) trace->restored = restored;
                    if (restored>=at) return reject(Error::InvalidBoundary,"standby boundary elapsed");
                    detail::SyncTimes times;
                    if (!cut->begin(run,trace ? &times : nullptr))
                        return reject(Error::WorkerUnavailable,"standby intent not durable");
                    if (trace) {
                        trace->durable = now_us();
                        const auto& d = times.directory_span;
                        trace->intent = {times.file_span.begin,times.file_span.end,times.closing,
                                         times.renaming,times.renamed,d.begin,d.end,
                                         {d.cpu_ns,d.voluntary,d.involuntary}};
                    }
                } else if (recovering) {
                    // Cold preparation may itself exhaust the original window.
                    // Keep the committed image intact until the Ready barrier.
                    if (now_us()>=at) return reject(Error::InvalidBoundary,"recovery boundary elapsed");
                    if (!cut->begin(run))
                        return reject(Error::WorkerUnavailable,"recovery intent not durable");
                }
                if (preview_needed) {
                    if (!overlap) preview = cut->preview(run,at-frame.begin_us,boundary,expires);
                    if (preview.empty()) return reject(Error::Capacity,"standby preview too large");
                    if (hooks.offer) hooks.offer(run,preview);
                    else if (hooks.coverage->slots[total.windows%2].channel.send_packet(preview)!=ipc::Status::Ok)
                        return reject(Error::WorkerUnavailable,"standby preview delivery failed");
                }
                if (timed_first) plan_next(at);
                else if ((recovering || overlap) && more) plan_next(origin);
                if (hooks.commit_trace) hooks.commit_trace->grant_slack_us = at-now_us();
                if (promoting && hooks.takeover_trace) hooks.takeover_trace->guard_ready = now_us();
                return recovering ? ActivationDecision::Recover : ActivationDecision::Continue;
            };
            if (openings.data()) frame.transition.supervising = now_us();
            frame.runtime = master->start(run,frame.begin_us,origin,timeout,lead,arm,
                                          more ? layout.stream_stop_poll_us : 0,openings.data()!=nullptr,
                                          total.windows ? layout.stream_ready_poll_us : 0,
                                          total.windows && loads.data() ? detail::LoadNotices{loads.data(),links.size()}
                                                                        : detail::LoadNotices{},
                                          total.windows ? detail::RegisterPolling{layout.stream_register_poll_us,
                                                                                  layout.register_poll_after_first}
                                                        : detail::RegisterPolling{},
                                          queue ? &*queue : nullptr);
            if (openings.data()) frame.transition.supervised = now_us();
            if (promoting && hooks.takeover_trace) {
                auto& trace = *hooks.takeover_trace;
                trace.first_check = frame.runtime.first_recovery_check_us;
                trace.domain_count = frame.runtime.domains.size();
                for (const auto& [domain,report] : frame.runtime.domains)
                    trace.domain_checks.at(domain-1) = report.recovery_check_us;
            }
            if (refused) return *refused;
            if (frame.runtime.fault==SupervisionFault::ActivationElapsed)
                return Diagnostic{Error::InvalidBoundary,std::to_string(frame.runtime.failed_domain),
                                  "recovery activation elapsed"};
            if (frame.runtime.status!=ipc::Status::Ok)
                return Diagnostic{Error::WorkerUnavailable,std::to_string(frame.runtime.failed_domain),
                                  "stream supervision failed at window "+std::to_string(base+total.windows)};
            if (!origin) origin = frame.runtime.activation;
            frame.handoffs.clear();
            for (const auto& item : frame.runtime.domains) {
                const auto& d = item.second;
                if (!d.drained || !d.stopped)
                    return Diagnostic{Error::Invariant,{},"stream drain not confirmed"};
                if (openings.data()) {
                    auto& sample = frame.openings[item.first];
                    sample = openings.data()[item.first-1].sample;
                    sample.preparation.sending = sending[item.first-1];
                }
                total.tasks += d.records.size();
                if (handoffs.data()) {
                    // Workers index cells by (planned time, task id), even
                    // when the dispatcher breaks ties by start deadline.
                    std::vector<std::pair<Time,std::string_view>> order;
                    order.reserve(offsets.at(item.first)-offsets.at(item.first-1));
                    for (const auto& [id,p] : d.records)
                        if (hooks.audit_dispatch || p.planned==frame.begin_us)
                            order.emplace_back(p.planned,id);
                    std::sort(order.begin(),order.end());
                    auto cell = offsets.at(item.first-1);
                    if (order.size()>offsets.at(item.first)-cell)
                        return Diagnostic{Error::Invariant,{},"too many handoffs"};
                    for (const auto& entry : order)
                        frame.handoffs.emplace(std::string(entry.second),handoffs.data()[cell++]);
                }
                for (const auto& p : d.records) {
                    const bool missing = plan.bindings && p.second.issue==Error::MissingInput;
                    if (missing!=(!p.second.missing_port.empty()))
                        return Diagnostic{Error::Invariant,p.first,"missing port audit mismatch"};
                    const bool success = p.second.outcome==CpuOutcome::Completed;
                    total.completed += success;
                    const auto path = p.first.substr(0,p.first.rfind('/'));
                    if (plan.rings.count(path)) {
                        const auto at = exchange.published(p.first);
                        if (bool(at)!=success || (at && *at<*p.second.finished))
                            return Diagnostic{Error::Invariant,p.first,"unmatched stream publication"};
                    }
                }
                for (const auto& event : d.timing) total.events += event.second.size();
            }
            for (auto& input : frame.remote_inputs) {
                input.published = exchange.published(input.producer);
                if (hooks.audit_publications) input.trace = exchange.trace(input.producer);
                if (hooks.audit_receipts) input.receipt = exchange.queued(input.producer);
            }
            ++total.windows;
            if (cut) {
                auto* trace = hooks.commit_trace;
                auto reject = [&](CutFailure reason,const char* message) {
                    if (trace) {
                        trace->failure = reason;
                        trace->version = run.version;
                        // Keep per-task diagnostic work off successful commits.
                        for (const auto& [id,d] : frame.runtime.domains) {
                            for (const auto& [task,record] : d.records) {
                                trace->incomplete += record.outcome!=CpuOutcome::Completed;
                                trace->missing_inputs += record.issue==Error::MissingInput;
                                if (record.issue!=Error::MissedSlot) continue;
                                ++trace->missed_slots;
                                auto& first = trace->first_missed_offset_us;
                                const auto offset = record.planned-frame.begin_us;
                                if (!first || offset<*first) first = offset;
                            }
                            for (const auto& [task,events] : d.timing) {
                                trace->events += events.size();
                                for (const auto& event : events)
                                    ++trace->by_limit.at(static_cast<std::size_t>(event.constraint));
                            }
                        }
                    }
                    // The planner still reads frame.names and frame.children.
                    // Move only the drained report, never the shared membership.
                    Diagnostic issue{Error::CallbackFailed,{},message};
                    if (reason==CutFailure::Timing) {
                        describe_rejection(issue,frame,base+total.windows-1,run,handoff_times);
                        if (hooks.rejected_timing) hooks.rejected_timing->emplace(std::move(frame.runtime));
                    }
                    return issue;
                };
                if (!total.timing_pass())
                    return reject(CutFailure::Timing,"stream timing failed before cut");
                if (hooks.coverage && !covered(*hooks.coverage,total.windows-1,run,preview))
                    return reject(CutFailure::Coverage,"standby coverage lost before cut");
                if (more) {
                    if (trace) trace->stage_requested = now_us();
                    if (!ahead.finish_plan())
                        return reject(CutFailure::Staging,"stream cut staging failed");
                    if (trace) {
                        trace->successor_prepared = preparation.prepared;
                        trace->stage_started = preparation.start;
                        trace->stage_reserving = preparation.reserving;
                        trace->stage_finished = preparation.end;
                        trace->stage_intent_sync_us = duration_cast<microseconds>(preparation.sync.intent).count();
                        trace->stage_window_sync_us = duration_cast<microseconds>(preparation.sync.window).count();
                        if (preparation.sync.following)
                            trace->following_sync_us = duration_cast<microseconds>(*preparation.sync.following).count();
                        trace->reused_intent = preparation.sync.reused;
                    }
                }
                // A finite last window can have an asynchronous intent
                // but no planning request. Its guard already joined the
                // publication, so no further jobs can reach this thread.
                if (layout.checkpoint_planner_per_window) {
                    if (!more) ahead.stop();
                    if (!ahead.joined())
                        return reject(CutFailure::Staging,"window planner still joinable before collection");
                    if (trace) trace->planner_exit = std::exchange(planner_exit,{});
                }
                // The planner has already staged the successor. A hint
                // carries no job and cannot publish on a rejected save,
                // failed observer or stop. Only take() installs the intent.
                const bool hint = more && layout.intent_poll_us && (hooks.coverage || hooks.offer);
                auto wake_planner = [&] { ahead.anticipate_intent(origin,frame.end_us,trace!=nullptr); };
                if (hint && layout.hint_before_collect) wake_planner();
                detail::DurableFile::SealHint before_seal;
                if (hint && layout.hint_before_seal) before_seal = std::ref(wake_planner);
                // Keep a single completed cut for the next rejection. Never
                // expose a partially written image as a successful sample.
                std::optional<CommitTrace> timing;
                auto* measured = trace;
                if (hooks.audit_dispatch && !measured) measured = &timing.emplace();
                handoff_times.collecting = now_us();
                if (!cut->commit(frame,links,run,origin,boundary,expires,exchange,timeout,measured,before_seal))
                    return reject(measured && measured->saving ? CutFailure::Save : CutFailure::Collection,
                                  "stream cut incomplete, recovery blocked");
                handoff_times.committed = now_us();
                if (hooks.audit_dispatch) {
                    frame.checkpoint_timing = DeploymentReport::CheckpointTiming{
                        measured->saving-measured->collecting,measured->durable-measured->saving,
                        measured->file_sync_us,measured->directory_sync_us,measured->seal_sync_us};
                    handoff_times.previous = frame.checkpoint_timing;
                }
                // A best-effort hint can only advance a directory barrier.
                // If absent, the standby syncs as usual after promotion.
                if (hooks.coverage && layout.standby_presync)
                    hooks.coverage->slots[(total.windows-1)%2].channel.send_packet(committed(run));
                else if (hooks.commit_notices && hooks.offer)
                    hooks.commit_notices->send_packet(committed(run));
                if (hint && !layout.hint_before_collect && !layout.hint_before_seal) wake_planner();
                // Observation only. Release the planner lock before user code.
                if (trace && hooks.sample_hint_version==run.version) ahead.sample_hint(*trace);
                // Stopped may arrive before send returns. Only after all
                // checkpoint replies are authenticated is this sample stable.
                if (stops.data() && hooks.sample_stop_version==run.version)
                    for (auto& [id,domain] : frame.runtime.domains)
                        domain.worker_stop = stops.data()[id-1];
            }
            if (openings.data()) frame.transition.retiring = now_us();
            if (hooks.retired && !hooks.retired(base+total.windows-1,frame))
                return Diagnostic{Error::CallbackFailed,{},"stream observer failed"};
            if (more) {
                if (openings.data()) frame.transition.previous_retired = now_us();
                previous = std::make_unique<RetiredFrame>();
                previous->report = std::move(frame.runtime);
                previous->inputs = std::move(frame.remote_inputs);
                previous->origins = std::move(frame.end_to_end_origins);
                previous->master = std::move(master);
            }
        }
        for (auto& link : links)
            if (link.send_packet({0})!=ipc::Status::Ok)
                return Diagnostic{Error::WorkerUnavailable,{},"stream stop failed"};
        if (!children.finish(timeout)) return Diagnostic{Error::WorkerUnavailable,{},"unclean stream exit"};
        return total;
    } catch (const std::exception& e) {
        return Diagnostic{Error::WorkerUnavailable,{},e.what()};
    } catch (...) {
        return Diagnostic{Error::CallbackFailed,{},"stream hook failed"};
    }
}

static Result<StreamReport> run_stream(const Dag& dag,const OperatorRegistry& registry,
                                       const ProcessLayout& layout,RunId run,Time windows,
                                       const PayloadCodec& codec,StreamHooks hooks,milliseconds timeout,
                                       std::optional<detail::StreamCut>& cut) {
    MasterPlacement guard;
    auto result = run_stream_with_placement(guard,dag,registry,layout,run,windows,codec,
                                            std::move(hooks),timeout,cut);
    if (!guard.restore())
        return Diagnostic{Error::WorkerUnavailable,{},"failed to restore stream launcher affinity"};
    return result;
}

Result<StreamReport> deploy_stream(const Dag& dag,const OperatorRegistry& registry,
                                   const ProcessLayout& layout,RunId run,Time windows,
                                   const PayloadCodec& codec,StreamHooks hooks,milliseconds timeout) {
    std::optional<detail::StreamCut> cut;
    return run_stream(dag,registry,layout,run,windows,codec,std::move(hooks),timeout,cut);
}

Result<StreamReport> follow_stream(const Dag& dag,const OperatorRegistry& registry,
                                   const ProcessLayout& layout,StreamFollower source,Time windows,
                                   const PayloadCodec& codec,StreamHooks hooks,milliseconds timeout) {
    if (hooks.rejected_timing) hooks.rejected_timing->reset();
    if (!source.first.valid() || source.first.epoch==UINT64_MAX || source.primary<=0 ||
        source.primary==getpid() || source.offers.fd()<0 || !source.confirm_loss ||
        !hooks.checkpoint || !hooks.checkpoint->resume || hooks.standby || hooks.coverage || windows<0 ||
        timeout<=lead || timeout.count()>INT_MAX ||
        (source.alternating && dag.window_us>=duration_cast<microseconds>(timeout-lead).count()/2))
        return Diagnostic{Error::InvalidProgram,{},"invalid standby source"};
    auto prior = source.first;
    ipc::Packet packet;
    auto receive = [&] { return source.offers.receive_packet(source.primary,packet,timeout); };
    if (receive()!=ipc::Status::Ok)
        return Diagnostic{Error::WorkerUnavailable,{},"initial preview unavailable"};
    for (;;) {
        // Each preparation uses a fresh pool and channel identities. Do not
        // reuse a cancelled group's identifiers, even in the same epoch.
        std::uint64_t ids[2];
        if (getrandom(ids,sizeof(ids),0)!=sizeof(ids))
            return Diagnostic{Error::WorkerUnavailable,{},"standby identity unavailable"};
        const RunId run{ids[0],ids[1],prior.epoch+1,1};
        std::optional<detail::StreamCut> cut;
        bool superseded = false;
        hooks.standby = StreamStandby{prior,std::move(packet),[&] {
            if (source.ready) source.ready(prior);
            if (source.alternating &&
                source.offers.send_packet(hooks.standby->preview)!=ipc::Status::Ok) return false;
            const auto deadline = steady_clock::now()+timeout;
            auto status = receive();
            bool synced = true;
            if (source.alternating && layout.standby_presync &&
                status==ipc::Status::Ok && packet==committed(prior)) {
                // Still wait for withdrawal or confirmed loss, even on I/O
                // failure. A hint never grants the lease or restarts the timer.
                synced = cut->presync_directory(hooks.takeover_trace);
                const auto left = ceil<milliseconds>(deadline-steady_clock::now());
                if (left<=0ms) return false;
                status = source.offers.receive_packet(source.primary,packet,left);
            }
            if (status==ipc::Status::Ok) {
                if (source.alternating && packet!=withdraw(prior)) return false;
                if (source.retired) source.retired(prior);
                superseded = true;
                return false;
            }
            return status==ipc::Status::Lost && source.confirm_loss(prior) && synced;
        }};
        auto result = run_stream(dag,registry,layout,run,windows,codec,hooks,timeout,cut);
        cut.reset();
        if (!superseded) return result;
        // The previous preparation was cancelled at Ready, before lease
        // acquisition. All its threads and children have now been reaped.
        auto* d = std::get_if<Diagnostic>(&result);
        const auto step = source.alternating ? 2u : 1u;
        if (!d || d->code!=Error::InvalidBoundary || prior.version>UINT64_MAX-step)
            return Diagnostic{Error::InvalidBoundary,{},"standby rollover failed"};
        prior.version += step;
        if (source.alternating && receive()!=ipc::Status::Ok)
            return Diagnostic{Error::WorkerUnavailable,{},"next paired preview unavailable"};
    }
}
}  // namespace andormu::edge
