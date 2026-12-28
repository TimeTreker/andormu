#include "andormu/edge/deployment.hpp"
#include "check.hpp"

#include <cerrno>
#include <sstream>
#include <sched.h>
#include <sys/wait.h>
#include <unistd.h>

using namespace andormu::edge;
using namespace std::chrono_literals;
namespace {
const Dag dag{{"bench@1",{
    {"sensor","io",100000,0,50000,90000,"Reading",SourceClock{1,1},{}},
    {"tick","cpu",100000,0,50000,90000,"Reading",SourceClock{1,1},{}}}},
    {{"sensor","read"},{"tick","read"}},100000};
auto parse(std::string groups) {
    std::istringstream file("apiVersion: andormu.edge/v1\nkind: Processes\nname: bench\n"
                            "revision: 1\nspec:\n  processes: "+groups);
    return load_processes(dag,file);
}
enum class Fault { None, Startup, Exit, Hang };
class Sensor final : public StatefulOperator {
    Fault fault;
    int fd;
    int expected_cpu;
public:
    Sensor(Fault f,int dest,int cpu) : fault(f),fd(dest),expected_cpu(cpu) {}
    bool start() override { return fault!=Fault::Startup; }
    std::any process(const CpuCall&) override {
        if (expected_cpu>=0) {
            cpu_set_t observed{};
            CHECK(!sched_getaffinity(0,sizeof(observed),&observed));
            CHECK(CPU_COUNT(&observed)==1 && CPU_ISSET(expected_cpu,&observed));
        }
        if (write(fd,"x",1)!=1) _exit(2);
        if (fault==Fault::Exit) _exit(3);
        if (fault==Fault::Hang) for (;;) pause();
        return 1;
    }
};

void launch(Fault fault) {
    int fds[2];
    CHECK(pipe(fds)==0);
    cpu_set_t inherited{};
    CHECK(!sched_getaffinity(0,sizeof(inherited),&inherited));
    const int cpu = fault==Fault::None ? sched_getcpu() : -1;
    OperatorRegistry r;
    CHECK(!r.add("read",{{},"Reading"},[&](const PeriodicTask& t) {
        return std::make_unique<Sensor>(t.path=="sensor"?fault:Fault::None,fds[1],t.path=="sensor"?cpu:-1);
    }));
    auto layout = std::get<ProcessLayout>(parse("{sensors: [io], clock: [cpu]}"));
    if (fault==Fault::None) {
        CHECK(cpu>=0);
        for (int i=0;i<CPU_SETSIZE;++i) if (!CPU_ISSET(i,&inherited)) {
            layout.process_cpus["sensors"] = {i};
            auto unavailable = deploy(dag,r,layout,{9,2,1,1},2,500ms);
            CHECK(std::get<Diagnostic>(unavailable).code==Error::WorkerUnavailable);
            break;
        }
        layout.process_cpus["sensors"] = {cpu};
    }
    auto result = deploy(dag,r,layout,{10+static_cast<unsigned>(fault),2,1,1},2,500ms);
    auto& report = std::get<DeploymentReport>(result);
    cpu_set_t after{};
    CHECK(!sched_getaffinity(0,sizeof(after),&after) && CPU_EQUAL(&inherited,&after));
    close(fds[1]);
    char buf[8];
    auto n = read(fds[0],buf,sizeof(buf));
    close(fds[0]);
    CHECK(report.children.size()==2 && report.children.at(1)!=report.children.at(2));
    for (const auto& item : report.children)
        CHECK(waitpid(item.second,nullptr,WNOHANG)==-1 && errno==ECHILD);
    auto& rt = report.runtime;
    const auto& s = report.launch;
    CHECK(s.entered>0 && s.entered<=s.expanding && s.expanding<=s.expanded);
    CHECK(s.expanded<=s.planned && s.planned<=s.partitioned);
    CHECK(s.partitioned<=s.spawning && s.spawning<=s.spawned);
    if (rt.activation) CHECK(s.spawned<=s.ready && s.ready+50000==rt.activation);
    else CHECK(!s.ready);
    if (fault==Fault::None) {
        CHECK(n==4 && report.clean_exit && rt.status==ipc::Status::Ok);
        CHECK(rt.activation>0 && rt.domains.size()==2);
        for (const auto& item : rt.domains) {
            const auto& d = item.second;
            CHECK(d.ready && d.drained && d.stopped && d.records.size()==2);
            for (const auto& record : d.records)
                CHECK(record.second.outcome==CpuOutcome::Completed);
        }
    } else {
        CHECK(!report.clean_exit && rt.status!=ipc::Status::Ok);
        if (fault==Fault::Startup) CHECK(!n && rt.activation==0);
        else CHECK(n>0 && rt.activation>0);
    }
}
}  // namespace

int main() {
    const std::string one = "{x: [io,cpu]}";
    const auto rewrite = one+"\n  checkpoint_reserve_bytes: 4096\n  checkpoint_io: sealed_4k\n  standby_intent: ";
    CHECK(std::get<ProcessLayout>(parse(rewrite+"rewrite_4k")).standby_rewrite_4k);
    CHECK(!std::get<ProcessLayout>(parse(rewrite+"replace")).standby_rewrite_4k);
    for (auto bad : {rewrite+"unrecognized",one+"\n  standby_intent: rewrite_4k",
                     rewrite+"rewrite_4k\n  standby_directory_sync: on_commit\n  standby_image_sync: on_commit"})
        CHECK(std::holds_alternative<Diagnostic>(parse(bad)));
    const auto process_masks = one+"\n  process_cpus: ";
    CHECK(std::get<ProcessLayout>(parse(process_masks+"{x: [1,2]}")).process_cpus.at("x").size()==2);
    for (auto bad : {"{}", "{other: [1]}", "{x: []}", "{x: [1,1]}", "{x: [1], x: [2]}",
                     "{x: [-1]}", "{x: [1024]}", "{x: [1]}\n  stream_master_cpu: 3",
                     "{x: [1]}\n  stream_lane_cpus: {io: [2]}", "{x: [1]}\n  restore_wait_cpus: {x: 2}"})
        CHECK(std::holds_alternative<Diagnostic>(parse(process_masks+bad)));
    CHECK(std::get<ProcessLayout>(parse(one)).finite_activation_lead_ms==50);
    const auto key = one+"\n  finite_activation_lead_ms: ";
    CHECK(std::get<ProcessLayout>(parse(key+"1")).finite_activation_lead_ms==1);
    CHECK(std::get<ProcessLayout>(parse(key+"50")).finite_activation_lead_ms==50);
    for (auto bad : {"0","-1","51","0.5","3\n  finite_activation_lead_ms: 3"})
        CHECK(std::holds_alternative<Diagnostic>(parse(key+bad)));
    auto configured = parse("{x: [io,cpu]}\n  planner_delay_us: 5000\n  checkpoint_stage_us: 80000");
    CHECK(std::get<ProcessLayout>(configured).checkpoint_stage_us==80000);
    CHECK(!std::get<ProcessLayout>(configured).checkpoint_reserve_us);
    const std::string cycle = "{x: [io,cpu]}\n  planner_delay_us: 5000\n  handoff_advance_us: 5000\n  checkpoint_stage_cycle_us: ";
    auto varying = parse(cycle+"[5000, 60000, 5000]\n  checkpoint_reserve_us: 70000");
    CHECK(std::get<ProcessLayout>(varying).checkpoint_stage_cycle_us==std::vector<Time>({5000,60000,5000}));
    for (auto invalid : {"null","[]","6000","[5000, null]","[5000, 1.0]","[5000, [5100]]","[5000, -1]",
                         "[5000, 4999]","[5000, 95000]","[5000, 9223372036854775808]",
                         "[6000]\n  checkpoint_stage_us: 0","[5000, 9000]\n  checkpoint_reserve_us: 9000"})
        CHECK(std::holds_alternative<Diagnostic>(parse(cycle+invalid)));
    CHECK(std::holds_alternative<Diagnostic>(parse("{x: [io,cpu]}\n  checkpoint_stage_cycle_us: [0]")));
    auto split = parse("{x: [io,cpu]}\n  checkpoint_stage_us: 32500\n  checkpoint_reserve_us: 64500");
    CHECK(std::get<ProcessLayout>(split).checkpoint_reserve_us==64500);
    CHECK(std::get<ProcessLayout>(parse("{x: [io,cpu]}\n  checkpoint_reserve_us: 1")).checkpoint_reserve_us==1);
    CHECK(!std::get<ProcessLayout>(parse("{x: [io,cpu]}\n  checkpoint_reserve_us: 0")).checkpoint_reserve_us);
    for (auto invalid : {"-1","32499","32500","95000","100000","x","[]","null"}) {
        auto layout = parse(std::string("{x: [io,cpu]}\n  checkpoint_stage_us: 32500\n")+
                            "  handoff_advance_us: 5000\n  checkpoint_reserve_us: "+invalid);
        CHECK(std::holds_alternative<Diagnostic>(layout));
    }
    CHECK(std::holds_alternative<Diagnostic>(
        parse("{x: [io,cpu]}\n  planner_delay_us: 5000\n  checkpoint_reserve_us: 5000")));
    auto persistent = parse("{x: [io,cpu]}\n  checkpoint_planner: persistent");
    CHECK(!std::get<ProcessLayout>(persistent).checkpoint_planner_per_window);
    CHECK(!std::get<ProcessLayout>(persistent).checkpoint_worker_planner_per_window);
    const std::string worker_plan = "{x: [io,cpu]}\n  checkpoint_worker_planner: ";
    CHECK(!std::get<ProcessLayout>(parse(worker_plan+"persistent")).checkpoint_worker_planner_per_window);
    CHECK(std::get<ProcessLayout>(parse(worker_plan+"per_window")).checkpoint_worker_planner_per_window);
    for (auto bad : {"yes","null","[]","per_window\n  checkpoint_worker_planner: per_window",
                     "per_window\n  stream_master_cpu: 1","per_window\n  stream_master_cpus: [0,1]"})
        CHECK(std::holds_alternative<Diagnostic>(parse(worker_plan+bad)));
    const std::string lanes = "{x: [io,cpu]}\n  checkpoint_lanes: ";
    CHECK(!std::get<ProcessLayout>(persistent).checkpoint_lanes_per_window);
    CHECK(!std::get<ProcessLayout>(parse(lanes+"persistent")).checkpoint_lanes_per_window);
    CHECK(std::get<ProcessLayout>(parse(lanes+"per_window")).checkpoint_lanes_per_window);
    for (auto invalid : {"other","[]","null","1","per_window\n  checkpoint_lanes: persistent",
                         "per_window\n  stream_master_cpu: 1","per_window\n  stream_master_cpus: [0,1]",
                         "per_window\n  stream_start_on_dispatch: [x]","per_window\n  stream_notify_after_ready: [x]"})
        CHECK(std::holds_alternative<Diagnostic>(parse(lanes+invalid)));
    auto retiring = parse("{x: [io,cpu]}\n  checkpoint_planner: per_window");
    CHECK(std::get<ProcessLayout>(retiring).checkpoint_planner_per_window);
    for (auto invalid : {"other","[]","true","null"})
        CHECK(std::holds_alternative<Diagnostic>(
            parse(std::string("{x: [io,cpu]}\n  checkpoint_planner: ")+invalid)));
    const std::string pair = "{x: [io,cpu]}\n  stream_wake_pair: ";
    CHECK(std::get<ProcessLayout>(parse(pair+"[cpu,io]")).stream_wake_pair==
          std::vector<std::string>({"cpu","io"}));
    const std::string paired = pair+"[io,cpu]\n  stream_wake_pair_mode: ";
    CHECK(!std::get<ProcessLayout>(parse(pair+"[cpu,io]")).deferred_pair);
    CHECK(!std::get<ProcessLayout>(parse(paired+"shared")).deferred_pair);
    CHECK(std::get<ProcessLayout>(parse(paired+"deferred")).deferred_pair);
    auto timers = std::get<ProcessLayout>(parse(paired+"timer\n  stream_receipt_lane: io"));
    CHECK(timers.timed_pair && !timers.deferred_pair);
    CHECK(!std::get<ProcessLayout>(parse(paired+"shared")).timed_pair);
    for (auto mode : {"timer","unlocked"})
        CHECK(std::holds_alternative<Diagnostic>(
            parse(paired+"timer\n  stream_receipt_lane: cpu\n  stream_receipt_wake: "+mode)));
    for (auto bad : {"other","null","false","[shared]","deferred\n  stream_receipt_lane: io\n  stream_receipt_wake: timer"})
        CHECK(std::holds_alternative<Diagnostic>(parse(paired+bad)));
    for (auto mode : {"shared","deferred","timer"})
        CHECK(std::holds_alternative<Diagnostic>(
            parse(std::string("{x: [io,cpu]}\n  stream_wake_pair_mode: ")+mode)));
    for (auto invalid : {"[]","[io,io]","[io,missing]","[io]","[cpu,io,cpu]","null","cpu"})
        CHECK(std::holds_alternative<Diagnostic>(parse(pair+invalid)));
    CHECK(std::holds_alternative<Diagnostic>(
        parse("{x: [io], y: [cpu]}\n  stream_wake_pair: [io,cpu]")));
    const std::string multi = "{x: [io], y: [cpu]}\n  stream_receipt_lanes: ";
    auto many = std::get<ProcessLayout>(parse(multi+"[io,cpu]\n  stream_receipt_wake: timer"));
    CHECK(many.receipt_lanes()==std::set<std::string>({"cpu","io"}));
    for (auto value : {"[]","null","io","[missing]","[io,io]","[cpu]\n  stream_receipt_lane: io",
                       "[io,cpu]\n  stream_receipt_wake: timer\n  stream_peer_timer_lane: cpu"})
        CHECK(std::holds_alternative<Diagnostic>(parse(multi+value)));
    CHECK(std::holds_alternative<Diagnostic>(parse("{x: [io,cpu]}\n  stream_receipt_lanes: [io,cpu]")));
    CHECK(std::get<ProcessLayout>(parse(
        "{x: [io,cpu]}\n  stream_receipt_lanes: [io]\n  stream_receipt_wake: timer\n  stream_peer_timer_lane: cpu"
    )).stream_peer_timer_lane=="cpu");
    const std::string preferred = "{x: [io,cpu]}\n  stream_receipt_lane: ";
    auto priority = std::get<ProcessLayout>(parse(preferred+"io\n  receipt_poll_us: 1000"));
    CHECK(priority.stream_receipt_lane=="io" && priority.receipt_poll_us==1000);
    CHECK(priority.receipt_wake==ReceiptWake::Locked && !priority.poll_after_claim);
    const auto peers = preferred+"io\n  peer_mailbox_release: ";
    CHECK(!priority.release_source_peers);
    CHECK(std::get<ProcessLayout>(parse(peers+"after_scheduler")).release_source_peers);
    CHECK(!std::get<ProcessLayout>(parse(peers+"immediate")).release_source_peers);
    for (auto bad : {"after_scheduler_if_timed","after_scheduler_if_signaled","true","null","[]"})
        CHECK(std::holds_alternative<Diagnostic>(parse(peers+bad)));
    CHECK(std::holds_alternative<Diagnostic>(parse("{x: [io,cpu]}\n  peer_mailbox_release: after_scheduler")));
    const auto release = preferred+"io\n  receipt_mailbox_release: ";
    CHECK(!std::get<ProcessLayout>(parse(release+"immediate")).release_mailbox_after_scheduler);
    CHECK(std::get<ProcessLayout>(parse(release+"after_scheduler")).release_mailbox_after_scheduler);
    const auto matched = release+"after_scheduler_if_timed";
    const auto conditional = std::get<ProcessLayout>(parse(matched+"\n  stream_receipt_wake: timer"));
    CHECK(conditional.release_mailbox_after_scheduler && conditional.release_only_on_timer &&
          !conditional.release_only_on_signal);
    const auto fallback = release+"after_scheduler_if_signaled";
    const auto signaled = std::get<ProcessLayout>(parse(fallback+"\n  stream_receipt_wake: timer"));
    CHECK(signaled.release_mailbox_after_scheduler && !signaled.release_only_on_timer &&
          signaled.release_only_on_signal);
    CHECK(std::holds_alternative<Diagnostic>(parse(fallback)));
    CHECK(std::holds_alternative<Diagnostic>(parse(fallback+"\n  stream_receipt_wake: unlocked")));
    CHECK(!std::get<ProcessLayout>(parse(release+"after_scheduler\n  stream_receipt_wake: timer")).release_only_on_timer);
    CHECK(std::holds_alternative<Diagnostic>(parse(matched)));
    CHECK(std::holds_alternative<Diagnostic>(parse(matched+"\n  stream_receipt_wake: unlocked")));
    for (auto mode : {"unknown","[]","false","null","after_scheduler\n  stream_receipt_wake: unlocked"})
        CHECK(std::holds_alternative<Diagnostic>(parse(release+mode)));
    CHECK(std::holds_alternative<Diagnostic>(parse("{x: [io,cpu]}\n  receipt_mailbox_release: after_scheduler")));
    CHECK(std::holds_alternative<Diagnostic>(
        parse(pair+"[io,cpu]\n  stream_receipt_lane: io\n  receipt_mailbox_release: after_scheduler")));
    const auto park = preferred+"io\n  receipt_park_spin_us: ";
    CHECK(std::get<ProcessLayout>(parse(park+"8")).receipt_park_spin_us==8);
    CHECK(!std::get<ProcessLayout>(parse(park+"0")).receipt_park_spin_us);
    for (auto bad : {"-1","1001","0.5","[]","null","8\n  receipt_poll_us: 10"})
        CHECK(std::holds_alternative<Diagnostic>(parse(park+bad)));
    CHECK(std::holds_alternative<Diagnostic>(parse("{x: [io,cpu]}\n  receipt_park_spin_us: 8")));
    const auto spin = preferred+"io\n  receipt_post_spin_us: ";
    CHECK(std::get<ProcessLayout>(parse(spin+"8")).receipt_post_spin_us==8);
    CHECK(!std::get<ProcessLayout>(parse(spin+"0")).receipt_post_spin_us);
    for (auto bad : {"-1","1001","0.5","[]","null"})
        CHECK(std::holds_alternative<Diagnostic>(parse(spin+bad)));
    CHECK(std::holds_alternative<Diagnostic>(parse("{x: [io,cpu]}\n  receipt_post_spin_us: 5")));
    const auto poll_start = preferred+"io\n  receipt_poll_us: 100\n  receipt_poll_start: ";
    CHECK(std::get<ProcessLayout>(parse(poll_start+"claimed")).poll_after_claim);
    CHECK(!std::get<ProcessLayout>(parse(poll_start+"dispatch")).poll_after_claim);
    const auto other = std::get<ProcessLayout>(parse(poll_start+"different_cpu"));
    CHECK(other.poll_after_claim && other.poll_other_cpu);
    CHECK(!std::get<ProcessLayout>(parse(poll_start+"claimed")).poll_other_cpu);
    CHECK(std::holds_alternative<Diagnostic>(parse(preferred+"io\n  receipt_poll_start: different_cpu")));
    for (auto invalid : {"null","ready","false","[claimed]"})
        CHECK(std::holds_alternative<Diagnostic>(parse(poll_start+invalid)));
    CHECK(std::holds_alternative<Diagnostic>(parse(preferred+"io\n  receipt_poll_start: claimed")));
    const std::string wake = preferred+"io\n  stream_receipt_wake: ";
    CHECK(std::get<ProcessLayout>(parse(wake+"locked")).receipt_wake==ReceiptWake::Locked);
    CHECK(std::get<ProcessLayout>(parse(wake+"unlocked")).receipt_wake==ReceiptWake::Unlocked);
    CHECK(std::get<ProcessLayout>(parse(wake+"timer")).receipt_wake==ReceiptWake::Timer);
    CHECK(!std::get<ProcessLayout>(parse(wake+"timer")).receipt_timer_lead_us);
    const std::string peer_timer = "\n  stream_peer_timer_lane: ";
    CHECK(std::get<ProcessLayout>(parse(wake+"timer"+peer_timer+"cpu")).stream_peer_timer_lane=="cpu");
    for (auto bad : {"io","oops","[]","null","cpu\n  peer_mailbox_release: after_scheduler"})
        CHECK(std::holds_alternative<Diagnostic>(parse(wake+"timer"+peer_timer+bad)));
    for (auto mode : {"locked","unlocked"})
        CHECK(std::holds_alternative<Diagnostic>(parse(wake+mode+peer_timer+"cpu")));
    CHECK(std::holds_alternative<Diagnostic>(parse(
        "{a: [io], b: [cpu]}\n  stream_receipt_lane: io\n  stream_receipt_wake: timer"+peer_timer+"cpu")));
    const std::string timer_spin = "timer\n  receipt_timer_spin_us: ";
    CHECK(std::get<ProcessLayout>(parse(wake+timer_spin+"1000")).receipt_timer_spin_us==1000);
    CHECK(!std::get<ProcessLayout>(parse(wake+timer_spin+"0")).receipt_timer_spin_us);
    for (auto bad : {"-1","1001","null","[]","0.1","1000\n  handoff_advance_us: 99000",
                     "20\n  receipt_timer_lead_us: 981", "10\n  receipt_timer_lead_us: 11\n  handoff_advance_us: 99979"})
        CHECK(std::holds_alternative<Diagnostic>(parse(wake+timer_spin+bad)));
    for (auto mode : {"locked","unlocked"})
        CHECK(std::holds_alternative<Diagnostic>(parse(wake+mode+"\n  receipt_timer_spin_us: 1")));
    const auto bounded = std::get<ProcessLayout>(parse(wake+timer_spin+"20\n  receipt_timer_lead_us: 980"));
    CHECK(bounded.receipt_timer_spin_us==20 && bounded.receipt_timer_lead_us==980);
    const std::string lead = "timer\n  receipt_timer_lead_us: ";
    CHECK(std::get<ProcessLayout>(parse(wake+lead+"1000")).receipt_timer_lead_us==1000);
    for (auto bad : {"-1","1001","null","[]","0.1","1000\n  handoff_advance_us: 99000"})
        CHECK(std::holds_alternative<Diagnostic>(parse(wake+lead+bad)));
    for (auto mode : {"locked","unlocked"})
        CHECK(std::holds_alternative<Diagnostic>(parse(wake+mode+"\n  receipt_timer_lead_us: 1")));
    CHECK(std::holds_alternative<Diagnostic>(parse(wake+"timer\n  stream_wake_pair: [cpu,io]")));
    CHECK(std::holds_alternative<Diagnostic>(parse("{x: [io,cpu]}\n  stream_receipt_wake: timer")));
    for (auto bad : {"unknown","null","false","[unlocked]","unlocked\n  stream_wake_pair: [io,cpu]"})
        CHECK(std::holds_alternative<Diagnostic>(parse(wake+bad)));
    CHECK(std::holds_alternative<Diagnostic>(parse("{x: [io,cpu]}\n  stream_receipt_wake: unlocked")));
    CHECK(!std::get<ProcessLayout>(parse(preferred+"io")).receipt_poll_us);
    CHECK(std::holds_alternative<Diagnostic>(parse("{x: [io,cpu]}\n  receipt_poll_us: 10")));
    for (auto bad : {"null","missing","[io]","io\n  receipt_poll_us: -1","io\n  receipt_poll_us: 1001"})
        CHECK(std::holds_alternative<Diagnostic>(parse(preferred+bad)));
    const std::string ranked = "{x: [io,cpu]}\n  stream_order: start_limit\n  stream_tiebreak_lanes: ";
    const auto ordered = std::get<ProcessLayout>(parse(ranked+"[cpu,io]"));
    CHECK(ordered.stream_tiebreak_lanes==std::vector<std::string>({"cpu","io"}));
    CHECK(std::get<ProcessLayout>(parse(ranked+"[io]")).stream_tiebreak_lanes.size()==1);
    for (auto invalid : {"[]","[io,io]","[bad]","[io,cpu,io]","cpu","null","{}"})
        CHECK(std::holds_alternative<Diagnostic>(parse(ranked+invalid)));
    CHECK(std::holds_alternative<Diagnostic>(parse("{x: [io,cpu]}\n  stream_tiebreak_lanes: [cpu]")));
    const std::string preparation = "{x: [io], y: [cpu]}\n  stream_prepare_order: ";
    CHECK(std::get<ProcessLayout>(parse(preparation+"[y,x]")).stream_prepare_order==
          std::vector<std::string>({"y","x"}));
    for (auto bad : {"[]","null","x","[x]","[x,x]","[x,y,x]","[x,z]","[x,[y]]"})
        CHECK(std::holds_alternative<Diagnostic>(parse(preparation+bad)));
    auto interior = parse("{x: [io,cpu]}\n  interior_poll_us: 1000");
    CHECK(std::get<ProcessLayout>(interior).interior_poll_us==1000);
    CHECK(std::get<ProcessLayout>(interior).interior_poll_lanes.empty());
    const std::string scope = "{x: [io,cpu]}\n  interior_poll_us: 80\n  interior_poll_scope: ";
    CHECK(!std::get<ProcessLayout>(interior).interior_poll_single);
    CHECK(!std::get<ProcessLayout>(parse(scope+"all")).interior_poll_single);
    CHECK(std::get<ProcessLayout>(parse(scope+"single")).interior_poll_single);
    for (auto invalid : {"null","[all]","one","false"})
        CHECK(std::holds_alternative<Diagnostic>(parse(scope+invalid)));
    CHECK(std::holds_alternative<Diagnostic>(parse("{x: [io,cpu]}\n  interior_poll_scope: single")));
    const std::string focused = "{x: [io], y: [cpu]}\n  interior_poll_us: 80\n  interior_poll_lanes: ";
    const auto both = std::get<ProcessLayout>(parse(focused+"[io,cpu]"));
    CHECK(both.interior_poll_lanes==std::set<std::string>({"cpu","io"}));
    for (auto invalid : {"[]","[io,io]","[bad]","cpu","null","{}"})
        CHECK(std::holds_alternative<Diagnostic>(parse(focused+invalid)));
    CHECK(std::holds_alternative<Diagnostic>(parse("{x: [io,cpu]}\n  interior_poll_lanes: [cpu]")));
    CHECK(!std::get<ProcessLayout>(parse("{x: [io,cpu]}")).interior_poll_us);
    for (auto invalid : {"-1","1001","x","[]","null"})
        CHECK(std::holds_alternative<Diagnostic>(
            parse(std::string("{x: [io,cpu]}\n  interior_poll_us: ")+invalid)));
    const std::string lane_masks = "{x: [io,cpu]}\n  stream_lane_cpus: ";
    const auto masks = std::get<ProcessLayout>(parse(lane_masks+"{io: [3,0], cpu: [0]}"));
    CHECK(masks.stream_lane_cpus.at("io")==std::set<int>({0,3}));
    CHECK(masks.stream_lane_cpus.at("cpu")==std::set<int>{0});
    for (auto invalid : {"[]","{}","null","{io: []}","{io: null}","{io: 3}","{x: [0]}",
                         "{io: [-1]}","{io: [1024]}","{io: [true]}","{io: [1,1]}",
                         "{io: [1], io: [2]}","{io: [0]}\n  stream_lane_cpus: {cpu: [1]}"})
        CHECK(std::holds_alternative<Diagnostic>(parse(lane_masks+invalid)));
    const std::string master = "{x: [io,cpu]}\n  stream_master_cpu: ";
    CHECK(!std::get<ProcessLayout>(parse("{x: [io,cpu]}")).stream_master_cpu);
    for (int cpu : {0,19})
        CHECK(std::get<ProcessLayout>(parse(master+std::to_string(cpu))).stream_master_cpu==cpu);
    for (auto invalid : {"-1","1024","4294967296","true","[]","null"})
        CHECK(std::holds_alternative<Diagnostic>(parse(master+invalid)));
    const std::string mask = "{x: [io], y: [cpu]}\n  stream_master_cpus: ";
    const auto selected = mask+"[3,0]\n  stream_separate_dispatchers: ";
    const auto partition = std::get<ProcessLayout>(parse(selected+"[y]"));
    CHECK(partition.stream_master_cpus==std::set<int>({0,3}));
    CHECK(partition.stream_separate_dispatchers==std::set<std::string>({"y"}));
    CHECK(std::get<ProcessLayout>(parse(mask+"[3,0]")).stream_separate_dispatchers.empty());
    for (auto invalid : {"[]","null","{}","1","[1,1]","[-1]","[true]","[1024]","[4294967296]",
                         "[1]\n  stream_master_cpu: 0"})
        CHECK(std::holds_alternative<Diagnostic>(parse(mask+invalid)));
    for (auto invalid : {"[]","null","{}","x","[x,x]","[other]"})
        CHECK(std::holds_alternative<Diagnostic>(parse(selected+invalid)));
    CHECK(std::holds_alternative<Diagnostic>(parse(master+"1\n  stream_separate_dispatchers: [x]")));
    const auto sharing = mask+"[3,0]\n  stream_dispatcher_placement: ";
    CHECK(!partition.stream_share_master_cpus);
    CHECK(!std::get<ProcessLayout>(parse(sharing+"separate")).stream_share_master_cpus);
    CHECK(std::get<ProcessLayout>(parse(sharing+"shared")).stream_share_master_cpus);
    for (auto invalid : {"[]","null","auto","shared\n  stream_separate_dispatchers: [x]"})
        CHECK(std::holds_alternative<Diagnostic>(parse(sharing+invalid)));
    CHECK(std::holds_alternative<Diagnostic>(parse(master+"1\n  stream_dispatcher_placement: shared")));
    CHECK(std::holds_alternative<Diagnostic>(parse("{x: [io,cpu]}\n  stream_dispatcher_placement: separate")));
    const std::string waits = "{x: [io,cpu]}\n  restore_wait_cpus: ";
    CHECK(std::get<ProcessLayout>(parse(waits+"{x: 0}")).restore_wait_cpus.at("x")==0);
    for (auto invalid : {"{}","[]","null","{y: 1}","{x: 1, x: 2}","{x: -1}","{x: true}",
                         "{x: 1024}","{x: 4294967296}","{x: [1]}","{x: 0}\n  stream_master_cpu: 1"})
        CHECK(std::holds_alternative<Diagnostic>(parse(waits+invalid)));
    const auto alone = sharing+"master_only";
    CHECK(std::get<ProcessLayout>(parse(alone)).stream_master_only);
    const auto colocated = std::get<ProcessLayout>(parse(sharing+"master_with_planner"));
    CHECK(colocated.stream_master_only && colocated.stream_place_master_planner);
    CHECK(!std::get<ProcessLayout>(parse(alone)).stream_place_master_planner);
    CHECK(std::holds_alternative<Diagnostic>(parse(sharing+"master_with_planner\n  stream_shared_dispatchers: [x]")));
    CHECK(std::holds_alternative<Diagnostic>(
        parse("{x: [io,cpu]}\n  stream_dispatcher_placement: master_with_planner")));
    CHECK(std::get<ProcessLayout>(parse(alone+"\n  checkpoint_lanes: per_window"
                                             "\n  checkpoint_worker_planner: per_window")).stream_master_only);
    for (auto bad : {"stream_shared_dispatchers: [x]","stream_separate_dispatchers: [x]",
                     "stream_exclude_dispatcher_lanes: [cpu]","stream_master_cpu: 0"})
        CHECK(std::holds_alternative<Diagnostic>(parse(alone+"\n  "+bad)));
    CHECK(std::holds_alternative<Diagnostic>(parse("{x: [io,cpu]}\n  stream_dispatcher_placement: master_only")));
    const auto subset = sharing+"shared\n  stream_shared_dispatchers: ";
    CHECK(std::get<ProcessLayout>(parse(sharing+"shared")).stream_shared_dispatchers.empty());
    CHECK(std::get<ProcessLayout>(parse(subset+"[y]")).stream_shared_dispatchers==std::set<std::string>{"y"});
    CHECK(std::get<ProcessLayout>(parse(subset+"[y,x]")).stream_shared_dispatchers==
          std::get<ProcessLayout>(parse(subset+"[x,y]")).stream_shared_dispatchers);
    for (auto invalid : {"x","[]","null","{}","[x,x]","[missing]","[io]","[x]\n  stream_separate_dispatchers: [y]"})
        CHECK(std::holds_alternative<Diagnostic>(parse(subset+invalid)));
    CHECK(std::holds_alternative<Diagnostic>(parse(mask+"[0]\n  stream_shared_dispatchers: [x]")));
    CHECK(std::holds_alternative<Diagnostic>(parse(sharing+"separate\n  stream_shared_dispatchers: [x]")));
    const std::string exclude = "\n  stream_exclude_dispatcher_lanes: ";
    CHECK(std::get<ProcessLayout>(parse(subset+"[y]"+exclude+"[cpu]")).stream_exclude_dispatcher_lanes==
          std::set<std::string>{"cpu"});
    for (auto invalid : {"[]","null","io","[io]","[cpu,cpu]","[bad]","[y]"})
        CHECK(std::holds_alternative<Diagnostic>(parse(subset+"[y]"+exclude+invalid)));
    CHECK(std::holds_alternative<Diagnostic>(parse(sharing+"separate"+exclude+"[io]")));
    CHECK(std::get<ProcessLayout>(parse(sharing+"shared"+exclude+"[io,cpu]")).stream_exclude_dispatcher_lanes.size()==2);
    const std::string first_dispatch = "{x: [io], y: [cpu]}\n  stream_start_on_dispatch: ";
    CHECK(std::get<ProcessLayout>(parse("{x: [io,cpu]}")).stream_start_on_dispatch.empty());
    const auto mixed = first_dispatch+"[x]\n  stream_notify_after_ready: ";
    CHECK(std::get<ProcessLayout>(parse(mixed+"[y]")).stream_start_on_dispatch==std::set<std::string>{"x"});
    CHECK(std::holds_alternative<Diagnostic>(parse(mixed+"[x]")));
    for (auto invalid : {"[]","null","{}","x","[x,x]","[other]"})
        CHECK(std::holds_alternative<Diagnostic>(parse(first_dispatch+invalid)));
    const std::string team_notify = "{x: [io], y: [cpu]}\n  stream_notify_after_ready: ";
    CHECK(std::get<ProcessLayout>(parse("{x: [io,cpu]}")).stream_notify_after_ready.empty());
    CHECK(std::get<ProcessLayout>(parse(team_notify+"[y]")).stream_notify_after_ready==std::set<std::string>{"y"});
    for (auto invalid : {"[]","null","{}","x","[x,x]","[other]"})
        CHECK(std::holds_alternative<Diagnostic>(parse(team_notify+invalid)));
    const std::string register_poll = "{x: [io,cpu]}\n  stream_register_poll_us: ";
    CHECK(!std::get<ProcessLayout>(parse("{x: [io,cpu]}")).stream_register_poll_us);
    CHECK(std::get<ProcessLayout>(parse(register_poll+"1000")).stream_register_poll_us==1000);
    for (auto invalid : {"-1","1001","true","[]","null","1000\n  handoff_advance_us: 99000"})
        CHECK(std::holds_alternative<Diagnostic>(parse(register_poll+invalid)));
    const auto first = register_poll+"500\n  stream_register_poll_start: ";
    CHECK(!std::get<ProcessLayout>(parse(register_poll+"500")).register_poll_after_first);
    CHECK(!std::get<ProcessLayout>(parse(first+"supervision")).register_poll_after_first);
    CHECK(std::get<ProcessLayout>(parse(first+"first")).register_poll_after_first);
    for (auto invalid : {"partial","[]","null","false"})
        CHECK(std::holds_alternative<Diagnostic>(parse(first+invalid)));
    CHECK(std::holds_alternative<Diagnostic>(parse(register_poll+"0\n  stream_register_poll_start: first")));
    CHECK(std::holds_alternative<Diagnostic>(parse("{x: [io,cpu]}\n  stream_register_poll_start: first")));
    const std::string ready_poll = "{x: [io,cpu]}\n  stream_ready_poll_us: ";
    CHECK(!std::get<ProcessLayout>(parse("{x: [io,cpu]}")).stream_ready_poll_us);
    CHECK(std::get<ProcessLayout>(parse(ready_poll+"1000")).stream_ready_poll_us==1000);
    for (auto invalid : {"-1","1001","true","[]","null","1000\n  handoff_advance_us: 99000"})
        CHECK(std::holds_alternative<Diagnostic>(parse(ready_poll+invalid)));
    const auto loaded = ready_poll+"200\n  stream_ready_poll_start: ";
    CHECK(!std::get<ProcessLayout>(parse(ready_poll+"200")).ready_poll_after_load);
    CHECK(!std::get<ProcessLayout>(parse(loaded+"registered")).ready_poll_after_load);
    CHECK(std::get<ProcessLayout>(parse(loaded+"loaded")).ready_poll_after_load);
    for (auto invalid : {"partial","[]","null","false"})
        CHECK(std::holds_alternative<Diagnostic>(parse(loaded+invalid)));
    CHECK(std::holds_alternative<Diagnostic>(parse(ready_poll+"0\n  stream_ready_poll_start: loaded")));
    const std::string stop = "{x: [io,cpu]}\n  stream_stop_poll_us: ";
    CHECK(!std::get<ProcessLayout>(parse("{x: [io,cpu]}")).stream_stop_poll_us);
    CHECK(std::get<ProcessLayout>(parse(stop+"1000")).stream_stop_poll_us==1000);
    for (const auto* invalid : {"-1","1001","true","1000\n  handoff_advance_us: 99000"})
        CHECK(std::holds_alternative<Diagnostic>(parse(stop+invalid)));
    const std::string preparing = "{x: [io], y: [cpu]}\n  stream_prepare_poll_us: ";
    CHECK(!std::get<ProcessLayout>(parse("{x: [io,cpu]}")).stream_prepare_poll_us);
    auto selective = std::get<ProcessLayout>(parse(preparing+
        "1000\n  stream_prepare_lead_us: 1500\n  stream_prepare_poll_processes: [y]"));
    CHECK(selective.stream_prepare_poll_us==1000 && selective.stream_prepare_lead_us==1500);
    CHECK(selective.stream_prepare_poll_processes==std::set<std::string>{"y"});
    for (auto invalid : {"-1","1001","true","[]","null","1000\n  handoff_advance_us: 99000",
                         "0\n  stream_prepare_lead_us: 1","10\n  stream_prepare_lead_us: -1",
                         "10\n  stream_prepare_lead_us: 100000","0\n  stream_prepare_poll_processes: [y]"})
        CHECK(std::holds_alternative<Diagnostic>(parse(preparing+invalid)));
    for (auto invalid : {"[]","null","{}","x","[x,x]","[other]"})
        CHECK(std::holds_alternative<Diagnostic>(parse(preparing+"10\n  stream_prepare_poll_processes: "+invalid)));
    const std::string load = "{x: [io,cpu]}\n  stream_load_poll_us: ";
    CHECK(!std::get<ProcessLayout>(parse("{x: [io,cpu]}")).stream_load_poll_us);
    CHECK(std::get<ProcessLayout>(parse(load+"1000")).stream_load_poll_us==1000);
    for (const auto* invalid : {"-1","1001","true"})
        CHECK(std::holds_alternative<Diagnostic>(parse(load+invalid)));
    const std::string selection = "\n  stream_load_poll_processes: ";
    CHECK(std::get<ProcessLayout>(parse(load+"200")).stream_load_poll_processes.empty());
    CHECK(std::get<ProcessLayout>(parse(load+"200"+selection+"[x]")).stream_load_poll_processes==
          std::set<std::string>{"x"});
    CHECK(std::holds_alternative<Diagnostic>(parse(load+"0"+selection+"[x]")));
    CHECK(std::holds_alternative<Diagnostic>(parse("{x: [io,cpu]}"+selection+"[x]")));
    for (auto invalid : {"[]","null","{}","x","[x,x]","[other]"})
        CHECK(std::holds_alternative<Diagnostic>(parse(load+"200"+selection+invalid)));
    const std::string intent = "{x: [io,cpu]}\n  intent_poll_us: ";
    CHECK(std::get<ProcessLayout>(parse(intent+"1000")).intent_poll_us==1000);
    const auto when = intent+"300\n  intent_poll_start: ";
    CHECK(std::get<ProcessLayout>(parse(when+"before_collect")).hint_before_collect);
    const std::string page = "\n  checkpoint_reserve_bytes: 4096\n  checkpoint_io: sealed_4k";
    const auto seal = std::get<ProcessLayout>(parse(when+"before_seal"+page));
    CHECK(seal.hint_before_seal && !seal.hint_before_collect && seal.intent_poll_us==300);
    CHECK(std::holds_alternative<Diagnostic>(parse(when+"before_seal")));
    CHECK(std::holds_alternative<Diagnostic>(parse(intent+"0\n  intent_poll_start: before_seal"+page)));
    CHECK(std::holds_alternative<Diagnostic>(
        parse(when+"before_seal"+page+"\n  checkpoint_planner: per_window")));
    CHECK(!std::get<ProcessLayout>(parse(when+"after_commit")).hint_before_collect);
    for (auto value : {"other","[]","null","true","before_collect\n  checkpoint_planner: per_window"})
        CHECK(std::holds_alternative<Diagnostic>(parse(when+value)));
    CHECK(std::holds_alternative<Diagnostic>(parse("{x: [io,cpu]}\n  intent_poll_start: before_collect")));
    const auto notify = intent+"300\n  intent_wake: ";
    CHECK(std::get<ProcessLayout>(parse(notify+"unlocked")).unlock_intent_notify);
    CHECK(!std::get<ProcessLayout>(parse(notify+"locked")).unlock_intent_notify);
    CHECK(!std::get<ProcessLayout>(parse(intent+"300")).unlock_intent_notify);
    for (auto bad : {"null","true","timer","[locked]"})
        CHECK(std::holds_alternative<Diagnostic>(parse(notify+bad)));
    const auto mode = intent+"300\n  intent_poll_mode: ";
    CHECK(std::get<ProcessLayout>(parse(mode+"pause")).pause_intent);
    CHECK(!std::get<ProcessLayout>(parse(mode+"yield")).pause_intent);
    CHECK(!std::get<ProcessLayout>(parse(intent+"300")).pause_intent);
    for (auto invalid : {"null","true","spin","[pause]"})
        CHECK(std::holds_alternative<Diagnostic>(parse(mode+invalid)));
    CHECK(std::holds_alternative<Diagnostic>(parse("{x: [io,cpu]}\n  intent_poll_mode: pause")));
    CHECK(std::holds_alternative<Diagnostic>(parse(mode+"pause\n  checkpoint_planner: per_window")));
    CHECK(!std::get<ProcessLayout>(parse("{x: [io,cpu]}")).intent_poll_us);
    for (auto invalid : {"-1","1001","null","x","[]","20\n  checkpoint_planner: per_window"})
        CHECK(std::holds_alternative<Diagnostic>(parse(intent+invalid)));
    auto restored = parse("{x: [io,cpu]}\n  restore_poll_us: 1000");
    CHECK(std::get<ProcessLayout>(restored).restore_poll_us==1000);
    CHECK(!std::get<ProcessLayout>(restored).restore_reply_poll_us);
    const std::string ack = "{x: [io,cpu]}\n  restore_reply_poll_us: ";
    for (auto budget : {0,100,1000}) {
        const auto split = std::get<ProcessLayout>(parse(ack+std::to_string(budget)));
        CHECK(!split.restore_poll_us && split.restore_reply_poll_us==budget);
    }
    for (auto invalid : {"-1","1001","null","x","[]"})
        CHECK(std::holds_alternative<Diagnostic>(parse(ack+invalid)));
    for (auto invalid : {"-1","1001","x"})
        CHECK(std::holds_alternative<Diagnostic>(
            parse(std::string("{x: [io,cpu]}\n  restore_poll_us: ")+invalid)));
    auto polled = parse("{x: [io,cpu]}\n  checkpoint_poll_us: 1000");
    CHECK(std::get<ProcessLayout>(polled).checkpoint_poll_us==1000);
    CHECK(!std::get<ProcessLayout>(polled).checkpoint_reply_poll_us);
    const std::string replies = "{x: [io,cpu]}\n  checkpoint_poll_us: 700\n  checkpoint_reply_poll_us: ";
    for (const auto budget : {0,60,1000}) {
        const auto split = std::get<ProcessLayout>(parse(replies+std::to_string(budget)));
        CHECK(split.checkpoint_reply_poll_us==budget && split.checkpoint_poll_us==700);
    }
    for (auto bad : {"-1","1001","[]","true","null","1\n  checkpoint_reply_poll_us: 0"})
        CHECK(std::holds_alternative<Diagnostic>(parse(replies+bad)));
    for (const auto* invalid : {"-1","1001","x"})
        CHECK(std::holds_alternative<Diagnostic>(
            parse(std::string("{x: [io,cpu]}\n  checkpoint_poll_us: ")+invalid)));
    auto direct = parse("{x: [io,cpu]}\n  checkpoint_reserve_bytes: 4096\n  checkpoint_io: direct_4k");
    CHECK(std::get<ProcessLayout>(direct).checkpoint_direct_4k);
    CHECK(!std::get<ProcessLayout>(direct).checkpoint_precreate);
    CHECK(!std::get<ProcessLayout>(direct).standby_presync);
    auto early = parse("{x: [io,cpu]}\n  standby_directory_sync: on_commit");
    CHECK(std::get<ProcessLayout>(early).standby_presync);
    auto late = parse("{x: [io,cpu]}\n  standby_directory_sync: on_promotion");
    CHECK(!std::get<ProcessLayout>(late).standby_presync);
    CHECK(std::holds_alternative<Diagnostic>(parse("{x: [io,cpu]}\n  standby_directory_sync: off")));
    auto sealed = parse("{x: [io,cpu]}\n  checkpoint_reserve_bytes: 4096\n  checkpoint_io: sealed_4k");
    CHECK(std::get<ProcessLayout>(sealed).checkpoint_sealed_4k);
    CHECK(!std::get<ProcessLayout>(sealed).standby_image_presync);
    const std::string image_policy = "{x: [io,cpu]}\n  checkpoint_reserve_bytes: 4096"
        "\n  checkpoint_io: sealed_4k\n  standby_directory_sync: on_commit\n  standby_image_sync: ";
    CHECK(std::get<ProcessLayout>(parse(image_policy+"on_commit")).standby_image_presync);
    const auto order = image_policy+"on_commit\n  standby_sync_order: ";
    CHECK(!std::get<ProcessLayout>(parse(order+"serial")).parallel_standby_sync);
    CHECK(std::get<ProcessLayout>(parse(order+"parallel")).parallel_standby_sync);
    const auto concurrent = std::get<ProcessLayout>(parse(order+"during_release"));
    CHECK(concurrent.standby_sync_during_release && !concurrent.parallel_standby_sync);
    CHECK(!std::get<ProcessLayout>(parse(order+"serial")).standby_sync_during_release);
    CHECK(std::holds_alternative<Diagnostic>(parse("{x: [io,cpu]}\n  standby_sync_order: during_release")));
    CHECK(std::holds_alternative<Diagnostic>(parse(image_policy+"on_promotion\n  standby_sync_order: parallel")));
    for (auto invalid : {"true","[]","off","parallel\n  standby_sync_order: serial"})
        CHECK(std::holds_alternative<Diagnostic>(parse(order+invalid)));
    CHECK(!std::get<ProcessLayout>(parse(image_policy+"on_promotion")).standby_image_presync);
    for (auto bad : {"true","[]","off","on_commit\n  standby_image_sync: on_promotion"})
        CHECK(std::holds_alternative<Diagnostic>(parse(image_policy+bad)));
    CHECK(std::holds_alternative<Diagnostic>(parse("{x: [io,cpu]}\n  standby_directory_sync: on_commit"
        "\n  standby_image_sync: on_commit")));
    CHECK(std::holds_alternative<Diagnostic>(parse("{x: [io,cpu]}\n  checkpoint_reserve_bytes: 4096"
        "\n  checkpoint_io: sealed_4k\n  standby_image_sync: on_commit")));
    const auto prewrite = "{x: [io,cpu]}"+page+"\n  intent_prewrite: ";
    CHECK(!std::get<ProcessLayout>(sealed).paired_intent_prewrite);
    CHECK(!std::get<ProcessLayout>(sealed).direct_intent_prewrite);
    CHECK(std::get<ProcessLayout>(parse(prewrite+"direct_4k")).direct_intent_prewrite);
    CHECK(!std::get<ProcessLayout>(sealed).rewrite_primary_intent);
    CHECK(std::get<ProcessLayout>(parse(prewrite+"reuse_4k")).rewrite_primary_intent);
    CHECK(std::holds_alternative<Diagnostic>(parse(prewrite+"reuse_4k\n  intent_link: reserve")));
    CHECK(std::holds_alternative<Diagnostic>(parse("{x: [io,cpu]}\n  intent_prewrite: reuse_4k")));
    CHECK(std::holds_alternative<Diagnostic>(parse("{x: [io,cpu]}\n  intent_prewrite: direct_4k")));
    CHECK(std::get<ProcessLayout>(parse(prewrite+"paired")).paired_intent_prewrite);
    CHECK(!std::get<ProcessLayout>(parse(prewrite+"single")).paired_intent_prewrite);
    for (auto policy : {"null","[]","true","pair","0"})
        CHECK(std::holds_alternative<Diagnostic>(parse(prewrite+policy)));
    CHECK(std::holds_alternative<Diagnostic>(parse("{x: [io,cpu]}\n  intent_prewrite: paired")));
    const auto linking = "{x: [io,cpu]}"+page+"\n  intent_link: ";
    CHECK(std::get<ProcessLayout>(parse(linking+"reserve")).prelink_intent);
    CHECK(!std::get<ProcessLayout>(parse(linking+"publish")).prelink_intent);
    CHECK(!std::get<ProcessLayout>(sealed).prelink_intent);
    CHECK(std::holds_alternative<Diagnostic>(parse("{x: [io,cpu]}\n  intent_link: reserve")));
    for (const auto* invalid : {"null","true","[]","early"})
        CHECK(std::holds_alternative<Diagnostic>(parse(linking+invalid)));
    CHECK(!std::get<ProcessLayout>(sealed).checkpoint_precreate);
    auto precreated = parse("{x: [io,cpu]}\n  checkpoint_io: precreate");
    CHECK(std::get<ProcessLayout>(precreated).checkpoint_precreate);
    CHECK(!std::get<ProcessLayout>(precreated).checkpoint_direct_4k);
    CHECK(!std::get<ProcessLayout>(parse("{x: [io,cpu]}\n  checkpoint_io: buffered")).checkpoint_direct_4k);
    for (const auto* invalid : {"direct", "sealed_4k", "sealed_4k\n  checkpoint_reserve_bytes: 8192",
                                "direct_4k", "direct_4k\n  checkpoint_reserve_bytes: 8192"})
        CHECK(std::holds_alternative<Diagnostic>(
            parse(std::string("{x: [io,cpu]}\n  checkpoint_io: ")+invalid)));
    auto sized = parse("{x: [io,cpu]}\n  checkpoint_reserve_bytes: 8192");
    CHECK(std::get<ProcessLayout>(sized).checkpoint_reserve_bytes==8192);
    for (const auto* invalid : {"-1","58","8388667","4294975488","x"})
        CHECK(std::holds_alternative<Diagnostic>(
            parse(std::string("{x: [io,cpu]}\n  checkpoint_reserve_bytes: ")+invalid)));
    for (const auto* invalid : {"-1","4999","95000","100000","x"}) {
        auto layout = parse(std::string("{x: [io,cpu]}\n  planner_delay_us: 5000\n")+
                            "  handoff_advance_us: 5000\n  checkpoint_stage_us: "+invalid);
        CHECK(std::holds_alternative<Diagnostic>(layout));
    }
    for (auto bad : {"{x: [io]}","{x: [io], y: [io,cpu]}","{x: [io,cpu,bad]}",
                     "{x: [io], x: [cpu]}","{x: [io,cpu], y: []}"})
        CHECK(std::holds_alternative<Diagnostic>(parse(bad)));
    for (auto f : {Fault::None,Fault::Startup,Fault::Exit,Fault::Hang}) launch(f);
}
