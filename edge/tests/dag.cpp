#include "andormu/edge/dag.hpp"
#include "andormu/edge/identity.hpp"
#include "andormu/edge/validator.hpp"
#include "check.hpp"
#include <algorithm>
#include <fstream>
#include <sstream>

using namespace andormu::edge;

namespace {
std::string read(const char* path) {
    std::ifstream file(path);
    CHECK(file);
    return {std::istreambuf_iterator<char>(file),{}};
}

Result<Dag> parse(const std::string& topology, const std::string& deployment) {
    std::istringstream t(topology), d(deployment);
    return load_dag(t,d);
}

std::string change(std::string s, const std::string& before, const std::string& after) {
    auto pos = s.find(before);
    CHECK(pos!=std::string::npos);
    return s.replace(pos,before.size(),after);
}

const Task& task(const Graph& g, const std::string& id) {
    const auto it = std::find_if(g.tasks.begin(),g.tasks.end(),[&](auto& t){return t.id==id;});
    CHECK(it!=g.tasks.end());
    return *it;
}

std::string producer(const Graph& g, const std::string& id, const std::string& port) {
    for (const auto& edge : task(g,id).inputs)
        if (edge.port==port) return edge.producer;
    CHECK(false);
}
}  // namespace

int main(int argc, char** argv) {
    CHECK(argc==4);
    const auto topology = read(argv[1]), deployment = read(argv[2]);
    auto config = parse(topology,deployment);
    CHECK(std::holds_alternative<Dag>(config));
    const auto& dag = std::get<Dag>(config);
    CHECK(dag.graph.tasks.size()==15 && dag.operators.at("imu")=="imu.measure");
    std::ostringstream out;
    write_mermaid(dag,out);
    CHECK(read(argv[3]).find("```mermaid\n"+out.str()+"```")!=std::string::npos);

    auto graph = std::get<Graph>(expand(dag.graph,{0,3*dag.window_us}));
    auto compiled = compile(graph);
    CHECK(std::holds_alternative<Plan>(compiled) && !validate(graph,std::get<Plan>(compiled)));
    CHECK(graph.tasks.size()==232);
    auto minimum = [&](const std::string& value) {
        return parse(change(topology,"    imu:\n","    imu:\n      min_execution_us: "+value+"\n"),deployment);
    };
    CHECK(failed(minimum("0"),Error::InvalidGraph));
    CHECK(failed(minimum("501"),Error::InvalidTime));
    auto guarded = std::get<Graph>(expand(std::get<Dag>(minimum("200")).graph,{0,3*dag.window_us}));
    CHECK(task(guarded,"imu/2").min_execution_us==200);
    CHECK(validate(guarded,std::get<Plan>(compiled))->code==Error::PlanMismatch);
    CHECK(fingerprint(std::get<Plan>(compile(guarded)))!=fingerprint(std::get<Plan>(compiled)));
    CHECK(task(graph,"control/17").end_to_end_us==172000);
    CHECK(failed(parse(change(topology,"end_to_end_us: 172000","end_to_end_us: 0"),deployment),
                 Error::InvalidGraph));
    auto with_cpu = [&](const std::string& cpu) {
        return parse(topology,change(deployment,"  lanes:","  cpu: "+cpu+"\n  lanes:"));
    };
    auto pinned = std::get<Dag>(with_cpu("{dispatcher: {cpu: 0, policy: fifo, priority: 1}, "
        "workers: {imu_io: {policy: rr, priority: 99}}, timer_slack_ns: 1}"));
    auto target = std::get<Graph>(expand(pinned.graph,{0,3*dag.window_us}));
    CHECK(target.cpu.workers.at("imu_io").policy==CpuPolicy::RoundRobin);
    CHECK(target.cpu.dispatcher->cpu==0 && target.cpu.dispatcher->policy==CpuPolicy::Fifo);
    CHECK(validate(target,std::get<Plan>(compiled))->code==Error::PlanMismatch);
    CHECK(fingerprint(std::get<Plan>(compile(target)))!=fingerprint(std::get<Plan>(compiled)));
    const auto& lane = dag.graph.tasks.front().lane;
    auto sliced = std::get<Dag>(with_cpu("{dispatcher: {fair_slice_us: 100}, workers: {"+
                                         lane+": {fair_slice_us: 250}}}"));
    auto sliced_graph = std::get<Graph>(expand(sliced.graph,{0,3*dag.window_us}));
    CHECK(sliced_graph.cpu.dispatcher->fair_slice_us==100);
    CHECK(sliced_graph.cpu.workers.at(lane).fair_slice_us==250);
    const auto sliced_plan = std::get<Plan>(compile(sliced_graph));
    sliced_graph.cpu.dispatcher->fair_slice_us = 200;
    CHECK(validate(sliced_graph,sliced_plan)->code==Error::PlanMismatch);
    CHECK(fingerprint(std::get<Plan>(compile(sliced_graph)))!=fingerprint(sliced_plan));
    for (const auto* bad : {"fair_slice_us: 99","fair_slice_us: 100001","fair_slice_us: 4294967297",
                            "fair_slice_us: 100, policy: fifo, priority: 2",
                            "fair_slice_us: 100, policy: rr, priority: 1"})
        CHECK(failed(with_cpu("{dispatcher: {"+std::string(bad)+"}}"),Error::InvalidGraph));
    auto preferred = std::get<Dag>(with_cpu("{dispatcher: {rtkit_nice: -10}, workers: {"+
                                            lane+": {rtkit_nice: -5}}}"));
    auto normal = std::get<Graph>(expand(preferred.graph,{0,3*dag.window_us}));
    CHECK(normal.cpu.dispatcher->rtkit_nice==-10 && normal.cpu.workers.at(lane).rtkit_nice==-5);
    const auto preferred_plan = std::get<Plan>(compile(normal));
    normal.cpu.workers.at(lane).rtkit_nice = -6;
    CHECK(validate(normal,preferred_plan)->code==Error::PlanMismatch);
    CHECK(fingerprint(std::get<Plan>(compile(normal)))!=fingerprint(preferred_plan));
    for (const auto* bad : {"rtkit_nice: 0","rtkit_nice: -21","rtkit_nice: 4294967295",
                            "rtkit_nice: -1, policy: fifo, priority: 1"})
        CHECK(failed(with_cpu("{dispatcher: {"+std::string(bad)+"}}"),Error::InvalidGraph));
    auto realtime = std::get<Dag>(with_cpu("{dispatcher: {policy: rtkit_rr, priority: 1}}"));
    auto rr = std::get<Graph>(expand(realtime.graph,{0,3*dag.window_us}));
    CHECK(rr.cpu.dispatcher->policy==CpuPolicy::RealtimeKitRoundRobin);
    const auto rt_plan = std::get<Plan>(compile(rr));
    rr.cpu.dispatcher->policy = CpuPolicy::RoundRobin;
    CHECK(validate(rr,rt_plan)->code==Error::PlanMismatch);
    CHECK(fingerprint(std::get<Plan>(compile(rr)))!=fingerprint(rt_plan));
    for (const auto* bad : {"priority: 0","priority: 100","priority: 1, fair_slice_us: 100",
                            "priority: 1, rtkit_nice: -10"})
        CHECK(failed(with_cpu("{dispatcher: {policy: rtkit_rr, "+std::string(bad)+"}}"),Error::InvalidGraph));
    auto waiting = std::get<Dag>(with_cpu(
        "{adaptive_wait: {min_us: 80, max_us: 500, max_polling_workers: 4}}"));
    auto limited = std::get<Dag>(with_cpu("{admission: {max_in_flight: 8, reserve_cpus: 2}}"));
    auto bounded = std::get<Graph>(expand(limited.graph,{0,3*dag.window_us}));
    const auto admitted = std::get<Plan>(compile(bounded));
    CHECK((admitted.cpu().admission==CpuAdmission{8,2}));
    CHECK(fingerprint(admitted)!=fingerprint(std::get<Plan>(compiled)));
    bounded.cpu.admission->reserve_cpus = 1;
    CHECK(validate(bounded,admitted)->code==Error::PlanMismatch);
    CHECK(fingerprint(admitted)!=fingerprint(std::get<Plan>(compile(bounded))));
    for (const auto* bad : {"max_in_flight: 0, reserve_cpus: 0","max_in_flight: 1",
                            "max_in_flight: 1, reserve_cpus: -1","max_in_flight: 1, reserve_cpus: 1024",
                            "max_in_flight: 4294967297, reserve_cpus: 0",
                            "max_in_flight: 1, reserve_cpus: 0, typo: 0"})
        CHECK(failed(with_cpu("{admission: {"+std::string(bad)+"}}"),Error::InvalidGraph));
    auto adaptive = std::get<Graph>(expand(waiting.graph,{0,3*dag.window_us}));
    const auto plan = std::get<Plan>(compile(adaptive));
    CHECK((plan.cpu().adaptive_wait==AdaptiveWait{80,500,4}));
    const std::string initial = "{adaptive_wait: {min_us: 80, max_us: 500, max_polling_workers: 4, "
                                "initial_release_only: ";
    const auto startup = std::get<Dag>(with_cpu(initial+"true}}"));
    auto startup_graph = std::get<Graph>(expand(startup.graph,{0,3*dag.window_us}));
    const auto startup_plan = std::get<Plan>(compile(startup_graph));
    CHECK(startup_plan.cpu().adaptive_wait->initial_release_only);
    CHECK(validate(adaptive,startup_plan)->code==Error::PlanMismatch);
    CHECK(fingerprint(startup_plan)!=fingerprint(plan));
    CHECK(std::get<Dag>(with_cpu(initial+"false}}")).graph.cpu.adaptive_wait==plan.cpu().adaptive_wait);
    for (const auto* invalid : {"1","null","yes","[]","true, initial_release_only: false"})
        CHECK(failed(with_cpu(initial+invalid+"}}"),Error::InvalidGraph));
    CHECK(fingerprint(plan)!=fingerprint(std::get<Plan>(compiled)));
    auto window = std::get<Dag>(with_cpu(initial+"false, window_release_only: true}}"));
    auto scoped = std::get<Graph>(expand(window.graph,{0,3*dag.window_us}));
    const auto scoped_plan = std::get<Plan>(compile(scoped));
    CHECK(scoped_plan.cpu().adaptive_wait->window_release_only);
    CHECK(fingerprint(scoped_plan)!=fingerprint(startup_plan));
    CHECK(validate(scoped,startup_plan)->code==Error::PlanMismatch);
    CHECK(failed(with_cpu(initial+"true, window_release_only: true}}"),Error::InvalidGraph));
    CHECK(failed(with_cpu(initial+"false, window_release_only: yes}}"),Error::InvalidGraph));
    scoped.cpu.adaptive_wait->initial_release_only = true;
    CHECK(failed(compile(scoped),Error::InvalidGraph));
    const std::string polling = "{adaptive_wait: {min_us: 80, max_us: 500, max_polling_workers: 4, "
                                "poll_policy: ";
    auto fair = std::get<Dag>(with_cpu(polling+"fair_share}}"));
    auto fair_graph = std::get<Graph>(expand(fair.graph,{0,3*dag.window_us}));
    const auto fair_plan = std::get<Plan>(compile(fair_graph));
    CHECK(fair_plan.cpu().adaptive_wait->poll_policy==PollPolicy::FairShare);
    CHECK(fingerprint(fair_plan)!=fingerprint(plan));
    CHECK(validate(adaptive,fair_plan)->code==Error::PlanMismatch);
    const auto oldest = std::get<Dag>(with_cpu(polling+"oldest}}"));
    CHECK(oldest.graph.cpu.adaptive_wait==plan.cpu().adaptive_wait);
    for (const auto* invalid : {"null","true","{}","fair","oldest, poll_policy: fair_share"})
        CHECK(failed(with_cpu(polling+invalid+"}}"),Error::InvalidGraph));
    CHECK(failed(with_cpu(change(polling,"workers: 4","workers: 0")+"fair_share}}"),Error::InvalidGraph));
    fair_graph.cpu.adaptive_wait->poll_policy = static_cast<PollPolicy>(99);
    CHECK(failed(compile(fair_graph),Error::InvalidGraph));
    auto split = std::get<Dag>(with_cpu("{adaptive_wait: {min_us: 80, max_us: 500, "
        "max_polling_workers: 4, worker_lead: {min_us: 10, max_us: 70}}}"));
    auto split_graph = std::get<Graph>(expand(split.graph,{0,3*dag.window_us}));
    const auto separate = std::get<Plan>(compile(split_graph));
    CHECK((separate.cpu().adaptive_wait==AdaptiveWait{80,500,4,WorkerLead{10,70}}));
    CHECK(validate(adaptive,separate)->code==Error::PlanMismatch);
    CHECK(fingerprint(plan)!=fingerprint(separate));
    const std::string pressure_yaml = "{adaptive_wait: {min_us: 80, max_us: 500, max_polling_workers: 4, "
        "worker_lead: {min_us: 10, max_us: 70}, pressure: {window: 64, late_us: 200, enter: 3, "
        "exit: 1, dispatcher_min_us: 300, worker_max_us: 50}}}";
    auto pressure_dag = std::get<Dag>(with_cpu(pressure_yaml));
    auto pressure_graph = std::get<Graph>(expand(pressure_dag.graph,{0,3*dag.window_us}));
    const auto controlled = std::get<Plan>(compile(pressure_graph));
    CHECK((controlled.cpu().adaptive_wait->pressure==WakePressure{64,200,3,1,300,50}));
    CHECK(fingerprint(controlled)!=fingerprint(separate));
    CHECK(validate(split_graph,controlled)->code==Error::PlanMismatch);
    for (const auto field : {&WakePressure::window,&WakePressure::late_us,&WakePressure::enter,
                             &WakePressure::exit,&WakePressure::dispatcher_min_us,&WakePressure::worker_max_us}) {
        auto changed = pressure_graph;
        ++((*changed.cpu.adaptive_wait->pressure).*field);
        CHECK(validate(changed,controlled)->code==Error::PlanMismatch);
        CHECK(fingerprint(std::get<Plan>(compile(changed)))!=fingerprint(controlled));
    }
    for (const auto& [before,after] : std::vector<std::pair<std::string,std::string>>{
             {"window: 64","window: 2"},{"window: 64","window: 100001"},{"exit: 1","exit: 3"},
             {"exit: 1","exit: -1"},{"enter: 3","enter: 0"},{"late_us: 200","late_us: 0"},
             {"late_us: 200","late_us: 9223372036854775808"},{"late_us: 200, ",""},
             {"exit: 1","exit: 1, exit: 1"},{"exit: 1","exit: 1, typo: 1"},
             {"300","79"},{"300","501"},{"worker_max_us: 50","worker_max_us: 71"},
             {"worker_max_us: 50","worker_max_us: 9"},{"worker_max_us: 50","worker_max_us: 4294967346"}})
        CHECK(failed(with_cpu(change(pressure_yaml,before,after)),Error::InvalidGraph));
    const auto quota_yaml = change(pressure_yaml,"window: 64","window: 64, normal_polling_workers: 2");
    const auto quota_dag = std::get<Dag>(with_cpu(quota_yaml));
    auto quota_graph = std::get<Graph>(expand(quota_dag.graph,{0,3*dag.window_us}));
    const auto quota_plan = std::get<Plan>(compile(quota_graph));
    CHECK(quota_plan.cpu().adaptive_wait->normal_limit()==2);
    CHECK(fingerprint(controlled)!=fingerprint(quota_plan));
    CHECK(validate(quota_graph,controlled)->code==Error::PlanMismatch);
    quota_graph.cpu.adaptive_wait->pressure->normal_polling_workers = 1;
    CHECK(fingerprint(std::get<Plan>(compile(quota_graph)))!=fingerprint(quota_plan));
    quota_graph.cpu.adaptive_wait->pressure->normal_polling_workers = 0;
    CHECK(failed(compile(quota_graph),Error::InvalidGraph));
    for (const auto* bad : {"0","-1","4","5","4294967298","true","2, normal_polling_workers: 2"})
        CHECK(failed(with_cpu(change(quota_yaml,"workers: 2","workers: "+std::string(bad))),Error::InvalidGraph));
    CHECK(std::holds_alternative<Dag>(with_cpu(change(quota_yaml,"worker_max_us: 50","worker_max_us: 9"))));
    pressure_graph.cpu.adaptive_wait->pressure->window = 0;
    CHECK(failed(compile(pressure_graph),Error::InvalidGraph));
    for (const auto& changed : {AdaptiveWait{79,500,4},AdaptiveWait{80,501,4},AdaptiveWait{80,500,0},
                                AdaptiveWait{80,500,4,WorkerLead{11,70}},
                                AdaptiveWait{80,500,4,WorkerLead{10,71}}}) {
        adaptive.cpu.adaptive_wait = changed;
        CHECK(validate(adaptive,plan)->code==Error::PlanMismatch);
        const auto id = fingerprint(std::get<Plan>(compile(adaptive)));
        CHECK(id!=fingerprint(plan) && id!=fingerprint(separate));
    }
    for (const auto* bad : {"null","{}","{min_us: 20}","{min_us: 0, max_us: 20}",
                            "{min_us: 2, max_us: 1}","{min_us: 2, max_us: 1001}",
                            "{min_us: 2, max_us: 4294967297}","{min_us: 2, max_us: 3, typo: 0}"})
        CHECK(failed(with_cpu("{adaptive_wait: {min_us: 80, max_us: 500, max_polling_workers: 4, "
                              "worker_lead: "+std::string(bad)+"}}"),Error::InvalidGraph));
    CHECK(failed(with_cpu("{adaptive_wait: {min_us: 80, max_us: 500, max_polling_workers: 0, "
                          "worker_lead: {min_us: 5, max_us: 5}}}"),Error::InvalidGraph));
    for (const auto* bad : {"min_us: 0, max_us: 10, max_polling_workers: 0",
                            "min_us: 2, max_us: 1, max_polling_workers: 1",
                            "min_us: 1, max_us: 1001, max_polling_workers: 1",
                            "min_us: 1, max_us: 10, max_polling_workers: -1",
                            "min_us: 1, max_us: 10, max_polling_workers: 1025",
                            "min_us: 1, max_us: 10",
                            "min_us: 1, max_us: 10, max_polling_workers: 1, typo: 0",
                            "min_us: 1, max_us: 10, max_polling_workers: 1, min_us: 3"})
        CHECK(failed(with_cpu("{adaptive_wait: {"+std::string(bad)+"}}"),Error::InvalidGraph));
    for (const auto* bad : {"timer_slack_ns: 0","timer_slack_ns: 1000001","dispatcher: {cpu: -1}",
                            "dispatcher: {cpu: 1024}","dispatcher: {policy: rr}",
                            "dispatcher: {policy: fifo, priority: 100}","dispatcher: {policy: bad}",
                            "dispatcher: {priority: 1}","workers: {unused: {cpu: 0}}"})
        CHECK(failed(with_cpu("{"+std::string(bad)+"}"),Error::InvalidGraph));
    const auto configured = change(change(topology,"budget: warn","budget: drop"),
        "control:\n","control:\n      timeout_policy: {deadline: stop, budget: degrade}\n"
                       "      skip_on_degrade: true\n");
    auto changed = std::get<Dag>(parse(configured,deployment));
    auto altered = std::get<Graph>(expand(changed.graph,{0,3*dag.window_us}));
    CHECK(task(altered,"imu/2").timeout[TimingLimit::Budget]==TimeoutAction::Drop);
    const auto& policy = task(altered,"control/22").timeout;
    CHECK(policy.skip_on_degrade && policy[TimingLimit::Deadline]==TimeoutAction::Stop);
    CHECK(policy[TimingLimit::Budget]==TimeoutAction::Degrade);
    CHECK(validate(altered,std::get<Plan>(compiled))->code==Error::PlanMismatch);
    CHECK(fingerprint(std::get<Plan>(compile(altered)))!=fingerprint(std::get<Plan>(compiled)));
    for (const auto* bad : {"deadline: warn","end_to_end: warn","unknown: stop","budget: ignore",
                            "budget: warn, budget: drop","budget: [drop]"})
        CHECK(failed(parse(change(topology,"imu:\n","imu:\n      timeout_policy: {"+
                                  std::string(bad)+"}\n"),deployment),Error::InvalidGraph));
    for (const auto* bad : {"true","sometimes"})
        CHECK(failed(parse(change(topology,"imu:\n","imu:\n      skip_on_degrade: "+
                                  std::string(bad)+"\n"),deployment),Error::InvalidGraph));
    for (const auto* source : {"camera","lidar","imu","gnss","vehicle_status"})
        CHECK(task(graph,std::string(source)+"/0").source.has_value());
    for (int k=0; k<60; ++k) {
        auto pose = "localization/"+std::to_string(k);
        CHECK(producer(graph,pose,"inertial")=="imu/"+std::to_string(k));
        CHECK(producer(graph,pose,"fix")=="gnss/"+std::to_string(k/20));
        CHECK(producer(graph,pose,"chassis")=="vehicle_status/"+std::to_string(k/2));
    }
    CHECK(producer(graph,"sensor_fusion/1","ego")=="localization/10");
    CHECK(producer(graph,"planning/1","ego")=="localization/26");
    CHECK(producer(graph,"planning/1","chassis")=="vehicle_status/13");
    CHECK(producer(graph,"control/8","ego")=="localization/15");
    CHECK(producer(graph,"control/8","chassis")=="vehicle_status/7");
    CHECK(producer(graph,"control/17","trajectory")=="planning/0");
    CHECK(producer(graph,"control/18","trajectory")=="planning/1");

    CHECK(failed(parse(change(topology,"period: 5000","perid: 5000"),deployment),Error::InvalidGraph));
    CHECK(failed(parse(topology+"---\n{}\n",deployment),Error::InvalidGraph));
    CHECK(failed(parse(topology,change(deployment,"revision: 1","revision: 2")),Error::InvalidGraph));
    CHECK(failed(parse(topology,change(deployment,"imu: imu_io","gnss: imu_io")),Error::InvalidGraph));
    CHECK(failed(parse(topology,change(deployment,"imu: imu_io","extra: imu_io")),Error::InvalidGraph));
    CHECK(failed(parse(change(topology,"from: gnss","from: missing"),deployment),Error::UnknownProducer));
    CHECK(failed(parse(change(topology,"type: GnssFix.v1","type: ImuSample.v1"),deployment),Error::TypeMismatch));
    CHECK(failed(parse(change(topology,"first_tick: 8","first_tick: 7"),deployment),Error::MissingInput));
    CHECK(failed(parse(change(topology,"period: 50000","period: 50ms"),deployment),Error::InvalidGraph));
    CHECK(failed(parse(change(topology,"source: true","source: false"),deployment),Error::InvalidGraph));
    auto stale = std::get<Dag>(parse(change(topology,"max_age: 98000","max_age: 95000"),deployment));
    CHECK(failed(compile(std::get<Graph>(expand(stale.graph,{0,100000}))),Error::Age));
}
