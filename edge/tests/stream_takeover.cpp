// Opt-in host measurement. Only the test Master exits abruptly. Every
// invocation owns a new private cut and uses the same in-memory YAML profile.
#include "andormu/edge/deployment.hpp"
#include "andormu/edge/mock.hpp"
#include "recovery_fixture.hpp"
#include "../src/thread_reading.hpp"
#include "../src/master_window.hpp"
#include <array>
#include <cerrno>
#include <cstring>
#include <dirent.h>
#include <sstream>
#include <string_view>
#include <sys/mman.h>
#include <sys/prctl.h>
#include <sys/resource.h>
#include <sys/wait.h>
#include <thread>

using namespace andormu::edge;
using namespace std::chrono;
namespace {
Time now() { return duration_cast<microseconds>(steady_clock::now().time_since_epoch()).count(); }

// Preserve each operator's next tick across Master loss. Binding may occur
// ahead of time, but only execution on the owning lane advances the count.
class CountedMock final : public Operator, public Checkpointable {
    const MockOperators& ops;
    const Time period;
    Time tick;
public:
    CountedMock(const MockOperators& m,const PeriodicTask& task)
        : ops(m),period(task.period),tick(task.first_tick) {}
    bool can_prebind() const override { return true; }
    bool can_checkpoint_bound() const override { return true; }
    CpuCallback bind(const Task& task) override {
        return [this,fn=bind_mock(ops,task.id)](const CpuCall& call) -> std::any {
            if (tick==INT64_MAX || call.slot.task.release/period!=tick) return {};
            ++tick;
            return fn(call);
        };
    }
    std::optional<Bytes> checkpoint() const override {
        Bytes state(sizeof(tick));
        std::memcpy(state.data(),&tick,sizeof(tick));
        return state;
    }
    bool restore(const Bytes& state) override {
        if (state.size()!=sizeof(tick)) return false;
        Time saved;
        std::memcpy(&saved,state.data(),sizeof(saved));
        if (saved<=tick) return false; // All nodes ran in the first window.
        tick = saved;
        return true;
    }
};

std::ostream& operator<<(std::ostream& stream,const SyncActivity& work) {
    return stream << work.cpu_ns << ' ' << work.voluntary << ' ' << work.involuntary;
}

// Both snapshots cover the old Master process, including its planner.
// It has not waited for any worker when the fault is injected.
void usage(const rusage& sample) {
    auto us = [](timeval t) { return Time(t.tv_sec)*1000000+t.tv_usec; };
    std::cerr << ' ' << us(sample.ru_utime)+us(sample.ru_stime)
              << ' ' << sample.ru_nvcsw << ' ' << sample.ru_nivcsw
              << ' ' << sample.ru_minflt << ' ' << sample.ru_majflt
              << ' ' << sample.ru_inblock << ' ' << sample.ru_oublock
              << ' ' << sample.ru_maxrss;
}

// Optional diagnostic with its own cost. Read only this test process.
struct Footprint {
    Time elapsed = 0, threads = 0, virtual_kib = 0, rss_kib = 0, pte_kib = 0;
    Time regions = 0, descriptors = 0;

    void collect() {
        const auto begin = now();
        {
            std::ifstream input("/proc/self/status");
            std::string line;
            while (std::getline(input,line)) {
                auto field = [&](const char* prefix,Time& value) {
                    if (line.compare(0,std::strlen(prefix),prefix)) return;
                    std::istringstream in(line.substr(std::strlen(prefix)));
                    CHECK(in>>value);
                };
                field("Threads:",threads);
                field("VmSize:",virtual_kib);
                field("VmRSS:",rss_kib);
                field("VmPTE:",pte_kib);
            }
            CHECK(input.eof() && threads>0 && virtual_kib>=rss_kib && rss_kib>0 && pte_kib>0);
        }
        {
            std::ifstream maps("/proc/self/maps");
            std::string line;
            while (std::getline(maps,line)) ++regions;
            CHECK(maps.eof() && regions>0);
        }
        auto* fds = opendir("/proc/self/fd");
        CHECK(fds);
        errno = 0;
        while (const auto* item = readdir(fds))
            if (item->d_name[0]!='.') ++descriptors;
        CHECK(!errno && closedir(fds)==0 && descriptors>1);
        --descriptors; // the directory just opened
        elapsed = now()-begin;
    }
};

struct ExitTrace {
    Footprint footprint;
    rusage before{};
    CommitTrace commit;
    Time exiting = 0;
    std::array<pid_t,16> workers{};
    struct Stop {
        Time sending, received, stopped, returned, closed, accepted, checkpoint;
    };
    std::array<Stop,16> stops{};
    std::size_t domains = 0;
    static constexpr Time capacity = 6;
    Time ready[capacity]{}, retired[capacity]{}, collecting[capacity]{};
    // Keep only the last completed predecessor, even in a long probe.
    CommitTrace prior;
    Time prior_boundary = 0, prior_version = 0, observed = 0;
    // The probe exits after at most six windows. No output until reaped.
    struct Handoff {
        Time slack, start, durable, ready, guard, grant;
        Time available, collect, save, file, directory, observer;
        Time preparing, sent, queued, intent_file, intent_directory;
        CommitTrace::IntentWake wake;
        Time budget, to_queue, entered, parked;
    };
    Handoff handoffs[capacity-1]{};
    struct Storage {
        // The first three values count back from collection. The final
        // offset runs forward from stage start and includes any planner wait.
        Time start, end, requested, intent_sync, window_sync, reserve_offset;
        Time following_sync;
        bool reused, reuse_page;
    };
    Storage storage[capacity]{};
    CommitTrace::Image images[capacity]{};
    Time stored = 0;
    struct Sync {
        Time file_begin, file_end, directory_begin, directory_end;
        SyncActivity file,directory;
        Time seal_begin = -1, seal_end = -1, seal_us = 0;
        SyncActivity seal{};
        Time body_begin = -1, body_end = -1;
        void print(const char* label,Time version) const {
            std::cerr << label << ' ' << version << ' ' << file_begin << ' ' << file_end
                      << ' ' << directory_begin << ' ' << directory_end << '\n';
            std::cerr << label << "_thread " << version << ' ' << file << ' ' << directory << '\n';
            if (directory_begin<0 && seal_begin<0)
                std::cerr << "marker_rewrite_us " << version << '\n';
            if (body_begin>=0)
                std::cerr << "body_write_us " << version << ' ' << body_begin << ' ' << body_end << '\n';
            if (seal_begin>=0)
                std::cerr << "seal_sync_us " << version << ' ' << seal_begin << ' ' << seal_end << ' '
                          << seal_us << ' ' << seal << '\n';
        }
    };
    Sync saves[capacity]{},markers[capacity-1]{};
    static Sync offsets(const CommitTrace::Barriers& b,Time start,Time end,bool marker,Time seal_us=0) {
        if (b.seal_begin) {
            CHECK(!marker && !b.directory_begin && !b.directory_end);
            CHECK(start && start<=b.body_begin && b.body_begin<=b.body_end && b.body_end<=b.file_begin);
            CHECK(b.file_begin<=b.file_end &&
                  b.file_end<=b.seal_begin && b.seal_begin<=b.seal_end && b.seal_end<=end);
            return {b.file_begin-start,b.file_end-start,-1,-1,b.file_activity,{},
                    b.seal_begin-start,b.seal_end-start,seal_us,b.seal_activity,b.body_begin-start,b.body_end-start};
        }
        CHECK(!b.seal_end && !seal_us);
        if (marker && !b.directory_begin) {
            CHECK(start && !b.directory_end && start<=b.file_begin && b.file_begin<=b.file_end && b.file_end<=end);
            return {b.file_begin-start,b.file_end-start,-1,-1,b.file_activity,{}};
        }
        CHECK(start && start<=b.directory_begin && b.directory_begin<=b.directory_end &&
              b.directory_end<=end);
        CHECK((marker && !b.file_begin && !b.file_end) ||
              (start<=b.file_begin && b.file_begin<=b.file_end && b.file_end<=b.directory_begin));
        return {b.file_begin ? b.file_begin-start : -1,b.file_end ? b.file_end-start : -1,
                b.directory_begin-start,b.directory_end-start,b.file_activity,b.directory_activity};
    }
    void record(Time version) {
        if (version==1) return;
        CHECK(version>=2 && version<=capacity && prior_version==version-1);
        const auto& c = commit;
        const auto base = prior.durable;
        CHECK(prior.collecting && prior.collecting<=prior.saving && prior.saving<=base &&
              prior.file_sync_us+prior.directory_sync_us<=base-prior.saving);
        CHECK(base<=observed && c.grant_slack_us && observed<=c.preparing &&
              c.preparing<=c.prepare_sent && c.prepare_sent<=c.intent_queued &&
              c.intent_started>=c.intent_queued && c.ready>=c.intent_queued &&
              c.intent_file_sync_us+c.intent_directory_sync_us<=c.intent_durable-c.intent_started);
        const auto slack = prior_boundary-base;
        markers[version-2] = offsets(c.intent_sync,c.intent_started,c.intent_durable,true);
        const auto& hint = c.intent_hint;
        auto offset = [&](Time stamp) { return stamp ? stamp-hint.issued : -1; };
        if (hint.issued) {
            CHECK(hint.issued<hint.until && hint.until<=prior_boundary && hint.issued<=observed);
            CHECK(!hint.entered || (hint.issued<=hint.entered && hint.entered<=c.intent_queued));
            CHECK(!hint.parked || (hint.entered && hint.parked>=std::max(hint.entered,hint.until) &&
                                   hint.parked<=c.intent_queued));
        }
        CHECK((hint.entered && !hint.parked)==(c.intent_wake==CommitTrace::IntentWake::Polling));
        handoffs[version-2] = {slack,c.intent_started-base,c.intent_durable-base,c.ready-base,
                               slack-*c.grant_slack_us,*c.grant_slack_us,
                               prior_boundary-prior.collecting,prior.saving-prior.collecting,
                               base-prior.saving,prior.file_sync_us,prior.directory_sync_us,
                               observed-base,c.preparing-base,c.prepare_sent-base,c.intent_queued-base,
                               c.intent_file_sync_us,c.intent_directory_sync_us,c.intent_wake,
                               hint.until-hint.issued,hint.issued ? offset(c.intent_queued) : -1,
                               offset(hint.entered),offset(hint.parked)};
    }
    void report(Time last) const {
        for (Time i=0; i<stored; ++i) {
            const auto& s = storage[i];
            saves[i].print("save_sync_us",i+1);
            const auto& image = images[i];
            std::cerr << "image_bytes " << i+1 << ' ' << image.payload_bytes << ' ' << image.reserved_bytes
                      << ' ' << image.image_bytes << ' ' << image.written_bytes
                      << ' ' << image.blocks_before << ' ' << image.blocks_after << '\n';
            std::cerr << "storage_us " << i+1 << ' ' << s.start << ' ' << s.end << ' '
                      << s.requested << ' ' << s.intent_sync << ' ' << s.window_sync << ' '
                      << s.reserve_offset << '\n';
            const auto policy = s.reuse_page ? "reuse_4k" :
                                s.reused ? "reused" : s.following_sync>=0 ? "paired" : "single";
            std::cerr << "intent_stage " << i+1 << ' ' << policy << ' ' << s.following_sync << '\n';
        }
        for (Time v=2; v<=last; ++v) {
            const auto& h = handoffs[v-2];
            markers[v-2].print("marker_sync_us",v);
            CHECK(h.guard>=h.ready && h.guard>=h.durable);
            std::cerr << "primary_cut_us " << v-1 << ' ' << h.available << ' ' << h.collect << ' '
                      << h.save << ' ' << h.file << ' ' << h.directory << ' ' << h.observer << '\n';
            std::cerr << "handoff_us " << v << ' ' << h.slack << ' ' << h.start << ' '
                      << h.durable << ' ' << h.ready << ' ' << h.guard << ' ' << h.grant << '\n';
            std::cerr << "intent_wake " << v << ' ' << int(h.wake) << '\n';
            std::cerr << "intent_hint_us " << v << ' ' << h.budget << ' ' << h.to_queue
                      << ' ' << h.entered << ' ' << h.parked << '\n';
            std::cerr << "intent_work_us " << v << ' ' << h.preparing << ' ' << h.sent << ' '
                      << h.queued << ' ' << h.intent_file << ' ' << h.intent_directory << '\n';
        }
    }
};

// Read only after waiting for the primary. A failure may precede drain,
// in which case there is no rejected-window trace.
void rejected_cut(const ExitTrace& sample) {
    const auto& c = sample.commit;
    const char* reason = nullptr;
    switch (c.failure) {
        case CutFailure::None: return;
        case CutFailure::Timing: reason = "timing"; break;
        case CutFailure::Coverage: reason = "coverage"; break;
        case CutFailure::Staging: reason = "staging"; break;
        case CutFailure::Collection: reason = "collection"; break;
        case CutFailure::Save: reason = "save"; break;
    }
    CHECK(reason && c.version && c.grant_slack_us && !c.durable);
    std::cerr << "cut_failure " << c.version << ' ' << reason << ' ' << *c.grant_slack_us
              << ' ' << c.incomplete << ' ' << c.events << ' ' << c.missed_slots << ' '
              << c.first_missed_offset_us.value_or(-1) << ' ' << c.missing_inputs;
    for (auto count : c.by_limit) std::cerr << ' ' << count;
    std::cerr << '\n';
    if (c.version==1) return;
    const auto& p = sample.prior;
    CHECK(sample.prior_version>0 && std::uint64_t(sample.prior_version)==c.version-1);
    CHECK(p.collecting && p.collecting<=p.saving && p.saving<=p.durable);
    std::cerr << "prior_cut_us " << sample.prior_version << ' '
              << sample.prior_boundary-p.collecting << ' ' << p.saving-p.collecting << ' '
              << p.durable-p.saving << ' ' << p.file_sync_us << ' ' << p.directory_sync_us << ' '
              << sample.prior_boundary-p.durable << '\n';
}

void verify(const DeploymentReport& frame,std::set<std::string>& ids,Time begin,Time end) {
    CHECK(frame.begin_us==begin && frame.end_us==end);
    for (const auto& [owner,domain] : frame.runtime.domains)
        for (const auto& [id,row] : domain.records)
            CHECK(ids.erase(id)==1 && row.outcome==CpuOutcome::Completed);
    CHECK(ids.empty());
    for (const auto& link : frame.remote_inputs) CHECK(link.published && !link.late());
}
}  // namespace

int main(int argc,char** argv) {
    const bool expire = argc==6 && std::string_view(argv[5])=="--expire";
    const std::string_view mode = argc==6 ? argv[5] : "";
    const Time cut = mode=="--paired" ? 3 : mode=="--paired-even" ? 4 :
                     mode=="--paired-five" ? 5 : mode=="--paired-six" ? 6 : 0;
    const bool paired = cut!=0;
    const bool even = paired && cut%2==0;
    const bool follow = paired || (argc==6 && std::string_view(argv[5])=="--follow");
    const bool hot = follow || (argc==6 && std::string_view(argv[5])=="--hot");
    if (argc!=5 && !expire && !hot) {
        std::cerr << "usage: test_stream_takeover DAG DEPLOYMENT MOCK PROCESSES "
                     "[--expire|--hot|--follow|--paired|--paired-even|--paired-five|--paired-six]\n";
        return 2;
    }
    std::ifstream top(argv[1]),dep(argv[2]),profile(argv[3]),groups(argv[4]);
    auto config = load_dag(top,dep);
    CHECK(std::holds_alternative<Dag>(config));
    const auto& dag = std::get<Dag>(config);
    const Time primary_windows = paired ? cut : follow ? 3 : 1;
    CHECK(primary_windows<=ExitTrace::capacity);
    CHECK(dag.window_us>0 && dag.window_us<=INT64_MAX/(primary_windows+1));
    auto loaded = load_mocks(dag,profile);
    auto processes = load_processes(dag,groups);
    top.close();
    dep.close();
    profile.close();
    groups.close();
    CHECK(std::holds_alternative<MockOperators>(loaded) && std::holds_alternative<ProcessLayout>(processes));
    const auto& layout = std::get<ProcessLayout>(processes);
    const auto& mocks = std::get<MockOperators>(loaded);
    CHECK(layout.handoff_advance_us>=0 && layout.handoff_advance_us<dag.window_us);
    const auto end = (primary_windows+1)*dag.window_us;
    OperatorRegistry registry;
    std::set<std::string> names;
    for (const auto& t : dag.graph.tasks) {
        const auto& name = dag.operators.at(t.path);
        if (!names.insert(name).second) continue;
        OperatorSignature sig{{},t.output_type};
        for (const auto& input : t.inputs) sig.inputs.emplace(input.edge.port,input.edge.type);
        CHECK(!registry.add(name,sig,[&](const PeriodicTask& task) {
            return std::make_unique<CountedMock>(mocks,task);
        }));
    }
    CHECK(!registry.check(dag));
    CHECK(!prctl(PR_SET_CHILD_SUBREAPER,1));
    // Exercise both volatile and disk-backed private test directories.
    const auto* root = std::getenv("EDGE_TAKEOVER_TMPDIR");
    Directory dir(root ? root : "/tmp");
    const RunId first{1,10,1,1}, next{2,20,2,1};
    auto previous = first;
    previous.version = static_cast<std::uint64_t>(primary_windows);
    const auto start = primary_windows*dag.window_us-layout.handoff_advance_us;
    // Derive the expected membership before either Master starts. Keep the
    // exhaustive checks, without rebuilding sets inside the drain margin.
    std::vector<std::set<std::string>> ids(primary_windows+1);
    {
        auto expanded = expand(dag.graph,{0,end});
        CHECK(std::holds_alternative<Graph>(expanded));
        for (const auto& task : std::get<Graph>(expanded).tasks) {
            const auto index = task.release>=start ? primary_windows :
                (task.release+layout.handoff_advance_us)/dag.window_us;
            CHECK(ids.at(index).insert(task.id).second);
        }
    }
    StreamHooks hooks;
    TakeoverTrace trace;
    hooks.takeover_trace = &trace;
    hooks.audit_inputs = true;
    hooks.checkpoint = StreamCheckpoint{dir.path,"mock-takeover-v1",false,
        [](const StreamRecoveryPoint&) { return false; }};
    hooks.checkpoint->defer_marker_reclaim = true;
    hooks.checkpoint->defer_checkpoint_reclaim = true;
    auto [sender,receiver] = ipc::Channel::pair();
    auto [other,spare] = ipc::Channel::pair();
    int setup[2];
    if (paired) CHECK(!pipe(setup));
    else { other.close(); spare.close(); }
    // Each process writes distinct fields. Read after waitpid so no
    // diagnostic I/O is added to the critical path before Master loss.
    std::shared_ptr<ExitTrace> sample;
    if (paired || std::getenv("EDGE_TAKEOVER_TRACE")) {
        void* p = mmap(nullptr,sizeof(ExitTrace),PROT_READ|PROT_WRITE,
                       MAP_ANONYMOUS|MAP_SHARED,-1,0);
        CHECK(p!=MAP_FAILED);
        sample.reset(new (p) ExitTrace{},[](ExitTrace* t) { munmap(t,sizeof(*t)); });
    }
    const bool audit_master = std::getenv("EDGE_TAKEOVER_MASTER")!=nullptr;
    const bool audit_stops = std::getenv("EDGE_TAKEOVER_STOPS")!=nullptr;
    const bool audit_wait = std::getenv("EDGE_TAKEOVER_WAIT")!=nullptr;
    const bool audit_parent = std::getenv("EDGE_TAKEOVER_PARENT")!=nullptr;
    CHECK(!audit_parent || audit_wait);
    const auto parent = getpid();
    const auto pid = fork();
    CHECK(pid>=0);
    if (!pid) {
        CHECK(!setpgid(0,0));
        receiver.close();
        spare.close();
        std::optional<RuntimeReport> rejected;
        if (sample) {
            hooks.commit_trace = &sample->commit;
            hooks.sample_hint_version = previous.version;
            if (audit_stops) hooks.sample_stop_version = previous.version;
            hooks.rejected_timing = &rejected;
        }
        std::optional<StreamCoverage> coverage;
        if (paired) {
            close(setup[1]);
            pid_t alternate = 0;
            CHECK(read(setup[0],&alternate,sizeof(alternate))==sizeof(alternate));
            close(setup[0]);
            coverage.emplace(StreamCoverage{{{even ? alternate : parent,std::move(even ? other : sender)},
                                              {even ? parent : alternate,std::move(even ? sender : other)}}});
            hooks.coverage = &*coverage;
        } else if (hot) {
            if (!follow && layout.standby_presync) hooks.commit_notices = &sender;
            hooks.offer = [&](RunId run,const ipc::Packet& packet) {
                CHECK(run.version<=previous.version && sender.send_packet(packet)==ipc::Status::Ok);
            };
        }
        hooks.retired = [&](Time index,const DeploymentReport& frame) -> bool {
            CHECK(index>=0 && index<primary_windows);
            if (sample) {
                sample->record(index+1);
                const auto& c = sample->commit;
                CHECK(c.stage_started && c.stage_started<=c.stage_reserving);
                CHECK(c.stage_reserving<=c.stage_finished && c.stage_finished<=c.collecting);
                CHECK(c.stage_requested && c.stage_requested<=c.collecting);
                sample->saves[index] = ExitTrace::offsets(c.checkpoint_sync,c.saving,c.durable,false,c.seal_sync_us);
                sample->storage[index] = {c.collecting-c.stage_started,c.collecting-c.stage_finished,
                                           c.collecting-c.stage_requested,c.stage_intent_sync_us,
                                           c.stage_window_sync_us,c.stage_reserving-c.stage_started,
                                           c.following_sync_us,c.reused_intent,layout.rewrite_primary_intent};
                sample->images[index] = c.image;
                sample->stored = index+1;
            }
            if (paired) sample->collecting[index] = sample->commit.collecting;
            verify(frame,ids.at(index),index ? index*dag.window_us-layout.handoff_advance_us : 0,
                   (index+1)*dag.window_us-layout.handoff_advance_us);
            if (index+1<primary_windows) {
                if (sample) {
                    const auto duration = frame.end_us-frame.begin_us;
                    CHECK(frame.runtime.activation<=INT64_MAX-duration);
                    sample->prior_boundary = frame.runtime.activation+duration;
                    sample->prior_version = index+1;
                    sample->prior = sample->commit;
                    sample->observed = now();
                }
                return true;
            }
            if (sample) {
                sample->domains = frame.children.size();
                CHECK(sample->domains && sample->domains<=sample->workers.size());
                for (std::size_t i=0; i<sample->domains; ++i)
                    sample->workers[i] = frame.children.at(i+1);
                if (audit_stops) for (const auto& [id,d] : frame.runtime.domains) {
                    CHECK(id && id<=sample->domains && d.slice.run.version==previous.version);
                    const auto& w = d.worker_stop;
                    sample->stops[id-1] = {d.stop_sending_us,w.received_us,d.stopped_sent_us,
                                           w.returned_us,w.closed_us,d.stopped_received_us,w.checkpoint_us};
                }
                if (audit_master) sample->footprint.collect();
                CHECK(getrusage(RUSAGE_SELF,&sample->before)==0);
                sample->exiting = now();
            }
            _exit(23); // Master loss after commit, before the next intent.
        };
        const auto result = deploy_stream(dag,registry,layout,first,0,mock_codec(),hooks);
        if (rejected) {
            // No per-task I/O on the critical path. This runs after teardown.
            const auto version = sample->commit.version;
            CHECK(version && version<=std::uint64_t(primary_windows));
            const auto begin = version==1 ? 0 :
                (static_cast<Time>(version)-1)*dag.window_us-layout.handoff_advance_us;
            std::cerr << "cut_timing " << version << ' ' << begin << '\n';
            for (const auto& [owner,domain] : rejected->domains) {
                CHECK(domain.drained && domain.stopped && domain.slice.run.version==version);
                for (const auto& [id,events] : domain.timing) {
                    const auto& row = domain.records.at(id);
                    for (const auto& e : events)
                        std::cerr << "cut_event " << id << ' '
                                  << timing_names.at(static_cast<std::size_t>(e.constraint)) << ' '
                                  << row.planned << ' ' << row.started.value_or(-1) << ' '
                                  << row.finished.value_or(-1) << ' ' << e.limit << ' ' << e.observed << '\n';
                }
            }
        }
        if (auto* d = std::get_if<Diagnostic>(&result)) {
            std::cerr << "before cut: " << d->detail << '\n';
            _exit(d->code==Error::CallbackFailed ? 3 : 1);
        }
        _exit(1);
    }
    sender.close();
    other.close();
    pid_t alternate = 0;
    auto retired = [&](RunId r) {
        CHECK(paired && r.version>=1 && r.version<=previous.version);
        sample->retired[r.version-1] = now();
    };
    if (paired) {
        close(setup[0]);
        alternate = fork();
        CHECK(alternate>=0);
        if (!alternate) {
            close(setup[1]);
            receiver.close();
            auto prior = first;
            if (!even) ++prior.version;
            hooks.checkpoint->resume = true;
            // This lane cannot win the deliberately selected final cut.
            auto result = follow_stream(dag,registry,layout,
                {std::move(spare),pid,prior,[](RunId) { return false; },[&](RunId r) {
                    CHECK(r.version>=1 && r.version<previous.version);
                    sample->ready[r.version-1] = now();
                },true,retired},1,mock_codec(),hooks);
            CHECK(std::holds_alternative<Diagnostic>(result));
            _exit(0);
        }
        spare.close();
        CHECK(write(setup[1],&alternate,sizeof(alternate))==sizeof(alternate));
        close(setup[1]);
    }
    Time ready = 0, noticed = 0, master = 0, reaped = 0, released = 0, at = 0;
    bool committed = false;
    rusage after{};
    // Only record wait completion here. Resolve IDs and format evidence
    // after the activation decision. A worker can already be a zombie.
    struct Reaped { pid_t pid; int status; Time at; };
    std::array<Reaped,16> observed{};
    std::size_t count = 0;
    Time wait_started = 0, wait_observed = 0;
    Time wait_entry = 0, wait_sampled = 0, queued_ns = -1;
    SyncActivity wait_activity;
    auto reap = [&] {
        int status;
        pid_t child;
        // WNOWAIT leaves the direct child waitable. This timestamp includes
        // the parent's scheduling delay. Only wait4 consumes the status.
        siginfo_t info{};
        int observed_status = -1;
        if (audit_wait) {
            detail::ThreadReading before, after_wait;
            const auto start = steady_clock::now();
            wait_started = duration_cast<microseconds>(start.time_since_epoch()).count();
            const bool measured = audit_parent && before.sample();
            // Keep the same thread counter open across waitid. Include both
            // open and close in the sampled interval, before consuming status.
            std::optional<detail::ThreadQueue> queue;
            if (audit_parent) queue.emplace();
            const auto queued = queue ? queue->sample() : -1;
            if (audit_parent) wait_entry = now();
            do { observed_status = waitid(P_PID,static_cast<id_t>(pid),&info,WEXITED|WNOWAIT); }
            while (observed_status<0 && errno==EINTR);
            wait_observed = now();
            if (audit_parent) {
                const auto delta = queue->delta(queued);
                queue.reset();
                const bool sampled = measured && after_wait.sample();
                const auto end = steady_clock::now();
                wait_sampled = duration_cast<microseconds>(end.time_since_epoch()).count();
                const auto elapsed = duration_cast<nanoseconds>(end-start).count();
                if (sampled) after_wait.record(before,elapsed,wait_activity);
                if (delta>=0 && delta<=elapsed) queued_ns = delta;
            }
        }
        do { child = wait4(pid,&status,0,&after); } while (child<0 && errno==EINTR);
        CHECK(child==pid && WIFEXITED(status));
        master = now();
        // Reap only the old process group, never the standby workers.
        int code = 0;
        do {
            child = waitpid(-pid,&code,0);
            if (child>0 && sample) {
                CHECK(count<observed.size());
                observed[count++] = {child,code,now()};
            }
        } while (child>0 || (child<0 && errno==EINTR));
        CHECK(child<0 && errno==ECHILD);
        reaped = released = now();
        if (audit_wait)
            CHECK(observed_status==0 && info.si_pid==pid && info.si_code==CLD_EXITED &&
                  info.si_status==WEXITSTATUS(status));
        CHECK(WEXITSTATUS(status)==3 || WEXITSTATUS(status)==23);
        committed = WEXITSTATUS(status)==23;
        if (!committed) CHECK(!inspect_stream_checkpoint(dir.path));
        return committed;
    };
    auto inspect = [&] {
        const auto point = inspect_stream_checkpoint(dir.path);
        CHECK(point && point->previous==previous && point->reconciliation_required);
        CHECK(point->next_begin_us==start && point->identity==hooks.checkpoint->identity);
        at = point->origin_us+start;
    };
    if (hot && !follow) {
        ipc::Packet preview;
        CHECK(receiver.receive_packet(pid,preview,seconds(3))==ipc::Status::Ok);
        hooks.standby = StreamStandby{first,std::move(preview),[&] {
            ready = trace.prepared;
            return reap();
        },pid};
        if (layout.standby_presync) hooks.commit_notices = &receiver;
    } else if (!follow) {
        if (!reap()) { std::cout << "no_cut\n"; return 3; }
        inspect();
        released = now();
    }
    if (!follow && !hooks.commit_notices) receiver.close();
    if (expire) std::this_thread::sleep_until(steady_clock::time_point(microseconds(at)));
    int calls = 0;
    hooks.checkpoint->resume = true;
    hooks.checkpoint->reconcile = [&](const StreamRecoveryPoint& actual) {
        ++calls;
        if (hot) at = actual.origin_us+start;
        return committed && actual.previous==previous && actual.identity==hooks.checkpoint->identity &&
               actual.origin_us+start==at && actual.next_begin_us==start;
    };
    std::optional<RuntimeReport> rejected_resume;
    if (sample && hot) hooks.rejected_timing = &rejected_resume;
    Time delay = -1;
    hooks.retired = [&](Time index,const DeploymentReport& frame) {
        CHECK(index==primary_windows && frame.runtime.activation==at);
        verify(frame,ids.back(),start,end);
        // Measure the first actual start, even if several lanes release together.
        for (const auto& [owner,domain] : frame.runtime.domains)
            for (const auto& [id,row] : domain.records) {
                CHECK(row.started && *row.started>=start);
                if (delay<0 || *row.started-start<delay) delay = *row.started-start;
            }
        return true;
    };
    Time prepared = 0;
    auto initial = first;
    if (even) ++initial.version;
    const auto result = follow ? follow_stream(dag,registry,layout,
        {std::move(receiver),pid,initial,
         [&](RunId prior) {
             noticed = now();
             const auto lost = reap();
             return lost && prior==previous;
         },
         [&](RunId prior) {
             CHECK(prior.version==initial.version+prepared*(paired ? 2u : 1u));
             ++prepared;
             ready = now();
             if (paired) {
                 CHECK(prior.version<=previous.version);
                 sample->ready[prior.version-1] = ready;
             }
         },paired,paired ? std::function<void(RunId)>(retired) : std::function<void(RunId)>{}},
        1,mock_codec(),hooks) : deploy_stream(dag,registry,layout,next,1,mock_codec(),hooks);
    const auto returned = now();
    if (hot) {
        if (!released) reap();
        if (paired) joined(alternate);
        if (!committed) {
            if (sample) {
                const auto version = sample->commit.version;
                CHECK(version<=static_cast<std::uint64_t>(primary_windows));
                if (version) sample->record(static_cast<Time>(version));
                rejected_cut(*sample);
                sample->report(static_cast<Time>(version));
            }
            std::cout << "no_cut\n";
            return 3;
        }
        if (sample) sample->report(primary_windows);
        if (!at) inspect();
    }
    if (paired) {
        for (Time i=0; i<primary_windows; ++i) {
            CHECK(sample->ready[i] && sample->ready[i]<=sample->collecting[i]);
            if (i) CHECK(sample->retired[i-1]>=sample->ready[i]);
            std::cerr << "coverage_us " << i+1 << ' ' << sample->collecting[i]-sample->ready[i]
                      << ' ' << (i ? sample->retired[i-1]-sample->ready[i] : 0) << '\n';
        }
    }
    if (sample) {
        const auto& c = sample->commit;
        CHECK(c.collecting && c.collecting<=c.saving && c.saving<=c.durable && c.durable<=reaped);
        CHECK(c.durable<=sample->exiting && sample->exiting<=master && master<=reaped);
        std::cerr << "reap_us " << sample->exiting-c.durable << ' '
                  << master-sample->exiting << ' ' << reaped-master << '\n';
        if (audit_wait) {
            CHECK(wait_started>0 && wait_started<=wait_observed);
            CHECK(sample->exiting<=wait_observed && wait_observed<=master);
            CHECK(!noticed || noticed<=wait_started);
            std::cerr << "master_wait_us " << wait_started-sample->exiting << ' '
                      << wait_observed-sample->exiting << '\n';
            if (audit_parent) {
                CHECK(wait_started<=wait_entry && wait_entry<=wait_observed);
                CHECK(wait_observed<=wait_sampled && wait_sampled<=master);
                std::cerr << "parent_wait " << wait_entry-sample->exiting << ' '
                          << wait_sampled-sample->exiting << ' ' << queued_ns << ' '
                          << wait_activity.cpu_ns << ' ' << wait_activity.voluntary << ' '
                          << wait_activity.involuntary << '\n';
            }
        }
        const auto& hint = c.retiring_hint;
        CHECK(c.durable<=c.hint_sampled && c.hint_sampled<=sample->exiting);
        CHECK(!hint.issued || (hint.issued<hint.until && hint.issued<=c.hint_sampled));
        CHECK(!hint.entered || (hint.issued && hint.issued<=hint.entered && hint.entered<=c.hint_sampled));
        CHECK(!hint.parked || (hint.entered && std::max(hint.entered,hint.until)<=hint.parked &&
                               hint.parked<=c.hint_sampled));
        auto offset = [&](Time stamp) { return stamp ? stamp-hint.issued : -1; };
        std::cerr << "retiring_hint_us " << sample->stored << ' ' << sample->exiting-c.hint_sampled << ' '
                  << hint.until-hint.issued << ' ' << (hint.issued ? offset(c.hint_sampled) : -1)
                  << ' ' << offset(hint.entered) << ' ' << offset(hint.parked) << '\n';
        CHECK(count && count==sample->domains);
        std::array<bool,16> seen{};
        for (std::size_t i=0; i<count; ++i) {
            const auto& w = observed[i];
            std::size_t id = 0;
            while (id<count && sample->workers[id]!=w.pid) ++id;
            CHECK(id<count && !seen[id] && master<=w.at && w.at<=reaped);
            seen[id] = true;
            CHECK(WIFSIGNALED(w.status) || WIFEXITED(w.status));
            const int code = WIFSIGNALED(w.status) ? -WTERMSIG(w.status) : WEXITSTATUS(w.status);
            std::cerr << "worker_exit " << i+1 << ' ' << count << ' ' << id+1 << ' '
                      << w.at-master << ' ' << code << '\n';
        }
        // Emit only after the original group is gone. These timestamps
        // refer to the duplicate, not the lifetime of the session socket.
        if (audit_stops) for (std::size_t i=0; i<count; ++i) {
            const auto& w = sample->stops[i];
            CHECK(w.sending>0 && w.sending<=w.received && w.received<=w.stopped);
            CHECK(w.stopped<=w.returned && w.returned<=w.closed && w.closed<=w.checkpoint);
            CHECK(w.stopped<=w.accepted && w.accepted<=c.collecting);
            CHECK(c.collecting<=w.checkpoint && w.checkpoint<=c.saving);
            std::cerr << "worker_stop_us " << i+1;
            for (auto at : {w.sending,w.received,w.stopped,w.returned,w.closed,w.accepted,w.checkpoint})
                std::cerr << ' ' << c.durable-at;
            std::cerr << '\n';
        }
        if (audit_master) {
            const auto& f = sample->footprint;
            std::cerr << "master_footprint " << f.elapsed << ' ' << f.threads << ' ' << f.virtual_kib
                      << ' ' << f.rss_kib << ' ' << f.pte_kib << ' ' << f.regions << ' ' << f.descriptors << '\n';
        }
        std::cerr << "exit_usage";
        usage(sample->before);
        usage(after);
        std::cerr << '\n';
        CHECK(c.file_sync_us+c.directory_sync_us<=c.durable-c.saving);
        std::cout << "cut " << at-c.collecting << ' ' << c.saving-c.collecting << ' '
                  << c.durable-c.saving << ' ' << c.file_sync_us << ' '
                  << c.directory_sync_us << ' ' << reaped-c.durable << ' ';
    }
    if (hot) {
        auto elapsed = [](Time a,Time b) { return b ? b-a : -1; };
        if (sample && trace.released) {
            CHECK(reaped<=trace.released);
            CHECK(!noticed || (sample->exiting<=noticed && noticed<=master));
            // Keep partial promotion traces, including a completed directory
            // sync that left no time to accept the loaded checkpoint.
            std::cerr << "promotion_us " << elapsed(sample->exiting,noticed) << ' '
                      << trace.released-reaped << ' ' << elapsed(trace.released,trace.locked) << ' '
                      << elapsed(trace.locked,trace.syncing) << ' ' << elapsed(trace.syncing,trace.synced)
                      << ' ' << elapsed(trace.synced,trace.loaded) << '\n';
            std::cerr << "promotion_thread " << trace.directory_activity << '\n';
            if (trace.load_image_end) {
                CHECK(trace.synced && trace.synced<=trace.load_image_begin &&
                      trace.load_image_begin<=trace.load_image_end && trace.load_image_end<=trace.loaded);
                std::cerr << "load_image_us " << trace.load_image_begin-trace.synced << ' '
                          << trace.load_image_end-trace.synced << '\n';
            }
            if (trace.restored) {
                CHECK(trace.domain_count && trace.domain_count<=trace.restore_sent.size());
                std::cerr << "standby_restore_us " << trace.domain_count;
                Time prior = trace.verified;
                for (const auto* stamps : {&trace.restore_sent,&trace.restore_acked}) {
                    for (std::size_t i=0; i<trace.domain_count; ++i) {
                        const auto stamp = stamps->at(i);
                        CHECK(prior<=stamp && stamp<=trace.restored);
                        std::cerr << ' ' << stamp-trace.verified;
                        prior = stamp;
                    }
                }
                std::cerr << '\n';
            }
            if (trace.durable) {
                const auto& m = trace.intent;
                CHECK(trace.restored && m.closing>=trace.restored && m.directory_end<=trace.durable);
                if (!m.directory_end) {
                    CHECK(layout.standby_rewrite_4k && m.file_begin && m.file_end &&
                          !m.renaming && !m.renamed && !m.directory_begin);
                    std::cerr << "standby_rewrite_us " << m.file_begin-trace.restored << ' '
                              << m.file_end-trace.restored << ' ' << m.closing-trace.restored << '\n';
                } else {
                    std::cerr << "standby_intent_us";
                    for (auto stamp : {m.file_begin,m.file_end,m.closing,m.renaming,m.renamed,
                                       m.directory_begin,m.directory_end})
                        std::cerr << ' ' << elapsed(trace.restored,stamp);
                    std::cerr << ' ' << m.directory_activity << '\n';
                }
                if (trace.first_check) {
                    CHECK(trace.durable<=trace.guard_ready && trace.guard_ready<=trace.first_check);
                    std::cerr << "standby_grant_us " << trace.guard_ready-trace.durable << ' '
                              << trace.first_check-trace.guard_ready << ' ' << at-trace.first_check << '\n';
                    CHECK(trace.domain_count && trace.domain_count<=trace.domain_checks.size());
                    CHECK(trace.first_check==trace.domain_checks.front());
                    std::cerr << "standby_checks_us " << trace.domain_count;
                    Time prior = trace.first_check;
                    for (std::size_t i=0; i<trace.domain_count; ++i) {
                        const auto stamp = trace.domain_checks[i];
                        if (!stamp) break;
                        CHECK(stamp>=prior);
                        std::cerr << ' ' << at-stamp;
                        prior = stamp;
                    }
                    std::cerr << '\n';
                }
            }
            if (trace.presync_begin) {
                CHECK((paired || !follow) && layout.standby_presync && sample->commit.durable<=trace.presync_begin);
                const bool concurrent = !follow && layout.standby_sync_during_release;
                CHECK(trace.presync_begin<=trace.presync_end);
                if (concurrent) {
                    const auto commit = sample->commit.durable;
                    CHECK(commit<=trace.presync_queued && trace.presync_queued<=trace.presync_begin);
                    CHECK(trace.presync_queued<=(audit_wait ? wait_started : master));
                    CHECK(std::max(reaped,trace.presync_end)<=trace.presync_joined && trace.presync_joined<=trace.released);
                    std::cerr << "presync_job_us " << trace.presync_queued-commit << ' '
                              << trace.presync_joined-commit << '\n';
                } else CHECK(trace.presync_end<=(paired ? noticed : master));
                CHECK(!trace.reused_directory_sync || (trace.syncing && trace.syncing==trace.synced));
                std::cerr << "presync_us " << trace.presync_begin-sample->commit.durable << ' '
                          << trace.presync_end-sample->commit.durable << ' '
                          << trace.reused_directory_sync << '\n';
                const auto commit = sample->commit.durable;
                if (layout.parallel_standby_sync && trace.presync_image_begin) {
                    std::cerr << "presync_pair_us " << trace.presync_image_begin-commit << ' '
                              << trace.presync_image_end-commit << ' ' << trace.presync_directory_begin-commit
                              << ' ' << trace.presync_directory_end-commit << '\n';
                } else {
                    std::cerr << "presync_split_us " << elapsed(commit,trace.presync_image_end)
                              << ' ' << trace.presync_directory_begin-commit << '\n';
                }
            } else CHECK(!trace.reused_directory_sync);
        }
        std::cout << "hot " << (ready ? at-ready : 0) << ' '
                  << elapsed(trace.released,trace.verified) << ' '
                  << elapsed(trace.verified,trace.restored) << ' '
                  << elapsed(trace.restored,trace.durable) << ' ';
    }
    const auto remaining = at-returned;
    const auto slack = at-released;
    if (expire) {
        CHECK(!calls && failed(result,Error::InvalidBoundary));
        const auto retained = inspect_stream_checkpoint(dir.path);
        CHECK(retained && retained->previous==first && retained->origin_us+start==at);
        std::cout << "expired_rejected " << slack << '\n';
        return 0;
    }
    if (const auto* d = std::get_if<Diagnostic>(&result)) {
        // Original outcome stays rejected even if the first callback ran.
        if (sample && hot && trace.durable) {
            if (d->code==Error::InvalidBoundary && d->detail=="recovery activation elapsed") {
                CHECK(!rejected_resume && !d->task.empty());
                std::cerr << "standby_reject activation " << d->task << '\n';
            } else if (rejected_resume) {
                CHECK(rejected_resume->activation==at && d->code==Error::CallbackFailed);
                Time earliest = -1;
                std::size_t events = 0, incomplete = 0;
                for (const auto& item : rejected_resume->domains) {
                    const auto& domain = item.second;
                    CHECK(domain.drained && domain.stopped);
                    for (const auto& entry : domain.timing) events += entry.second.size();
                    for (const auto& entry : domain.records) {
                        const auto& row = entry.second;
                        incomplete += row.outcome!=CpuOutcome::Completed;
                        if (!row.started) continue;
                        CHECK(*row.started>=start);
                        if (earliest<0 || *row.started-start<earliest) earliest = *row.started-start;
                    }
                }
                CHECK(events || incomplete);
                std::cerr << "standby_reject timing " << earliest << ' ' << events << ' ' << incomplete << '\n';
            }
        }
        std::cerr << "resume: " << d->detail << '\n';
        std::cout << "rejected " << slack << ' ' << calls << ' ' << remaining << '\n';
        return d->code==Error::InvalidBoundary || d->code==Error::CallbackFailed ? 3 : 1;
    }
    CHECK(calls==1 && delay>=0 && std::get<StreamReport>(result).timing_pass());
    if (hot) CHECK(trace.released>=released && trace.verified>=trace.released &&
                   trace.restored>=trace.verified && trace.durable>=trace.restored && trace.durable<at);
    const auto final = inspect_stream_checkpoint(dir.path);
    CHECK(final && final->origin_us+start==at && final->next_begin_us==end);
    if (follow) {
        CHECK(prepared==(paired ? (primary_windows+1)/2 : primary_windows) && final->previous.epoch==next.epoch &&
              final->previous.session!=first.session && final->previous.master_boot!=first.master_boot);
    } else CHECK(final->previous==next);
    std::cout << "resumed " << slack << ' ' << delay << '\n';
}
