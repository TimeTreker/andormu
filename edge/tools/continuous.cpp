#include "continuous.hpp"
#include "andormu/edge/mock.hpp"
#include "andormu/edge/rolling.hpp"

#include <atomic>
#include <charconv>
#include <csignal>
#include <fstream>
#include <iostream>
#include <string_view>

using namespace andormu::edge;
namespace {
std::atomic<bool> stopping{false};
static_assert(std::atomic<bool>::is_always_lock_free);
void interrupt(int) { stopping.store(true,std::memory_order_relaxed); }

int fail(const Diagnostic& d) {
    std::cerr << "Continuous run failed at " << d.task << ": " << d.detail << '\n';
    return 1;
}
}  // namespace

int continuous(const Dag& dag,int argc,char** argv) {
    RollingOptions options{dag.window_us};
    bool receipts = false;
    for (int i=5; i<argc; ++i) {
        const std::string_view key = argv[i];
        if (key=="--receipts" && !receipts) { receipts = true; continue; }
        if (key=="--windows" && i+1<argc && !options.windows) {
            const std::string_view arg = argv[++i];
            const auto end = arg.data()+arg.size();
            const auto parsed = std::from_chars(arg.data(),end,options.windows);
            if (parsed.ec==std::errc{} && parsed.ptr==end && options.windows>0) continue;
        }
        std::cerr << "Expected optional --windows N and --receipts\n";
        return 2;
    }
    std::ifstream file(argv[4]);
    if (!file) return fail({Error::InvalidProgram,{},"cannot open Mock profile"});
    auto loaded = load_mocks(dag,file);
    if (auto* d = std::get_if<Diagnostic>(&loaded)) return fail(*d);
    const auto& ops = std::get<MockOperators>(loaded);
    std::signal(SIGINT,interrupt);
    std::signal(SIGTERM,interrupt);
    RollingHooks hooks;
    hooks.bind = [&](const Task& task){return bind_mock(ops,task.id);};
    hooks.stop = []{return stopping.load(std::memory_order_relaxed);};
    hooks.retired = [&](const Plan& plan,const CpuReport& report) {
        std::map<std::string_view,const Slot*> slots;
        if (receipts)
            for (const auto& s : plan.slots()) slots.emplace(s.task.id,&s);
        std::size_t completed = 0, missed = 0, over = 0, missing = 0;
        for (const auto& r : report.records) {
            if (receipts) rolling_receipt(r,*slots.at(r.task));
            completed += r.outcome==CpuOutcome::Completed;
            missed += r.issue && r.issue->code==Error::MissedSlot;
            missing += r.issue && r.issue->code==Error::MissingInput;
            over += r.started && r.overrun;
        }
        std::cout << "{\"kind\":\"window\",\"clock\":\"steady\",\"mock\":true,\"begin_us\":"
                  << plan.boundary().at << ",\"end_us\":" << plan.boundary().at+dag.window_us
                  << ",\"tasks\":" << report.records.size() << ",\"completed\":" << completed
                  << ",\"missed_slots\":" << missed << ",\"missing_inputs\":" << missing
                  << ",\"overruns\":" << over << ",\"imports\":" << plan.boundary().outputs.size()
                  << ",\"pressure_samples\":" << report.pressure.samples
                  << ",\"pressure_active\":" << report.pressure.active_samples
                  << ",\"extra_polls\":" << report.waiting.extra_polls
                  << ",\"degraded\":" << std::boolalpha << report.degraded
                  << ",\"timing_stopped\":" << report.timing_stopped << "}\n";
        return bool(std::cout.flush());
    };
    auto result = run_rolling(dag.graph,options,std::move(hooks));
    if (auto* d = std::get_if<Diagnostic>(&result)) return fail(*d);
    const auto& s = std::get<RollingReport>(result);
    std::cout << "{\"kind\":\"rolling_summary\",\"clock\":\"steady\",\"mock\":true,\"windows\":"
              << s.windows << ",\"tasks\":" << s.tasks << ",\"completed\":" << s.completed
              << ",\"missed_slots\":" << s.missed_slots << ",\"overruns\":" << s.overruns
              << ",\"peak_history\":" << s.peak_history << ",\"requested_stop\":" << std::boolalpha
              << s.requested_stop << ",\"degraded\":" << s.degraded << ",\"timing_stopped\":"
              << s.timing_stopped << ",\"timing_pass\":" << s.timing_pass() << "}\n";
    if (!std::cout.flush()) return 1;
    return s.timing_pass() ? 0 : 3;
}
