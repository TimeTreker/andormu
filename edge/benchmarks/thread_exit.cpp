// Reproduce the stream_coverage observation without a DAG, workers or disk
// barriers. A timeout remains a failed sample even if the task vanishes.
#include "../tests/thread_observation.hpp"

#include <charconv>
#include <string_view>
#include <sys/syscall.h>
#include <unistd.h>

using namespace andormu::edge;

int main(int argc,char** argv) {
    using namespace std::chrono;
    CHECK(argc==2);
    const std::string_view text(argv[1]);
    int count = 0;
    const auto end = text.data()+text.size();
    const auto parsed = std::from_chars(text.data(),end,count);
    CHECK(parsed.ec==std::errc{} && parsed.ptr==end && count>0 && count<=100000);
    int missed = 0;
    for (int i=0;i<count;++i) {
        pid_t tid = 0;
        steady_clock::time_point returning;
        std::thread t([&] {
            tid = syscall(SYS_gettid);
            returning = steady_clock::now();
        });
        t.join();
        const auto joined = steady_clock::now();
        CHECK(tid>0 && !t.joinable() && returning<=joined);
        test::ThreadObservation sample;
        if (test::observe_single_thread(sample)) continue;
        ++missed;
        // Only an observation after the deadline, never an exit verdict.
        std::ifstream status("/proc/self/task/"+std::to_string(tid)+"/status");
        std::string line;
        while (std::getline(status,line) && line.rfind("State:",0)!=0) {}
        const auto visibility = test::follow_task(tid,sample);
        std::cout << "iteration=" << i << " tid=" << tid
                  << " return_to_join_us=" << duration_cast<microseconds>(joined-returning).count()
                  << " threads=" << sample.threads << " samples=" << sample.samples
                  << " elapsed_us=" << sample.elapsed_us << " last_read_us=" << sample.last_read_us
                  << " observer_cpu_ns=" << sample.observer.cpu_ns
                  << " voluntary=" << sample.observer.voluntary
                  << " involuntary=" << sample.observer.involuntary
                  << " last_present_us=" << visibility.last_present_us
                  << " first_absent_us=" << visibility.first_absent_us
                  << " lookup_error=" << visibility.error
                  << " later=" << (line.rfind("State:",0)==0 ? line : "unavailable") << '\n';
    }
    std::cout << "joined=" << count << " missed=" << missed << '\n';
    return missed ? 1 : 0;
}
