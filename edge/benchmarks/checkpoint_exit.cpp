// Isolate abrupt process exit from scheduling, IPC and standby promotion.
// Create a fresh directory per sample and verify the committed body after reap.
#include "../src/durable.hpp"

#include <algorithm>
#include <cerrno>
#include <charconv>
#include <condition_variable>
#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <mutex>
#include <new>
#include <string_view>
#include <sys/mman.h>
#include <sys/resource.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>

namespace {
using namespace andormu::edge;
using namespace std::chrono;
using detail::DurableFile;
namespace fs = std::filesystem;

struct Sample {
    rusage before{};
    Time start = 0;
};

Time now() { return duration_cast<microseconds>(steady_clock::now().time_since_epoch()).count(); }
Time us(timeval t) { return Time(t.tv_sec)*1000000+t.tv_usec; }

[[noreturn]] void leave(Sample& sample) {
    if (getrusage(RUSAGE_SELF,&sample.before)) _exit(1);
    sample.start = now();
    _exit(23);
}

[[noreturn]] void child(Sample& sample,const std::string& path,int state,bool threaded,
                        const ipc::wire::Writer& body) {
    std::unique_ptr<DurableFile> file;
    if (state) {
        file = DurableFile::open(path,true);
        ipc::wire::Writer marker;
        marker.put(1);
        if (!file || !file->save(marker)) _exit(1);
        if (state>1) {
            marker.bytes.clear();
            marker.put(2);
            if (!file->stage_window(marker,state==3) || !file->reserved()) _exit(1);
        }
        if (!file->save_window(body)) _exit(1);
    }
    if (!threaded) leave(sample);
    std::mutex mutex;
    std::condition_variable changed;
    bool ready = false;
    std::thread idle([&] {
        std::unique_lock lock(mutex);
        ready = true;
        changed.notify_one();
        for (;;) changed.wait(lock);
    });
    std::unique_lock lock(mutex);
    changed.wait(lock,[&] { return ready; });
    leave(sample);
}

bool measure(Sample& sample,const fs::path& parent,int round,int mode) {
    auto path = (parent/"exit-XXXXXX").string();
    if (!mkdtemp(path.data())) return false;
    const auto state = mode/2;
    ipc::wire::Writer body(DurableFile::window_bytes);
    body.bytes.assign(DurableFile::window_bytes,0);
    std::fill_n(body.bytes.begin(),2048,static_cast<unsigned char>(1+round));
    sample = {};
    const auto pid = fork();
    if (pid<0) return false;
    if (!pid) {
        try { child(sample,path,state,mode%2,body); }
        catch (...) { _exit(1); }
    }
    int status{};
    pid_t result;
    rusage after{};
    do { result = wait4(pid,&status,0,&after); } while (result<0 && errno==EINTR);
    const auto end = now();
    if (result!=pid || !WIFEXITED(status) || WEXITSTATUS(status)!=23 ||
        !sample.start || end<sample.start) return false;
    if (state) {
        auto verify = DurableFile::inspect(path);
        if (!verify || verify->load()!=body.bytes) return false;
        verify.reset();
        if (!fs::remove(fs::path(path)/"image") || !fs::remove(fs::path(path)/"lock")) return false;
    }
    const auto& before = sample.before;
    const auto cpu = us(after.ru_utime)+us(after.ru_stime)-us(before.ru_utime)-us(before.ru_stime);
    if (cpu<0 || !fs::remove(path)) return false;
    std::cout << round << ' ' << state << ' ' << mode%2 << ' ' << end-sample.start << ' '
              << cpu << ' ' << after.ru_nvcsw-before.ru_nvcsw << ' '
              << after.ru_nivcsw-before.ru_nivcsw << ' ' << after.ru_oublock-before.ru_oublock << '\n';
    return bool(std::cout.flush());
}
}  // namespace

int main(int argc,char** argv) {
    if (argc!=3) {
        std::cerr << "usage: edge_checkpoint_exit PARENT EVEN_ROUNDS\n";
        return 2;
    }
    int rounds = 0;
    std::string_view count(argv[2]);
    auto end = count.data()+count.size();
    auto parsed = std::from_chars(count.data(),end,rounds);
    if (parsed.ec!=std::errc{} || parsed.ptr!=end || rounds<2 || rounds>120 || rounds%2) return 2;
    void* page = mmap(nullptr,sizeof(Sample),PROT_READ|PROT_WRITE,MAP_SHARED|MAP_ANONYMOUS,-1,0);
    if (page==MAP_FAILED) return 1;
    auto* sample = new (page) Sample{};
    std::cout << "round state threaded wall_us cpu_us voluntary involuntary output_blocks\n" << std::flush;
    for (int i=0; i<rounds; ++i)
        for (int j=0; j<8; ++j)
            if (!measure(*sample,argv[1],i,i%2 ? 7-j : j)) return 1;
    return munmap(page,sizeof(Sample)) ? 1 : 0;
}
