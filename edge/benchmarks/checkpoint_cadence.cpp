// Linux host measurement of the stream file sequence in isolation.
// No DAG, subprocesses, fault injection or recovery authority.
#include "../src/durable.hpp"

#include <algorithm>
#include <array>
#include <charconv>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <string_view>
#include <thread>

namespace {
using namespace andormu::edge;
using namespace std::chrono;
using detail::DurableFile;
namespace fs = std::filesystem;

bool measure(const fs::path& parent,int run,int first_ms) {
    auto path = (parent/"checkpoint-XXXXXX").string();
    if (!mkdtemp(path.data())) return false;
    auto file = DurableFile::open(path,true);
    if (!file) return false;
    ipc::wire::Writer marker,body(DurableFile::window_bytes);
    marker.put(1);
    const auto origin = steady_clock::now();
    auto elapsed = [&] { return duration_cast<microseconds>(steady_clock::now()-origin).count(); };
    auto us = [](nanoseconds n) { return duration_cast<microseconds>(n).count(); };
    for (int version=1; version<=6; ++version) {
        detail::SyncTimes intent,save;
        detail::StageTimes stage;
        if (!file->save(marker,&intent,true)) return false;
        marker.bytes.clear();
        marker.put(version+1);
        const auto begin = elapsed();
        if (!file->stage_window(marker,true,DurableFile::window_bytes,&stage)) return false;
        const auto ready = elapsed();
        const bool reserved = file->reserved();
        const auto due = milliseconds(first_ms+100*(version-1));
        std::this_thread::sleep_until(origin+due);
        body.bytes.assign(DurableFile::window_bytes,0);
        std::fill_n(body.bytes.begin(),2048,static_cast<unsigned char>(version));
        const auto start = elapsed();
        if (!file->save_window(body,&save)) return false;
        const auto end = elapsed();
        if (file->load()!=body.bytes) return false;
        std::cout << run << ' ' << first_ms << ' ' << version << ' ' << reserved
                  << ' ' << us(intent.file) << ' ' << us(intent.directory)
                  << ' ' << begin << ' ' << ready << ' ' << us(stage.intent) << ' ' << us(stage.window)
                  << ' ' << start << ' ' << end << ' ' << us(save.file) << ' ' << us(save.directory)
                  << ' ' << save.file_span.cpu_ns << ' ' << save.file_span.voluntary
                  << ' ' << save.file_span.involuntary << ' ' << save.directory_span.cpu_ns
                  << ' ' << save.directory_span.voluntary << ' ' << save.directory_span.involuntary << '\n';
    }
    file.reset();
    // On failure leave the private directory intact for inspection.
    return std::cout.flush() && fs::remove(fs::path(path)/"image") &&
           fs::remove(fs::path(path)/"lock") && fs::remove(path);
}
}  // namespace

int main(int argc,char** argv) {
    if (argc!=3) {
        std::cerr << "usage: edge_checkpoint_cadence PARENT RUNS (multiple of 6, max 120)\n";
        return 2;
    }
    const std::string_view arg(argv[2]);
    int runs = 0;
    auto end = arg.data()+arg.size();
    auto parsed = std::from_chars(arg.data(),end,runs);
    if (parsed.ec!=std::errc{} || parsed.ptr!=end || runs<6 || runs>120 || runs%6) return 2;
    constexpr std::array first_ms{90,140,190,190,140,90};
    std::cout << "run first_ms version reserved marker_file_us marker_dir_us stage_begin_us stage_end_us "
                 "stage_intent_us stage_window_us save_begin_us save_end_us file_us dir_us "
                 "file_cpu_ns file_voluntary file_involuntary dir_cpu_ns dir_voluntary dir_involuntary\n";
    for (int i=0; i<runs; ++i)
        if (!measure(argv[1],i,first_ms[i%first_ms.size()])) return 1;
    return 0;
}
