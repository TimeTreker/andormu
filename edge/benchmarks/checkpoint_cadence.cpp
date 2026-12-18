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

bool measure(const fs::path& parent,int run,int first_ms,int stage_us) {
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
        // The first plan has no activation origin yet. Later plans use
        // absolute deadlines, even if an earlier barrier ran past its slot.
        const auto due = milliseconds(first_ms+100*(version-1));
        if (stage_us && version>1)
            std::this_thread::sleep_until(origin+due-milliseconds(100)+microseconds(stage_us));
        const auto begin = elapsed();
        if (!file->stage_window(marker,true,DurableFile::window_bytes,&stage)) return false;
        const auto ready = elapsed();
        const bool reserved = file->reserved();
        std::this_thread::sleep_until(origin+due);
        const bool implicit = stage_us && reserved;
        body.bytes.assign(implicit ? 2048 : DurableFile::window_bytes,0);
        std::fill_n(body.bytes.begin(),2048,static_cast<unsigned char>(version));
        const auto start = elapsed();
        const bool ok = implicit ? file->save_padded_window(body,&save) : file->save_window(body,&save);
        const auto end = elapsed();
        if (!ok) return false;
        if (implicit) body.bytes.resize(DurableFile::window_bytes);
        if (file->load()!=body.bytes) return false;
        std::cout << run << ' ' << first_ms << ' ' << version << ' ' << reserved
                  << ' ' << us(intent.file) << ' ' << us(intent.directory)
                  << ' ' << begin << ' ' << ready << ' ' << us(stage.intent) << ' ' << us(stage.window)
                  << ' ' << start << ' ' << end << ' ' << us(save.file) << ' ' << us(save.directory)
                  << ' ' << save.file_span.cpu_ns << ' ' << save.file_span.voluntary
                  << ' ' << save.file_span.involuntary << ' ' << save.directory_span.cpu_ns
                  << ' ' << save.directory_span.voluntary << ' ' << save.directory_span.involuntary;
        if (stage_us) std::cout << ' ' << stage_us;
        std::cout << '\n';
    }
    file.reset();
    // On failure leave the private directory intact for inspection.
    return std::cout.flush() && fs::remove(fs::path(path)/"image") &&
           fs::remove(fs::path(path)/"lock") && fs::remove(path);
}
}  // namespace

int main(int argc,char** argv) {
    const bool paired = argc==5 && std::string_view(argv[3])=="--compare-stage-us";
    if (argc!=3 && !paired) {
        std::cerr << "usage: edge_checkpoint_cadence PARENT RUNS [--compare-stage-us OFFSET]\n";
        return 2;
    }
    const std::string_view arg(argv[2]);
    int runs = 0;
    auto end = arg.data()+arg.size();
    auto parsed = std::from_chars(arg.data(),end,runs);
    if (parsed.ec!=std::errc{} || parsed.ptr!=end || runs<6 || runs>120 || runs%6) return 2;
    int alternate = 0;
    if (paired) {
        const std::string_view offset(argv[4]);
        end = offset.data()+offset.size();
        parsed = std::from_chars(offset.data(),end,alternate);
        if (parsed.ec!=std::errc{} || parsed.ptr!=end || alternate<=2500 ||
            alternate>=100000 || runs%12) return 2;
    }
    constexpr std::array first_ms{90,140,190,190,140,90};
    std::cout << "run first_ms version reserved marker_file_us marker_dir_us stage_begin_us stage_end_us "
                 "stage_intent_us stage_window_us save_begin_us save_end_us file_us dir_us "
                 "file_cpu_ns file_voluntary file_involuntary dir_cpu_ns dir_voluntary dir_involuntary";
    if (paired) std::cout << " stage_us";
    std::cout << '\n';
    for (int i=0; i<runs; ++i) {
        const auto start = first_ms[(paired ? i/4 : i)%first_ms.size()];
        const int stage = !paired ? 0 : (i%4==1 || i%4==2) ? alternate : 2500;
        if (!measure(argv[1],i,start,stage)) return 1;
    }
    return 0;
}
