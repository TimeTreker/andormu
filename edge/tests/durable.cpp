#include "andormu/edge/arbiter.hpp"
#include "../src/durable.hpp"
#include "recovery_fixture.hpp"
#include <atomic>
#include <cerrno>
#include <thread>
#include <fcntl.h>
#include <string_view>
#include <sys/socket.h>
#include <sys/stat.h>

using namespace andormu::edge;
using namespace std::chrono_literals;
using ipc::Status;

enum class Fault { None, Interrupted, Full, FileSync, Replace, DirSync, Trailer, ShortPage, SealSync, FollowingSync };
#ifdef EDGE_TEST_IO_ERRORS
// Arm only in the child, after opening the existing ledger. Record each
// injection to ensure a changed syscall path cannot silently skip a case.
static std::atomic<Fault> armed{Fault::None};
static int writes = 0;
static std::size_t written = 0;
static bool measure = false;
static int fault(int code) {
    armed = Fault::None;
    errno = code;
    return -1;
}
extern "C" ssize_t __real_write(int,const void*,size_t);
extern "C" ssize_t __wrap_write(int fd,const void* data,size_t size) {
    if (armed==Fault::ShortPage) {
        CHECK(size==4096 && reinterpret_cast<std::uintptr_t>(data)%4096==0);
        CHECK((fcntl(fd,F_GETFL)&O_DIRECT)!=0);
        armed = Fault::None;
        return 2048;
    }
    if (measure) written += size;
    if (armed==Fault::Trailer && ++writes==2) return fault(ENOSPC);
    if (armed==Fault::Interrupted || armed==Fault::Full) {
        ++writes;
        if (writes==1) return __real_write(fd,data,size/2);
        if (armed==Fault::Full) return fault(ENOSPC);
        return fault(EINTR);
    }
    return __real_write(fd,data,size);
}
extern "C" int __real_fsync(int);
extern "C" int __real_fdatasync(int);
extern "C" int __wrap_fdatasync(int fd) {
    if (armed==Fault::SealSync && ++writes==2) return fault(EIO);
    if (armed==Fault::FileSync) return fault(EIO);
    return __real_fdatasync(fd);
}
extern "C" int __wrap_fsync(int fd) {
    if (armed==Fault::FollowingSync && ++writes==2) return fault(EIO);
    if (armed==Fault::FileSync || armed==Fault::DirSync) {
        struct stat st{};
        CHECK(fstat(fd,&st)==0);
        if ((armed==Fault::FileSync && S_ISREG(st.st_mode)) ||
            (armed==Fault::DirSync && S_ISDIR(st.st_mode))) return fault(EIO);
    }
    return __real_fsync(fd);
}
static int link_error = 0, fallback_links = 0;
extern "C" int __real_linkat(int,const char*,int,const char*,int);
extern "C" int __wrap_linkat(int from,const char* a,int to,const char* b,int flags) {
    if (link_error) {
        CHECK(from>=0 && !*a && flags==AT_EMPTY_PATH && std::string_view(b)=="pending");
        errno = link_error;
        link_error = 0;
        return -1;
    }
    if (flags==AT_SYMLINK_FOLLOW) ++fallback_links;
    return __real_linkat(from,a,to,b,flags);
}
extern "C" int __real_renameat(int,const char*,int,const char*);
extern "C" int __wrap_renameat(int from,const char* a,int to,const char* b) {
    if (armed==Fault::Replace) return fault(EIO);
    return __real_renameat(from,a,to,b);
}
#endif

namespace {
constexpr RunId anchor{1,10,7,41}, next{1,10,8,42}, later{1,10,9,43};
constexpr Ruling first{{15,81,anchor,next,16,20},Verdict::Commit};
constexpr Ruling second{{16,82,next,later,30,35},Verdict::Abort};
Time clock_at() { return 5; }

int pins(const struct stat& image,int* found=nullptr) {
    int count = 0;
    for (const auto& entry : std::filesystem::directory_iterator("/proc/self/fd")) {
        const int fd = std::stoi(entry.path().filename().string());
        struct stat st{};
        if (fstat(fd,&st) || st.st_dev!=image.st_dev || st.st_ino!=image.st_ino) continue;
        // Once unpinned, an inode number may be recycled for an anonymous
        // staging file. Only O_PATH references count toward this bound.
        const int flags = fcntl(fd,F_GETFL);
        CHECK(flags>=0);
        if (!(flags&O_PATH)) continue;
        if (found) *found = fd;
        CHECK(fcntl(fd,F_GETFD)==FD_CLOEXEC);
        ++count;
    }
    return count;
}

void padded_image() {
    using detail::DurableFile;
    Directory dir;
    auto owner = DurableFile::open(dir.path,true);
    CHECK(owner);
    const auto path = dir.path+"/image";
    for (auto padding : {0u,1u,255u,256u,257u,1024u,16384u,32768u}) {
        ipc::wire::Writer body(DurableFile::limit);
        body.put(0x0a0b0c0d);
        body.bytes.resize(body.bytes.size()+padding);
        CHECK(owner->save(body));
        std::ifstream f(path,std::ios::binary);
        const ipc::Packet image{std::istreambuf_iterator<char>(f),{}};
        CHECK(image.size()==body.bytes.size()+DurableFile::envelope_bytes);
        // Byte-at-a-time reference for both full and partial padding blocks.
        std::uint64_t hash = 14695981039346656037ULL;
        for (std::size_t i=0; i<image.size()-8; ++i) hash = (hash^image[i])*1099511628211ULL;
        ipc::wire::Reader r{image};
        r.pos = image.size()-8;
        CHECK(r.get()==hash && r.done());
        ipc::Packet scratch(DurableFile::window_bytes+DurableFile::envelope_bytes,0xa5);
        const auto* storage = scratch.data();
        const auto fit = image.size()<=scratch.capacity();
        auto loaded = owner->load(body.bytes.size(),{},std::move(scratch));
        CHECK(loaded==body.bytes && (!fit || loaded.data()==storage));
        CHECK(owner->load(body.bytes.size()-1,{},image).empty());
        std::fstream changed(path,std::ios::binary|std::ios::in|std::ios::out);
        changed.seekp(-9,std::ios::end);
        CHECK(changed.put('!').flush());
        CHECK(owner->load(DurableFile::limit,{},image).empty());
    }
}

void implicit_padding() {
    using detail::DurableFile;
    Directory dir;
    auto owner = DurableFile::open(dir.path,true);
    ipc::wire::Writer intent,body;
    intent.put(21);
    body.bytes.assign(333,0);
    body.bytes[0] = 0xf1;
    CHECK(owner && owner->save(intent) && !owner->save_padded_window(body));
    for (auto zeros : {1u,255u,4095u,4096u,4097u,65539u,1048576u}) {
        auto expected = body.bytes;
        expected.resize(body.bytes.size()+zeros);
        CHECK(owner->stage_window(intent,false,expected.size()));
        if (!owner->reserved()) {
            CHECK(!owner->save_padded_window(body));
            return;
        }
        ipc::wire::Writer invalid(DurableFile::limit);
        CHECK(!owner->save_padded_window(invalid));
        invalid.bytes = expected;
        CHECK(!owner->save_padded_window(invalid));
        invalid.bytes.push_back(0);
        CHECK(!owner->save_padded_window(invalid));
        detail::SyncTimes times;
        CHECK(owner->save_padded_window(body,&times) && !owner->save_padded_window(body));
        CHECK(times.written_bytes==body.bytes.size()+DurableFile::envelope_bytes-256);
        struct stat st{};
        CHECK(!stat((dir.path+"/image").c_str(),&st));
        CHECK(times.blocks_before>=0 && times.blocks_after==st.st_blocks);
        CHECK(owner->load()==expected && owner->save(intent));
    }
#ifdef EDGE_TEST_IO_ERRORS
    CHECK(owner->stage_window(intent) && owner->reserved());
    writes = 0;
    armed = Fault::Trailer;
    CHECK(!owner->save_padded_window(body) && armed==Fault::None && writes==2);
    CHECK(!owner->owned());
    owner.reset();
    auto recovered = DurableFile::open(dir.path,false);
    CHECK(recovered && recovered->load()==intent.bytes);
#endif
}

void staged_padding() {
    using detail::DurableFile;
    Directory dir;
    auto owner = DurableFile::open(dir.path,true);
    ipc::wire::Writer intent,body;
    intent.put(11);
    CHECK(owner && owner->save(intent));
    for (auto padding : {0u,4095u,4096u,4097u,15479u}) {
        body.bytes.assign(DurableFile::window_bytes-padding,0xa5);
        body.bytes.resize(DurableFile::window_bytes);
        CHECK(owner->stage_window(intent));
#ifdef EDGE_TEST_IO_ERRORS
        const bool reserved = owner->reserved();
        measure = true;
        written = 0;
#endif
        detail::SyncTimes times;
        CHECK(owner->save_window(body,&times));
        CHECK(times.blocks_before>=0 && times.blocks_after>=0);
#ifdef EDGE_TEST_IO_ERRORS
        measure = false;
        CHECK(times.written_bytes==written);
        const auto skipped = reserved && padding>=4096 ? padding/256*256 : 0;
        CHECK(written+skipped==body.bytes.size()+DurableFile::envelope_bytes);
#endif
        CHECK(owner->load()==body.bytes && owner->save(intent));
    }
#ifdef EDGE_TEST_IO_ERRORS
    CHECK(owner->stage_window(intent));
    if (owner->reserved()) {
        writes = 0;
        armed = Fault::Trailer;
        CHECK(!owner->save_window(body) && armed==Fault::None && writes==2);
        CHECK(!owner->owned() && !owner->save_window(body));
        owner.reset();
        auto recovered = DurableFile::open(dir.path,false);
        CHECK(recovered && recovered->load()==intent.bytes);
    }
#endif
}

void direct_window() {
    using detail::DurableFile;
    constexpr auto capacity = DurableFile::direct_bytes-DurableFile::envelope_bytes;
    for (auto error : {Fault::None,Fault::ShortPage,Fault::FileSync,Fault::Replace,Fault::DirSync}) {
        Directory dir;
        auto owner = DurableFile::open(dir.path,true);
        ipc::wire::Writer active,intent,body;
        active.put(1);
        intent.put(2);
        body.bytes.assign(capacity,42);
        CHECK(owner && owner->save(active));
        CHECK(!owner->stage_window(intent,false,capacity+1,nullptr,true));
        const int fd = open(dir.path.c_str(),O_TMPFILE|O_DIRECT|O_WRONLY|O_CLOEXEC,0600);
        if (fd<0) {
            CHECK(errno==EOPNOTSUPP || errno==EINVAL || errno==EISDIR);
            CHECK(!owner->stage_window(intent,false,capacity,nullptr,true));
            return;
        }
        CHECK(!close(fd));
        CHECK(owner->stage_window(intent,false,capacity,nullptr,true) && owner->reserved());
#ifdef EDGE_TEST_IO_ERRORS
        armed = error;
#else
        if (error!=Fault::None) return;
#endif
        detail::SyncTimes times;
        if (error==Fault::None) {
            CHECK(owner->save_window(body,&times) && times.written_bytes==4096);
            CHECK(times.file_span.begin && times.directory_span.begin>=times.file_span.end);
            CHECK(owner->load()==body.bytes && owner->save(intent));
            CHECK(owner->stage_window(active,false,capacity,nullptr,true));
            body.bytes.push_back(99);
            CHECK(owner->save_window(body,&times) && times.written_bytes==4097);
            CHECK(owner->load()==body.bytes && owner->save(active));
        } else {
            CHECK(!owner->save_window(body,&times) && !owner->owned());
#ifdef EDGE_TEST_IO_ERRORS
            CHECK(armed==Fault::None);
#endif
            owner.reset();
            auto recovered = DurableFile::open(dir.path,false);
            CHECK(recovered && recovered->load()==(error==Fault::DirSync ? body.bytes : active.bytes));
        }
    }
}

void deferred_reclaim(bool marker,bool checkpoint,bool early) {
    using detail::DurableFile;
    Directory dir;
    auto owner = DurableFile::open(dir.path,true);
    ipc::wire::Writer active,next,body;
    active.put(11);
    next.put(12);
    body.put(13);
    CHECK(owner && owner->save(active));
    struct stat first{},second{},cut{};
    CHECK(!stat((dir.path+"/image").c_str(),&first));
    CHECK(owner->stage_window(next,marker));
    const int expected = owner->reserved() && marker;
    const int held = owner->reserved() && checkpoint;
    CHECK(!owner->release_retired()); // still awaiting the cut
    CHECK(pins(first)==expected && owner->load()==active.bytes);
    CHECK(owner->save_window(body) && owner->load()==body.bytes);
    CHECK(!stat((dir.path+"/image").c_str(),&cut));
    CHECK(pins(first)==expected && !owner->save(active,nullptr,checkpoint) && !pins(cut));
    CHECK(!owner->release_retired()); // the next intent is still private
    CHECK(owner->save(next,nullptr,checkpoint) && owner->load()==next.bytes);
    CHECK(pins(first)==expected && pins(cut)==held);
    CHECK(!stat((dir.path+"/image").c_str(),&second));
    if (early) {
        CHECK(owner->release_retired() && owner->release_retired());
        CHECK(!pins(first) && !pins(cut) && owner->load()==next.bytes);
    }
    CHECK(owner->stage_window(active,marker));
    CHECK(!pins(first) && !pins(cut) && pins(second)==expected);
    owner.reset();
    auto view = DurableFile::inspect(dir.path);
    CHECK(!pins(second) && view && !view->release_retired() && view->load()==next.bytes);
}

void failed_reclaim() {
    using detail::DurableFile;
    Directory dir;
    auto owner = DurableFile::open(dir.path,true);
    ipc::wire::Writer active,intent,body;
    active.put(1);
    intent.put(2);
    body.put(3);
    CHECK(owner && owner->save(active) && owner->stage_window(intent,true));
    if (!owner->reserved()) return; // no O_TMPFILE support, no pinned inode
    struct stat original{};
    CHECK(!stat((dir.path+"/image").c_str(),&original));
    CHECK(owner->save_window(body) && owner->save(intent));
    // Lose only the fixture's pin. No new descriptor before release_retired.
    int fd = -1;
    CHECK(pins(original,&fd)==1 && fd>=0);
    CHECK(!close(fd));
    CHECK(!owner->release_retired() && !owner->owned());
    CHECK(!owner->stage_window(active) && !owner->save(active));
    owner.reset();
    auto view = DurableFile::inspect(dir.path);
    CHECK(view && view->load()==intent.bytes);
}

void paired_markers() {
    using detail::DurableFile;
    auto immediate = anchor;
    ++immediate.version;
    auto following = immediate;
    ++following.version;
    const auto active = DurableFile::page_marker(anchor);
    const auto first_page = DurableFile::page_marker(immediate);
    const auto second_page = DurableFile::page_marker(following);
    ipc::wire::Writer cut;
    cut.string("cpu-cut-3");
    cut.bytes.resize(first_page.bytes.size(),27);
    for (bool prelink : {false,true}) {
        Directory dir;
        auto owner = DurableFile::open(dir.path,true);
        CHECK(owner && owner->save(active));
        detail::StageTimes times;
        CHECK(!owner->stage_marker_pair({},nullptr));
        CHECK(owner->stage_marker_pair(immediate,&times));
        const bool paired = times.following.has_value();
        CHECK(!times.reused && (!paired || *times.following<=times.intent));
        CHECK(!owner->save(first_page) && !owner->save(second_page));
        CHECK(!std::filesystem::exists(dir.path+"/pending"));
        CHECK(owner->reserve_marker(anchor,prelink) && owner->load()==active.bytes);
        CHECK(owner->save_window(cut) && owner->load()==cut.bytes);
        CHECK(!owner->save(second_page) && owner->save(first_page,nullptr,true));
        CHECK(owner->load()==first_page.bytes);
        if (paired) {
            auto changed = following;
            ++changed.epoch;
            CHECK(!owner->save(second_page) && !owner->stage_marker_pair(changed,nullptr));
            CHECK(!owner->stage_next_intent(second_page,cut.bytes.size(),nullptr,false));
        }
        CHECK(owner->stage_marker_pair(following,&times));
        CHECK(times.reused==paired && !times.following && (!paired || times.intent==0ns));
        CHECK(owner->reserve_marker(immediate,prelink));
        CHECK(!owner->save(second_page) && owner->save_window(cut));
        detail::SyncTimes publish;
        CHECK(owner->save(second_page,&publish) && publish.directory_span.begin);
        CHECK(!paired || !publish.file_span.begin);
        CHECK(owner->load()==second_page.bytes);
        owner.reset();
        auto recovered = DurableFile::open(dir.path,false);
        CHECK(recovered && recovered->load()==second_page.bytes);
    }
    Directory dir;
    auto owner = DurableFile::open(dir.path,true);
    CHECK(owner && owner->save(active));
    auto last = anchor;
    last.version = UINT64_MAX;
    detail::StageTimes end;
    CHECK(owner->stage_marker_pair(last,&end) && !end.following && !end.reused);
    owner.reset();
    // Dropping a speculative marker never replaces the active image.
    owner = DurableFile::open(dir.path,false);
    CHECK(owner && owner->load()==active.bytes);
#ifdef EDGE_TEST_IO_ERRORS
    const int probe = open(dir.path.c_str(),O_TMPFILE|O_WRONLY|O_CLOEXEC,0600);
    if (probe<0) {
        CHECK(errno==EOPNOTSUPP || errno==EINVAL || errno==EISDIR);
        return;
    }
    CHECK(!close(probe));
    writes = 0;
    armed = Fault::FollowingSync;
    CHECK(!owner->stage_marker_pair(immediate,nullptr) && armed==Fault::None);
    CHECK(!owner->owned() && !owner->reserve_marker(anchor) && !owner->save(first_page));
    owner.reset();
    auto recovered = DurableFile::open(dir.path,false);
    CHECK(recovered && recovered->load()==active.bytes);
#endif
}

void direct_intent() {
    using detail::DurableFile;
    constexpr auto size = DurableFile::direct_bytes-DurableFile::envelope_bytes;
    auto next = anchor;
    ++next.version;
    const auto active = DurableFile::page_marker(anchor), intent = DurableFile::page_marker(next);
    for (auto fault : {Fault::None,Fault::ShortPage,Fault::FileSync}) {
#ifndef EDGE_TEST_IO_ERRORS
        if (fault!=Fault::None) break;
#endif
        Directory dir;
        auto owner = DurableFile::open(dir.path,true);
        CHECK(owner && owner->save(active));
        const int fd = open(dir.path.c_str(),O_TMPFILE|O_DIRECT|O_WRONLY|O_CLOEXEC,0600);
        if (fd<0) {
            CHECK(errno==EOPNOTSUPP || errno==EINVAL || errno==EISDIR);
            CHECK(!owner->stage_next_intent(intent,size,nullptr,false,true) && !owner->owned());
            return;
        }
        CHECK(!close(fd));
        CHECK(!owner->stage_next_intent(intent,size-1,nullptr,false,true));
#ifdef EDGE_TEST_IO_ERRORS
        armed = fault;
#endif
        const auto ok = owner->stage_next_intent(intent,size,nullptr,false,true);
        CHECK(ok==(fault==Fault::None) && owner->owned()==ok);
#ifdef EDGE_TEST_IO_ERRORS
        CHECK(armed==Fault::None);
#endif
        if (!ok) {
            owner.reset();
            CHECK(DurableFile::open(dir.path,false)->load()==active.bytes);
            continue;
        }
        CHECK(owner->reserve_marker(anchor));
        ipc::wire::Writer cut;
        cut.string("cpu-cut-3");
        cut.bytes.resize(size,17);
        CHECK(owner->save_window(cut) && owner->load()==cut.bytes);
        CHECK(owner->save(intent) && owner->load()==intent.bytes);
        auto standby = DurableFile::standby(dir.path);
        CHECK(standby && standby->prewrite(active,true));
        owner.reset();
        CHECK(standby->promote() && standby->load()==intent.bytes);
        CHECK(standby->save(active) && standby->load()==active.bytes);
    }
}

void intent_rewrite(bool incumbent) {
    using detail::DurableFile;
    ipc::wire::Writer cut;
    cut.string("cpu-cut-3");
    cut.bytes.resize(DurableFile::direct_bytes-DurableFile::envelope_bytes,17);
    auto successor = next;
    if (incumbent) successor.epoch = anchor.epoch;
    const auto active = DurableFile::page_marker(successor);
    enum class Case { Success, Changed, Replaced, Oversize, Short, Sync };
    for (auto test : {Case::Success,Case::Changed,Case::Replaced,Case::Oversize,Case::Short,Case::Sync}) {
#ifndef EDGE_TEST_IO_ERRORS
        if (test==Case::Short || test==Case::Sync) continue;
#endif
        Directory dir;
        auto old = DurableFile::open(dir.path,true);
        auto prior = cut;
        if (test==Case::Oversize) prior.bytes.push_back(1);
        std::unique_ptr<DurableFile> standby;
        if (incumbent) {
            CHECK(old && old->save(DurableFile::page_marker(anchor)));
            CHECK(!old->stage_marker_reuse({},nullptr) && old->stage_marker_reuse(successor,nullptr));
            CHECK(!old->stage_marker_reuse(successor,nullptr) && !old->reserve_marker(anchor,true));
            CHECK(!old->reserve_window(false,nullptr) && old->reserve_marker(anchor));
            CHECK(!old->save(active) && old->save_window(prior));
            CHECK(!old->stage_marker_reuse(successor,nullptr));
            standby = std::move(old);
        } else {
            CHECK(old && old->save(prior));
            standby = DurableFile::standby(dir.path);
            CHECK(standby && standby->load_for_rewrite(next).empty() && !standby->promote());
            old.reset();
            CHECK(standby->promote());
            detail::SyncTimes::Span synced;
            CHECK(standby->load_for_rewrite(next,{},&synced)==prior.bytes && synced.begin);
            CHECK(standby->load_for_rewrite(next).empty());
        }
        CHECK(!standby->save(DurableFile::page_marker(anchor)) && standby->load()==prior.bytes);
        const auto path = dir.path+"/image";
        struct stat before{},after{};
        CHECK(!stat(path.c_str(),&before));
        if (test==Case::Changed) {
            std::fstream file(path,std::ios::binary|std::ios::in|std::ios::out);
            CHECK(file.seekp(600).put('x'));
        } else if (test==Case::Replaced) {
            CHECK(!rename(path.c_str(),(dir.path+"/old").c_str()));
            CHECK(std::filesystem::copy_file(dir.path+"/old",path));
        }
#ifdef EDGE_TEST_IO_ERRORS
        if (test==Case::Short) armed = Fault::ShortPage;
        if (test==Case::Sync) armed = Fault::FileSync;
#endif
        detail::SyncTimes t;
        const bool saved = standby->save(active,&t);
#ifdef EDGE_TEST_IO_ERRORS
        CHECK(armed==Fault::None);
#endif
        if (test!=Case::Success && test!=Case::Oversize) {
            CHECK(!saved && !standby->owned() && !standby->save(active));
            standby.reset();
            auto inspect = DurableFile::inspect(dir.path);
            CHECK(inspect);
            if (test==Case::Replaced || test==Case::Short) CHECK(inspect->load()==prior.bytes);
            if (test==Case::Changed) CHECK(inspect->load().empty());
            if (test==Case::Sync) CHECK(inspect->load()==active.bytes);
            continue;
        }
        CHECK(saved && standby->load()==active.bytes && !stat(path.c_str(),&after));
        CHECK(t.file_span.begin && t.file_span.end<=t.closing);
        if (test==Case::Success) {
            CHECK(before.st_ino==after.st_ino && !t.renaming && !t.directory_span.begin);
        } else CHECK(before.st_ino!=after.st_ino && t.renaming && t.directory_span.begin);
    }
}

void sealed_window() {
    using detail::DurableFile;
    constexpr auto size = DurableFile::direct_bytes-DurableFile::envelope_bytes;
    auto successor = anchor;
    ++successor.version;
    auto active = DurableFile::page_marker(anchor), intent = DurableFile::page_marker(successor);
    ipc::wire::Writer cut;
    cut.string("cpu-cut-3");
    cut.bytes.resize(size,17);
    for (auto error : {Fault::None,Fault::Full,Fault::FileSync,Fault::Trailer,Fault::SealSync}) {
#ifndef EDGE_TEST_IO_ERRORS
        if (error!=Fault::None) break;
#endif
        Directory dir;
        auto owner = DurableFile::open(dir.path,true);
        CHECK(owner && owner->save(active));
        CHECK(owner->stage_next_intent(intent,size,nullptr,false));
        CHECK(!owner->reserve_marker(next) && owner->reserve_marker(anchor));
        CHECK(!owner->reserve_marker(anchor) && owner->load()==active.bytes);
#ifdef EDGE_TEST_IO_ERRORS
        armed = error;
        writes = 0;
#endif
        detail::SyncTimes times;
        unsigned hints = 0;
        const bool ok = owner->save_window(cut,&times,[&] {
            CHECK(times.file_span.end && !times.seal_span.begin && !owner->owned());
            ++hints;
        });
        CHECK(hints==unsigned(error==Fault::None || error==Fault::Trailer || error==Fault::SealSync));
        CHECK(ok==(error==Fault::None) && owner->owned()==ok);
#ifdef EDGE_TEST_IO_ERRORS
        CHECK(armed==Fault::None);
#endif
        if (ok) {
            CHECK(times.written_bytes==size+8 && !times.directory_span.begin);
            CHECK(times.file_span.begin && times.file_span.end<=times.seal_span.begin);
            CHECK(times.seal_span.end>=times.seal_span.begin);
            CHECK(!owner->reserve_marker(anchor) && owner->load()==cut.bytes);
        }
        owner.reset();
        auto recovery = DurableFile::open(dir.path,false);
        CHECK(recovery);
        // Only a complete body followed by the single seal byte is readable.
        // Reopening a seal whose sync failed requires a new successful barrier.
#ifdef EDGE_TEST_IO_ERRORS
        armed = Fault::FileSync;
        CHECK(recovery->load(size,{},{},true).empty() && armed==Fault::None);
#endif
        const auto bytes = recovery->load(size,{},{},true);
        if (ok || error==Fault::SealSync) CHECK(bytes==cut.bytes);
        else CHECK(bytes.empty());
        CHECK(recovery->stage_next_intent(intent,size,nullptr,false));
        CHECK(!recovery->reserve_marker(anchor) && !recovery->owned());
    }
    enum class Replace { None, BeforeBody, BeforeSeal };
    for (auto replace : {Replace::None,Replace::BeforeBody,Replace::BeforeSeal}) {
        Directory dir;
        auto owner = DurableFile::open(dir.path,true);
        CHECK(owner && owner->save(active) && owner->stage_next_intent(intent,size,nullptr,false));
        CHECK(owner->reserve_marker(anchor));
        if (replace!=Replace::None) {
            auto swap_image = [&] {
                std::filesystem::rename(dir.path+"/image",dir.path+"/moved");
                std::ofstream(dir.path+"/image") << "other";
            };
            if (replace==Replace::BeforeBody) swap_image();
            bool hinted = false;
            CHECK(!owner->save_window(cut,nullptr,[&] {
                CHECK(replace==Replace::BeforeSeal);
                swap_image();
                hinted = true;
            }) && !owner->owned());
            CHECK(hinted==(replace==Replace::BeforeSeal));
            CHECK(std::filesystem::file_size(dir.path+"/image")==5);
        } else {
            cut.bytes.push_back(1);
            // The over-sized cut uses the ordinary buffered publication.
            CHECK(owner->save_window(cut,nullptr,[]{ CHECK(false); }) && owner->load()==cut.bytes);
            CHECK(owner->save(intent) && owner->load()==intent.bytes);
            cut.bytes.pop_back();
        }
    }
}

void linked_intent() {
    using detail::DurableFile;
    constexpr auto size = DurableFile::direct_bytes-DurableFile::envelope_bytes;
    auto successor = anchor;
    ++successor.version;
    const auto active = DurableFile::page_marker(anchor), intent = DurableFile::page_marker(successor);
    enum class Case { Publish, Oversize, Collision, Replace, Mutate, Lost, Promote, DirectorySync };
    for (auto test : {Case::Publish,Case::Oversize,Case::Collision,Case::Replace,Case::Mutate,
                      Case::Lost,Case::Promote,Case::DirectorySync}) {
#ifndef EDGE_TEST_IO_ERRORS
        if (test==Case::DirectorySync) continue;
#endif
        Directory dir;
        auto owner = DurableFile::open(dir.path,true);
        CHECK(owner && owner->save(active) && owner->stage_next_intent(intent,size,nullptr,false));
        const auto pending = dir.path+"/pending";
        const int probe = open(dir.path.c_str(),O_TMPFILE|O_WRONLY|O_CLOEXEC,0600);
        if (probe>=0) CHECK(!close(probe));
        if (test==Case::Collision) {
            std::ofstream(pending) << "prior";
            if (owner->reserve_marker(anchor,true)) {
                // No O_TMPFILE support. There was nothing to prelink.
                CHECK(probe<0);
                CHECK(std::filesystem::file_size(pending)==5);
                continue;
            }
            CHECK(!owner->owned() && std::filesystem::file_size(pending)==5);
            continue;
        }
        CHECK(owner->reserve_marker(anchor,true));
        const bool linked = std::filesystem::exists(pending);
        CHECK(linked==(probe>=0));
        CHECK(owner->load()==active.bytes);
        ipc::wire::Writer body;
        body.string("cpu-cut-3");
        body.bytes.resize(size+(test==Case::Oversize),17);
        CHECK(owner->save_window(body) && owner->load()==body.bytes);
        CHECK(std::filesystem::exists(pending)==(linked && test!=Case::Oversize));
        if (test==Case::Lost || test==Case::Promote) {
            auto watch = DurableFile::standby(dir.path);
            CHECK(watch && watch->presync_directory() && !watch->owned());
            owner.reset();
            if (test==Case::Promote) {
                detail::PromotionTimes times;
                CHECK(watch->promote(&times) && (!linked || (!times.reused && times.directory_span.begin)));
                CHECK(watch->load()==body.bytes);
            } else {
                auto recovered = DurableFile::open(dir.path,false);
                CHECK(recovered && recovered->load()==body.bytes);
            }
            CHECK(!std::filesystem::exists(pending));
            continue;
        }
        if (test==Case::Replace || test==Case::Mutate) {
            if (!linked) continue;
            if (test==Case::Replace) {
                std::filesystem::rename(pending,dir.path+"/moved");
                std::filesystem::copy_file(dir.path+"/moved",pending);
            } else {
                std::ofstream stream(pending,std::ios::in|std::ios::out);
                stream.put('X');
                CHECK(stream.good());
            }
            CHECK(!owner->save(intent) && !owner->owned());
            owner.reset();
            auto recovered = DurableFile::open(dir.path,false);
            CHECK(recovered && recovered->load()==body.bytes);
            continue;
        }
#ifdef EDGE_TEST_IO_ERRORS
        if (test==Case::DirectorySync) {
            armed = Fault::DirSync;
            CHECK(!owner->save(intent) && armed==Fault::None && !owner->owned());
            continue;
        }
#endif
        CHECK(!owner->save(active) && owner->save(intent) && owner->load()==intent.bytes);
        CHECK(!std::filesystem::exists(pending));
    }
}

void early_page_sync() {
    using detail::DurableFile;
    ipc::wire::Writer first,next;
    first.bytes.assign(DurableFile::direct_bytes-DurableFile::envelope_bytes,7);
    next.bytes.assign(first.bytes.size(),8);
    enum class Change { None, Pending, Image, AfterPromotion, Missing, Small };
    for (auto change : {Change::None,Change::Pending,Change::Image,
                        Change::AfterPromotion,Change::Missing,Change::Small}) {
        Directory dir;
        auto original = first;
        if (change==Change::Small) original.bytes.pop_back();
        auto owner = DurableFile::open(dir.path,true);
        CHECK(owner && owner->save(original));
        auto watcher = DurableFile::standby(dir.path);
        CHECK(watcher);
        detail::SyncTimes early;
        if (change!=Change::Missing) {
            CHECK(watcher->presync_directory(&early,true));
            CHECK(early.directory_span.begin && early.directory_span.end>=early.directory_span.begin);
            CHECK(bool(early.file_span.begin)==(change!=Change::Small));
            CHECK(early.file_span.begin<=early.file_span.end && early.file_span.end<=early.directory_span.begin);
        }
        CHECK(watcher->load_promoted_page().empty() && !watcher->owned());
        if (change==Change::Pending) std::ofstream(dir.path+"/pending") << "partial";
        if (change==Change::Image) CHECK(owner->save(next));
        owner.reset();
        detail::PromotionTimes times;
        CHECK(watcher->promote(&times));
        CHECK(times.reused==(change==Change::None || change==Change::AfterPromotion || change==Change::Small));
        if (change==Change::AfterPromotion) CHECK(watcher->save(next));
#ifdef EDGE_TEST_IO_ERRORS
        armed = Fault::FileSync;
        detail::SyncTimes::Span load;
        auto loaded = watcher->load_promoted_page({},&load);
        CHECK(bool(load.begin)==(change!=Change::None) && load.end>=load.begin);
        if (change==Change::None) CHECK(loaded==first.bytes && armed==Fault::FileSync);
        else CHECK(loaded.empty() && armed==Fault::None);
        // The pin is one-shot, even if the load failed.
        armed = Fault::FileSync;
        CHECK(watcher->load_promoted_page().empty() && armed==Fault::None);
#endif
        const bool replaced = change==Change::Image || change==Change::AfterPromotion;
        CHECK(watcher->load_promoted_page()==(replaced ? next.bytes : original.bytes));
    }
#ifdef EDGE_TEST_IO_ERRORS
    struct Partner final : detail::SyncPartner {
        bool run(const detail::StandbyBarriers& pair) noexcept override {
            bool directory_ok = false;
            std::thread thread([&] { directory_ok = pair.directory(); });
            const bool image_ok = pair.image();
            thread.join();
            return image_ok && directory_ok;
        }
    } partner;
    for (bool parallel : {false,true}) for (auto failure : {Fault::FileSync,Fault::DirSync}) {
        Directory dir;
        auto owner = DurableFile::open(dir.path,true);
        CHECK(owner && owner->save(first));
        auto watcher = DurableFile::standby(dir.path);
        CHECK(watcher);
        armed = failure;
        detail::SyncTimes spans;
        CHECK(!watcher->presync_directory(&spans,true,parallel ? &partner : nullptr) && armed==Fault::None);
        CHECK(spans.file_span.begin && spans.file_span.end>=spans.file_span.begin);
        CHECK(bool(spans.directory_span.begin)==(parallel || failure==Fault::DirSync));
        owner.reset();
        CHECK(!watcher->promote() && !watcher->owned());
    }
#endif
}

void early_directory_sync() {
    using detail::DurableFile;
    ipc::wire::Writer first,next;
    first.put(1);
    next.put(2);
    enum class Change { None, Pending, Image, Lock };
    for (auto change : {Change::None,Change::Pending,Change::Image,Change::Lock}) {
        Directory dir;
        auto owner = DurableFile::open(dir.path,true);
        CHECK(owner && owner->save(first) && !owner->presync_directory());
        auto watcher = DurableFile::standby(dir.path);
        CHECK(watcher);
        auto pid = fork();
        CHECK(pid>=0);
        if (!pid) _exit(watcher->presync_directory() ? 1 : 0);
        joined(pid);
        detail::SyncTimes early;
        CHECK(watcher->presync_directory(&early) && !early.file_span.begin);
        CHECK(early.directory_span.begin && early.directory_span.end>=early.directory_span.begin);
        CHECK(!watcher->presync_directory() && !watcher->owned());
        CHECK(watcher->load().empty() && !watcher->save(next) && !watcher->promote());
        if (change==Change::Pending) std::ofstream(dir.path+"/pending") << "partial";
        if (change==Change::Image) CHECK(owner->save(next));
        owner.reset();
        if (change==Change::Lock) {
            std::filesystem::rename(dir.path+"/lock",dir.path+"/old");
            std::ofstream(dir.path+"/lock") << "new";
            CHECK(!watcher->promote() && !watcher->owned());
            continue;
        }
        detail::PromotionTimes times;
        CHECK(watcher->promote(&times) && times.reused==(change==Change::None));
        CHECK(times.syncing && times.synced>=times.syncing && times.locked>=early.directory_span.end);
        CHECK(bool(times.directory_span.begin)==!times.reused);
        CHECK(watcher->load()==(change==Change::Image ? next.bytes : first.bytes));
        CHECK(!std::filesystem::exists(dir.path+"/pending"));
    }
#ifdef EDGE_TEST_IO_ERRORS
    for (bool fallback : {false,true}) {
        Directory dir;
        auto owner = DurableFile::open(dir.path,true);
        CHECK(owner && owner->save(first));
        auto watcher = DurableFile::standby(dir.path);
        CHECK(watcher);
        if (fallback) CHECK(watcher->presync_directory() && owner->save(next));
        owner.reset();
        armed = Fault::DirSync;
        if (!fallback) CHECK(!watcher->presync_directory());
        CHECK(!watcher->promote() && !watcher->owned() && armed==Fault::None);
        CHECK(watcher->load().empty() && !watcher->promote());
    }
#endif
}

void precreated_window() {
    using detail::DurableFile;
    ipc::wire::Writer active,next,cut;
    active.put(1);
    next.put(2);
    cut.bytes.assign(4038,7);
    for (int trial=0; trial<4; ++trial) {
        Directory dir;
        const auto path = dir.path+"/pending";
        auto owner = DurableFile::open(dir.path,true);
        CHECK(owner && owner->save(active));
        CHECK(owner->stage_next_intent(next,cut.bytes.size(),nullptr,false));
        CHECK(owner->reserve_window(true,nullptr,true));
        if (!owner->reserved()) {
            CHECK(!std::filesystem::exists(path) && owner->save_window(cut) && owner->save(next));
            continue;
        }
        CHECK(std::filesystem::file_size(path)==4096 && owner->load()==active.bytes);
        if (!trial) {
            CHECK(owner->save_window(cut) && !std::filesystem::exists(path));
            CHECK(owner->load()==cut.bytes && owner->save(next) && owner->load()==next.bytes);
            continue;
        }
        if (trial>1) {
            std::filesystem::rename(path,path+".old");
            if (trial==2) std::ofstream(path) << "unrelated";
            else std::filesystem::create_symlink("pending.old",path);
            CHECK(!owner->save_window(cut) && !owner->owned());
        }
        owner.reset();
        auto reopened = DurableFile::open(dir.path,false);
        CHECK(reopened && reopened->load()==active.bytes && !std::filesystem::exists(path));
    }
#ifdef EDGE_TEST_IO_ERRORS
    for (auto error : {Fault::FileSync,Fault::Replace,Fault::DirSync}) {
        Directory dir;
        auto owner = DurableFile::open(dir.path,true);
        CHECK(owner && owner->save(active));
        CHECK(owner->stage_next_intent(next,cut.bytes.size(),nullptr,false));
        CHECK(owner->reserve_window(false,nullptr,true));
        armed = error;
        CHECK(!owner->save_window(cut) && armed==Fault::None && !owner->owned());
        owner.reset();
        auto reopened = DurableFile::open(dir.path,false);
        CHECK(reopened && reopened->load()==(error==Fault::DirSync ? cut.bytes : active.bytes));
    }
#endif
}

// Each attempt uses a different process. _exit deliberately skips destructors.
void attempt(const Directory& dir,Ruling policy,Status expected,Time now=5,bool drop=false,
             bool fail_write=false,Fault inject=Fault::None) {
    auto [client,server] = ipc::Channel::pair();
    const auto parent = getpid();
    const auto child = fork();
    CHECK(child>=0);
    if (!child) {
        client.close();
        auto a = EpochArbiter::recover(dir.path,anchor,7,0,[=]{return now;});
        CHECK(a);
        if (fail_write) CHECK(std::filesystem::create_directory(dir.path+"/pending"));
#ifdef EDGE_TEST_IO_ERRORS
        armed = inject;
#endif
        CHECK(a->serve(server,parent,policy,2s)==expected);
#ifdef EDGE_TEST_IO_ERRORS
        CHECK(armed==Fault::None);
#endif
        if (fail_write || (inject!=Fault::None && inject!=Fault::Interrupted)) {
            CHECK(!a->last() && a->current()==anchor);
            CHECK(a->serve(server,parent,policy,2s)==Status::Lost);
        }
        _exit(0);
    }
    server.close();
    if (drop) CHECK(shutdown(client.fd(),SHUT_RD)==0);
    auto reply = request_ruling(client,child,policy.key,2s);
    if (expected==Status::Ok || expected==Status::Duplicate)
        CHECK(reply && reply->key==policy.key && reply->verdict==policy.verdict);
    else CHECK(!reply);
    joined(child);
}
}  // namespace

int main() {
    padded_image();
    staged_padding();
    implicit_padding();
    direct_window();
    direct_intent();
    precreated_window();
    paired_markers();
    intent_rewrite(false);
    intent_rewrite(true);
    sealed_window();
    linked_intent();
    failed_reclaim();
    early_directory_sync();
    early_page_sync();
    for (bool marker : {false,true}) for (bool checkpoint : {false,true})
        for (bool early : {false,true}) deferred_reclaim(marker,checkpoint,early);
    Directory inspect;
    using detail::DurableFile;
    CHECK(!DurableFile::inspect(inspect.path));
    auto log = DurableFile::open(inspect.path,true);
    CHECK(log && !DurableFile::inspect(inspect.path));
    ipc::wire::Writer data;
    data.put(99);
    detail::SyncTimes times{-1ns,-1ns};
    CHECK(log->save(data,&times) && times.file>=0ns && times.directory>=0ns);
    for (const auto& span : {times.file_span,times.directory_span}) {
        CHECK(span.cpu_ns>=0 && span.cpu_ns<(span.end-span.begin+1)*1000);
        CHECK(span.voluntary>=0 && span.involuntary>=0);
    }
    CHECK(times.file_span.begin && times.file_span.begin<=times.file_span.end &&
          times.file_span.end<=times.closing && times.closing<=times.renaming &&
          times.renaming<=times.renamed && times.renamed<=times.directory_span.begin &&
          times.directory_span.begin<=times.directory_span.end);
    auto standby = DurableFile::standby(inspect.path);
    detail::PromotionTimes promotion{1,2,3};
    CHECK(standby && !standby->owned() && !standby->promote(&promotion));
    CHECK(!promotion.locked && !promotion.syncing && !promotion.synced);
    ipc::wire::Writer replacement;
    replacement.put(100);
    CHECK(standby->prewrite(replacement) && log->load()==data.bytes);
    CHECK(!std::filesystem::exists(inspect.path+"/pending"));
    struct stat original{};
    CHECK(!stat((inspect.path+"/image").c_str(),&original));
    CHECK(standby->load().empty() && !standby->save(replacement,nullptr,true) && !pins(original));
    log.reset();
    std::ofstream(inspect.path+"/pending") << "evidence";
    auto view = DurableFile::inspect(inspect.path);
    CHECK(view && view->load()==data.bytes && !view->save(data));
    CHECK(!DurableFile::open(inspect.path,false));
    CHECK(std::filesystem::file_size(inspect.path+"/pending")==8);
    view.reset();
    int release[2];
    CHECK(!pipe(release));
    const auto worker = fork();
    CHECK(worker>=0);
    if (!worker) {
        close(release[1]);
        CHECK(!standby->promote() && !standby->owned());
        char done;
        CHECK(read(release[0],&done,1)==1 && !standby->owned());
        _exit(0);
    }
    close(release[0]);
    CHECK(standby->promote(&promotion) && standby->owned() && !standby->promote());
    CHECK(promotion.locked && promotion.syncing>=promotion.locked && promotion.synced>=promotion.syncing);
    CHECK(standby->load()==data.bytes && !std::filesystem::exists(inspect.path+"/pending"));
    CHECK(!standby->save(data));
    CHECK(standby->save(replacement,&times,true) && standby->load()==replacement.bytes);
    CHECK(times.directory_span.begin && times.directory_span.begin<=times.directory_span.end);
    if (!times.file_span.begin) {
        CHECK(!times.file_span.end && !times.file.count());
        CHECK(times.file_span.cpu_ns==-1 && times.file_span.voluntary==-1 && times.file_span.involuntary==-1);
    }
    standby.reset();
    CHECK(!pins(original));
    CHECK(!DurableFile::open(inspect.path,false)); // Worker still pins the lease.
    CHECK(write(release[1],"!",1)==1);
    close(release[1]);
    joined(worker);
    CHECK(DurableFile::open(inspect.path,false));
    auto stale = DurableFile::standby(inspect.path);
    CHECK(stale && std::filesystem::remove(inspect.path+"/lock"));
    std::ofstream(inspect.path+"/lock") << "different";
    CHECK(!stale->promote(&promotion) && !stale->owned());
    CHECK(promotion.locked && !promotion.syncing && !promotion.synced);
    // Pausing or abandoning the reservation must leave the prior image intact.
    for (bool abandon : {false,true}) {
        Directory stream;
        auto owner = DurableFile::open(stream.path,true);
        detail::StageTimes stage;
        CHECK(owner && owner->save(data) && !owner->reserve_window(false,&stage));
        CHECK(owner->stage_next_intent(replacement,4096,&stage,false));
        CHECK(!owner->reserved() && !owner->stage_next_intent(replacement,4096,&stage,false));
        CHECK(!owner->save(replacement) && !owner->save_window(data) && !owner->save_padded_window(data));
        CHECK(owner->load()==data.bytes && !std::filesystem::exists(stream.path+"/pending"));
        if (abandon) {
            owner.reset();
            CHECK(DurableFile::open(stream.path,false)->load()==data.bytes);
            continue;
        }
        const auto child = fork();
        CHECK(child>=0);
        if (!child) _exit(owner->reserve_window(false,&stage) ? 1 : 0);
        joined(child);
        CHECK(owner->reserve_window(true,&stage) && !owner->reserve_window(false,&stage));
        CHECK(!owner->save(replacement) && owner->save_window(data));
        CHECK(!owner->save(data) && owner->save(replacement));
        CHECK(owner->load()==replacement.bytes);
    }
    for (auto reserve : {8134u,16384u}) for (auto size : {8u,8134u,16384u,32000u}) {
        Directory stream;
        auto owner = DurableFile::open(stream.path,true);
        ipc::wire::Writer body(DurableFile::limit);
        body.bytes.resize(size,77);
        CHECK(owner && owner->save(data));
        CHECK(!owner->stage_window(replacement,false,0));
        CHECK(!owner->stage_window(replacement,false,DurableFile::limit+1));
        CHECK(owner->stage_window(replacement,false,reserve) && !owner->stage_window(replacement));
        CHECK(!owner->save(replacement) && owner->load()==data.bytes);
        CHECK(!std::filesystem::exists(stream.path+"/pending"));
        CHECK(owner->save_window(body) && owner->load()==body.bytes);
        CHECK(std::filesystem::file_size(stream.path+"/image")==size+DurableFile::envelope_bytes);
        CHECK(!owner->save(data) && owner->load()==body.bytes);
        CHECK(owner->save(replacement) && owner->load()==replacement.bytes);
        CHECK(owner->stage_window(data));
        owner.reset(); // Abandoned anonymous files must never become recovery images.
        CHECK(DurableFile::inspect(stream.path)->load()==replacement.bytes);
    }
#ifdef EDGE_TEST_IO_ERRORS
    for (int code : {ENOENT,EINVAL,EOPNOTSUPP,EEXIST,EIO,EPERM}) {
        Directory stream;
        auto owner = DurableFile::open(stream.path,true);
        CHECK(owner && owner->save(data) && owner->stage_window(replacement));
        if (!owner->reserved()) continue; // no anonymous file on this filesystem
        const bool fallback = code==ENOENT || code==EINVAL || code==EOPNOTSUPP;
        link_error = code;
        fallback_links = 0;
        CHECK(owner->save_window(replacement)==fallback);
        CHECK(!link_error && fallback_links==int(fallback) && owner->owned()==fallback);
        if (!fallback) CHECK(!owner->save_window(replacement));
        owner.reset();
        CHECK(DurableFile::open(stream.path,false)->load()==(fallback ? replacement.bytes : data.bytes));
    }
    for (bool first_write : {true,false}) {
        Directory stream;
        auto owner = DurableFile::open(stream.path,true);
        CHECK(owner && owner->save(data));
        // The buffered fallback has no anonymous sync to inject into.
        const int fd = open(stream.path.c_str(),O_TMPFILE|O_WRONLY|O_CLOEXEC,0600);
        if (fd<0) {
            CHECK(errno==EOPNOTSUPP || errno==EINVAL || errno==EISDIR);
            continue;
        }
        CHECK(!close(fd));
        if (first_write) armed = Fault::FileSync;
        const bool first_ok = owner->stage_next_intent(replacement,4096,nullptr,false);
        if (!first_write) {
            CHECK(first_ok);
            armed = Fault::FileSync;
            CHECK(!owner->reserve_window(false,nullptr));
        } else CHECK(!first_ok);
        CHECK(armed==Fault::None && !owner->owned() && !owner->save_window(data));
        owner.reset();
        CHECK(DurableFile::open(stream.path,false)->load()==data.bytes);
    }
    for (bool defer : {false,true}) for (auto injection : {Fault::Full,Fault::FileSync,Fault::Replace,Fault::DirSync}) {
        Directory stream;
        auto owner = DurableFile::open(stream.path,true);
        CHECK(owner && owner->save(data) && owner->stage_window(replacement,defer));
        ipc::wire::Writer body;
        body.bytes.resize(DurableFile::window_bytes,42);
        writes = 0;
        armed = injection;
        CHECK(!owner->save_window(body) && armed==Fault::None);
        CHECK(!owner->owned() && !owner->save(replacement));
        owner.reset();
        auto view = DurableFile::open(stream.path,false);
        CHECK(view && view->load()==(injection==Fault::DirSync ? body.bytes : data.bytes));
    }
    writes = 0;
    {
        Directory disk;
        auto owner = DurableFile::open(disk.path,true);
        CHECK(owner && owner->save(data));
        auto candidate = DurableFile::standby(disk.path);
        owner.reset();
        armed = Fault::DirSync;
        CHECK(candidate && !candidate->promote(&promotion) && !candidate->owned());
        CHECK(armed==Fault::None && promotion.locked && promotion.syncing>=promotion.locked &&
              !promotion.synced && candidate->load().empty() && !candidate->promote());
        candidate.reset();
        auto reopened = DurableFile::open(disk.path,false);
        CHECK(reopened && reopened->load()==data.bytes);
    }
    for (bool defer : {false,true}) for (auto injection : {Fault::FileSync,Fault::Replace,Fault::DirSync}) {
        Directory disk;
        auto prior = DurableFile::open(disk.path,true);
        CHECK(prior && prior->save(data));
        auto candidate = DurableFile::standby(disk.path);
        CHECK(candidate);
        if (injection==Fault::FileSync) armed = injection;
        const bool staged = candidate->prewrite(replacement);
        prior.reset();
        if (staged) {
            CHECK(candidate->promote());
            armed = injection; // Also covers synchronous fallback.
            CHECK(!candidate->save(replacement,nullptr,defer));
        } else CHECK(injection==Fault::FileSync && !candidate->promote());
        CHECK(armed==Fault::None && !candidate->owned());
        candidate.reset();
        auto reopened = DurableFile::open(disk.path,false);
        CHECK(reopened && reopened->load()==(injection==Fault::DirSync ? replacement.bytes : data.bytes));
    }
    for (auto injection : {Fault::Interrupted,Fault::Full,Fault::FileSync,Fault::Replace,Fault::DirSync}) {
        Directory disk;
        CHECK(EpochArbiter::provision(disk.path,anchor,clock_at));
        const bool retried = injection==Fault::Interrupted;
        attempt(disk,first,retried ? Status::Ok : Status::Lost,5,false,false,injection);
        auto recovered = EpochArbiter::recover(disk.path,anchor,7,0,clock_at);
        // With no reboot a completed rename is visible even if directory fsync failed.
        const bool replaced = retried || injection==Fault::DirSync;
        CHECK(recovered && recovered->current()==(replaced ? next : anchor));
        CHECK(recovered->last().has_value()==replaced);
    }
#endif
    Directory dir;
    CHECK(!EpochArbiter::recover(dir.path,anchor,7,0,clock_at));
    auto initial = EpochArbiter::provision(dir.path,anchor,clock_at);
    CHECK(initial && !initial->last());
    CHECK(!EpochArbiter::provision(dir.path,anchor,clock_at));
    CHECK(!EpochArbiter::recover(dir.path,anchor,7,0,clock_at));
    initial.reset();
    attempt(dir,first,Status::Lost,5,true);
    CHECK(!EpochArbiter::recover(dir.path,next,8,15,clock_at));
    CHECK(!EpochArbiter::recover(dir.path,anchor,9,15,clock_at));
    CHECK(!EpochArbiter::recover(dir.path,anchor,8,16,clock_at));
    std::ofstream(dir.path+"/pending") << "partial";
    auto saved = EpochArbiter::recover(dir.path,anchor,8,15,clock_at);
    CHECK(saved && saved->current()==next && saved->last()->key==first.key);
    saved.reset();
    attempt(dir,first,Status::Duplicate,20);
    attempt(dir,{first.key,Verdict::Abort},Status::Conflict);
    attempt(dir,{{16,82,anchor,later,30,35},Verdict::Commit},Status::Stale);
    attempt(dir,second,Status::Ok,7);
    attempt(dir,second,Status::Duplicate);
    auto veto = EpochArbiter::recover(dir.path,anchor,8,16,clock_at);
    CHECK(veto && veto->current()==next && veto->last()->verdict==Verdict::Abort);
    veto.reset();
    const Ruling third{{17,83,next,later,30,35},Verdict::Commit};
    attempt(dir,third,Status::Stale,6); // rollback from the saved observation
    attempt(dir,third,Status::Stale,9);
    dir.corrupt();
    CHECK(!EpochArbiter::recover(dir.path,anchor,7,0,clock_at));
    std::filesystem::resize_file(dir.path+"/image",4);
    CHECK(!EpochArbiter::recover(dir.path,anchor,7,0,clock_at));
    CHECK(std::filesystem::remove(dir.path+"/image"));
    CHECK(!EpochArbiter::recover(dir.path,anchor,7,0,clock_at));
    CHECK(!EpochArbiter::provision(dir.path,anchor,clock_at));

    Directory fault;
    CHECK(EpochArbiter::provision(fault.path,anchor,clock_at));
    attempt(fault,first,Status::Lost,5,false,true);
    CHECK(std::filesystem::remove(fault.path+"/pending"));
    auto unchanged = EpochArbiter::recover(fault.path,anchor,7,0,clock_at);
    CHECK(unchanged && !unchanged->last() && unchanged->current()==anchor);
}
