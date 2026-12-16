#include "andormu/edge/pool.hpp"
#include "andormu/edge/reconciliation.hpp"
#include "../src/platform_io.hpp"
#include "fixtures.hpp"
#include "recovery_fixture.hpp"

#include <algorithm>
#include <cerrno>
#include <random>
#include <sys/stat.h>

using namespace andormu::edge;
using namespace std::chrono_literals;
using ipc::Status;

namespace {
constexpr Owner producer{2,7},consumer{3,8},observer{4,9};
enum class Cut { Partial, FileSync, Replace, DirectorySync, Full, Clean };
constexpr const char* names[] = {"partial-write","file-sync","rename","directory-sync","enospc","clean"};
struct Scenario {
    unsigned generation;
    Cut cut;
};
constexpr int interrupted = 86;
// Only the child dispatcher is armed. The Master, callback threads and
// production library have no injected behavior.
thread_local Scenario armed{0,Cut::Clean};
thread_local unsigned writes = 0;
thread_local bool injected = false;
bool selected(Cut point) {
    return armed.cut==point && writes==armed.generation;
}
}  // namespace

extern "C" ssize_t __real_write(int,const void*,size_t);
extern "C" ssize_t __wrap_write(int fd,const void* data,size_t size) {
    if (armed.cut!=Cut::Clean) {
        struct stat st{};
        if (!fstat(fd,&st) && S_ISREG(st.st_mode)) {
            ++writes;
            if (selected(Cut::Partial)) {
                CHECK(size>=2 && __real_write(fd,data,size/2)==static_cast<ssize_t>(size/2));
                _exit(interrupted);
            }
            if (selected(Cut::Full)) {
                injected = true;
                errno = ENOSPC;
                return -1;
            }
        }
    }
    return __real_write(fd,data,size);
}
extern "C" int __real_fsync(int);
extern "C" int __wrap_fsync(int fd) {
    const auto rc = __real_fsync(fd);
    if (!rc && (selected(Cut::FileSync) || selected(Cut::DirectorySync))) {
        struct stat st{};
        CHECK(fstat(fd,&st)==0);
        if ((S_ISREG(st.st_mode) && selected(Cut::FileSync)) ||
            (S_ISDIR(st.st_mode) && selected(Cut::DirectorySync))) _exit(interrupted);
    }
    return rc;
}
extern "C" int __real_renameat(int,const char*,int,const char*);
extern "C" int __wrap_renameat(int from,const char* a,int to,const char* b) {
    const auto rc = __real_renameat(from,a,to,b);
    if (!rc && selected(Cut::Replace)) _exit(interrupted);
    return rc;
}

namespace {
const Graph graph{"cut",{fixtures::source("a","lane",0,40000,200000),
                         fixtures::after("b","a","lane",1,40000,300000)}};
const auto plan = std::get<Plan>(compile(graph));

void journal(RunId run,Scenario scenario) {
    Directory master,worker;
    auto [a,b] = ipc::Channel::pair();
    const auto parent = getpid();
    const auto child = fork();
    CHECK(child>=0);
    if (!child) {
        a.close();
        CpuProgram p;
        p.cpu_lanes = {"lane"};
        p.callbacks["a"] = [](const CpuCall&){return 1;};
        p.callbacks["b"] = [](const CpuCall& c){return 1+std::any_cast<int>(*c.inputs.at("in"));};
        armed = scenario;
        auto result = serve_cpu(std::move(b),parent,run,producer,graph,plan,std::move(p),3s,worker.path);
        if (scenario.cut==Cut::Full) CHECK(injected && result.status==Status::Lost);
        else CHECK(scenario.cut==Cut::Clean && result.status==Status::Ok);
        _exit(0);
    }
    b.close();
    std::vector<CpuDomain> domains;
    domains.push_back({producer,child,std::move(a),graph,plan});
    auto live = RuntimeMaster(run).run(std::move(domains),3s,40ms,master.path);
    const bool clean = scenario.cut==Cut::Clean;
    int status = 0;
    CHECK(waitpid(child,&status,0)==child && WIFEXITED(status));
    CHECK(WEXITSTATUS(status)==(clean || scenario.cut==Cut::Full ? 0 : interrupted));
    CHECK(live.status==(clean ? Status::Ok : Status::Lost));
    // The five replacements are activation, two task receipts, drain and
    // stop. The child always dies or fails before sending the target packet.
    const auto prior = clean ? 5u : scenario.generation-1;
    const auto visible = prior+(scenario.cut==Cut::Replace || scenario.cut==Cut::DirectorySync);
    const auto& delivered = live.domains.at(producer.domain);
    CHECK(live.activation>0 && delivered.confirmed==1+std::max(1u,prior));
    CHECK(delivered.drained==(prior>=4) && delivered.stopped==clean);
    CHECK(std::filesystem::exists(worker.path+"/pending")==
          (scenario.cut==Cut::Partial || scenario.cut==Cut::Full || scenario.cut==Cut::FileSync));

    RecoveryDomain d{producer,graph,plan,worker.path,delivered.confirmed};
    for (int attempt=0; attempt<2; ++attempt) {
        // Repeated reopen must not promote a staging file or invent progress.
        auto restored = recover_runtime(master.path,run,{d});
        CHECK(restored.activation==live.activation);
        CHECK(restored.status==(!visible ? Status::Lost : visible==5 ? Status::Ok : Status::Gap));
        const auto& record = restored.domains.at(producer.domain);
        CHECK(record.confirmed==1+std::max(1u,visible));
        const auto count = std::min(2u,visible ? visible-1 : 0u);
        CHECK(record.records.size()==count);
        if (count) CHECK(record.released.at("lane")==count);
        CHECK(record.drained==(visible>=4) && record.stopped==(visible==5));
        for (const auto& [task,p] : delivered.records) {
            const auto& stored = record.records.at(task);
            CHECK(p.started==stored.started && p.finished==stored.finished &&
                  p.outcome==stored.outcome && p.inputs==stored.inputs);
        }
        CHECK(!std::filesystem::exists(worker.path+"/pending"));
    }
    if (visible) {
        d.min_confirmed = visible+2;
        CHECK(recover_runtime(master.path,run,{d}).status==Status::Stale);
    }
}

void pressure(RunId run,std::mt19937& random) {
    constexpr unsigned capacity = 8;
    constexpr Layout layout{Element::U8,1,64,64};
    auto pool = std::get<std::unique_ptr<BufferPool>>(BufferPool::create({{run,12,1},capacity,64,2}));
    std::vector<DeviceUse> stale;
    for (unsigned cycle=1; cycle<=128; ++cycle) {
        std::vector<DeviceUse> pending;
        for (unsigned i=0; i<capacity; ++i) {
            auto item = pool->acquire(producer,layout);
            CHECK(item && item->ref.generation==cycle && pool->write(*item));
            CHECK(*pool->write(*item)==std::byte{});
            *pool->write(*item) = std::byte{42};
            const Reader reader{consumer,cycle};
            CHECK(pool->publish(*item,{reader,{observer,cycle}}) && pool->release(*item));
            auto token = pool->begin({item->ref,reader});
            CHECK(token);
            pending.push_back(*token);
        }
        CHECK(!pool->acquire(producer,layout));
        for (const auto& old : stale) {
            CHECK(!pool->end(old,AccessEnd::Complete) && !pool->release(old.use));
            CHECK(!pool->recover(old.use,true,true));
        }
        std::shuffle(pending.begin(),pending.end(),random);
        if (random()%2) pool->disconnect(consumer);
        else for (const auto& token : pending) CHECK(pool->end(token,AccessEnd::Unknown));
        auto full = pool->stats();
        CHECK(!full.available && full.device_uses==capacity && full.quarantined==capacity);
        for (const auto& token : pending) {
            BufferUse diagnostic{token.use.ref,{observer,cycle}};
            CHECK(!pool->read(diagnostic) && !pool->release(token.use));
            CHECK(!pool->recover(token.use,true,false) && !pool->recover(token.use,false,true));
            const bool first = random()%2;
            if (first) CHECK(pool->release(diagnostic));
            CHECK(pool->recover(token.use,true,true));
            CHECK(!pool->end(token,AccessEnd::Complete));
            if (!first) {
                CHECK(pool->read(diagnostic) && *pool->read(diagnostic)==std::byte{42});
                CHECK(pool->release(diagnostic));
            }
        }
        auto free = pool->stats();
        CHECK(free.available==capacity && !free.device_uses && !free.holders && !free.quarantined);
        stale = std::move(pending);
    }
}
}  // namespace

int main(int argc,char** argv) {
    unsigned seed = 2147,rounds = 1;
    if (argc>3 || (argc>=2 && !detail::number(argv[1],seed)) ||
        (argc==3 && !detail::number(argv[2],rounds)) || !rounds || rounds>1000) {
        std::cerr << "usage: test_fault_campaign [SEED [ROUNDS_1_TO_1000]]\n";
        return 2;
    }
    std::mt19937 random(seed);
    unsigned deployments = 0;
    for (unsigned round=1; round<=rounds; ++round) {
        std::vector<Scenario> scenarios;
        for (unsigned generation=1; generation<=5; ++generation)
            for (auto cut : {Cut::Partial,Cut::FileSync,Cut::Replace,Cut::DirectorySync,Cut::Full})
                scenarios.push_back({generation,cut});
        std::shuffle(scenarios.begin(),scenarios.end(),random);
        scenarios.push_back({0,Cut::Clean});
        for (auto scenario : scenarios) {
            std::cout << "seed=" << seed << " round=" << round << " save=" << scenario.generation
                      << " cut=" << names[static_cast<unsigned>(scenario.cut)] << std::endl;
            journal({++deployments,round,1,1},scenario);
        }
        pressure({deployments,round,2,1},random);
    }
    std::cout << "passed deployments=" << deployments << " faults=" << rounds*25
              << " slot_reclamations=" << rounds*1024 << '\n';
}
