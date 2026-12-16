#include "witness_fixture.hpp"
#include "andormu/edge/storage.hpp"
#include <algorithm>
#include <future>

using namespace andormu::edge;
namespace {
const GpuWitnessScope scope{{{1,11,5,3},1,2},"gpu",99};
using Clock = std::chrono::steady_clock;
struct Samples {
    std::vector<long long> micros;
    template<class F> void measure(F operation) {
        const auto start = Clock::now();
        CHECK(operation());
        micros.push_back(std::chrono::duration_cast<std::chrono::microseconds>(Clock::now()-start).count());
    }
    void print(const char* name) {
        std::sort(micros.begin(),micros.end());
        const auto median = (micros[(micros.size()-1)/2]+micros[micros.size()/2])/2.0;
        std::cout << name << " count=" << micros.size() << " median_us=" << median
                  << " max_us=" << micros.back() << '\n';
    }
};
}  // namespace

int main(int argc,char** argv) {
    CHECK(argc>=2);
    const std::string mode = argv[1];
    if (mode=="manifest") {
        const auto profile = inspect_storage("ledger");
        const auto volume = profile.status==StorageStatus::Ok ? profile.volume : 0;
        witness_fixture::manifest(scope,volume);
        std::cout << "witness_volume=" << (volume ? "ext4-pcie-nvme" : "unguarded") << '\n';
        return 0;
    }
    CHECK(argc==3);
    auto client = witness_fixture::client(scope,static_cast<std::uint16_t>(std::stoul(argv[2])));
    const auto record = client.callback();
    std::string boot;
    CHECK(std::ifstream("/proc/sys/kernel/random/boot_id")>>boot);
    if (mode=="reopen") {
        const auto floor = client.query().value();
        CHECK(floor.revision==65 && floor.boot==boot);
        CHECK(record({scope.pool,scope.lane,boot,scope.plan_digest,65,1065}));
        return 0;
    }

    CHECK(mode=="run" && client.query().value().revision==0);
    // Independent TLS connections contend for the same next revision.
    GpuJournalReceipt a{scope.pool,scope.lane,boot,scope.plan_digest,1,21},b=a;
    ++b.image_digest;
    std::promise<void> start;
    auto ready = start.get_future().share();
    auto submit = [&](GpuJournalReceipt r){ ready.wait(); return record(r); };
    auto one = std::async(std::launch::async,submit,a);
    auto two = std::async(std::launch::async,submit,b);
    start.set_value();
    const bool first = one.get();
    CHECK(first!=two.get());
    const auto winner = first ? a : b;
    CHECK(client.query().value().image_digest==winner.image_digest);
    CHECK(record(winner) && !record(first ? b : a));

    Samples save,retry,query;
    for (std::uint64_t i=2; i<=65; ++i) {
        GpuJournalReceipt r{scope.pool,scope.lane,boot,scope.plan_digest,i,1000+i};
        save.measure([&]{ return record(r); });
        retry.measure([&]{ return record(r); });
        query.measure([&]{
            auto floor = client.query();
            return floor && floor->revision==i && floor->image_digest==r.image_digest &&
                   floor->boot==boot && floor->authorized_boot==boot;
        });
    }
    save.print("save");
    retry.print("duplicate");
    query.print("query");
}
