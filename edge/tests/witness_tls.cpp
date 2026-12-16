#include "andormu/edge/gpu_witness_client.hpp"
#include "recovery_fixture.hpp"

using namespace andormu::edge;
using namespace std::chrono_literals;
namespace {
constexpr char next_boot[] = "93a73265-d491-43ea-af6b-335c61f33fe1";
const GpuWitnessScope scope{{{1,11,5,3},1,2},"gpu",99};
const GpuJournalReceipt first{scope.pool,"gpu",prior_boot,99,1,888};
}

int main(int argc,char** argv) {
    CHECK(argc==3);
    const std::string mode = argv[1];
    if (mode=="reboot") {
        // Only the stopped service's private fixture changes kernel boot ID.
        Directory dir(".");
        std::filesystem::rename("ledger/image",dir.path+"/image");
        dir.previous(argv[2]);
        std::filesystem::rename(dir.path+"/image","ledger/image");
        return 0;
    }
    GpuWitnessEndpoint ep{"127.0.0.1",static_cast<std::uint16_t>(std::stoul(argv[2])),2s,
                          "ca.crt","client.crt","client.key","server.crt"};
    if (mode=="timeout") {
        ep.timeout = 120ms;
        auto client = GpuWitnessClient::create(scope,ep);
        const auto start = std::chrono::steady_clock::now();
        CHECK(client && !client->query());
        const auto duration = std::chrono::steady_clock::now()-start;
        CHECK(duration>=100ms && duration<1s);
        return 0;
    }
    auto client = GpuWitnessClient::create(scope,ep);
    CHECK(client);
    auto cb = client->callback();
    auto second = first;
    second.revision = 2;
    ++second.image_digest;
    if (mode=="first") {
        const auto floor = client->query();
        CHECK(floor && floor->revision==0 && floor->boot==prior_boot);
        auto wrong = scope;
        ++wrong.pool.allocation;
        auto mismatch = GpuWitnessClient::create(wrong,ep);
        CHECK(mismatch && !mismatch->query());
        CHECK(!cb(second) && cb(first) && cb(first));
        auto conflict = first;
        ++conflict.image_digest;
        CHECK(!cb(conflict));
        second.boot = next_boot;
        CHECK(!cb(second) && client->query().value().revision==1);
        auto peer = ep;
        peer.certificate = "other.crt";
        peer.private_key = "other.key";
        auto other = GpuWitnessClient::create(scope,peer);
        CHECK(other && !other->query() && !other->callback()(first));
        peer = ep;
        peer.peer_certificate = "other.crt";
        auto impostor = GpuWitnessClient::create(scope,peer);
        CHECK(impostor && !impostor->query());
        peer = ep;
        peer.private_key = "other.key";
        CHECK(!GpuWitnessClient::create(scope,peer));
        auto child = fork();
        CHECK(child>=0);
        if (!child) {
            CHECK(!client->query() && !cb(first));
            _exit(0);
        }
        joined(child);
    } else if (mode=="duplicate") {
        CHECK(cb(first));
    } else if (mode=="retry") {
        auto floor = client->query();
        CHECK(floor && floor->revision==2 && floor->image_digest==889);
        CHECK(cb(second) && !cb(first));
    } else if (mode=="migrate") {
        auto floor = client->query();
        CHECK(floor && floor->revision==2 && floor->authorized_boot==next_boot && cb(second));
        auto third = second;
        ++third.revision;
        CHECK(!cb(third));
        third.boot = next_boot;
        CHECK(cb(third) && !cb(second));
        floor = client->query();
        CHECK(floor && floor->revision==3 && floor->boot==next_boot);
    } else {
        CHECK(mode=="down" && !client->query() && !cb(first));
    }
}
