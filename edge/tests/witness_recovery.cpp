#include "witness_fixture.hpp"
#include "fixtures.hpp"
#include "recovery_fixture.hpp"

using namespace andormu::edge;
namespace {
struct Device final : GpuBackend {
    bool supports(const std::string&) const override { return true; }
    bool supports_pool(const BufferPool&) const override { return true; }
    bool enqueue(const GpuTicket&,const Snapshot&) override { ++calls; return true; }
    DeviceSignal query(const GpuTicket&) override { return DeviceSignal::Pending; }
    unsigned calls = 0;
};

void proceed(const std::string& status) {
    std::cout << status << std::endl;
    std::string reply;
    CHECK(std::getline(std::cin,reply) && reply=="continue");
}
}  // namespace

int main(int argc,char** argv) {
    CHECK(argc==2);
    constexpr PoolSpec spec{{{1,11,5,3},1,2},1,64,1};
    constexpr Owner worker{8,16};
    Graph graph{"witness",{fixtures::source("a","gpu",0,1,50)}};
    auto global = std::get<std::unique_ptr<GlobalScheduler>>(GlobalScheduler::create(
        spec.id.run,graph,std::get<Plan>(compile(graph)),{{"a",{worker,50}}},[]{return 0;}));
    const auto grant = global->lookup("a")->grant;
    const GpuWitnessScope scope{spec.id,"gpu",grant.digest};
    if (std::string(argv[1])=="manifest") {
        witness_fixture::manifest(scope);
        return 0;
    }
    Directory dir;
    Device device;
    auto client = witness_fixture::client(scope,static_cast<std::uint16_t>(std::stoul(argv[1])));
    auto record = client.callback();
    {
        // Simulate the old GPU boot only on the test receipts and closed EDG file.
        auto old_writer = [&](GpuJournalReceipt receipt) {
            receipt.required_boot = receipt.boot = prior_boot;
            return record(receipt);
        };
        auto pool = std::get<std::unique_ptr<BufferPool>>(BufferPool::create(spec,Storage::External));
        CHECK(GpuRecovery::provision(dir.path,*global,"gpu",*pool,{},old_writer));
        GpuExec exec(*global,worker,"gpu",device,pool.get());
        GpuTicket ticket{grant,1,11,{pool->acquire(worker,{Element::U8,1,64,64}).value()}};
        CHECK(exec.accept(ticket,{})==GpuStatus::Accepted && client.query().value().revision==3);
        proceed("stop");
        CHECK(exec.submit(ticket)==GpuStatus::Unknown && pool->sealed() && !device.calls);
        CHECK(!client.query() && !GpuRecovery::revision(*pool));
    }
    global.reset();
    dir.previous();
    proceed("restart");
    auto floor = client.query().value();
    CHECK(floor.boot==prior_boot && floor.revision==3);
    GpuJournalSource source{dir.path,spec,{grant},floor.revision};
    auto old = GpuRecovery::inspect_after_power_loss(source,floor.boot);
    CHECK(old && old->report.revision==floor.revision+1 && old->report.witnessed_digest);
    CHECK(old->report.commands[0].recovered()==Stage::Unknown);
    const ColdStart restart{prior_boot,spec.id.run,{2,12,6,4},7};
    unsigned checks = 0;
    auto verify = [&](const auto&,const auto& history){ ++checks; return history.boot==prior_boot; };
    CHECK(!GpuRecovery::confirm_after_power_loss(source,prior_boot));
    source.witness = record;
    // Migration is read-only at the witness. Even a valid one-ahead image
    // cannot advance it or trigger device verification implicitly.
    CHECK(!GpuRecovery::recover_after_power_loss(source,restart,verify) && checks==0);
    CHECK(client.query().value()==floor);
    CHECK(GpuRecovery::confirm_after_power_loss(source,prior_boot));
    floor = client.query().value();
    CHECK(floor.revision==4 && floor.image_digest==old->report.witnessed_digest);
    source.minimum_revision = floor.revision;
    CHECK(GpuRecovery::confirm_after_power_loss(source,prior_boot));
    CHECK(!GpuRecovery::recover_after_power_loss(source,restart,verify) && checks==0);
    CHECK(GpuRecovery::inspect_after_power_loss(source,prior_boot).value().report.witnessed_digest==
          old->report.witnessed_digest);
    proceed("authorize "+std::to_string(floor.image_digest));
    // A second power loss left another GPU boot approved but unused.
    CHECK(client.query().value().authorized_boot!=prior_boot);
    CHECK(!GpuRecovery::recover_after_power_loss(source,restart,verify) && !checks);
    CHECK(GpuRecovery::inspect_after_power_loss(source,prior_boot).value().report.witnessed_digest==
          old->report.witnessed_digest);
    proceed("replace");
    floor = client.query().value();
    CHECK(floor.authorized_boot!=prior_boot && floor.revision==4);
    CHECK(!GpuRecovery::confirm_after_power_loss(source,prior_boot));
    auto log = GpuRecovery::recover_after_power_loss(source,restart,verify);
    CHECK(log && log->report().drained() && log->report().revision==5);
    log.reset();
    source.minimum_revision = client.query().value().revision;
    CHECK(source.minimum_revision==5);
    log = GpuRecovery::resume_after_power_loss(source,restart);
    CHECK(log && log->report().drained() && checks==1 && !device.calls);
}
