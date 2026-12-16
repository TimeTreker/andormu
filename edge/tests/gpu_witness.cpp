#include "andormu/edge/gpu_witness.hpp"
#include "recovery_fixture.hpp"

using namespace andormu::edge;
namespace {
constexpr char next_boot[] = "93a73265-d491-43ea-af6b-335c61f33fe1";
constexpr char service_boot[] = "cfd3a411-3545-43cf-a6d4-51d977bad436";
const GpuWitnessScope scope{{{1,11,5,3},1,2},"gpu",99};
const GpuJournalReceipt first{scope.pool,"gpu",prior_boot,99,1,888};
using Ledger = GpuWitnessLedger;

void sequence() {
    Directory dir;
    auto bad = scope;
    bad.lane.clear();
    CHECK(!Ledger::provision(dir.path,bad,prior_boot));
    CHECK(!Ledger::provision(dir.path,scope,"invalid"));
    auto log = Ledger::provision(dir.path,scope,prior_boot);
    CHECK(log && log->floor()->revision==0 && !log->authorize_boot(*log->floor(),next_boot));
    CHECK(!Ledger::recover(dir.path,scope,prior_boot,0));
    auto r = first;
    r.boot = next_boot;
    CHECK(!log->acknowledge(r));
    r = first;
    ++r.pool.generation;
    CHECK(!log->acknowledge(r));
    r = first;
    ++r.plan_digest;
    CHECK(!log->acknowledge(r));
    r = first;
    r.lane = "other";
    CHECK(!log->acknowledge(r));
    r = first;
    r.revision = 0;
    CHECK(!log->acknowledge(r));
    r.revision = 2;
    CHECK(!log->acknowledge(r));
    auto child = fork();
    CHECK(child>=0);
    if (!child) {
        CHECK(!log->floor() && !log->acknowledge(first));
        _exit(0);
    }
    joined(child);
    CHECK(log->acknowledge(first) && log->acknowledge(first));
    auto changed = first;
    ++changed.image_digest;
    CHECK(!log->acknowledge(changed));
    log.reset();
    CHECK(!Ledger::provision(dir.path,scope,prior_boot));
    CHECK(!Ledger::recover(dir.path,scope,prior_boot,2));
    bad = scope;
    ++bad.pool.run.version;
    CHECK(!Ledger::recover(dir.path,bad,prior_boot,1));
    log = Ledger::recover(dir.path,scope,prior_boot,1);
    CHECK(log && log->acknowledge(first));
    const auto current = log->floor().value();
    auto preflight = first;
    preflight.required_boot = next_boot;
    CHECK(!log->acknowledge(preflight));
    auto stale = current;
    ++stale.image_digest;
    CHECK(!log->authorize_boot(stale,next_boot));
    CHECK(!log->authorize_boot(current,current.boot));
    CHECK(log->authorize_boot(current,next_boot));
    CHECK(log->acknowledge(preflight));
    preflight.required_boot = prior_boot;
    CHECK(!log->acknowledge(preflight));
    const auto ready = log->floor().value();
    log.reset();

    // Witness host reboots while the GPU host has an approved transition.
    dir.previous(service_boot);
    CHECK(!Ledger::recover(dir.path,scope,next_boot,1));
    CHECK(!Ledger::recover(dir.path,scope,next_boot,1,WitnessRestart{prior_boot,ready}));
    CHECK(!Ledger::recover(dir.path,scope,next_boot,1,WitnessRestart{service_boot,current}));
    log = Ledger::recover(dir.path,scope,next_boot,1,WitnessRestart{service_boot,ready});
    CHECK(log && log->acknowledge(first) && !log->acknowledge(r));
    CHECK(!log->authorize_boot(ready,service_boot));
    log.reset();
    CHECK(!Ledger::recover(dir.path,scope,prior_boot,1));
    log = Ledger::recover(dir.path,scope,next_boot,1);
    preflight.required_boot = next_boot;
    ++preflight.revision;
    CHECK(log && !log->acknowledge(preflight) && log->floor().value()==ready);
    r.boot = next_boot;
    CHECK(log && log->acknowledge(r) && !log->acknowledge(first));
    CHECK(!log->authorize_boot(*log->floor(),prior_boot));
    CHECK(log->authorize_boot(*log->floor(),service_boot));
    log.reset();
    log = Ledger::recover(dir.path,scope,service_boot,2);
    CHECK(log && log->acknowledge(r));
    log.reset();
    dir.corrupt();
    CHECK(!Ledger::recover(dir.path,scope,service_boot,2));
}

void interrupted_approval() {
    Directory dir;
    auto ledger = Ledger::provision(dir.path,scope,prior_boot);
    CHECK(ledger && ledger->acknowledge(first));
    auto current = ledger->floor().value();
    CHECK(!ledger->replace_pending_boot(current,next_boot));
    CHECK(ledger->authorize_boot(current,next_boot));
    const auto pending = ledger->floor().value();
    CHECK(!ledger->replace_pending_boot(current,service_boot));
    CHECK(!ledger->replace_pending_boot(pending,prior_boot));
    CHECK(!ledger->replace_pending_boot(pending,next_boot));
    auto stale = pending;
    ++stale.image_digest;
    CHECK(!ledger->replace_pending_boot(stale,service_boot));
    CHECK(ledger->replace_pending_boot(pending,service_boot));
    CHECK(!ledger->replace_pending_boot(pending,next_boot));
    const auto changed = ledger->floor().value();
    current.authorized_boot = service_boot;
    CHECK(changed==current);
    ledger.reset();
    CHECK(!Ledger::recover(dir.path,scope,next_boot,1));
    ledger = Ledger::recover(dir.path,scope,service_boot,1);
    CHECK(ledger && ledger->acknowledge(first));
    auto second = first;
    ++second.revision;
    second.boot = next_boot;
    CHECK(!ledger->acknowledge(second) && !ledger->replace_pending_boot(changed,next_boot));
    second.boot = service_boot;
    CHECK(ledger->acknowledge(second));
    ledger.reset();
    ledger = Ledger::recover(dir.path,scope,service_boot,2);
    CHECK(ledger && !ledger->authorize_boot(ledger->floor().value(),next_boot));
    CHECK(!ledger->replace_pending_boot(changed,prior_boot));
}

void capacity() {
    Directory dir;
    auto ledger = Ledger::provision(dir.path,scope,prior_boot);
    CHECK(ledger && ledger->acknowledge(first));
    CHECK(ledger->authorize_boot(ledger->floor().value(),next_boot));
    for (unsigned i=0; i<126; ++i) {
        const auto boot = "12345678-1234-1234-1234-"+std::to_string(100000000000ULL+i);
        CHECK(ledger->replace_pending_boot(ledger->floor().value(),boot));
    }
    const auto full = ledger->floor().value();
    ledger.reset();
    ledger = Ledger::recover(dir.path,scope,full.authorized_boot,1);
    CHECK(ledger && !ledger->replace_pending_boot(full,service_boot));
    auto next = first;
    next.boot = full.authorized_boot;
    ++next.revision;
    CHECK(ledger->acknowledge(next) && !ledger->authorize_boot(ledger->floor().value(),service_boot));
}

void live_storage_loss() {
    Directory dir;
    auto ledger = Ledger::provision(dir.path,scope,prior_boot);
    CHECK(ledger && ledger->acknowledge(first));
    const auto image = dir.path+"/image";
    std::filesystem::copy_file(image,dir.path+"/older");
    auto next = first;
    ++next.revision;
    CHECK(ledger->acknowledge(next));
    // Simulate replacement with a valid, checksummed but stale image.
    std::filesystem::rename(image,dir.path+"/latest");
    std::filesystem::rename(dir.path+"/older",image);
    CHECK(!ledger->acknowledge(next) && !ledger->floor());
    std::filesystem::rename(dir.path+"/latest",image);
    CHECK(!ledger->floor() && !ledger->acknowledge(next));
    ledger.reset();
    ledger = Ledger::recover(dir.path,scope,prior_boot,2);
    CHECK(ledger && ledger->acknowledge(next));
    const auto saved = ledger->floor().value();
    dir.corrupt();
    CHECK(!ledger->floor() && !ledger->authorize_boot(saved,next_boot));
    ++next.revision;
    CHECK(!ledger->acknowledge(next));
}
}  // namespace

int main() {
    sequence();
    interrupted_approval();
    capacity();
    live_storage_loss();
}
