#include "witness_trial.hpp"
#include <algorithm>
#include <fstream>
#include <iostream>
#include <thread>

namespace andormu::edge::trial {
namespace {
using namespace std::chrono;
constexpr char lane[] = "witness-trial";
constexpr Owner owner{1,1};
constexpr unsigned maximum = 4096;
using Instant = steady_clock::time_point;
PoolSpec pool_spec(std::uint64_t id) { return {{{id,1,1,1},1,1},1,64,1}; }

std::unique_ptr<GlobalScheduler> schedule(std::uint64_t id,unsigned count,Time period,Instant& origin) {
    if (!id || !count || count>maximum || period<2 || period>60000000) return {};
    Graph graph{"witness-trial-v1",{}};
    std::map<std::string,Lease> leases;
    for (unsigned i=0; i<count; ++i) {
        const auto name = "sample-"+std::to_string(i);
        const auto deadline = (i+1)*period;
        graph.tasks.push_back({name,lane,i,i*period,period/2,deadline,"data",Stamp{0,1,1},{},{}});
        leases.emplace(name,Lease{owner,deadline});
    }
    auto plan = compile(graph);
    if (!std::holds_alternative<Plan>(plan)) return {};
    auto scheduler = GlobalScheduler::create(pool_spec(id).id.run,graph,std::get<Plan>(std::move(plan)),
        leases,[&origin]{
            return duration_cast<microseconds>(steady_clock::now()-origin).count();
        });
    if (auto* result = std::get_if<std::unique_ptr<GlobalScheduler>>(&scheduler)) return std::move(*result);
    return {};
}

struct Device final : GpuBackend {
    bool supports(const std::string&) const override { return true; }
    bool supports_pool(const BufferPool&) const override { return true; }
    bool enqueue(const GpuTicket&,const Snapshot&) override { ++calls; return true; }
    DeviceSignal query(const GpuTicket&) override { return DeviceSignal::Complete; }
    unsigned calls = 0;
};

class Timings {
public:
    explicit Timings(std::uint64_t budget) : budget_(budget) {}
    template<class Operation>
    bool measure(const char* name,Operation operation) {
        const auto start = steady_clock::now();
        const bool success = operation();
        return record(name,start,budget_,success);
    }
    bool record(const char* name,Instant start,std::uint64_t limit,bool success) {
        const auto elapsed = static_cast<std::uint64_t>(ceil<microseconds>(steady_clock::now()-start).count());
        if (!success || (limit && elapsed>limit)) {
            std::cerr << "status=" << (success ? "over_budget" : "failed") << " operation=" << name
                      << " elapsed_us=" << elapsed << " budget_us=" << limit << '\n';
            return false;
        }
        auto& high = maxima_[name];
        high = std::max(high,elapsed);
        return true;
    }
    void print() const {
        for (const auto& [name,value] : maxima_)
            std::cout << "operation=" << name << " max_us=" << value << '\n';
    }
private:
    std::uint64_t budget_;
    std::map<std::string,std::uint64_t> maxima_;
};

bool execute(const std::string& directory,PoolSpec spec,std::unique_ptr<GlobalScheduler> global,
             const std::vector<Grant>& grants,std::optional<std::uint64_t> volume,
             const GpuWitnessClient& client,Timings& times,Instant& origin,unsigned period_us) {
    auto result = BufferPool::create(spec,Storage::External);
    auto* storage = std::get_if<std::unique_ptr<BufferPool>>(&result);
    if (!storage) return false;
    auto& pool = **storage;
    if (!times.measure("provision",[&]{
        return GpuRecovery::provision(directory,*global,lane,pool,volume,client.callback());
    })) return false;
    Device device;
    GpuExec exec(*global,owner,lane,device,&pool);
    origin = steady_clock::now();
    for (const auto& grant : grants) {
        const auto release = origin+microseconds(grant.earliest);
        std::this_thread::sleep_until(release);
        std::optional<BufferUse> output;
        if (!times.measure("acquire",[&]{
            output = pool.acquire(owner,{Element::U8,1,64,64});
            return output.has_value();
        })) return false;
        GpuTicket ticket{grant,1,grant.generation,{*output}};
        if (!times.measure("accept",[&]{ return exec.accept(ticket,{})==GpuStatus::Accepted; }) ||
            !times.measure("submit",[&]{ return exec.submit(ticket)==GpuStatus::Submitted; }) ||
            !times.measure("complete",[&]{
                if (exec.poll(ticket)!=GpuStatus::Completed) return false;
                const auto receipt = exec.receipt(ticket);
                return receipt && !receipt->overrun;
            }) ||
            !times.measure("release",[&]{ return pool.release(*output); }) ||
            !times.record("cycle",release,period_us,true)) return false;
    }
    return device.calls==grants.size() && GpuRecovery::revision(pool)==1+6*grants.size();
}
}  // namespace

bool manifest(std::uint64_t id,unsigned count,unsigned period_us,std::uint64_t witness_volume) {
    Instant origin{};
    auto global = schedule(id,count,period_us,origin);
    if (!global) return false;
    std::cout << id << " 1 1 1 1 1 " << fingerprint(global->plan()) << ' '
              << witness_volume << ' ' << lane << std::endl;
    return std::cout.good();
}

bool run(const std::string& directory,std::uint64_t id,unsigned count,unsigned period_us,std::uint64_t local_volume,
         std::uint64_t budget_us,const GpuWitnessEndpoint& endpoint) {
    Instant origin{};
    auto global = schedule(id,count,period_us,origin);
    std::string boot;
    if (!global || !(std::ifstream("/proc/sys/kernel/random/boot_id")>>boot)) return false;
    const auto spec = pool_spec(id);
    const auto client = GpuWitnessClient::create({spec.id,lane,fingerprint(global->plan())},endpoint);
    if (!client) return false;
    Timings times(budget_us);
    if (!times.measure("query",[&]{
        const auto floor = client->query();
        return floor && *floor==GpuWitnessFloor{boot,0,0,boot};
    })) return false;
    std::optional<std::uint64_t> volume;
    if (local_volume) volume = local_volume;
    std::vector<Grant> grants;
    for (const auto& slot : global->plan().slots()) grants.push_back(global->lookup(slot.task.id)->grant);
    if (!execute(directory,spec,std::move(global),grants,volume,*client,times,origin,period_us)) return false;
    const auto revision = 1+6*grants.size();
    std::optional<GpuWitnessFloor> floor;
    if (!times.measure("query",[&]{
        floor = client->query();
        return floor && floor->boot==boot && floor->authorized_boot==boot && floor->revision==revision;
    })) return false;
    // Reopen against the authenticated floor without advancing the service.
    if (!times.measure("readback",[&]{
        const auto log = GpuRecovery::recover(directory,spec,grants,revision,volume,
            [&](const GpuJournalReceipt& r){
                return r.revision==revision && r.image_digest==floor->image_digest &&
                       r.boot==boot && r.required_boot==boot;
            });
        return log && log->report().drained() && log->report().released()==count &&
            std::all_of(log->report().commands.begin(),log->report().commands.end(),
                        [](const GpuRecord& r){return r.observed==GpuStatus::Completed;});
    })) return false;
    times.print();
    std::cout << "status=" << (budget_us ? "within_budget" : "measured")
              << " backend=scripted id=" << id << " count=" << count << " period_us=" << period_us
              << " budget_us=" << budget_us
              << " local_volume=" << local_volume << " boot=" << boot << " revision=" << revision
              << " image_digest=" << floor->image_digest << std::endl;
    return std::cout.good();
}
}  // namespace andormu::edge::trial
