#pragma once

#include "andormu/edge/graph.hpp"
#include <future>
#include <thread>
#include <system_error>
#ifdef __linux__
#include <pthread.h>
#include <sched.h>
#include <sys/prctl.h>
#endif

namespace andormu::edge::detail {
// These operations always address the calling thread, never a saved TID.
bool set_fair_slice(int us) noexcept;
bool request_broker_priority(CpuPolicy policy,int level) noexcept;
int fair_slice_ns() noexcept;

inline std::optional<Diagnostic> check_cpu_headroom(const CpuAdmission& limits) {
#ifdef __linux__
    cpu_set_t mask{};
    if (pthread_getaffinity_np(pthread_self(),sizeof(mask),&mask))
        return Diagnostic{Error::WorkerUnavailable,{},"cannot read inherited CPU affinity"};
    if (CPU_COUNT(&mask)<limits.max_in_flight+limits.reserve_cpus)
        return Diagnostic{Error::Capacity,{},"inherited CPU affinity below max_in_flight + reserve_cpus"};
    return {};
#else
    (void)limits;
    return Diagnostic{Error::WorkerUnavailable,{},"CPU admission requires Linux affinity"};
#endif
}

// Configure the waiting workers before pinning the private dispatcher.
// They inherit the launcher's allowed mask, never the dispatcher's new one.
inline std::optional<Diagnostic> configure_thread(const ThreadSchedule& params,
        const std::string& name,std::thread* worker=nullptr) {
#ifdef __linux__
    const auto target = worker ? worker->native_handle() : pthread_self();
    auto fail = [&](const char* op,int rc) {
        return Diagnostic{Error::WorkerUnavailable,name,
                          std::string(op)+": "+std::generic_category().message(rc)};
    };
    if (params.cpu) {
        cpu_set_t mask{};
        if (auto rc = pthread_getaffinity_np(target,sizeof(mask),&mask))
            return fail("read affinity",rc);
        const auto index = static_cast<std::size_t>(*params.cpu);
        if (index>=CPU_SETSIZE || !CPU_ISSET(index,&mask))
            return Diagnostic{Error::WorkerUnavailable,name,"CPU outside inherited affinity"};
        CPU_ZERO(&mask);
        CPU_SET(index,&mask);
        if (auto rc = pthread_setaffinity_np(target,sizeof(mask),&mask))
            return fail("set affinity",rc);
        cpu_set_t applied{};
        if (auto rc = pthread_getaffinity_np(target,sizeof(applied),&applied))
            return fail("verify affinity",rc);
        if (!CPU_EQUAL(&mask,&applied))
            return Diagnostic{Error::WorkerUnavailable,name,"CPU affinity mismatch"};
    }
    if (params.policy==CpuPolicy::RealtimeKitRoundRobin) {
        if (worker || !params.valid() || !request_broker_priority(params.policy,params.priority))
            return Diagnostic{Error::WorkerUnavailable,name,"cannot verify requested RealtimeKit SCHED_RR"};
        return {};
    }
    const int policy = params.policy==CpuPolicy::Fifo ? SCHED_FIFO :
                       params.policy==CpuPolicy::RoundRobin ? SCHED_RR : SCHED_OTHER;
    sched_param request{};
    request.sched_priority = params.priority;
    if (auto rc = pthread_setschedparam(target,policy,&request))
        return fail("set scheduling policy",rc);
    int mode = 0;
    sched_param applied{};
    if (auto rc = pthread_getschedparam(target,&mode,&applied))
        return fail("verify scheduling policy",rc);
    if (mode!=policy || applied.sched_priority!=params.priority)
        return Diagnostic{Error::WorkerUnavailable,name,"CPU scheduling policy mismatch"};
    if (params.rtkit_nice && (worker || !request_broker_priority(params.policy,*params.rtkit_nice)))
        return Diagnostic{Error::WorkerUnavailable,name,"cannot verify requested RealtimeKit nice level"};
    if (params.fair_slice_us && (worker || !set_fair_slice(*params.fair_slice_us)))
        return Diagnostic{Error::WorkerUnavailable,name,"cannot verify requested SCHED_OTHER slice"};
    return {};
#else
    (void)params; (void)worker;
    return Diagnostic{Error::WorkerUnavailable,name,"CPU schedule requires Linux"};
#endif
}

// Linux's time slice and broker APIs use thread IDs. Configure in the new
// thread itself, acknowledge before entering the normal worker barrier,
// and keep the legacy startup path for plain affinity and policy.
template<class Work>
std::optional<Diagnostic> start_configured_worker(std::thread& worker,ThreadSchedule params,
                                              std::string name,Work work) {
    std::promise<std::optional<Diagnostic>> ready;
    auto result = ready.get_future();
    worker = std::thread([params,name=std::move(name),ready=std::move(ready),work=std::move(work)]() mutable {
        try {
            auto issue = configure_thread(params,name);
            const bool failed = issue.has_value();
            ready.set_value(std::move(issue));
            if (failed) return;
        } catch (...) {
            ready.set_exception(std::current_exception());
            return;
        }
        work();
    });
    return result.get();
}

inline std::optional<Diagnostic> configure_dispatcher(const CpuSchedule& cpu) {
    if (cpu.timer_slack_ns) {
#ifdef __linux__
        if (prctl(PR_SET_TIMERSLACK,static_cast<unsigned long>(*cpu.timer_slack_ns),0UL,0UL,0UL)!=0 ||
            prctl(PR_GET_TIMERSLACK,0UL,0UL,0UL,0UL)!=*cpu.timer_slack_ns)
#endif
            return Diagnostic{Error::WorkerUnavailable,"dispatcher","cannot apply timer slack"};
    }
    if (cpu.dispatcher) return configure_thread(*cpu.dispatcher,"dispatcher");
    return {};
}
}  // namespace andormu::edge::detail
