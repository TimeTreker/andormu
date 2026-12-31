#include "cpu_schedule.hpp"
#ifdef ANDORMU_EDGE_RTKIT
#include <dbus/dbus.h>
#include <sys/resource.h>
#include <sys/syscall.h>
#include <unistd.h>
#include <cerrno>
#endif

namespace andormu::edge::detail {
bool request_broker_priority(CpuPolicy kind,int level) noexcept {
#ifdef ANDORMU_EDGE_RTKIT
    const bool rr = kind==CpuPolicy::RealtimeKitRoundRobin;
    if (rr) {
        rlimit budget{};
        if (level<1 || level>99 || getrlimit(RLIMIT_RTTIME,&budget)!=0 ||
            !budget.rlim_cur || budget.rlim_max==RLIM_INFINITY) return false;
    } else if (kind!=CpuPolicy::Other || level<-20 || level>=0) return false;
    // A private connection from the calling thread, only at startup.
    // Never address a supplied PID/TID or inherit an application bus.
    auto* bus = dbus_connection_open_private("unix:path=/run/dbus/system_bus_socket",nullptr);
    if (!bus) return false;
    dbus_connection_set_exit_on_disconnect(bus,false);
    bool accepted = false;
    if (dbus_bus_register(bus,nullptr)) {
        constexpr auto name = "org.freedesktop.RealtimeKit1";
        auto* call = dbus_message_new_method_call(name,"/org/freedesktop/RealtimeKit1",name,
                                                  rr ? "MakeThreadRealtime" : "MakeThreadHighPriority");
        if (call) {
            const auto tid = static_cast<dbus_uint64_t>(syscall(SYS_gettid));
            const dbus_int32_t requested = level;
            const dbus_uint32_t priority = rr ? static_cast<dbus_uint32_t>(level) : 0;
            const bool encoded = rr ?
                dbus_message_append_args(call,DBUS_TYPE_UINT64,&tid,DBUS_TYPE_UINT32,&priority,DBUS_TYPE_INVALID) :
                dbus_message_append_args(call,DBUS_TYPE_UINT64,&tid,DBUS_TYPE_INT32,&requested,DBUS_TYPE_INVALID);
            if (encoded) {
                auto* reply = dbus_connection_send_with_reply_and_block(bus,call,1000,nullptr);
                if (reply) {
                    accepted = dbus_message_get_type(reply)==DBUS_MESSAGE_TYPE_METHOD_RETURN;
                    dbus_message_unref(reply);
                }
            }
            dbus_message_unref(call);
        }
    }
    dbus_connection_close(bus);
    dbus_connection_unref(bus);
    if (!accepted) return false;
    const int policy = sched_getscheduler(0);
    if (rr) {
        sched_param params{};
        return policy==(SCHED_RR|SCHED_RESET_ON_FORK) &&
               sched_getparam(0,&params)==0 && params.sched_priority==level;
    }
    errno = 0;
    const int observed = getpriority(PRIO_PROCESS,0);
    return !errno && observed==level && (policy & ~SCHED_RESET_ON_FORK)==SCHED_OTHER;
#else
    (void)kind; (void)level;
    return false;
#endif
}
}  // namespace andormu::edge::detail
