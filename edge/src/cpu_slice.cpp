// Keep the kernel sched_attr ABI separate from libc's struct sched_param.
#ifdef __linux__
#include <linux/sched.h>
#if __has_include(<linux/sched/types.h>)
#include <linux/sched/types.h>
#endif
#include <sys/syscall.h>
#include <unistd.h>
#endif

namespace andormu::edge::detail {
#if defined(SYS_sched_getattr) && defined(SYS_sched_setattr) && defined(SCHED_ATTR_SIZE_VER0)
static bool read_other(sched_attr& a) noexcept {
    return syscall(SYS_sched_getattr,0,&a,sizeof(a),0)==0 &&
           a.size>=SCHED_ATTR_SIZE_VER0 && a.size<=sizeof(a) &&
           a.sched_policy==SCHED_NORMAL && !a.sched_priority;
}

int fair_slice_ns() noexcept {
    sched_attr current{};
    if (!read_other(current) || current.sched_runtime>100000000) return -1;
    return static_cast<int>(current.sched_runtime);
}

bool set_fair_slice(int us) noexcept {
    sched_attr request{};
    if (us<100 || us>100000 || !read_other(request)) return false;
    request.sched_runtime = static_cast<unsigned>(us)*1000u;
    if (syscall(SYS_sched_setattr,0,&request,0)!=0) return false;
    // A kernel may ignore or clamp a scheduling hint even on success.
    sched_attr after{};
    return read_other(after) && after.sched_runtime==request.sched_runtime &&
           after.sched_nice==request.sched_nice && after.sched_flags==request.sched_flags;
}
#else
int fair_slice_ns() noexcept { return -1; }
bool set_fair_slice(int) noexcept { return false; }
#endif
}  // namespace andormu::edge::detail
