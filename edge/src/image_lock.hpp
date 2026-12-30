#pragma once

#include <cstdint>
#include <link.h>
#include <sys/auxv.h>
#include <sys/mman.h>
#include <unistd.h>

namespace andormu::edge::detail {
// Only for a freshly forked, single-threaded service child. Failure
// terminates the child. No lock or limit change reaches its parent.
inline bool lock_startup_image(std::uint64_t limit) {
    if (!limit) return true;
    const auto page_size = sysconf(_SC_PAGESIZE);
    if (page_size<=0) return false;
    struct Scan {
        std::uintptr_t page, vdso;
        std::uint64_t remaining;
        bool apply;
    } scan{static_cast<std::uintptr_t>(page_size),getauxval(AT_SYSINFO_EHDR),limit,false};
    auto visit = [](dl_phdr_info* image,std::size_t,void* arg) -> int {
        auto& s = *static_cast<Scan*>(arg);
        if (s.vdso && image->dlpi_addr==s.vdso) return 0;
        const bool main = !image->dlpi_name || !*image->dlpi_name;
        for (std::size_t i=0; i<image->dlpi_phnum; ++i) {
            const auto& h = image->dlpi_phdr[i];
            // Main executable including constants. Libraries contribute
            // executable and writable segments, not large read-only data.
            if (h.p_type!=PT_LOAD || !h.p_memsz || (!main && !(h.p_flags&(PF_X|PF_W)))) continue;
            if (h.p_vaddr>UINTPTR_MAX-image->dlpi_addr) return 1;
            const std::uintptr_t begin = image->dlpi_addr+h.p_vaddr;
            if (h.p_memsz>UINTPTR_MAX-begin) return 1;
            const auto first = begin-begin%s.page;
            const auto end = begin+h.p_memsz;
            const auto pad = (s.page-end%s.page)%s.page;
            if (pad>UINTPTR_MAX-end) return 1;
            const auto bytes = end+pad-first;
            // Charge shared boundary pages conservatively on each segment.
            if (bytes>s.remaining) return 1;
            s.remaining -= bytes;
            if (s.apply && mlock(reinterpret_cast<void*>(first),bytes)) return 1;
        }
        return 0;
    };
    if (dl_iterate_phdr(visit,&scan) || scan.remaining==limit) return false;
    scan.remaining = limit;
    scan.apply = true;
    return !dl_iterate_phdr(visit,&scan);
}
}  // namespace andormu::edge::detail
