#include "andormu/edge/pool.hpp"
#ifdef __linux__
#include "gpu_log.hpp"
#endif

#include <cstring>
#include <limits>
#include <new>
#include <stdexcept>
#include <utility>

namespace andormu::edge {
namespace {
constexpr std::size_t alignment = 64;
bool valid_spec(const PoolSpec& s) {
    constexpr auto max = std::numeric_limits<std::size_t>::max();
    return s.id.run.valid() && s.id.allocation && s.id.generation &&
        s.slots && s.slot_bytes && s.slot_bytes%alignment==0 && s.readers_per_slot &&
        s.slots <= max/s.slot_bytes && s.slots <= max/s.readers_per_slot;
}
std::uint64_t extent(Layout l,std::size_t capacity) {
    std::uint64_t width;
    switch (l.type) {
    case Element::U8: width = 1; break;
    case Element::I32:
    case Element::F32: width = 4; break;
    default: return 0;
    }
    if (!l.rows || !l.columns || l.columns > capacity/width) return 0;
    const auto row = l.columns*width;
    if (l.stride < row || l.stride%width || l.stride > capacity ||
        l.rows-1 > (capacity-row)/l.stride) return 0;
    return (l.rows-1)*l.stride+row;
}
}  // namespace

bool valid_buffer(const PoolSpec& s,const BufferRef& ref) {
    return valid_spec(s) && ref.pool == s.id && ref.slot < s.slots && ref.generation &&
        ref.offset == ref.slot*s.slot_bytes && ref.bytes && ref.bytes == extent(ref.layout,s.slot_bytes);
}

Result<std::unique_ptr<BufferPool>> BufferPool::create(PoolSpec spec,Storage storage,StartMode start,Permit permit) {
    if ((permit && !(permit->run()==spec.id.run)) || !valid_spec(spec) ||
        (storage != Storage::Host && storage != Storage::External) ||
        (start!=StartMode::Active && start!=StartMode::Standby))
        return Diagnostic{Error::InvalidProgram,{},"invalid buffer pool geometry or identity"};
    try {
        auto pool = std::unique_ptr<BufferPool>(new BufferPool(spec));
        pool->permit_ = std::move(permit);
        pool->standby_ = start==StartMode::Standby;
        pool->slots_.resize(spec.slots);
        pool->readers_.resize(spec.slots*spec.readers_per_slot);
        if (storage == Storage::Host)
            pool->arena_ = static_cast<std::byte*>(::operator new(spec.slots*spec.slot_bytes,
                                                                  std::align_val_t{alignment}));
        return pool;
    } catch (const std::bad_alloc&) {
        return Diagnostic{Error::Capacity,{},"pool allocation"};
    } catch (const std::length_error&) {
        return Diagnostic{Error::Capacity,{},"pool metadata"};
    }
}
BufferPool::~BufferPool() {
    // Never free a DMA target when destruction races unresolved device work.
    if (arena_ && stats().device_uses) return;
    ::operator delete(arena_,std::align_val_t{alignment});
}

bool BufferPool::save() {
#ifdef __linux__
    if (journal_ && !journal_->save(*this)) {
        seal();
        return false;
    }
#endif
    return true;
}

template<class Undo>
bool BufferPool::save_handoff(Undo undo) {
    const bool saved = save();
    // A synchronous journal or witness call can outlast the run permit.
    // Only undo rights the single writer has not handed out yet. Never
    // rewind a generation, pin serial or acknowledged journal revision.
    if (saved && open()) return true;
    undo();
    if (saved) save(); // a failed correction seals the writer for recovery
    return false;
}

std::optional<BufferUse> BufferPool::acquire(Owner producer,Layout layout) {
    const auto bytes = extent(layout,spec_.slot_bytes);
    if (!open() || !bytes || !producer.valid()) return {};
    for (std::size_t i=0; i<slots_.size(); ++i) {
        auto& s = slots_[i];
        if (s.producer.live || s.readers || s.ref.generation == UINT64_MAX) continue;
        s.ref = {spec_.id,i,s.ref.generation+1,i*spec_.slot_bytes,bytes,layout};
        s.producer = {{producer,0},0,true,false};
        s.published = s.failed = s.linked = false;
        if (arena_) std::memset(arena_+s.ref.offset,0,spec_.slot_bytes);
        if (!save_handoff([&] { retire(i,s.producer); })) return {};
        return BufferUse{s.ref,s.producer.reader};
    }
    return {};
}

const BufferPool::Hold* BufferPool::find(const BufferUse& u) const {
    const auto i = u.ref.slot;
    if (i >= slots_.size() || !(slots_[i].ref == u.ref)) return nullptr;
    const auto& s = slots_[i];
    if (!u.holder.delivery)
        return s.producer.live && s.producer.reader == u.holder ? &s.producer : nullptr;
    for (std::size_t j=0; j<spec_.readers_per_slot; ++j) {
        const auto& h = readers_[i*spec_.readers_per_slot+j];
        if (h.live && h.reader == u.holder) return &h;
    }
    return nullptr;
}
BufferPool::Hold* BufferPool::find(const BufferUse& u) {
    return const_cast<Hold*>(std::as_const(*this).find(u));
}

bool BufferPool::publish(const BufferUse& u,const std::vector<Reader>& recipients) {
    return publish_impl(u,recipients,false);
}
bool BufferPool::publish_impl(const BufferUse& u,const std::vector<Reader>& recipients,bool linked) {
    auto* writer = find(u);
    if (!open() || !writer || u.holder.delivery || writer->lost || writer->active ||
        recipients.empty() || recipients.size() > spec_.readers_per_slot) return false;
    auto& s = slots_[u.ref.slot];
    if (s.published || s.failed || s.linked!=linked) return false;
    // Validate the whole manifest before making even one reference readable.
    for (std::size_t j=0; j<recipients.size(); ++j) {
        const auto& r = recipients[j];
        if (!r.owner.valid() || !r.delivery) return false;
        for (std::size_t k=0; k<j; ++k) if (recipients[k]==r) return false;
    }
    if (!open()) return false;
    for (std::size_t j=0; j<recipients.size(); ++j)
        readers_[u.ref.slot*spec_.readers_per_slot+j] = {recipients[j],0,true,false};
    s.readers = recipients.size();
    s.published = true;
    return save_handoff([&] { withdraw_publication(u.ref.slot); });
}
void BufferPool::withdraw_publication(std::size_t i) {
    // Only for the contiguous, freshly staged list before any delivery.
    auto& s = slots_[i];
    const auto count = s.readers;
    for (std::size_t j=0; j<count; ++j)
        retire(i,readers_[i*spec_.readers_per_slot+j]);
    s.published = false;
}
bool BufferPool::quarantined(std::size_t i) const {
    if (slots_[i].producer.lost) return true;
    for (std::size_t j=0; j<spec_.readers_per_slot; ++j)
        if (readers_[i*spec_.readers_per_slot+j].lost) return true;
    return false;
}
bool BufferPool::accessible(const BufferUse& u) const {
    auto* h = find(u);
    if (!open() || !h || h->active || quarantined(u.ref.slot)) return false;
    const auto& s = slots_[u.ref.slot];
    return !s.failed && (u.holder.delivery ? s.published : !s.published && !s.linked);
}
std::byte* BufferPool::write(const BufferUse& u) {
    return arena_ && !u.holder.delivery && accessible(u) ? arena_+u.ref.offset : nullptr;
}
const std::byte* BufferPool::read(const BufferUse& u) const {
    return arena_ && u.holder.delivery && accessible(u) ? arena_+u.ref.offset : nullptr;
}
void BufferPool::retire(std::size_t i,Hold& h) {
    if (h.reader.delivery) --slots_[i].readers;
    h = {};
}
bool BufferPool::release(const BufferUse& u) {
    auto* h = find(u);
    if (!h || h->lost || h->active) return false;
    retire(u.ref.slot,*h);
    return save();
}

std::optional<DeviceUse> BufferPool::begin(const BufferUse& u) {
    auto pin = begin_impl(u);
    if (pin && !save_handoff([&] { end_impl(*pin,AccessEnd::Failed); })) return {};
    return pin;
}
std::optional<DeviceUse> BufferPool::begin_impl(const BufferUse& u) {
    if (serial_ == UINT64_MAX || !accessible(u)) return {};
    find(u)->active = ++serial_;
    return DeviceUse{u,serial_};
}
bool BufferPool::active(const DeviceUse& token) const {
    auto* h = find(token.use);
    return h && token.serial && token.serial == h->active && !quarantined(token.use.ref.slot);
}
bool BufferPool::end(const DeviceUse& token,AccessEnd outcome) {
#ifdef __linux__
    if (journal_ && journal_->pinned(token.serial)) return false;
#endif
    return end_impl(token,outcome) && save();
}
bool BufferPool::end_impl(const DeviceUse& token,AccessEnd outcome) {
    auto* h = find(token.use);
    if (!h || !token.serial || token.serial != h->active) return false;
    if (outcome != AccessEnd::Complete && outcome != AccessEnd::Failed) {
        if (h->lost) return false;
        h->lost = true;
        return true; // keep the active token until drain is proven
    }
    if (outcome == AccessEnd::Failed && !h->reader.delivery)
        slots_[token.use.ref.slot].failed = true;
    h->active = 0;
    return true;
}
void BufferPool::disconnect(Owner owner) {
    auto lose = [&](Hold& h) { if (h.live && h.reader.owner == owner) h.lost = true; };
    for (auto& s : slots_) lose(s.producer);
    for (auto& h : readers_) lose(h);
    save();
}
bool BufferPool::recover(const BufferUse& u,bool excluded,bool drained) {
#ifdef __linux__
    if (journal_) {
        const auto* h = find(u);
        if (h && journal_->pinned(h->active)) return false;
    }
#endif
    return recover_impl(u,excluded,drained) && save();
}
bool BufferPool::recover_impl(const BufferUse& u,bool excluded,bool drained) {
    auto* h = find(u);
    if (!h || !h->lost || !excluded || !drained) return false;
    retire(u.ref.slot,*h);
    return true;
}
std::vector<HeldBuffer> BufferPool::inventory() const {
    std::vector<HeldBuffer> report;
    for (std::size_t i=0; i<slots_.size(); ++i) {
        const auto& s = slots_[i];
        auto add = [&](const Hold& h) {
            if (h.live) report.push_back({{s.ref,h.reader},h.active,h.lost,s.published});
        };
        add(s.producer);
        for (std::size_t j=0; j<spec_.readers_per_slot; ++j)
            add(readers_[i*spec_.readers_per_slot+j]);
    }
    return report;
}
PoolStats BufferPool::stats() const {
    PoolStats result{slots_.size(),0,0,0,0};
    const auto available = open();
    for (std::size_t i=0; i<slots_.size(); ++i) {
        const auto& s = slots_[i];
        if (available && !s.producer.live && !s.readers && s.ref.generation != UINT64_MAX)
            ++result.available;
        if (quarantined(i)) ++result.quarantined;
        result.holders += s.producer.live+s.readers;
        if (s.producer.active) ++result.device_uses;
    }
    for (const auto& h : readers_) if (h.active) ++result.device_uses;
    return result;
}
}  // namespace andormu::edge
