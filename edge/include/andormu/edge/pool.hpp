#pragma once

#include "permit.hpp"
#include <cstddef>
#include <memory>

namespace andormu::edge {
namespace detail { class GpuLog; }
struct PoolId {
    RunId run;
    std::uint64_t allocation, generation;
    bool operator==(const PoolId& p) const {
        return run == p.run && allocation == p.allocation && generation == p.generation;
    }
};
struct PoolSpec {
    PoolId id;
    std::size_t slots, slot_bytes, readers_per_slot;
};
enum class Element : std::uint8_t { U8=1, I32=2, F32=3 };
struct Layout {
    Element type;
    std::uint64_t rows, columns, stride; // byte stride between rows
    bool operator==(const Layout& l) const {
        return std::tie(type,rows,columns,stride)==std::tie(l.type,l.rows,l.columns,l.stride);
    }
};
struct BufferRef {
    PoolId pool;
    std::uint64_t slot, generation, offset, bytes;
    Layout layout;
    bool operator==(const BufferRef& r) const {
        return pool == r.pool && layout == r.layout &&
            std::tie(slot,generation,offset,bytes)==std::tie(r.slot,r.generation,r.offset,r.bytes);
    }
};
struct Reader {
    Owner owner;
    std::uint64_t delivery; // positive for consumers and diagnostic snapshots
    bool operator==(const Reader& r) const { return owner == r.owner && delivery == r.delivery; }
};
struct BufferUse {
    BufferRef ref;
    Reader holder; // delivery zero is reserved for the producer
    bool operator==(const BufferUse& u) const { return ref == u.ref && holder == u.holder; }
};
struct DeviceUse {
    BufferUse use;
    std::uint64_t serial;
};
enum class AccessEnd { Complete, Failed, Unknown };
enum class Storage { Host, External };
struct PoolStats {
    std::size_t capacity, available, quarantined, holders, device_uses;
};
struct HeldBuffer {
    BufferUse use;
    std::uint64_t active; // zero when no device operation is outstanding
    bool lost, published;
};

// Structural checks on a descriptor. Authorization also requires a live hold.
bool valid_buffer(const PoolSpec& spec,const BufferRef& ref);

// Single writer. All storage and holder tables are allocated at creation.
// For External storage the allocation owner must provide exactly the agreed arena.
class BufferPool {
public:
    static Result<std::unique_ptr<BufferPool>> create(PoolSpec spec,Storage storage=Storage::Host,
                                                       StartMode start=StartMode::Active,Permit permit={});
    ~BufferPool();
    BufferPool(const BufferPool&) = delete;
    BufferPool& operator=(const BufferPool&) = delete;
    const PoolSpec& spec() const { return spec_; }
    PoolStats stats() const;
    // One-way shutdown. Existing tokens can still drain and holders can return.
    void seal() { sealed_ = true; }
    bool sealed() const { return sealed_ || (permit_ && permit_->state()==PermitState::Revoked); }
    bool standby() const { return standby_; }
    bool exported() const { return exported_; }
    std::vector<HeldBuffer> inventory() const;

    std::optional<BufferUse> acquire(Owner producer,Layout layout);
    bool publish(const BufferUse& producer,const std::vector<Reader>& recipients);
    bool release(const BufferUse& use);
    bool accessible(const BufferUse& use) const;
    std::byte* write(const BufferUse& producer);
    const std::byte* read(const BufferUse& consumer) const;

    std::optional<DeviceUse> begin(const BufferUse& use);
    bool active(const DeviceUse& token) const;
    bool end(const DeviceUse& token,AccessEnd outcome);
    void disconnect(Owner owner);
    // Supervisor only. Requires external exclusion AND confirmed device drain.
    bool recover(const BufferUse& lost,bool excluded,bool drained);
private:
    friend class GpuRecovery;
    friend class StateStore;
    friend class GpuExec;
    friend class ModeManager;
    friend class RemoteGpu;
    bool publish_impl(const BufferUse& producer,const std::vector<Reader>& recipients,bool linked);
    void withdraw_publication(std::size_t slot);
    bool save();
    template<class Undo> bool save_handoff(Undo undo);
    std::optional<DeviceUse> begin_impl(const BufferUse& use);
    bool end_impl(const DeviceUse& token,AccessEnd outcome);
    bool recover_impl(const BufferUse& lost,bool excluded,bool drained);
    struct Hold {
        Reader reader{};
        std::uint64_t active = 0;
        bool live = false, lost = false;
    };
    struct Slot {
        BufferRef ref{};
        Hold producer{};
        std::size_t readers = 0;
        bool published = false, failed = false, linked = false;
    };
    explicit BufferPool(PoolSpec spec) : spec_(spec) {}
    Hold* find(const BufferUse& use);
    const Hold* find(const BufferUse& use) const;
    bool quarantined(std::size_t i) const;
    bool open() const {
        return !sealed_ && !standby_ && (!permit_ || permit_->state()==PermitState::Active);
    }
    void retire(std::size_t i,Hold& hold);
    PoolSpec spec_;
    Permit permit_;
    std::shared_ptr<detail::GpuLog> journal_;
    std::vector<Slot> slots_;
    std::vector<Hold> readers_;
    std::byte* arena_ = nullptr;
    std::uint64_t serial_ = 0;
    bool sealed_ = false, standby_ = false, exported_ = false;
};
}  // namespace andormu::edge
