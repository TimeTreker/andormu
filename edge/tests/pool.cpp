#include "andormu/edge/pool.hpp"
#include "check.hpp"
#include <algorithm>
#include <array>
#include <cstring>

using namespace andormu::edge;
namespace {
constexpr PoolSpec spec{{{1,2,3,4},5,6},1,128,3};
constexpr Layout layout{Element::I32,2,4,32};
constexpr Owner producer{11,12};
constexpr Reader a{{21,22},1}, b{{31,32},2}, snapshot{{41,42},3};
using Pool = std::unique_ptr<BufferPool>;
Pool create() { return std::get<Pool>(BufferPool::create(spec)); }
}  // namespace

int main() {
    auto bad = spec;
    bad.slots = SIZE_MAX;
    CHECK(failed(BufferPool::create(bad),Error::InvalidProgram));
    bad = spec;
    bad.slot_bytes = 65;
    CHECK(failed(BufferPool::create(bad),Error::InvalidProgram));
    bad = spec;
    bad.slots = 2;
    bad.readers_per_slot = SIZE_MAX;
    CHECK(failed(BufferPool::create(bad),Error::InvalidProgram));
    auto pool = create();
    CHECK(!pool->acquire(producer,{Element::U8,UINT64_MAX,1,128}));
    CHECK(!pool->acquire(producer,{Element::F32,1,UINT64_MAX,4}));
    CHECK(!pool->acquire(producer,{Element::F32,1,3,13}));
    CHECK(!pool->acquire(producer,{Element::I32,1,2,4}));
    CHECK(!pool->acquire(producer,{Element::U8,0,1,1}));
    CHECK(!pool->acquire({},layout));
    auto w = pool->acquire(producer,layout).value();
    CHECK(w.ref.bytes==48 && valid_buffer(spec,w.ref));
    CHECK(!pool->acquire(producer,layout));
    auto changed = w;
    ++changed.ref.pool.generation;
    CHECK(!pool->release(changed) && !valid_buffer(spec,changed.ref));
    changed = w;
    changed.ref.offset = UINT64_MAX;
    CHECK(!pool->write(changed) && !valid_buffer(spec,changed.ref));
    changed = w;
    ++changed.ref.bytes;
    CHECK(!valid_buffer(spec,changed.ref) && !pool->begin(changed));
    CHECK(reinterpret_cast<std::uintptr_t>(pool->write(w))%64==0);
    std::memset(pool->write(w),7,w.ref.bytes);
    const BufferUse first{w.ref,a}, second{w.ref,b}, retained{w.ref,snapshot};
    CHECK(!pool->publish(w,{a,b,a}) && !pool->publish(w,{a,b,snapshot,a}));
    CHECK(!pool->read(first) && pool->stats().holders==1);
    auto writer = pool->begin(w).value();
    CHECK(!pool->publish(w,{a}) && !pool->release(w) && !pool->write(w));
    CHECK(pool->end(writer,AccessEnd::Complete) && !pool->end(writer,AccessEnd::Complete));
    CHECK(pool->publish(w,{a,b,snapshot}) && !pool->publish(w,{a,b,snapshot}));
    CHECK(!pool->write(w) && !pool->read(w) && !pool->write(first));
    CHECK(pool->read(first)[47]==std::byte{7} && pool->release(w));
    CHECK(pool->release(first) && !pool->release(first));
    auto reboot = second;
    ++reboot.holder.owner.boot;
    CHECK(!pool->release(reboot));
    auto read = pool->begin(second).value();
    CHECK(!pool->release(second) && !pool->begin(second));
    CHECK(pool->end(read,AccessEnd::Complete));
    const auto next = pool->begin(second).value();
    CHECK(!pool->end(read,AccessEnd::Complete));
    pool->disconnect(b.owner);
    CHECK(pool->stats().quarantined==1 && !pool->read(retained));
    CHECK(pool->end(next,AccessEnd::Complete) && !pool->release(second));
    CHECK(!pool->recover(second,true,false) && !pool->recover(second,false,true));
    CHECK(pool->recover(second,true,true) && !pool->recover(second,true,true));
    CHECK(!pool->acquire(producer,layout) && pool->stats().holders==1);
    CHECK(pool->release(retained));
    auto reused = pool->acquire(producer,layout).value();
    CHECK(reused.ref.generation==w.ref.generation+1 && pool->write(reused)[47]==std::byte{0});
    CHECK(pool->publish(reused,{b}) && pool->release(reused));
    CHECK(!pool->release(second) && !pool->end(next,AccessEnd::Complete));
    CHECK(pool->stats().holders==1 && pool->release({reused.ref,b}));

    // Exhaust all producer/consumer/diagnostic return orders.
    std::array<int,4> order{0,1,2,3};
    do {
        auto p = pool->acquire(producer,layout).value();
        CHECK(pool->publish(p,{a,b,snapshot}));
        const BufferUse uses[]{p,{p.ref,a},{p.ref,b},{p.ref,snapshot}};
        for (std::size_t i=0; i<order.size(); ++i) {
            CHECK(pool->release(uses[order[i]]));
            CHECK(!pool->release(uses[order[i]]));
            CHECK(pool->stats().available==(i==3 ? 1u : 0u));
        }
    } while (std::next_permutation(order.begin(),order.end()));

    auto external = spec;
    external.slots = 2;
    pool = std::get<Pool>(BufferPool::create(external,Storage::External));
    w = *pool->acquire(producer,layout);
    CHECK(!pool->write(w));
    writer = *pool->begin(w);
    CHECK(pool->end(writer,AccessEnd::Unknown));
    CHECK(!pool->release(w) && pool->stats().device_uses==1);
    auto other = *pool->acquire(producer,layout);
    CHECK(other.ref.offset==128 && valid_buffer(external,other.ref));
    CHECK(pool->end(*pool->begin(other),AccessEnd::Failed));
    CHECK(!pool->publish(other,{a}) && pool->release(other));
    CHECK(pool->recover(w,true,true) && pool->stats().available==2);
    CHECK(!pool->end(writer,AccessEnd::Complete));
}
