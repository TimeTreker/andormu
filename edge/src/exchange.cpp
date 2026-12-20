#include "exchange.hpp"
#include "wire.hpp"
#include "andormu/edge/mock.hpp"
#include <atomic>
#include <charconv>
#include <cstring>
#include <fcntl.h>
#include <new>
#include <stdexcept>
#include <type_traits>
#include <sys/mman.h>
#include <unistd.h>

namespace andormu::edge::detail {
struct alignas(64) Exchange::Cell {
    std::atomic<std::uint64_t> committed{0};
    std::uint64_t session;
    Time at = 0;
    std::size_t length = 0;
    PublicationTrace trace{0,0,-1,0}; // fits in the cache line, absent for seeded history
    explicit Cell(std::uint64_t id) : session(id) {}
};
static_assert(std::atomic<std::uint64_t>::is_always_lock_free);

// A writer inherits a writable mapping created before sealing. All readers
// receive only mappings created after sealing and cannot add write access.
struct Exchange::Mapping {
    void* read = MAP_FAILED;
    void* write = MAP_FAILED;
    std::size_t bytes;

    explicit Mapping(std::size_t size) : bytes(size) {
        const int fd = memfd_create("edge-cpu",MFD_ALLOW_SEALING|MFD_CLOEXEC);
        if (fd<0) throw std::runtime_error("memfd unavailable");
        if (!ftruncate(fd,static_cast<off_t>(size)))
            write = mmap(nullptr,size,PROT_READ|PROT_WRITE,MAP_SHARED,fd,0);
        if (write!=MAP_FAILED && fcntl(fd,F_ADD_SEALS,
                F_SEAL_GROW|F_SEAL_SHRINK|F_SEAL_FUTURE_WRITE|F_SEAL_SEAL)==0)
            read = mmap(nullptr,size,PROT_READ,MAP_SHARED,fd,0);
        close(fd);
        if (read==MAP_FAILED) {
            if (write!=MAP_FAILED) munmap(write,bytes);
            throw std::runtime_error("sealed pool unavailable");
        }
    }
    void drop_writer() {
        if (write!=MAP_FAILED && munmap(write,bytes)) throw std::runtime_error("pool restriction");
        write = MAP_FAILED;
    }
    ~Mapping() {
        if (write!=MAP_FAILED) munmap(write,bytes);
        munmap(read,bytes);
    }
};

Exchange::Exchange(const Routes& routes,const ProcessLayout& layout,const PayloadCodec& c,RunId run,
                   bool audit_receipts)
    : codec(c),capacity(layout.slot_bytes),session(run.session) {
    static_assert(sizeof(Cell)==64);
    std::map<std::string,std::size_t> counts;
    for (const auto& item : routes) ++counts[item.second.writer];
    static_assert(sizeof(ReceiptTrace)<=64 && std::is_trivially_copyable_v<ReceiptTrace>);
    if (audit_receipts) {
        receipt.emplace();
        audit_publications();
    }
    const auto stride = sizeof(Cell)+payload_span()+(receipt ? 64 : 0);
    for (auto& [key,n] : counts) {
        pools[key] = std::make_unique<Mapping>(stride*n);
        n = 0;
    }
    for (const auto& [id,route] : routes) {
        auto& pool = *pools.at(route.writer);
        const auto offset = stride*counts.at(route.writer)++;
        auto* cell = new (static_cast<char*>(pool.write)+offset) Cell(session);
        auto* read = reinterpret_cast<const Cell*>(static_cast<const char*>(pool.read)+offset);
        slots.emplace(id,Entry{route,read,cell,slots.size()+1,
                               std::make_shared<const std::any>(View{read})});
    }
}
Exchange::~Exchange() = default;

void Exchange::restrict_to(const std::string& writer) {
    if (restore) throw std::logic_error("cannot reassign a standby pool");
    staged.clear();
    ready = false;
    if (!banks.empty()) {
        // Seeding used the live index before fork. Restrict the persistent
        // backing entries so a subsequent rotation cannot restore write access.
        slots.clear();
        banks.swap(slots);
    }
    for (auto& [key,pool] : pools) if (key!=writer) pool->drop_writer();
    for (auto& [id,item] : slots) {
        if (item.route.writer!=writer) item.write = nullptr;
        if (!writer.empty() && !item.route.readers.count(writer)) item.view.reset();
    }
}

// Called between complete drain barriers. Each ring includes the entire
// dependency horizon plus all releases in the next window. Older generation
// tags remain visible until a successful replacement, never as a fallback.
void Exchange::rotate(const Rings& rings,const Outputs& required) {
    if (restore) throw std::logic_error("cannot rotate a standby pool");
    if (banks.empty()) banks.swap(slots);
    prepare_next(rings,required);
    activate_next();
}

void Exchange::prepare_next(const Rings& rings,const Outputs& required) {
    if (ready || restore) throw std::logic_error("pool index unavailable for staging");
    // Reclaim the retired index here, off the handoff path. Only copy
    // descriptors from the fixed, permission-restricted banks. Neither
    // active slots nor the bytes or generation tags in cells are accessed.
    staged.clear();
    std::set<const Cell*> live;
    for (const auto& [id,prior] : required) {
        const auto slash = id.rfind('/');
        if (slash==std::string::npos) throw std::runtime_error("missing pool occurrence");
        const auto path = id.substr(0,slash);
        if (!rings.count(path)) continue;
        std::uint64_t tick = 0;
        const auto end = id.data()+id.size();
        const auto parsed = std::from_chars(id.data()+slash+1,end,tick);
        if (parsed.ec!=std::errc{} || parsed.ptr!=end || tick==UINT64_MAX)
            throw std::runtime_error("invalid pool occurrence");
        const auto index = tick%rings.at(path).count;
        auto entry = banks.at(path+"/"+std::to_string(index));
        if (!live.insert(entry.read).second) throw std::runtime_error("live version collision");
        entry.generation = tick+1;
        entry.route.expected = prior;
        staged.emplace(id,std::move(entry));
    }
    ready = true;
}

void Exchange::activate_next() {
    if (!ready) throw std::logic_error("missing staged pool index");
    slots.swap(staged);
    ready = false;
}

const Exchange::Cell* Exchange::committed(const std::string& id) const {
    const auto& slot = slots.at(id);
    const auto& c = *slot.read;
    if (c.committed.load(std::memory_order_acquire)!=slot.generation ||
        c.session!=session || !c.length || c.length>capacity) return nullptr;
    return &c;
}
std::optional<Time> Exchange::published(const std::string& id) const {
    if (const auto* cell = committed(id)) return cell->at;
    return {};
}
std::optional<PublicationTrace> Exchange::trace(const std::string& id) const {
    if (!check) return {};
    const auto* cell = committed(id);
    if (!cell || cell->trace.retired<0) return {};
    return cell->trace;
}
CpuValue Exchange::view(const std::string& id) const {
    return published(id) ? slots.at(id).view : CpuValue{};
}

std::optional<ReceiptTrace> Exchange::queued(const std::string& id) const {
    if (!receipt) return {};
    const auto* cell = committed(id);
    if (!cell || cell->trace.retired<0) return {};
    ReceiptTrace trace;
    std::memcpy(&trace,reinterpret_cast<const char*>(cell+1)+payload_span(),sizeof(trace));
    return trace;
}

bool Exchange::append_checkpoint(ipc::wire::Writer& w,const std::string& id,Time boundary) const {
    const auto* cell = committed(id);
    if (!cell || cell->at>boundary) return false;
    w.time(cell->at);
    w.blob(reinterpret_cast<const std::uint8_t*>(cell+1),cell->length);
    return w.valid;
}

bool Exchange::prepare_restore(const Outputs& carry) {
    if (ready || restore || !staged.empty() || carry.size()>slots.size()) return false;
    std::set<std::string> writers;
    std::vector<Seed> targets;
    targets.reserve(carry.size());
    for (const auto& [id,prior] : carry) {
        const auto it = slots.find(id);
        if (it==slots.end() || !it->second.write) return false;
        const auto& entry = it->second;
        const auto& expected = entry.route.expected;
        if (expected.type!=prior.type || expected.finish!=prior.finish ||
            expected.stamp.sampled!=prior.stamp.sampled ||
            expected.stamp.clock_epoch!=prior.stamp.clock_epoch ||
            expected.stamp.calibration!=prior.stamp.calibration) return false;
        writers.insert(entry.route.writer);
        targets.push_back({it->first,entry.write,entry.generation});
    }
    // No image access or payload writes here. Children already inherited
    // their own mappings. Future rotations copy only read-only entries.
    restore.emplace(std::move(targets));
    seeded = 0;
    for (auto* index : {&slots,&banks})
        for (auto& item : *index) item.second.write = nullptr;
    for (auto& [name,pool] : pools)
        if (!writers.count(name)) pool->drop_writer();
    return true;
}

bool Exchange::seed(const std::string& id,Time at,ipc::wire::Blob bytes) {
    Cell* cell;
    std::uint64_t generation;
    if (restore) {
        if (seeded>=restore->size() || (*restore)[seeded].id!=id) return false;
        const auto& target = (*restore)[seeded];
        cell = target.cell;
        generation = target.generation;
    } else {
        const auto& slot = slots.at(id);
        cell = slot.write;
        generation = slot.generation;
    }
    if (!cell || cell->committed.load() || !bytes.data || !bytes.size || bytes.size>capacity || at<0)
        return false;
    std::memcpy(static_cast<void*>(cell+1),bytes.data,bytes.size);
    cell->length = bytes.size;
    cell->at = at;
    cell->committed.store(generation,std::memory_order_release);
    if (restore) ++seeded;
    return true;
}

bool Exchange::seal_restore() {
    if (!restore || seeded!=restore->size()) return false;
    for (auto& pool : pools) pool.second->drop_writer();
    restore.reset();
    return true;
}

bool Exchange::publish(const CpuRecord& r,Time activation) {
    const auto it = slots.find(r.task);
    if (it==slots.end() || r.outcome!=CpuOutcome::Completed) return true;
    const auto& slot = it->second;
    Cell* cell = slot.write;
    if (!cell || cell->committed.load(std::memory_order_relaxed)>=slot.generation || !r.output || !r.snapshot ||
        !r.finished || !activation) return false;
    const auto& expected = slot.route.expected;
    const auto& stamp = r.snapshot->origin;
    if (expected.stamp.sampled!=stamp.sampled || expected.stamp.clock_epoch!=stamp.clock_epoch ||
        expected.stamp.calibration!=stamp.calibration) return false;
    using namespace std::chrono;
    if (check) cell->trace = {check->first,check->second,r.retired,
        duration_cast<microseconds>(steady_clock::now().time_since_epoch()).count()-activation};
    cell->length = codec.encode(expected.type,*r.output,cell+1,capacity);
    if (!cell->length || cell->length>capacity) return false;
    if (receipt)
        std::memcpy(reinterpret_cast<char*>(cell+1)+payload_span(),&*receipt,sizeof(ReceiptTrace));
    cell->at = duration_cast<microseconds>(steady_clock::now().time_since_epoch()).count()-activation;
    if (cell->at<*r.finished) return false;
    cell->committed.store(slot.generation,std::memory_order_release);
    return true;
}

CpuCallback Exchange::wrap(CpuCallback callback) const {
    // Decode only after a legal freeze, outside the scheduler lock, with
    // the original execution budget and a local copy of the typed payload.
    return [this,fn=std::move(callback)](const CpuCall& c)->std::any {
        CpuValues inputs = c.inputs;
        for (const auto& b : c.slot.task.inputs) {
            auto& value = inputs.at(b.port);
            const auto* descriptor = std::any_cast<View>(value.get());
            if (!descriptor) continue;
            const auto* cell = descriptor->cell;
            if (cell!=slots.at(b.producer).read || !published(b.producer)) return {};
            auto decoded = codec.decode(b.type,cell+1,cell->length);
            if (!decoded.has_value()) return {};
            value = std::make_shared<const std::any>(std::move(decoded));
        }
        return fn({c.slot,c.snapshot,inputs,c.epoch,c.started_us,c.boundary_us});
    };
}
}  // namespace andormu::edge::detail

namespace andormu::edge {
PayloadCodec mock_codec() {
    return {
        [](const std::string&,const std::any& value,void* out,std::size_t limit) -> std::size_t {
            const auto& fields = std::any_cast<const MockData&>(value);
            auto* buf = static_cast<unsigned char*>(out);
            std::size_t used = 0;
            for (const auto& [key,v] : fields) {
                if (key.empty() || key.size()>128 || limit-used<1+key.size()+sizeof(v)) return 0;
                buf[used++] = static_cast<unsigned char>(key.size());
                std::memcpy(buf+used,key.data(),key.size());
                used += key.size();
                std::memcpy(buf+used,&v,sizeof(v));
                used += sizeof(v);
            }
            return used;
        },
        [](const std::string&,const void* data,std::size_t size) -> std::any {
            auto* buf = static_cast<const unsigned char*>(data);
            MockData fields;
            for (std::size_t pos=0; pos<size;) {
                std::int64_t v;
                const auto n = buf[pos++];
                if (!n || n>128 || size-pos<n+sizeof(v)) return {};
                std::string key(reinterpret_cast<const char*>(buf+pos),n);
                pos += n;
                std::memcpy(&v,buf+pos,sizeof(v));
                pos += sizeof(v);
                if (!fields.emplace(std::move(key),v).second) return {};
            }
            if (fields.empty()) return {};
            return fields;
        }
    };
}
}  // namespace andormu::edge
