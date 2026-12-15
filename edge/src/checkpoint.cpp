#include "andormu/edge/checkpoint.hpp"
#include "durable.hpp"
#include "hash.hpp"

namespace andormu::edge {
namespace {
using detail::DurableFile;
using ipc::wire::Writer;
constexpr unsigned magic = 0x43555401; // CUT v1
constexpr std::size_t request_size = 8*8; // id, digest, target, deadline, boundary

std::uint64_t digest(const ipc::Packet& bytes,std::size_t count) {
    detail::Hash h;
    for (std::size_t i=0; i<count; ++i) h.byte(bytes[i]);
    return h.value;
}
}  // namespace

bool RetiredLane::archive(const std::string& directory,StateStore& source) {
    const auto& e = source.exec_;
    if (!source.drained() || e.global_.lanes_.size()!=1) return false;
    const auto& pool = e.pool_->spec().id;
    Writer w(DurableFile::limit-request_size);
    w.put(magic,4); detail::put_run(w,pool.run);
    w.put(pool.allocation); w.put(pool.generation); w.string(e.lane_);
    w.put(fingerprint(e.global_.plan())); w.put(e.slots_.size());
    w.put(source.partitions_.size());
    for (const auto& [name,history] : source.partitions_) {
        const auto& v = history.current();
        w.string(name); w.string(v.schema); w.put(v.version); w.put(v.next_tick); w.blob(v.bytes);
    }
    if (!w.valid || w.bytes.size()+8>w.capacity) return false;
    auto file = DurableFile::open(directory,true);
    if (!file) return false;
    {
        std::lock_guard lock(e.global_.mutex_);
        auto& lane = e.global_.lanes_.at(e.lane_);
        if (lane.transitioning) return false;
        w.put(lane.last_transition);
        // Reserve this source permanently before any possibly ambiguous write.
        lane.transitioning = true;
    }
    return file->save(w);
}

std::unique_ptr<RetiredLane> RetiredLane::restore(const std::string& directory,PoolId source,
                                                  const std::string& lane,const Plan& plan) {
    auto cut = std::unique_ptr<RetiredLane>(new RetiredLane);
    cut->file_ = DurableFile::open(directory,false);
    if (!cut->file_) return {};
    const auto bytes = cut->file_->load();
    ipc::wire::Reader r{bytes};
    if (r.get(4)!=magic) return {};
    cut->pool_ = {detail::get_run(r),r.get(),r.get()};
    cut->lane_ = r.string();
    std::size_t slots = 0;
    for (const auto& slot : plan.slots()) if (slot.task.lane==lane) ++slots;
    if (!(cut->pool_==source) || cut->lane_!=lane || r.get()!=fingerprint(plan) ||
        !slots || r.get()!=slots) return {};
    const auto count = r.get();
    for (std::uint64_t i=0; i<count; ++i) {
        auto name = r.string();
        StateValue v{r.string(),r.get(),r.get(),r.blob(DurableFile::limit)};
        if (!r.valid || !cut->values_.emplace(std::move(name),std::move(v)).second) return {};
    }
    cut->last_transition_ = r.get();
    cut->digest_ = digest(bytes,r.pos);
    if (r.pos<bytes.size()) {
        TransitionKey key{r.get(),r.get(),source.run,detail::get_run(r),r.time(),r.time()};
        if (key.id<=cut->last_transition_ || !key.target.valid() || source.run.epoch>=key.target.epoch ||
            key.decide_before<=0 || key.decide_before>key.boundary) return {};
        *cut->attempted_ = key;
    }
    if (!r.done()) return {};
    return cut;
}

Result<std::unique_ptr<ModeManager>> RetiredLane::prepare(StateStore& target,ModeChange change,
                                                          Arbiter arbiter) {
    if (!file_ || !file_->owned() || attempted() || !arbiter)
        return Diagnostic{Error::ResourceConflict,lane_,"retired source unavailable"};
    // Keep the lock even if the caller discards this object. A crash after
    // sending must never permit a second activation from the same checkpoint.
    auto request = [file=file_,attempt=attempted_,expected=digest_,decide=std::move(arbiter)]
            (const TransitionKey& key) -> std::optional<Ruling> {
        Writer w(DurableFile::limit);
        w.bytes = file->load();
        if (w.bytes.empty() || digest(w.bytes,w.bytes.size())!=expected) return {};
        w.put(key.id); w.put(key.digest); detail::put_run(w,key.target);
        w.time(key.decide_before); w.time(key.boundary);
        if (!file->save(w)) return {};
        *attempt = key;
        return decide(key);
    };
    auto result = ModeManager::prepare_impl(nullptr,this,target,std::move(change),std::move(request));
    if (std::holds_alternative<std::unique_ptr<ModeManager>>(result)) file_.reset();
    return result;
}
}  // namespace andormu::edge
