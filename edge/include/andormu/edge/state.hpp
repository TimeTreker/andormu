#pragma once

#include "gpu.hpp"

namespace andormu::edge {
using StateBytes = std::vector<std::uint8_t>;
struct StateValue {
    std::string schema;
    std::uint64_t version, next_tick;
    StateBytes bytes;
    bool operator==(const StateValue& s) const {
        return std::tie(schema,version,next_tick,bytes)==std::tie(s.schema,s.version,s.next_tick,s.bytes);
    }
};
struct Partition {
    StateValue initial;
    std::size_t max_bytes;
    std::vector<std::string> writers; // exact instance per consecutive tick
};
using Partitions = std::map<std::string,Partition>;
using Checkpoint = std::map<std::string,StateValue>;
struct StateCommit {
    GpuTicket ticket;
    StateValue value;
    std::vector<Reader> readers;
    Time published;
};
enum class Publish { Committed, Duplicate, Conflict, Invalid, Closed, Expired };

// Single writer on the Exec thread. The Exec and its pool outlive this store.
// One immutable manifest per planned writer, retained for the run's lifetime.
class StateStore {
public:
    static Result<std::unique_ptr<StateStore>> create(GpuExec& exec,Partitions partitions);
    StateStore(const StateStore&) = delete;
    StateStore& operator=(const StateStore&) = delete;
    Checkpoint checkpoint() const;
    const StateCommit* record(const std::string& partition,std::uint64_t tick) const;
    Publish commit(const std::string& partition,std::uint64_t tick,std::uint64_t parent,
                   const GpuTicket& ticket,StateBytes next,std::vector<Reader> readers);
private:
    friend class ModeManager;
    friend class RetiredLane;
    bool drained() const;
    explicit StateStore(GpuExec& exec) : exec_(exec) {}
    struct History {
        Partition spec;
        std::vector<std::unique_ptr<const StateCommit>> records;
        std::size_t count = 0;
        const StateValue& current() const {
            return count ? records[count-1]->value : spec.initial;
        }
    };
    GpuExec& exec_;
    std::map<std::string,History> partitions_;
};
}  // namespace andormu::edge
