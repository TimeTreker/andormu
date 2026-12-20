#pragma once
#include "andormu/edge/deployment.hpp"
#include "freeze.hpp"

#include <algorithm>
#include <numeric>
#include <string_view>

namespace andormu::edge::ipc::wire { struct Writer; struct Blob; }

namespace andormu::edge::detail {
struct Route {
    std::string writer;
    std::set<std::string> readers;
    PriorOutput expected;
};
using Routes = std::map<std::string,Route>;
struct Ring {
    std::string writer;
    Time period = 0, retention = 0;
    std::size_t count = 0;
};
using Rings = std::map<std::string,Ring>;

// Bound releases per drain interval. An ordinary window has length W.
// Only the last one can be longer, and it always ends at kW (exclusive).
// The closest release to kW-1 has distance at least (g-1)-(phase mod g)
// since kW and every period are multiples of g. A first_tick can only
// remove releases. W+A is checked at admission.
inline Time window_releases(Time window,Time advance,Time period,Time phase) {
    const auto g = std::gcd(window,period);
    const auto gap = (g-1)-phase%g;
    return 1+std::max((window-1)/period,(window+advance-1-gap)/period);
}

class Exchange final : public CpuExchange {
    struct Mapping;
    struct Cell;
    struct View { const Cell* cell; };
    struct Entry {
        Route route;
        const Cell* read;
        Cell* write;
        std::uint64_t generation;
        CpuValue view;
    };
    const PayloadCodec& codec;
    std::size_t capacity;
    std::uint64_t session;
    std::map<std::string,std::unique_ptr<Mapping>> pools;
    std::map<std::string,Entry> slots;
    std::map<std::string,Entry> banks;
    std::map<std::string,Entry> staged;
    // Before Ready, narrow the standby Master's write access to the
    // advertised carry. The first live index owns these names until seal.
    struct Seed { std::string_view id; Cell* cell; std::uint64_t generation; };
    std::optional<std::vector<Seed>> restore;
    std::size_t seeded = 0;
    bool ready = false;
    std::optional<std::pair<Time,Time>> check;
    std::optional<ReceiptTrace> receipt;
    std::size_t payload_span() const { return ((capacity+63)/64)*64; }
    const Cell* committed(const std::string&) const;
public:
    Exchange(const Routes&,const ProcessLayout&,const PayloadCodec&,RunId,bool audit_receipts=false);
    ~Exchange();
    void restrict_to(const std::string& writer); // empty for Master
    void rotate(const Rings&,const Outputs&);
    // One planner may stage the next index while slots are live. The
    // supervisor may swap it in only after both planning and drain finish.
    void prepare_next(const Rings&,const Outputs&);
    void activate_next();
    // Copy at a drain barrier. Seed before fork or during standby restore,
    // while every worker is blocked before activation.
    bool append_checkpoint(ipc::wire::Writer&,const std::string&,Time boundary) const;
    bool seed(const std::string&,Time,ipc::wire::Blob);
    bool prepare_restore(const Outputs& carry);
    bool seal_restore();
    // Enabled before fork. Each dispatcher updates only its private copy.
    void audit_publications() { check.emplace(); }
    std::pair<Time,Time>* control_check() { return check ? &*check : nullptr; }
    std::optional<PublicationTrace> trace(const std::string&) const;
    ReceiptTrace* receipt_trace() { return receipt ? &*receipt : nullptr; }
    std::optional<ReceiptTrace> queued(const std::string&) const;
    std::optional<Time> published(const std::string&) const override;
    CpuValue view(const std::string&) const override;
    bool publish(const CpuRecord&,Time) override;
    CpuCallback wrap(CpuCallback) const;
};
}  // namespace andormu::edge::detail
