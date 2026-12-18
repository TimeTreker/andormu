#pragma once
#include "andormu/edge/deployment.hpp"
#include "freeze.hpp"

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
public:
    Exchange(const Routes&,const ProcessLayout&,const PayloadCodec&,RunId);
    ~Exchange();
    void restrict_to(const std::string& writer); // empty for Master
    void rotate(const Rings&,const Outputs&);
    // Copy a committed value at a drain barrier. Seed only before fork.
    ipc::Packet copy(const std::string&) const;
    bool seed(const std::string&,Time,const ipc::Packet&);
    std::optional<Time> published(const std::string&) const override;
    CpuValue view(const std::string&) const override;
    bool publish(const CpuRecord&,Time) override;
    CpuCallback wrap(CpuCallback) const;
};
}  // namespace andormu::edge::detail
