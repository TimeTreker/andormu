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

class Exchange final : public CpuExchange {
    struct Mapping;
    struct Cell;
    struct View { const Cell* cell; };
    struct Entry {
        const Route* route;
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
public:
    Exchange(const Routes&,const ProcessLayout&,const PayloadCodec&,RunId);
    ~Exchange();
    void restrict_to(const std::string& writer); // empty for Master
    std::optional<Time> published(const std::string&) const override;
    CpuValue view(const std::string&) const override;
    bool publish(const CpuRecord&,Time) override;
    CpuCallback wrap(CpuCallback) const;
};
}  // namespace andormu::edge::detail
