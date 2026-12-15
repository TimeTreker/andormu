#pragma once

#include "andormu/edge/runtime.hpp"
#include "andormu/edge/timeline.hpp"
#include "freeze.hpp"

namespace andormu::edge::detail {
struct ObservedLane {
    explicit ObservedLane(std::size_t count) : timeline(count) {}
    Timeline timeline;
    Time free_at = 0;
};

// Caller owns the validated plan and enforces contiguous transport sequence.
class ReceiptState {
public:
    explicit ReceiptState(const Plan& plan);
    ipc::Status apply(const ipc::Message& m,Time activation,DomainReport& report);
private:
    bool reconcile(const ipc::Progress& p,const Slot& slot);
    Time boundary;
    std::map<std::string,const Slot*> slots;
    Outputs outputs;
    std::map<std::string,ObservedLane> lanes;
};
std::size_t receipt_size(const ipc::Slice& slice,const Slot& slot);
}  // namespace andormu::edge::detail
