#pragma once

#include "andormu/edge/runtime.hpp"
#include "durable.hpp"

namespace andormu::edge::detail {
ipc::wire::Writer deployment(const RuntimeReport& report);
ipc::Status journal_capacity(ipc::Slice slice,const Plan& plan,std::size_t capacity);

class ReceiptJournal {
public:
    ipc::Status provision(const std::string& directory,ipc::Slice slice,const Plan& plan);
    ipc::Status check_volume(std::uint64_t expected) const;
    bool activate(ipc::Slice slice,Time at);
    bool append(const ipc::Packet& packet);
private:
    std::unique_ptr<DurableFile> file_;
    ipc::wire::Writer log_{DurableFile::limit};
};
}  // namespace andormu::edge::detail
