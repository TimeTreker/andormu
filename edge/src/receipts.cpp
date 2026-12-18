#include "receipts.hpp"
#include "wire.hpp"
#include <algorithm>

namespace andormu::edge::detail {
using namespace ipc;
std::size_t receipt_size(const Slice& slice,const Slot& slot) {
    const auto& task = slot.task;
    if (!slice.run.valid() || !slice.local.valid() || !slot.sequence || slot.start<0 ||
        slot.finish<0 || task.inputs.size()>wire::max_inputs) return 0;
    // All scalar fields have fixed width. Measure the full optional-field
    // envelope once, excluding the two one-byte strings and their u16 lengths.
    static const auto envelope = [] {
        Progress p{"t","l",1,0,0,0,CpuOutcome::Failed,{},Error::CallbackFailed};
        const auto n = encode({{{1,1,1,1},{1,1},1},Kind::Progress,1,0,0,std::move(p)}).size();
        return n>6 ? n-6 : 0;
    }();
    auto bytes = envelope;
    auto add = [&](const std::string& s) {
        if (s.empty() || s.size()>UINT16_MAX || 2+s.size()>max_packet-bytes) return false;
        bytes += 2+s.size();
        return true;
    };
    if (!bytes || !add(task.id) || !add(task.lane)) return 0;
    for (const auto& b : task.inputs)
        if (!add(b.port) || !add(b.producer)) return 0;
    return bytes;
}

namespace {
bool valid(const Progress& p,const Slot& slot) {
    if (p.lane != slot.task.lane || p.slot != slot.sequence || p.planned != slot.start)
        return false;
    if (!p.missing_port.empty() &&
        (p.outcome!=CpuOutcome::Rejected || p.issue!=Error::MissingInput ||
         p.started || p.finished || !p.inputs.empty() ||
         std::none_of(slot.task.inputs.begin(),slot.task.inputs.end(),
                      [&](const Binding& b) { return b.port==p.missing_port; }))) return false;
    switch (p.outcome) {
    case CpuOutcome::Completed:
    case CpuOutcome::Cancelled: if (p.issue) return false; break;
    case CpuOutcome::Expired:
        if (p.issue!=Error::Deadline && p.issue!=Error::Budget && p.issue!=Error::EndToEnd) return false;
        break;
    case CpuOutcome::Failed: if (p.issue != Error::CallbackFailed) return false; break;
    case CpuOutcome::Rejected:
        if (!p.issue || (p.finished && p.issue != Error::MissedSlot) ||
            p.issue == Error::Deadline || p.issue == Error::EndToEnd ||
            p.issue == Error::Budget || p.issue == Error::CallbackFailed) return false;
        break;
    }
    if (p.started) {
        if (!p.finished || *p.started < slot.start || *p.started >= slot.cpu_start_limit() ||
            *p.finished < *p.started || p.outcome == CpuOutcome::Cancelled ||
            p.outcome == CpuOutcome::Rejected) return false;
        if (p.outcome!=CpuOutcome::Failed && p.issue!=slot.expiry(*p.finished)) return false;
    } else {
        if (p.outcome != CpuOutcome::Cancelled && p.outcome != CpuOutcome::Rejected) return false;
        if (!p.finished) return p.inputs.empty();
        if (p.outcome != CpuOutcome::Rejected || *p.finished < slot.cpu_start_limit()) return false;
    }
    if (p.inputs.size() != slot.task.inputs.size()) return false;
    for (std::size_t i=0; i<p.inputs.size(); ++i) {
        const auto& input = slot.task.inputs[i];
        if (p.inputs[i].first != input.port || p.inputs[i].second != input.producer) return false;
    }
    return true;
}
}  // namespace

ReceiptState::ReceiptState(const Plan& plan,const CpuExchange* source,bool defer_imports)
    : exchange(source),remote(plan.boundary().remote),
      boundary(plan.boundary().at),cpu_admission(plan.cpu().admission.has_value()),
      outputs(plan.boundary().outputs) {
    if (!defer_imports) import_history();
    std::map<std::string,std::size_t> counts;
    for (const auto& slot : plan.slots()) {
        slots.emplace(slot.task.id,&slot);
        ++counts[slot.task.lane];
    }
    for (const auto& [lane,count] : counts) lanes.try_emplace(lane,count);
}

void ReceiptState::import_history() {
    if (!exchange || !boundary) return;
    // For a standby these cells are only seeded after the Ready barrier.
    for (auto it=outputs.begin(); it!=outputs.end();) {
        if (auto at = exchange->published(it->first)) {
            it->second.finish = *at;
            ++it;
        } else it = outputs.erase(it);
    }
}

void ReceiptState::refresh(const Slot& slot) {
    if (!exchange) return;
    for (const auto& b : slot.task.inputs) {
        auto it = remote.find(b.producer);
        if (it==remote.end()) continue;
        if (auto at = exchange->published(b.producer)) {
            it->second.finish = *at;
            outputs.emplace(*it);
            remote.erase(it);
        }
    }
}

// Terminal notifications from a single dispatcher must prove each handoff.
// A rejected later reservation can arrive before the active one completes.
bool ReceiptState::reconcile(const Progress& p,const Slot& slot) {
    auto& lane = lanes.at(p.lane);
    if (!p.finished) return lane.timeline.cancel(slot.sequence);
    refresh(slot);
    auto frozen = detail::freeze(slot,outputs);
    const auto* snapshot = std::get_if<Snapshot>(&frozen);
    if (!snapshot || lane.free_at > slot.start || !lane.timeline.start(slot.sequence) ||
        !lane.timeline.complete(slot.sequence)) return false;
    lane.free_at = *p.finished;
    if (p.outcome == CpuOutcome::Completed)
        outputs.emplace(p.task,PriorOutput{slot.task.output_type,*p.finished,snapshot->origin});
    return true;
}

Status ReceiptState::apply(const Message& m,Time activation,DomainReport& report) {
    if (!activation || m.sent_at<activation || report.stopped) return Status::Invalid;
    if (report.drained) {
        if (m.kind!=Kind::Stopped) return Status::Invalid;
        report.stopped = true;
        return Status::Ok;
    }
    if (m.kind==Kind::Drained) {
        if (report.records.size()!=slots.size()) return Status::Invalid;
        report.drained = true;
        return Status::Ok;
    }
    if (m.kind != Kind::Progress) return Status::Invalid;
    const auto& p = *m.progress;
    auto slot = slots.find(p.task);
    if (slot == slots.end() || !valid(p,*slot->second)) return Status::Invalid;
    if (p.issue==Error::Capacity && !cpu_admission) return Status::Invalid;
    if (p.finished && *p.finished-boundary > m.sent_at-activation)
        return Status::Invalid;
    const auto it = report.records.find(p.task);
    if (it != report.records.end()) {
        const auto& old = it->second;
        if (old.outcome != p.outcome || old.started != p.started ||
            old.finished != p.finished || old.inputs != p.inputs || old.issue != p.issue ||
            old.missing_port != p.missing_port)
            return Status::Conflict;
        return Status::Duplicate;
    }
    if (!reconcile(p,*slot->second)) return Status::Invalid;
    report.records.emplace(p.task,p);
    report.released[p.lane] = lanes.at(p.lane).timeline.released();
    return Status::Ok;
}
}  // namespace andormu::edge::detail
