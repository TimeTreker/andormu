#include "andormu/edge/identity.hpp"

namespace andormu::edge {
namespace {
// FNV-1a over length-prefixed bytes and big-endian integers. No native padding.
struct Hash {
    std::uint64_t value = 14695981039346656037ULL;
    void byte(unsigned char b) { value = (value ^ b) * 1099511628211ULL; }
    void add(std::uint64_t n) {
        for (int i=56; i>=0; i-=8) byte(static_cast<unsigned char>(n >> i));
    }
    void add(const std::string& s) {
        add(s.size());
        for (unsigned char c : s) byte(c);
    }
    void add(Stamp s) { add(s.sampled); add(s.clock_epoch); add(s.calibration); }
    void optional(std::optional<Time> t) {
        byte(t.has_value());
        if (t) add(*t);
    }
};
}  // namespace

std::uint64_t fingerprint(const Plan& plan) {
    Hash h;
    const auto& b = plan.boundary();
    h.add(plan.revision()); h.add(b.revision); h.add(b.at);
    h.add(b.available.size());
    for (const auto& [lane,at] : b.available) { h.add(lane); h.add(at); }
    h.add(b.outputs.size());
    for (const auto& [id,o] : b.outputs) {
        h.add(id); h.add(o.type); h.add(o.finish); h.add(o.stamp);
    }
    h.add(plan.slots().size());
    for (const auto& slot : plan.slots()) {
        const auto& t = slot.task;
        h.add(t.id); h.add(t.lane); h.add(t.order); h.add(t.release);
        h.add(t.budget); h.add(t.deadline); h.add(t.output_type);
        h.byte(t.source.has_value());
        if (t.source) h.add(*t.source);
        h.optional(t.max_skew);
        h.add(t.inputs.size());
        for (const auto& input : t.inputs) {
            h.add(input.port); h.add(input.producer); h.add(input.type); h.add(input.transfer);
            h.byte(input.timing.has_value());
            if (input.timing) {
                h.add(input.timing->cutoff); h.add(input.timing->visible); h.add(input.timing->guard);
            }
            h.optional(input.max_age);
        }
        h.add(slot.sequence); h.add(slot.start); h.add(slot.finish); h.add(slot.latest_start);
    }
    return h.value;
}
}  // namespace andormu::edge
