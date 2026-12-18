#pragma once

#include "andormu/edge/identity.hpp"

namespace andormu::edge::detail {
// FNV-1a over length-prefixed bytes and big-endian integers. No native padding.
struct Hash {
    std::uint64_t value = 14695981039346656037ULL;
    constexpr void byte(unsigned char b) { value = (value ^ b) * 1099511628211ULL; }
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
}  // namespace andormu::edge::detail
