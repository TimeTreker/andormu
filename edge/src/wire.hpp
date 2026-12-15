#pragma once

#include "andormu/edge/ipc.hpp"

namespace andormu::edge::ipc::wire {
struct Writer {
    Packet bytes;
    bool valid = true;
    void put(std::uint64_t n, int width = 8) {
        if (bytes.size()+width > max_packet) { valid = false; return; }
        for (int i=width-1; i>=0; --i) bytes.push_back(static_cast<std::uint8_t>(n >> (8*i)));
    }
    void string(const std::string& s) {
        if (s.empty() || s.size() > max_packet-bytes.size()) { valid = false; return; }
        put(s.size(),2);
        if (s.size() > max_packet-bytes.size()) { valid = false; return; }
        bytes.insert(bytes.end(),s.begin(),s.end());
    }
    void time(Time at) {
        if (at < 0) valid = false;
        put(at);
    }
};
struct Reader {
    const Packet& bytes;
    std::size_t pos = 0;
    bool valid = true;
    std::uint64_t get(std::size_t width = 8) {
        if (width > bytes.size()-pos) { valid = false; return 0; }
        std::uint64_t n = 0;
        while (width--) n = (n << 8) | bytes[pos++];
        return n;
    }
    std::string string() {
        const auto n = get(2);
        if (!n || n > bytes.size()-pos) { valid = false; return {}; }
        std::string value(bytes.begin()+pos,bytes.begin()+pos+n);
        pos += n;
        return value;
    }
    Time time() {
        const auto n = get();
        if (n > INT64_MAX) { valid = false; return 0; }
        return static_cast<Time>(n);
    }
};
}  // namespace andormu::edge::ipc::wire
