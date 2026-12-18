#pragma once

#include "andormu/edge/ipc.hpp"

namespace andormu::edge::ipc::wire {
constexpr std::size_t max_inputs = 256;
struct Writer {
    explicit Writer(std::size_t limit = max_packet) : capacity(limit) {}
    const std::size_t capacity;
    Packet bytes;
    bool valid = true;
    void put(std::uint64_t n, int width = 8) {
        if (bytes.size()+width > capacity) { valid = false; return; }
        for (int i=width-1; i>=0; --i) bytes.push_back(static_cast<std::uint8_t>(n >> (8*i)));
    }
    void string(const std::string& s) {
        if (s.empty() || s.size() > UINT16_MAX) { valid = false; return; }
        put(s.size(),2);
        if (s.size() > capacity-bytes.size()) { valid = false; return; }
        bytes.insert(bytes.end(),s.begin(),s.end());
    }
    void blob(const std::uint8_t* data,std::size_t n) {
        put(n);
        if (!n) return;
        if (!data || n > capacity-bytes.size()) { valid = false; return; }
        bytes.insert(bytes.end(),data,data+n);
    }
    void blob(const Packet& data) { blob(data.data(),data.size()); }
    void time(Time at) {
        if (at < 0) valid = false;
        put(at);
    }
};
// Borrowed from an immutable packet. Do not keep past packet mutation or destruction.
struct Blob {
    const std::uint8_t* data = nullptr;
    std::size_t size = 0;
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
    Blob blob_view(std::size_t limit) {
        const auto n = get();
        if (!valid || n > limit || n > bytes.size()-pos) { valid = false; return {}; }
        const auto* data = bytes.data()+pos;
        pos += n;
        return {data,static_cast<std::size_t>(n)};
    }
    Packet blob(std::size_t limit) {
        const auto view = blob_view(limit);
        if (!view.size) return {};
        return Packet(view.data,view.data+view.size);
    }
    bool done() const { return valid && pos==bytes.size(); }
    Time time() {
        const auto n = get();
        if (n > INT64_MAX) { valid = false; return 0; }
        return static_cast<Time>(n);
    }
};
}  // namespace andormu::edge::ipc::wire
