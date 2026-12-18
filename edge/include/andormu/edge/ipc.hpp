#pragma once

#include "cpu.hpp"
#include "identity.hpp"
#include <sys/types.h>

namespace andormu::edge::ipc {
enum class Kind : std::uint8_t {
    Register=1, Load=2, Ready=3, Activate=4, Progress=5, Drained=6, Stop=7, Stopped=8, Renew=9,
    Timing=10
};
struct Slice {
    RunId run;
    Owner local;
    std::uint64_t digest;
    bool operator==(const Slice& s) const {
        return run == s.run && local == s.local && digest == s.digest;
    }
};
struct Progress {
    std::string task;
    std::string lane;
    std::uint64_t slot;
    Time planned;
    std::optional<Time> started, finished;
    CpuOutcome outcome;
    std::vector<std::pair<std::string,std::string>> inputs; // port and producer
    std::optional<Error> issue{};
    std::string missing_port{}; // optional freeze diagnostic, never a consumed binding
};
struct Message {
    Slice slice;
    Kind kind;
    std::uint64_t seq;
    Time sent_at;  // steady-clock microseconds on this host
    Time activate_at = 0;
    std::optional<Progress> progress{};
    std::uint64_t volume = 0; // nonzero only in volume-bound startup and renewal messages
    Time valid_until = 0; // guarded Activate and Renew, exclusive steady-clock us
    // Live AND v4 notifications use their own sequence starting at 1.
    // Never part of the journaled progress prefix or a lease renewal.
    std::optional<TimingEvent> timing{};
};

constexpr std::size_t max_packet = 16384;
using Packet = std::vector<std::uint8_t>;
Packet encode(const Message& m);  // empty if invalid or over capacity
std::optional<Message> decode(const Packet& packet);

enum class Status { Ok, Duplicate, Gap, Conflict, Stale, Invalid, Full, Timeout, Lost };
class Inbox {
public:
    explicit Inbox(Slice expected) : slice_(expected) {}
    Status accept(const Message& m);
    std::uint64_t confirmed() const { return confirmed_; }
private:
    Slice slice_;
    std::uint64_t confirmed_ = 0;
    std::map<std::uint64_t,Packet> recent_;
};

// Linux. Create before fork, close the unused endpoint in each process.
// Every received packet must come from the expected PID and this real UID.
class Channel {
public:
    static std::pair<Channel,Channel> pair(); // throws system_error on OS failure
    Channel duplicate() const; // same sequenced connection, one protocol owner at a time
    Channel(Channel&& other) noexcept;
    ~Channel();
    void close();
    int fd() const { return fd_; }
    // Dedicated subprotocols share the same packet limit and peer checks.
    Status send_packet(const Packet& packet) const;
    Status receive_packet(pid_t peer,Packet& packet,std::chrono::milliseconds timeout) const;
    Status send(const Message& m) const;
    Status receive(pid_t peer, Message& m, std::chrono::milliseconds timeout) const;
private:
    explicit Channel(int fd) : fd_(fd) {}
    int fd_;
};
}  // namespace andormu::edge::ipc
