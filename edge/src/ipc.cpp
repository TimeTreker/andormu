#include "andormu/edge/ipc.hpp"

#include <algorithm>
#include <cerrno>
#include <climits>
#include <cstring>
#include <poll.h>
#include <sys/socket.h>
#include <system_error>
#include <unistd.h>

namespace andormu::edge::ipc {
namespace {
constexpr std::uint64_t magic = 0x414e4401; // AND, version 1
constexpr std::size_t max_inputs = 256;
constexpr std::size_t replay_window = 64;
constexpr CpuOutcome outcomes[] = {CpuOutcome::Completed,CpuOutcome::Failed,
    CpuOutcome::Expired,CpuOutcome::Cancelled,CpuOutcome::Rejected};
// Wire codes are independent of the C++ enum values.
constexpr Error failures[] = {Error::Blocked,Error::MissingInput,Error::Overflow,
    Error::InvalidPort,Error::InvalidTime,Error::Calibration,Error::NotVisible,Error::Age,
    Error::ClockEpoch,Error::Skew,Error::Cutoff,Error::MissedSlot,Error::CallbackFailed,
    Error::Deadline};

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
bool valid_header(const Message& m) {
    return m.slice.run.valid() && m.slice.local.valid() && m.seq &&
           m.kind >= Kind::Register && m.kind <= Kind::Stopped &&
           (m.kind == Kind::Activate ? m.activate_at > 0 : m.activate_at == 0) &&
           (m.kind == Kind::Progress) == m.progress.has_value();
}
}  // namespace

Packet encode(const Message& m) {
    if (!valid_header(m)) return {};
    Writer w;
    const auto& s = m.slice;
    w.put(magic,4); w.put(static_cast<std::uint8_t>(m.kind),1);
    w.put(s.run.session); w.put(s.run.master_boot); w.put(s.run.epoch); w.put(s.run.version);
    w.put(s.local.domain); w.put(s.local.boot); w.put(s.digest);
    w.put(m.seq); w.time(m.sent_at);
    if (m.kind == Kind::Activate) w.time(m.activate_at);
    if (m.progress) {
        const auto& p = *m.progress;
        if (!p.slot || p.inputs.size() > max_inputs) return {};
        w.string(p.task); w.string(p.lane); w.put(p.slot); w.time(p.planned);
        w.put((p.started ? 1 : 0) | (p.finished ? 2 : 0) | (p.issue ? 4 : 0),1);
        if (p.started) w.time(*p.started);
        if (p.finished) w.time(*p.finished);
        if (p.issue) {
            auto it = std::find(std::begin(failures),std::end(failures),*p.issue);
            if (it == std::end(failures)) return {};
            w.put(static_cast<std::size_t>(it-failures),1);
        }
        std::size_t code = 0;
        while (code < std::size(outcomes) && outcomes[code] != p.outcome) ++code;
        if (code == std::size(outcomes)) return {};
        w.put(code,1); w.put(p.inputs.size(),2);
        for (const auto& [port,id] : p.inputs) { w.string(port); w.string(id); }
    }
    if (!w.valid) return {};
    return std::move(w.bytes);
}

std::optional<Message> decode(const Packet& packet) {
    Reader r{packet};
    if (packet.size() > max_packet || r.get(4) != magic) return {};
    Message m{};
    m.kind = static_cast<Kind>(r.get(1));
    m.slice = {{r.get(),r.get(),r.get(),r.get()},{r.get(),r.get()},r.get()};
    m.seq = r.get(); m.sent_at = r.time();
    if (m.kind == Kind::Activate) m.activate_at = r.time();
    if (m.kind == Kind::Progress) {
        auto& p = m.progress.emplace();
        p.task = r.string(); p.lane = r.string(); p.slot = r.get(); p.planned = r.time();
        const auto flags = r.get(1);
        if (flags > 7 || !p.slot) return {};
        if (flags & 1) p.started = r.time();
        if (flags & 2) p.finished = r.time();
        if (flags & 4) {
            const auto code = r.get(1);
            if (code >= std::size(failures)) return {};
            p.issue = failures[code];
        }
        const auto code = r.get(1), count = r.get(2);
        if (code >= std::size(outcomes) || count > max_inputs) return {};
        p.outcome = outcomes[code];
        for (std::size_t i=0; i<count && r.valid; ++i)
            p.inputs.push_back({r.string(),r.string()});
    }
    if (!r.valid || r.pos != packet.size() || !valid_header(m)) return {};
    return m;
}

Status Inbox::accept(const Message& m) {
    if (!(slice_ == m.slice)) return Status::Stale;
    auto bytes = encode(m);
    if (bytes.empty()) return Status::Invalid;
    if (m.seq <= confirmed_) {
        auto it = recent_.find(m.seq);
        if (it == recent_.end()) return Status::Stale;
        return bytes == it->second ? Status::Duplicate : Status::Conflict;
    }
    if (m.seq != confirmed_+1) return Status::Gap;
    recent_.emplace(m.seq,std::move(bytes));
    if (recent_.size() > replay_window) recent_.erase(recent_.begin());
    confirmed_ = m.seq;
    return Status::Ok;
}

std::pair<Channel,Channel> Channel::pair() {
    int fds[2];
    if (::socketpair(AF_UNIX,SOCK_SEQPACKET|SOCK_CLOEXEC,0,fds) < 0)
        throw std::system_error(errno,std::generic_category(),"socketpair");
    std::pair<Channel,Channel> channels{Channel(fds[0]),Channel(fds[1])};
    const int enabled = 1;
    for (int fd : fds)
        if (::setsockopt(fd,SOL_SOCKET,SO_PASSCRED,&enabled,sizeof(enabled)) < 0)
            throw std::system_error(errno,std::generic_category(),"SO_PASSCRED");
    return channels;
}
Channel::Channel(Channel&& other) noexcept : fd_(std::exchange(other.fd_,-1)) {}
Channel::~Channel() { close(); }
void Channel::close() {
    if (fd_ >= 0) ::close(std::exchange(fd_,-1));
}
Status Channel::send(const Message& m) const {
    auto bytes = encode(m);
    if (bytes.empty()) return Status::Invalid;
    ssize_t n;
    do {
        n = ::send(fd_,bytes.data(),bytes.size(),MSG_DONTWAIT|MSG_NOSIGNAL);
    } while (n < 0 && errno == EINTR);
    if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) return Status::Full;
    return n == static_cast<ssize_t>(bytes.size()) ? Status::Ok : Status::Lost;
}
Status Channel::receive(pid_t peer,Message& m,std::chrono::milliseconds timeout) const {
    using namespace std::chrono;
    if (fd_ < 0) return Status::Lost;
    if (timeout.count() < 0 || timeout.count() > INT_MAX || peer <= 0) return Status::Invalid;
    const auto deadline = steady_clock::now()+timeout;
    pollfd pfd{fd_,POLLIN,0};
    for (;;) {
        const auto wait = ceil<milliseconds>(deadline-steady_clock::now()).count();
        const int rc = ::poll(&pfd,1,static_cast<int>(std::max<std::int64_t>(0,wait)));
        if (rc == 0) return Status::Timeout;
        if (rc > 0) break;
        if (errno != EINTR) return Status::Lost;
        if (steady_clock::now() >= deadline) return Status::Timeout;
    }
    Packet bytes(max_packet);
    iovec data{bytes.data(),bytes.size()};
    alignas(cmsghdr) unsigned char control[CMSG_SPACE(sizeof(ucred))]{};
    msghdr msg{};
    msg.msg_iov = &data; msg.msg_iovlen = 1;
    msg.msg_control = control; msg.msg_controllen = sizeof(control);
    const auto n = ::recvmsg(fd_,&msg,MSG_DONTWAIT|MSG_CMSG_CLOEXEC);
    if (n <= 0) return Status::Lost;
    if (msg.msg_flags & (MSG_TRUNC|MSG_CTRUNC)) return Status::Invalid;
    const auto* header = CMSG_FIRSTHDR(&msg);
    if (!header || header->cmsg_level != SOL_SOCKET || header->cmsg_type != SCM_CREDENTIALS ||
        header->cmsg_len != CMSG_LEN(sizeof(ucred))) return Status::Invalid;
    ucred cred{};
    std::memcpy(&cred,CMSG_DATA(header),sizeof(cred));
    if (cred.pid != peer || cred.uid != ::getuid()) return Status::Stale;
    bytes.resize(static_cast<std::size_t>(n));
    auto decoded = decode(bytes);
    if (!decoded) return Status::Invalid;
    m = std::move(*decoded);
    return Status::Ok;
}
}  // namespace andormu::edge::ipc
