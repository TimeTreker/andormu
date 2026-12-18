#include "andormu/edge/ipc.hpp"
#include "wire.hpp"

#include <algorithm>
#include <cerrno>
#include <climits>
#include <cstring>
#include <fcntl.h>
#include <poll.h>
#include <sys/socket.h>
#include <system_error>
#include <unistd.h>

namespace andormu::edge::ipc {
namespace {
constexpr std::uint64_t magic = 0x414e4401; // AND, version 1
constexpr std::uint64_t bound_magic = 0x414e4402; // startup only
constexpr std::uint64_t lease_magic = 0x414e4403;
constexpr std::uint64_t timing_magic = 0x414e4404;
constexpr std::uint64_t missing_magic = 0x414e4405; // audited freeze rejection only
using wire::max_inputs;
constexpr std::size_t replay_window = 64;
constexpr CpuOutcome outcomes[] = {CpuOutcome::Completed,CpuOutcome::Failed,
    CpuOutcome::Expired,CpuOutcome::Cancelled,CpuOutcome::Rejected};
// Wire codes are independent of the C++ enum values.
constexpr Error failures[] = {Error::Blocked,Error::MissingInput,Error::Overflow,
    Error::InvalidPort,Error::InvalidTime,Error::Calibration,Error::NotVisible,Error::Age,
    Error::ClockEpoch,Error::Skew,Error::Cutoff,Error::MissedSlot,Error::CallbackFailed,
    Error::Deadline,Error::Budget,Error::EndToEnd,Error::Capacity};
constexpr TimingLimit limits[] = {TimingLimit::Start,TimingLimit::Budget,TimingLimit::Deadline,
    TimingLimit::Cutoff,TimingLimit::Visibility,TimingLimit::Age,TimingLimit::Skew,TimingLimit::EndToEnd};
constexpr TimeoutAction actions[] = {TimeoutAction::Warn,TimeoutAction::Drop,
    TimeoutAction::Degrade,TimeoutAction::Stop};
constexpr TimingOutput outputs[] = {TimingOutput::Pending,TimingOutput::Published,TimingOutput::Suppressed};

using wire::Writer;
using wire::Reader;
template<typename T,std::size_t N>
bool put_code(Writer& w,const T (&table)[N],T value) {
    auto it = std::find(std::begin(table),std::end(table),value);
    if (it==std::end(table)) return false;
    w.put(static_cast<std::size_t>(it-table),1);
    return true;
}

bool valid_event(const TimingEvent& e) {
    const bool port = e.constraint==TimingLimit::Cutoff || e.constraint==TimingLimit::Visibility ||
                      e.constraint==TimingLimit::Age;
    const bool exclusive = e.constraint==TimingLimit::Start || e.constraint==TimingLimit::Cutoff;
    if (port==e.port.empty() || e.observed<e.limit || (!exclusive && e.observed==e.limit))
        return false;
    if (e.in_flight && (port || e.constraint==TimingLimit::Skew)) return false;
    if (e.constraint!=TimingLimit::Budget)
        return e.action!=TimeoutAction::Warn && e.output==TimingOutput::Suppressed;
    if (e.action!=TimeoutAction::Warn) return e.output==TimingOutput::Suppressed;
    return e.in_flight ? e.output!=TimingOutput::Published : e.output!=TimingOutput::Pending;
}

bool valid_header(const Message& m) {
    if (m.progress && !m.progress->missing_port.empty()) {
        const auto& p = *m.progress;
        if (p.outcome!=CpuOutcome::Rejected || p.issue!=Error::MissingInput ||
            p.started || p.finished || !p.inputs.empty()) return false;
    }
    return m.slice.run.valid() && m.slice.local.valid() && m.seq &&
           m.kind >= Kind::Register && m.kind <= Kind::Timing &&
           (m.kind==Kind::Timing)==m.timing.has_value() &&
           (!m.timing || valid_event(*m.timing)) &&
           (!m.volume || m.kind<=Kind::Activate || m.kind==Kind::Renew) &&
           (m.kind!=Kind::Renew || m.valid_until>0) &&
           (!m.valid_until || (m.volume && (m.kind==Kind::Activate || m.kind==Kind::Renew) &&
              m.valid_until>m.sent_at && m.valid_until>m.activate_at)) &&
           (m.kind == Kind::Activate ? m.activate_at > 0 : m.activate_at == 0) &&
           (m.kind == Kind::Progress) == m.progress.has_value();
}

bool encode_into(const Message& m,Writer& w) {
    w.bytes.clear();
    w.valid = true;
    if (!valid_header(m)) return false;
    // Fit control frames and typical progress records in one allocation.
    w.bytes.reserve(m.progress || m.timing ? 256 : 104);
    const auto& s = m.slice;
    const bool missing = m.progress && !m.progress->missing_port.empty();
    w.put(missing ? missing_magic : m.timing ? timing_magic :
          m.valid_until ? lease_magic : m.volume ? bound_magic : magic,4);
    w.put(static_cast<std::uint8_t>(m.kind),1);
    w.put(s.run.session); w.put(s.run.master_boot); w.put(s.run.epoch); w.put(s.run.version);
    w.put(s.local.domain); w.put(s.local.boot); w.put(s.digest);
    w.put(m.seq); w.time(m.sent_at);
    if (m.volume) w.put(m.volume);
    if (m.valid_until) w.time(m.valid_until);
    if (m.kind == Kind::Activate) w.time(m.activate_at);
    if (m.timing) {
        const auto& e = *m.timing;
        w.string(e.task); w.string(e.lane);
        if (!put_code(w,limits,e.constraint) || !put_code(w,actions,e.action) ||
            !put_code(w,outputs,e.output)) return false;
        w.put((e.in_flight ? 1 : 0) | (!e.port.empty() ? 2 : 0),1);
        if (!e.port.empty()) w.string(e.port);
        w.time(e.limit); w.time(e.observed);
    }
    if (m.progress) {
        const auto& p = *m.progress;
        if (!p.slot || p.inputs.size() > max_inputs) return false;
        w.string(p.task); w.string(p.lane); w.put(p.slot); w.time(p.planned);
        w.put((p.started ? 1 : 0) | (p.finished ? 2 : 0) | (p.issue ? 4 : 0),1);
        if (p.started) w.time(*p.started);
        if (p.finished) w.time(*p.finished);
        if (p.issue) {
            auto it = std::find(std::begin(failures),std::end(failures),*p.issue);
            if (it == std::end(failures)) return false;
            w.put(static_cast<std::size_t>(it-failures),1);
        }
        std::size_t code = 0;
        while (code < std::size(outcomes) && outcomes[code] != p.outcome) ++code;
        if (code == std::size(outcomes)) return false;
        w.put(code,1); w.put(p.inputs.size(),2);
        for (const auto& [port,id] : p.inputs) { w.string(port); w.string(id); }
        if (missing) w.string(p.missing_port);
    }
    return w.valid;
}
}  // namespace

Packet encode(const Message& m) {
    Writer w;
    if (!encode_into(m,w)) return {};
    return std::move(w.bytes);
}

std::optional<Message> decode(const Packet& packet) {
    Reader r{packet};
    const auto version = r.get(4);
    if (packet.size()>max_packet || (version!=magic && version!=bound_magic &&
        version!=lease_magic && version!=timing_magic && version!=missing_magic)) return {};
    Message m{};
    m.kind = static_cast<Kind>(r.get(1));
    if ((m.kind==Kind::Timing)!=(version==timing_magic) ||
        (version==missing_magic && m.kind!=Kind::Progress)) return {};
    m.slice = {{r.get(),r.get(),r.get(),r.get()},{r.get(),r.get()},r.get()};
    m.seq = r.get(); m.sent_at = r.time();
    if ((version==bound_magic || version==lease_magic) && !(m.volume=r.get())) return {};
    if (version==lease_magic && !(m.valid_until=r.time())) return {};
    if (m.kind == Kind::Activate) m.activate_at = r.time();
    if (m.kind==Kind::Timing) {
        auto& e = m.timing.emplace();
        e.task = r.string(); e.lane = r.string();
        const auto limit = r.get(1), action = r.get(1), output = r.get(1), flags = r.get(1);
        if (limit>=std::size(limits) || action>=std::size(actions) ||
            output>=std::size(outputs) || flags>3) return {};
        e.constraint = limits[limit]; e.action = actions[action]; e.output = outputs[output];
        e.in_flight = (flags & 1)!=0;
        if (flags & 2) e.port = r.string();
        e.limit = r.time(); e.observed = r.time();
    }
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
        // Two non-empty length-prefixed strings per binding. Bound the
        // allocation by the packet actually received, even for bad counts.
        if (!r.valid || code >= std::size(outcomes) || count > max_inputs ||
            count > (packet.size()-r.pos)/6) return {};
        p.outcome = outcomes[code];
        p.inputs.reserve(count);
        for (std::size_t i=0; i<count && r.valid; ++i)
            p.inputs.push_back({r.string(),r.string()});
        if (version==missing_magic) p.missing_port = r.string();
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
Channel Channel::duplicate() const {
    const int copy = fcntl(fd_,F_DUPFD_CLOEXEC,0);
    if (copy<0) throw std::system_error(errno,std::generic_category(),"duplicate channel");
    return Channel(copy);
}
Channel::~Channel() { close(); }
void Channel::close() {
    if (fd_ >= 0) ::close(std::exchange(fd_,-1));
}
Status Channel::send(const Message& m) const {
    // send_packet synchronously copies the whole datagram or fails. Keep
    // one frame per sending thread, never shared with journals or replay.
    thread_local Writer frame;
    frame.bytes.reserve(max_packet);
    if (!encode_into(m,frame)) return Status::Invalid;
    return send_packet(frame.bytes);
}
Status Channel::send_packet(const Packet& bytes) const {
    if (bytes.empty() || bytes.size()>max_packet) return Status::Invalid;
    ssize_t n;
    do {
        n = ::send(fd_,bytes.data(),bytes.size(),MSG_DONTWAIT|MSG_NOSIGNAL);
    } while (n < 0 && errno == EINTR);
    if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) return Status::Full;
    return n == static_cast<ssize_t>(bytes.size()) ? Status::Ok : Status::Lost;
}
Status Channel::receive(pid_t peer,Message& m,std::chrono::milliseconds timeout) const {
    // Decoding copies the fields into an owning message. No views into
    // this bounded thread-local buffer escape the call.
    thread_local Packet bytes;
    auto status = receive_packet(peer,bytes,timeout);
    if (status != Status::Ok) return status;
    auto decoded = decode(bytes);
    if (!decoded) return Status::Invalid;
    m = std::move(*decoded);
    return Status::Ok;
}
Status Channel::receive_packet(pid_t peer,Packet& packet,std::chrono::milliseconds timeout) const {
    using namespace std::chrono;
    if (fd_ < 0) return Status::Lost;
    if (timeout.count() < 0 || timeout.count() > INT_MAX || peer <= 0) return Status::Invalid;
    // The Master already polled all domains together. A zero-timeout read
    // needs only the nonblocking receive, with the same credential checks.
    if (timeout.count()) {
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
    }
    // Keep one full receive buffer per receiving thread, independent of
    // channel count. Never expose bytes before length and credentials pass.
    thread_local Packet bytes(max_packet);
    iovec data{bytes.data(),bytes.size()};
    alignas(cmsghdr) unsigned char control[CMSG_SPACE(sizeof(ucred))]{};
    msghdr msg{};
    msg.msg_iov = &data; msg.msg_iovlen = 1;
    msg.msg_control = control; msg.msg_controllen = sizeof(control);
    const auto n = ::recvmsg(fd_,&msg,MSG_DONTWAIT|MSG_CMSG_CLOEXEC);
    if (n<0 && !timeout.count() && (errno==EAGAIN || errno==EWOULDBLOCK || errno==EINTR))
        return Status::Timeout;
    if (n <= 0) return Status::Lost;
    if (msg.msg_flags & (MSG_TRUNC|MSG_CTRUNC)) return Status::Invalid;
    const auto* header = CMSG_FIRSTHDR(&msg);
    if (!header || header->cmsg_level != SOL_SOCKET || header->cmsg_type != SCM_CREDENTIALS ||
        header->cmsg_len != CMSG_LEN(sizeof(ucred))) return Status::Invalid;
    ucred cred{};
    std::memcpy(&cred,CMSG_DATA(header),sizeof(cred));
    if (cred.pid != peer || cred.uid != ::getuid()) return Status::Stale;
    packet.resize(static_cast<std::size_t>(n));
    std::memcpy(packet.data(),bytes.data(),packet.size());
    return Status::Ok;
}
}  // namespace andormu::edge::ipc
