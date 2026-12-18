#include "andormu/edge/ipc.hpp"
#include "../src/receipts.hpp"
#include "check.hpp"
#include "fixtures.hpp"
#include "count_allocations.hpp"
#include <algorithm>
#include <sys/socket.h>
#include <unistd.h>

using namespace andormu::edge;
using namespace andormu::edge::ipc;
using namespace std::chrono_literals;

int main() {
    auto graph = fixtures::timed();
    auto digest = [&] { return fingerprint(std::get<Plan>(compile(graph))); };
    const Slice id{{11,12,13,14},{15,16},digest()};
    // The in-memory sizing pass must match the actual worst-case wire record
    // used to reserve journal space, including at both protocol limits.
    const auto plan = std::get<Plan>(compile(graph));
    for (auto slot : plan.slots()) {
        auto check_size = [&] {
            Progress p{slot.task.id,slot.task.lane,slot.sequence,slot.start,slot.start,
                       slot.finish,CpuOutcome::Failed,{},Error::CallbackFailed};
            for (const auto& b : slot.task.inputs) p.inputs.emplace_back(b.port,b.producer);
            auto n = encode({id,Kind::Progress,1,0,0,std::move(p)}).size();
            CHECK(detail::receipt_size(id,slot)==n);
            return n;
        };
        CHECK(check_size());
        if (slot.task.inputs.empty()) continue;
        const auto input = slot.task.inputs.front();
        slot.task.inputs.assign(256,input);
        auto n = check_size();
        CHECK(n && n<max_packet);
        slot.task.inputs.push_back(input);
        CHECK(!check_size());
        slot.task.inputs.pop_back();
        slot.task.id.append(max_packet-n,'x');
        CHECK(check_size()==max_packet);
        slot.task.id.push_back('x');
        CHECK(!check_size());
        slot.task.id.clear();
        CHECK(!check_size());
    }
    std::reverse(graph.tasks.begin(),graph.tasks.end());
    CHECK(digest() == id.digest);
    graph.tasks[0].inputs.front().max_age = 100;
    CHECK(digest() != id.digest);

    for (auto kind : {Kind::Register,Kind::Load,Kind::Ready,Kind::Activate}) {
        Message bound{id,kind,1,456,kind==Kind::Activate ? 500 : 0,{},47};
        auto packet = encode(bound);
        CHECK(!packet.empty() && packet[3]==2 && decode(packet)->volume==47);
        Inbox seen(id);
        CHECK(seen.accept(bound)==Status::Ok);
        ++bound.volume;
        CHECK(seen.accept(bound)==Status::Conflict);
        bound.volume = 0;
        CHECK(seen.accept(bound)==Status::Conflict);
        packet[3] = 1;
        CHECK(!decode(packet));
        packet = encode(bound);
        packet[3] = 2;
        CHECK(!decode(packet));
        packet.resize(packet.size()+8,0);
        CHECK(!decode(packet));
    }
    CHECK(encode({id,Kind::Stopped,3,456,0,{},47}).empty());
    for (auto kind : {Kind::Activate,Kind::Renew}) {
        Message lease{id,kind,2,500,kind==Kind::Activate ? 550 : 0,{},47,600};
        auto packet = encode(lease);
        CHECK(!packet.empty() && packet[3]==3 && decode(packet)->valid_until==600);
        packet[3] = 2;
        CHECK(!decode(packet));
        lease.valid_until = 500;
        CHECK(encode(lease).empty());
        lease.valid_until = 600;
        lease.volume = 0;
        CHECK(encode(lease).empty());
    }
    CHECK(encode({id,Kind::Renew,3,500,0,{},47}).empty());

    Message alert{id,Kind::Timing,1,456};
    CHECK(encode(alert).empty());
    alert.timing = TimingEvent{"task","cpu","in",TimingLimit::Cutoff,75,75,false,
                                TimingOutput::Suppressed,TimeoutAction::Degrade};
    const auto packet = encode(alert);
    CHECK(!packet.empty() && packet[3]==4 && encode(*decode(packet))==packet);
    for (std::size_t i=0; i<packet.size(); ++i)
        CHECK(!decode(Packet(packet.begin(),packet.begin()+i)));
    for (std::size_t i : {3u,4u,88u,89u,90u,91u}) {
        auto corrupted = packet;
        corrupted[i] = 255;
        CHECK(!decode(corrupted));
    }
    auto legacy = packet;
    legacy[3] = 1;
    CHECK(!decode(legacy));
    legacy = packet;
    legacy.push_back(0);
    CHECK(!decode(legacy));
    alert.timing->action = TimeoutAction::Warn;
    CHECK(encode(alert).empty());
    alert.timing->action = TimeoutAction::Stop;
    alert.timing->in_flight = true;
    CHECK(encode(alert).empty());
    alert.timing->port.clear();
    alert.timing->constraint = TimingLimit::Deadline;
    CHECK(encode(alert).empty());
    ++alert.timing->observed;
    CHECK(!encode(alert).empty());
    alert.kind = Kind::Ready;
    CHECK(encode(alert).empty());
    alert.kind = Kind::Timing;
    alert.volume = 34;
    CHECK(encode(alert).empty());

    Message m{id,Kind::Progress,1,456,0,
        Progress{"control","ctrl",1,80,80,81,CpuOutcome::Completed,{{"in","plan"}}}};
    auto bytes = encode(m);
    CHECK(!bytes.empty() && encode(*decode(bytes)) == bytes);
    // A freeze rejection names one planned port and claims no consumption.
    auto absent = m;
    auto& miss = *absent.progress;
    miss.inputs.clear();
    miss.outcome = CpuOutcome::Rejected;
    miss.issue = Error::MissingInput;
    miss.started.reset();
    miss.finished.reset();
    const auto old_packet = encode(absent);
    CHECK(old_packet[3]==1 && decode(old_packet)->progress->missing_port.empty());
    miss.missing_port = "in";
    const auto wire = encode(absent);
    CHECK(wire[3]==5 && decode(wire) && encode(*decode(wire))==wire);
    CHECK(decode(wire)->progress->missing_port=="in");
    for (std::size_t n=0; n<wire.size(); ++n) CHECK(!decode(Packet(wire.begin(),wire.begin()+n)));
    auto invalid = wire;
    invalid[3] = 1;
    CHECK(!decode(invalid));
    invalid = bytes;
    invalid[3] = 5;
    invalid.insert(invalid.end(),wire.end()-4,wire.end());
    CHECK(!decode(invalid));
    miss.started = 80;
    CHECK(encode(absent).empty());
    miss.started.reset();
    miss.inputs = {{"in","plan"}};
    CHECK(encode(absent).empty());
    miss.inputs.clear();
    miss.issue = Error::Blocked;
    CHECK(encode(absent).empty());
    miss.issue = Error::MissingInput;
    detail::ReceiptState state(plan);
    DomainReport domain{};
    miss.missing_port = "unbound";
    CHECK(state.apply(absent,1,domain)==Status::Invalid);
    miss.missing_port = "in";
    CHECK(state.apply(absent,1,domain)==Status::Ok);
    CHECK(state.apply(absent,1,domain)==Status::Duplicate);
    miss.missing_port.clear();
    CHECK(state.apply(absent,1,domain)==Status::Conflict);
    CHECK(encode(absent)==old_packet);
    auto many = m;
    many.progress->inputs.assign(256,{"x","y"});
    auto packed = encode(many);
    CHECK(!packed.empty() && decode(packed) && encode(*decode(packed))==packed);
    packed.pop_back();
    CHECK(!decode(packed));
    for (std::size_t i=0; i<bytes.size(); ++i)
        CHECK(!decode(Packet(bytes.begin(),bytes.begin()+i)));
    auto bad = bytes;
    bad[3] = 2;
    CHECK(!decode(bad));
    bad = bytes;
    bad.push_back(0);
    CHECK(!decode(bad));
    bad = bytes;
    bad[4] = 255;
    CHECK(!decode(bad));
    auto large = m;
    large.progress->task.resize(max_packet);
    CHECK(encode(large).empty());

    Inbox inbox(id);
    CHECK(inbox.accept(m)==Status::Ok);
    CHECK(inbox.accept(m)==Status::Duplicate);
    auto altered = m;
    ++altered.progress->planned;
    CHECK(inbox.accept(altered)==Status::Conflict);
    m.seq = 3;
    CHECK(inbox.accept(m)==Status::Gap && inbox.confirmed()==1);
    m.seq = 2;
    ++m.slice.run.version;
    CHECK(inbox.accept(m)==Status::Stale);
    m.slice = id;
    auto restarted = id;
    ++restarted.local.boot;
    CHECK(Inbox(restarted).accept(m)==Status::Stale);
    for (; m.seq<=67; ++m.seq) CHECK(inbox.accept(m)==Status::Ok);
    m.seq = 1;
    CHECK(inbox.accept(m)==Status::Stale && inbox.confirmed()==67);

    auto [sender,receiver] = Channel::pair();
    Packet frame(max_packet,42), received;
    received.reserve(max_packet);
    CHECK(sender.send_packet(frame)==Status::Ok);
    CHECK(receiver.receive_packet(getpid(),received,100ms)==Status::Ok && received==frame);
    const auto* storage = received.data();
    CHECK(sender.send_packet({1})==Status::Ok);
    CHECK(receiver.receive_packet(getpid(),received,100ms)==Status::Ok && received==Packet{1});
    CHECK(received.data()==storage);
    CHECK(sender.send_packet(frame)==Status::Ok);
    CHECK(receiver.receive_packet(getpid()+1,received,100ms)==Status::Stale && received==Packet{1});
    CHECK(sender.send_packet(frame)==Status::Ok);
    CHECK(receiver.receive_packet(getpid(),received,100ms)==Status::Ok && received==frame);
    CHECK(received.data()==storage);
    Message actual{};
    CHECK(receiver.receive(getpid(),actual,0ms)==Status::Timeout);
    Packet sent;
    const Message ready{id,Kind::Ready,1,456};
    const auto control = encode(ready);
    const auto progress = encode(many);
    alert.volume = 0;
    const auto timing = encode(alert);
    CHECK(sender.send(ready)==Status::Ok);
    CHECK(receiver.receive_packet(getpid(),sent,0ms)==Status::Ok && sent==control);
    for (int i=0; i<32; ++i) {
        counting = true;
        CHECK(sender.send(many)==Status::Ok);
        CHECK(sender.send(large)==Status::Invalid); // partial frame invalidates writer
        CHECK(sender.send(alert)==Status::Ok);
        CHECK(sender.send(ready)==Status::Ok);
        counting = false;
        CHECK(receiver.receive_packet(getpid(),sent,0ms)==Status::Ok && sent==progress);
        CHECK(receiver.receive_packet(getpid(),sent,0ms)==Status::Ok && sent==timing);
        CHECK(receiver.receive_packet(getpid(),sent,0ms)==Status::Ok && sent==control);
    }
    CHECK(allocations==0);
    CHECK(receiver.receive(getpid(),actual,0ms)==Status::Timeout);
    CHECK(sender.send(m)==Status::Ok);
    CHECK(receiver.receive(getpid()+1,actual,100ms)==Status::Stale);
    bad.resize(max_packet+1);
    CHECK(::send(sender.fd(),bad.data(),bad.size(),0)>0);
    CHECK(receiver.receive(getpid(),actual,100ms)==Status::Invalid);
    CHECK(received==frame); // Owning result survives reuse and truncated input.
    CHECK(receiver.receive_packet(getpid(),received,0ms)==Status::Timeout && received==frame);
    CHECK(receiver.receive_packet(getpid(),received,-1ms)==Status::Invalid && received==frame);
    CHECK(sender.send_packet({4})==Status::Ok);
    CHECK(receiver.receive_packet(getpid()+1,received,0ms)==Status::Stale && received==frame);
    CHECK(::send(sender.fd(),bad.data(),bad.size(),0)>0);
    CHECK(receiver.receive_packet(getpid(),received,0ms)==Status::Invalid && received==frame);
    CHECK(sender.send_packet({9})==Status::Ok);
    CHECK(receiver.receive_packet(getpid(),received,0ms)==Status::Ok && received==Packet{9});
    CHECK(received.data()==storage);
    int count = 0;
    while (sender.send(m)==Status::Ok) ++count;
    CHECK(count > 0 && sender.send(m)==Status::Full);
    for (int i=0; i<count; ++i) {
        CHECK(receiver.receive(getpid(),actual,100ms)==Status::Ok);
        CHECK(encode(actual)==bytes);
    }
    CHECK(sender.send(m)==Status::Ok);
    CHECK(sender.send(m)==Status::Ok);
    sender.close();
    CHECK(receiver.receive(getpid(),actual,0ms)==Status::Ok && encode(actual)==bytes);
    CHECK(receiver.receive(getpid(),actual,100ms)==Status::Ok);
    CHECK(receiver.receive(getpid(),actual,0ms)==Status::Lost);
    CHECK(receiver.receive(getpid(),actual,100ms)==Status::Lost);
    CHECK(receiver.send(m)==Status::Lost);
}
