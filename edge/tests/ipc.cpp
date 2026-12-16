#include "andormu/edge/ipc.hpp"
#include "check.hpp"
#include "fixtures.hpp"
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

    Message m{id,Kind::Progress,1,456,0,
        Progress{"control","ctrl",1,80,80,81,CpuOutcome::Completed,{{"in","plan"}}}};
    auto bytes = encode(m);
    CHECK(!bytes.empty() && encode(*decode(bytes)) == bytes);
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
    Message actual{};
    CHECK(receiver.receive(getpid(),actual,0ms)==Status::Timeout);
    CHECK(sender.send(m)==Status::Ok);
    CHECK(receiver.receive(getpid()+1,actual,100ms)==Status::Stale);
    bad.resize(max_packet+1);
    CHECK(::send(sender.fd(),bad.data(),bad.size(),0)>0);
    CHECK(receiver.receive(getpid(),actual,100ms)==Status::Invalid);
    int count = 0;
    while (sender.send(m)==Status::Ok) ++count;
    CHECK(count > 0 && sender.send(m)==Status::Full);
    for (int i=0; i<count; ++i) {
        CHECK(receiver.receive(getpid(),actual,100ms)==Status::Ok);
        CHECK(encode(actual)==bytes);
    }
    CHECK(sender.send(m)==Status::Ok);
    sender.close();
    CHECK(receiver.receive(getpid(),actual,100ms)==Status::Ok);
    CHECK(receiver.receive(getpid(),actual,100ms)==Status::Lost);
    CHECK(receiver.send(m)==Status::Lost);
}
