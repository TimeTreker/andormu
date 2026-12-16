#include "probe.hpp"
#include "cyber/init.h"
#include "cyber/timer/timer.h"

int main(int argc,char** argv) try {
    if (argc!=4) return 2;
    Probe probe(argv);
    if (!apollo::cyber::Init(argv[0])) return 1;
    bool done;
    {
        apollo::cyber::Timer timer(probe.period_ms,[&]{ probe.tick(); },false);
        timer.Start();
        done = probe.wait();
        timer.Stop();
    }
    apollo::cyber::Clear();
    return done ? probe.emit("cyberrt") : 1;
} catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
}
