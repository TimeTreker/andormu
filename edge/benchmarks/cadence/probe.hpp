#pragma once

#include <charconv>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <iostream>
#include <mutex>
#include <stdexcept>
#include <string_view>
#include <vector>

// All three runtimes execute the same serial callback and defer IO until drain.
class Probe {
    using Clock = std::chrono::steady_clock;
    std::mutex mutex;
    std::condition_variable changed;
    std::vector<std::int64_t> starts;
    std::uint32_t digest = 1;

    static unsigned number(std::string_view s,unsigned low,unsigned high) {
        unsigned value = 0;
        const auto end = s.data()+s.size();
        auto parsed = std::from_chars(s.data(),end,value);
        if (parsed.ec!=std::errc{} || parsed.ptr!=end || value<low || value>high)
            throw std::invalid_argument("invalid benchmark parameter");
        return value;
    }
public:
    const unsigned period_ms, count, iterations;
    explicit Probe(char** args) : period_ms(number(args[1],1,1000)),
        count(number(args[2],3,100000)), iterations(number(args[3],0,1000000)) {
        starts.reserve(count);
    }
    std::uint32_t tick() {
        std::lock_guard lock(mutex);
        if (starts.size()>=count) return digest;
        starts.push_back(std::chrono::duration_cast<std::chrono::nanoseconds>(
            Clock::now().time_since_epoch()).count());
        auto x = digest;
        for (unsigned i=0; i<iterations; ++i) {
            x ^= x<<13;
            x ^= x>>17;
            x ^= x<<5;
        }
        digest = x;
        if (starts.size()==count) changed.notify_all();
        return x;
    }
    bool wait() {
        std::unique_lock lock(mutex);
        return changed.wait_for(lock,std::chrono::milliseconds(5000+2*period_ms*count),
                                [&]{ return starts.size()==count; });
    }
    int emit(const char* name,std::size_t expired=0) {
        std::cout << "cadence-v1 " << name << ' ' << period_ms << ' ' << count << ' '
                  << iterations << ' ' << digest << ' ' << expired << '\n';
        for (auto ns : starts) std::cout << ns << '\n';
        return std::cout.flush() ? 0 : 1;
    }
};
