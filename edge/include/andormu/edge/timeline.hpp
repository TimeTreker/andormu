#pragma once

#include <cstddef>
#include <vector>

namespace andormu::edge {
// One instance per lane and run. Single writer. Sequences begin at one.
class Timeline {
public:
    explicit Timeline(std::size_t count) : slots_(count, State::Pending) {}
    bool start(std::size_t sequence);
    bool cancel(std::size_t sequence);
    bool complete(std::size_t sequence);
    std::size_t released() const noexcept { return prefix_; }

private:
    enum class State { Pending, Running, Cancelled, Done };
    bool retire(std::size_t sequence, State expected, State next);
    std::vector<State> slots_;
    std::size_t prefix_ = 0;
};
}  // namespace andormu::edge
