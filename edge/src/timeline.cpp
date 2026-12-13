#include "andormu/edge/timeline.hpp"

namespace andormu::edge {
bool Timeline::start(std::size_t seq) {
    if (!seq || seq > slots_.size() || seq - 1 != prefix_ ||
        slots_[seq - 1] != State::Pending) return false;
    slots_[seq - 1] = State::Running;
    return true;
}

bool Timeline::retire(std::size_t seq, State expected, State next) {
    if (!seq || seq > slots_.size() || slots_[seq - 1] != expected) return false;
    slots_[seq - 1] = next;
    // Closing a future slot never certifies an earlier slot as complete.
    while (prefix_ < slots_.size() && (slots_[prefix_] == State::Cancelled ||
                                     slots_[prefix_] == State::Done)) ++prefix_;
    return true;
}

bool Timeline::cancel(std::size_t seq) {
    return retire(seq, State::Pending, State::Cancelled);
}

bool Timeline::complete(std::size_t seq) {
    return retire(seq, State::Running, State::Done);
}
}  // namespace andormu::edge
