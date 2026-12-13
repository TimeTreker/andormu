#include "andormu/edge/inputs.hpp"

#include <algorithm>
#include <map>
#include <utility>

namespace andormu::edge {
Result<Snapshot> resolve(const Task& task, Time at, std::vector<Arrival> arrivals) {
    const auto fail = [&](Error code, const std::string& detail) {
        return Diagnostic{code, task.id, detail};
    };
    if (at < 0 || (task.max_skew && *task.max_skew < 0))
        return fail(Error::InvalidTime, "freeze or skew");
    if (task.source) {
        if (!task.inputs.empty() || !arrivals.empty())
            return fail(Error::InvalidPort, "source with dependencies");
        if (task.source->sampled < 0 || task.source->sampled > task.release ||
            task.source->sampled > at)
            return fail(Error::InvalidTime, "source timestamp");
        return Snapshot{*task.source, {}};
    }
    if (task.inputs.empty() || arrivals.size() != task.inputs.size())
        return fail(Error::MissingInput, "incomplete input group");

    std::map<std::string, const Binding*> ports;
    for (const auto& binding : task.inputs) {
        if (binding.port.empty() || !ports.emplace(binding.port, &binding).second)
            return fail(Error::InvalidPort, binding.port);
    }
    std::sort(arrivals.begin(), arrivals.end(), [](const Arrival& a, const Arrival& b) {
        return a.port < b.port;
    });
    Stamp oldest = arrivals.front().stamp;
    Time newest = oldest.sampled;
    for (const auto& item : arrivals) {
        auto it = ports.find(item.port);
        if (it == ports.end() || it->second->producer != item.producer)
            return fail(Error::InvalidPort, item.port);
        const Binding& binding = *it->second;
        ports.erase(it);
        const Stamp& stamp = item.stamp;
        if (stamp.sampled < 0 || item.registered < stamp.sampled)
            return fail(Error::InvalidTime, item.port);
        if (binding.timing) {
            const Timing t = *binding.timing;
            if (t.guard <= 0 || t.cutoff < t.guard || t.visible < t.cutoff)
                return fail(Error::InvalidTime, item.port);
            if (item.registered >= t.cutoff) return fail(Error::Cutoff, item.port);
            if (at < t.visible) return fail(Error::NotVisible, item.port);
        }
        if (item.registered > at) return fail(Error::NotVisible, item.port);
        if (stamp.clock_epoch != oldest.clock_epoch) return fail(Error::ClockEpoch, item.port);
        if (stamp.calibration != oldest.calibration) return fail(Error::Calibration, item.port);
        if (binding.max_age && *binding.max_age < 0) return fail(Error::InvalidTime, item.port);
        if (binding.max_age && at - stamp.sampled > *binding.max_age)
            return fail(Error::Age, item.port);
        oldest.sampled = std::min(oldest.sampled, stamp.sampled);
        newest = std::max(newest, stamp.sampled);
    }
    if (task.max_skew && newest - oldest.sampled > *task.max_skew)
        return fail(Error::Skew, "input group");
    return Snapshot{oldest, std::move(arrivals)};
}
}  // namespace andormu::edge
