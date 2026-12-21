#include "andormu/edge/acceptance.hpp"
#include "dag_yaml.hpp"
#include <algorithm>
#include <numeric>
#include <stdexcept>

namespace andormu::edge {
namespace {
template<class Levels>
std::size_t level(const YAML::Node& spec,const char* key,const Levels& names) {
    const auto value = yaml_detail::name(spec[key]);
    const auto it = std::find(names.begin(),names.end(),value);
    if (it==names.end()) throw std::invalid_argument(std::string("unknown ")+key+" level: "+value);
    return static_cast<std::size_t>(it-names.begin());
}
}  // namespace

Result<Acceptance> load_acceptance(const Dag& dag,std::istream& in) {
    using namespace yaml_detail;
    try {
        const auto doc = document(in,"Acceptance");
        if (name(doc["name"])+"@"+name(doc["revision"])!=dag.graph.revision)
            throw std::invalid_argument("acceptance name or revision mismatch");
        const auto spec = doc["spec"];
        fields(spec,{"timing","recovery"});
        return Acceptance{static_cast<TimingLevel>(level(spec,"timing",timing_levels)),
                          static_cast<RecoveryLevel>(level(spec,"recovery",recovery_levels))};
    } catch (const std::exception& e) {
        return Diagnostic{Error::InvalidProgram,{},e.what()};
    }
}

std::optional<Time> Acceptance::restart_limit_us() const {
    if (recovery==RecoveryLevel::Standard) return 1000000;
    if (recovery==RecoveryLevel::Fast) return 100000;
    return {};
}

std::uint64_t Acceptance::allowed_misses(std::uint64_t tasks) const {
    // Integer floors keep the boundary exact even for long streams.
    if (timing==TimingLevel::Standard) return tasks/1000;
    if (timing==TimingLevel::High) return tasks/10000;
    return 0;
}

void TimingAssessment::observe(const DomainReport& domain) {
    for (const auto& [id,record] : domain.records) {
        ++tasks;
        if (record.outcome==CpuOutcome::Completed) ++completed;
        else if (record.outcome==CpuOutcome::Failed || record.outcome==CpuOutcome::Cancelled ||
                 (record.issue!=Error::MissingInput && !domain.timing.count(id)))
            ++blocking_failures;
    }
    for (const auto& item : domain.timing)
        for (const auto& event : item.second)
            ++actions.at(static_cast<std::size_t>(event.action));
}

bool TimingAssessment::passes(const Acceptance& policy,const StreamReport& report,Time expected) const {
    if (expected<=0 || report.windows!=expected || report.requested_stop || !tasks ||
        report.tasks!=tasks || report.completed!=completed || completed>tasks ||
        report.events!=std::accumulate(actions.begin(),actions.end(),std::uint64_t{}) ||
        blocking_failures || actions[static_cast<std::size_t>(TimeoutAction::Degrade)] ||
        actions[static_cast<std::size_t>(TimeoutAction::Stop)]) return false;
    if (policy.timing==TimingLevel::Strict) return report.timing_pass();
    return tasks-completed<=policy.allowed_misses(tasks);
}
}  // namespace andormu::edge
