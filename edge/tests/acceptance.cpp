#include "andormu/edge/acceptance.hpp"
#include "check.hpp"
#include <sstream>

using namespace andormu::edge;

int main() {
    const Dag dag{{"sample@1",{}},{},100000};
    auto parse = [&](const std::string& spec) {
        std::istringstream in("apiVersion: andormu.edge/v1\nkind: Acceptance\nname: sample\nrevision: 1\nspec: "+spec);
        return load_acceptance(dag,in);
    };
    const auto standard = std::get<Acceptance>(parse("{timing: standard, recovery: standard}"));
    const auto high = std::get<Acceptance>(parse("{timing: high, recovery: fast}"));
    const auto functional = std::get<Acceptance>(parse("{timing: functional, recovery: seamless}"));
    const auto strict = std::get<Acceptance>(parse("{timing: strict, recovery: seamless}"));
    CHECK(!strict.restart_limit_us() && standard.restart_limit_us()==1000000 && high.restart_limit_us()==100000);
    for (auto spec : {"{}", "{timing: high}", "{recovery: fast}", "{timing: high, recovery: fake}",
                      "{timing: low, recovery: fast}", "{timing: high, timing: strict, recovery: fast}",
                      "{timing: high, recovery: fast, tolerance: 1}", "{timing: high, recovery: fast}\n---\n{}"})
        CHECK(failed(parse(spec),Error::InvalidProgram));
    CHECK(standard.allowed_misses(UINT64_MAX)==UINT64_MAX/1000);
    for (auto policy : {standard,high}) {
        const std::uint64_t limit = policy.timing==TimingLevel::Standard ? 1000 : 10000;
        for (auto n : {limit-1,limit,limit+1}) {
            TimingAssessment score{n,n-1};
            score.actions[1] = 2; // Two constraints on one occurrence.
            StreamReport report{1,0,n,n-1,2};
            CHECK(score.passes(policy,report,1)==(n>=limit));
            CHECK(!score.passes(strict,report,1) && !score.passes(functional,report,1));
            CHECK(!score.passes(policy,report,2));
            report.requested_stop = true;
            CHECK(!score.passes(policy,report,1));
        }
    }
    DomainReport domain;
    domain.records.emplace("s",ipc::Progress{"s","io",1,0,1,21,CpuOutcome::Completed,{}});
    domain.timing["s"].push_back({"s","io","",TimingLimit::Budget,20,21,false,
                                   TimingOutput::Published,TimeoutAction::Warn});
    TimingAssessment score;
    score.observe(domain);
    StreamReport report{1,0,1,1,1};
    CHECK(!score.passes(strict,report,1) && score.passes(functional,report,1));
    CHECK(score.passes(high,report,1) && score.actions[0]==1);
    for (auto action : {TimeoutAction::Stop,TimeoutAction::Degrade}) {
        TimingAssessment failed_run{10000,9999};
        failed_run.actions[static_cast<std::size_t>(action)] = 1;
        CHECK(!failed_run.passes(high,{1,0,10000,9999,1},1));
    }
    domain.records.at("s").outcome = CpuOutcome::Failed;
    domain.records.at("s").issue = Error::CallbackFailed;
    score.observe(domain);
    CHECK(score.blocking_failures==1);
    CHECK(!TimingAssessment{}.passes(standard,{},0));
}
