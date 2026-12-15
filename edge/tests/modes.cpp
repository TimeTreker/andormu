#include "andormu/edge/modes.hpp"
#include "check.hpp"

#include <algorithm>
#include <random>

using namespace andormu::edge;
namespace {
TransitionBudget example() {
    TransitionBudget b{45000,20000,45000,{45000,45000,45000,45000,45000,5000},
                       {5000,6000,15000,4000,2000,8000,3000},
                       {{"log",{5,0,true}},{"memory",{100,20}}},{}};
    for (Time t=0; t<45000; t+=10000) b.demands.push_back({"log",1,t});
    return b;
}
TransitionReport check(const TransitionBudget& b) {
    auto result = assess_transition(b);
    CHECK(std::holds_alternative<TransitionReport>(result));
    return std::get<TransitionReport>(result);
}
}  // namespace

int main() {
    // F1: expiring grants alone cannot demonstrate continuing valid output.
    auto b = example();
    auto r = check(b);
    CHECK(r.covered==5000 && r.takeover==43000 && r.gap==38000 && !r.fits);
    b.allowed_gap = 38000;
    b.response_deadline = 43000;
    CHECK(check(b).fits);
    --b.response_deadline;
    CHECK(!check(b).fits);
    ++b.response_deadline;
    b.recovery.drain.reset();
    r = check(b);
    CHECK(!r.gap && !r.takeover && !r.fits);
    b = example();
    b.coverage.clock = 0;
    CHECK(check(b).covered==0 && check(b).gap==43000);
    b.coverage = {45000,45000,45000,45000,45000,45000};
    CHECK(check(b).fits && check(b).gap==0);

    // F3: 0/10/20/30/40 ms. Two remaining receipt slots cover two starts.
    b.resources["log"] = {5,3,true};
    r = check(b);
    CHECK(!r.fits && r.exhausted && r.exhausted->resource=="log");
    CHECK(r.exhausted->at==20000 && r.covered==20000 && r.peak.at("log")==8);
    b.demands[0].released_at = 10000;
    CHECK(failed(assess_transition(b),Error::InvalidProgram));
    b.demands[0].released_at.reset();
    b.resources["log"].limit = 8;
    CHECK(check(b).fits);

    // M3: old model (50), warmup (31), retained memory (20).
    b.demands.push_back({"memory",50,0,20000});
    b.demands.push_back({"memory",31,19999,25000});
    r = check(b);
    CHECK(!r.fits && r.peak.at("memory")==101 && r.exhausted->at==19999);
    b.demands.back().start = 20000; // release proven before warmup
    CHECK(check(b).fits && check(b).peak.at("memory")==70);
    b.demands.back().start = 25000;
    CHECK(failed(assess_transition(b),Error::InvalidTime));
    b = example();
    b.resources["memory"] = {UINT64_MAX,UINT64_MAX};
    b.demands.push_back({"memory",1,0});
    CHECK(failed(assess_transition(b),Error::Overflow));
    b = example();
    b.recovery.first_output = INT64_MAX;
    CHECK(failed(assess_transition(b),Error::Overflow));
    b.recovery.first_output = -1;
    CHECK(failed(assess_transition(b),Error::InvalidTime));
    b = example();
    b.resources.erase("log");
    CHECK(failed(assess_transition(b),Error::InvalidProgram));
    b = example();
    b.coverage.clock = -1;
    CHECK(failed(assess_transition(b),Error::InvalidTime));
    b = example();
    b.demands.back().start = b.horizon;
    CHECK(failed(assess_transition(b),Error::InvalidTime));
    b = example();
    b.recovery.drain = 20000;
    b.allowed_gap = b.response_deadline = 50000;
    CHECK(check(b).takeover==48000 && !check(b).fits); // beyond modeled horizon

    // Check the event sweep against direct counting at every integer prefix.
    std::mt19937 rng(132);
    for (int trial=0; trial<200; ++trial) {
        TransitionBudget model{50,0,50,{50,50,50,50,50,50},{1,1,1,1,1,1,1},
                               {{"shared",{rng()%35,rng()%5}}},{}};
        for (int i=0; i<30; ++i) {
            Time start = rng()%50;
            model.demands.push_back({"shared",1+rng()%3,start,start+1+Time(rng()%15)});
        }
        const auto& resource = model.resources.at("shared");
        std::uint64_t peak = 0;
        Time first = 50;
        for (Time t=0; t<50; ++t) {
            auto count = resource.initial;
            for (const auto& d : model.demands)
                if (d.start<=t && t<*d.released_at) count += d.units;
            if (count>resource.limit) first = std::min(first,t);
            peak = std::max(peak,count);
        }
        r = check(model);
        CHECK(r.peak.at("shared")==peak && r.covered==first && r.fits==(first==50));
        CHECK(first==50 ? !r.exhausted : (r.exhausted && r.exhausted->at==first));
    }
}
