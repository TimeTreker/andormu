#pragma once

#include "andormu/edge/graph.hpp"

namespace fixtures {
using namespace andormu::edge;
inline Task source(std::string id, std::string lane, std::uint32_t order, Time cost,
                   Time deadline = 50) {
    return {id,lane,order,0,cost,deadline,"data",Stamp{0,1,1},{},{}};
}
inline Task after(std::string id, std::string parent, std::string lane,
                  std::uint32_t order, Time cost, Time deadline = 50) {
    return {id,lane,order,0,cost,deadline,"data",{},
            {Binding{"in",parent,"data",0,{},{}}},{}};
}
// Use microseconds for a scaled version of the two-chain scheduling example.
inline Graph chains() {
    return {"v1",{source("A","cpu",0,3),after("B","A","gpu",10,8),
                  after("C","B","cpu",1,3,20),source("D","gpu",20,15),
                  after("E","D","other",0,2)}};
}
inline Graph timed() {
    auto plan = source("plan","p",0,32,80);
    plan.release = 40;
    auto control = after("control","plan","ctrl",0,1,100);
    control.inputs[0].timing = Timing{75,80,1};
    control.inputs[0].transfer = 2;
    return {"v2",{plan,control}};
}
}  // namespace fixtures
