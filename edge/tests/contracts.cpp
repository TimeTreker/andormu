#include "check.hpp"
#include "andormu/edge/inputs.hpp"
#include "andormu/edge/timeline.hpp"

#include <algorithm>
#include <array>

using namespace andormu::edge;

int main() {
    Task task{"fusion/0", "cpu", 0, 0, 1, 200, "state", {},
              {{"b","lidar","points",0,{},60}, {"a","cam","image",0,{},60}}, 30};
    Arrival a{"a","cam",100,{100,1,7}};
    Arrival b{"b","lidar",90,{60,1,7}};
    CHECK(failed(resolve(task,100,{a,b}), Error::Skew));
    b.stamp.sampled = 70;
    auto snapshot = std::get<Snapshot>(resolve(task,100,{b,a}));
    CHECK(snapshot.origin.sampled == 70 && snapshot.inputs.front().port == "a");
    CHECK(failed(resolve(task,100,{a,a}), Error::InvalidPort));
    CHECK(failed(resolve(task,100,{a}), Error::MissingInput));
    CHECK(failed(resolve(task,131,{a,b}), Error::Age));
    b.stamp.calibration = 6;
    CHECK(failed(resolve(task,100,{a,b}), Error::Calibration));
    b.stamp = {70,2,7};
    CHECK(failed(resolve(task,100,{a,b}), Error::ClockEpoch));

    task.inputs = {{"p","plan","trajectory",2,Timing{75,80,1},120}};
    Arrival plan{"p","plan",74,{0,1,7}};
    CHECK(failed(resolve(task,79,{plan}), Error::NotVisible));
    CHECK(std::holds_alternative<Snapshot>(resolve(task,80,{plan})));
    CHECK(std::holds_alternative<Snapshot>(resolve(task,120,{plan})));
    CHECK(failed(resolve(task,130,{plan}), Error::Age));
    for (Time t : {75,76}) {
        plan.registered = t;
        CHECK(failed(resolve(task,80,{plan}), Error::Cutoff));
    }

    Timeline line(4);
    CHECK(!line.start(0) && !line.complete(5) && !line.cancel(5));
    CHECK(line.start(1) && !line.start(1) && !line.cancel(1));
    CHECK(line.cancel(3) && line.cancel(2) && !line.cancel(2));
    CHECK(line.released() == 0 && !line.start(4));
    CHECK(!line.complete(2) && line.complete(1) && !line.complete(1));
    CHECK(line.released() == 3 && line.start(4) && line.complete(4));
    CHECK(line.released() == 4);

    // Try every order of A finishing, B and C cancelling, D attempting entry.
    std::array<int,4> events{0,1,2,3};
    do {
        Timeline resource(4);
        CHECK(resource.start(1));
        int closed = 0;
        for (int event : events) {
            if (event == 3) {
                CHECK(resource.start(4) == (closed == 3));
            } else {
                CHECK(event == 0 ? resource.complete(1) : resource.cancel(event+1));
                ++closed;
            }
        }
    } while (std::next_permutation(events.begin(),events.end()));
}
