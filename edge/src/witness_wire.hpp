#pragma once

#include "andormu/edge/gpu_witness.hpp"
#include "durable.hpp"

namespace andormu::edge::detail {
inline void put_scope(ipc::wire::Writer& w,const GpuWitnessScope& scope) {
    put_run(w,scope.pool.run);
    w.put(scope.pool.allocation); w.put(scope.pool.generation);
    w.string(scope.lane); w.put(scope.plan_digest);
}
inline GpuWitnessScope get_scope(ipc::wire::Reader& r) {
    return {{get_run(r),r.get(),r.get()},r.string(),r.get()};
}
inline void put_floor(ipc::wire::Writer& w,const GpuWitnessFloor& floor) {
    w.string(floor.boot); w.put(floor.revision); w.put(floor.image_digest);
    w.string(floor.authorized_boot);
}
inline GpuWitnessFloor get_floor(ipc::wire::Reader& r) {
    return {r.string(),r.get(),r.get(),r.string()};
}
}  // namespace andormu::edge::detail
