include(CMakeFindDependencyMacro)
find_dependency(Threads)
find_dependency(yaml-cpp CONFIG)
include("${CMAKE_CURRENT_LIST_DIR}/AndormuEdgeTargets.cmake")
