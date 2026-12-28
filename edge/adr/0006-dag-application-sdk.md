# 0006 · Separate the DAG runtime from its applications

Accepted for the C++17 host SDK and Linux CPU process deployment.

An application owns operator implementations, schema names, typed payloads and any codec needed to cross a process boundary. Its host registers trusted factories with the SDK. A DAG file names operators and connections. Loading a DAG cannot import executable code. The runtime checks the signatures and schedule before starting instances, owns the workers and drains callbacks before stopping instances.

One CPU lane has one execution worker in a rolling session. Multiple nodes on that lane execute serially. Different lanes have distinct workers, even in one process. The deployment maps each node to a lane. A separate process layout may assign whole lanes to processes. CPU affinity, worker identity and process ownership are separate choices. A change of placement requires validation and a new session. An operator cannot rely on its lifecycle callbacks running on its execution thread.

The public CMake target is `AndormuEdge::sdk`. Applications can be built outside the source tree. Mock operators, workload injection, field templates and the test payload codec are consumers of the SDK and are excluded from the installed package. The existing Mock CLI remains available for application validation. Its timing results apply to the measured graph, placement, build and host.

The [counter application](../applications/counter) uses the same executable and graph in both placements. Its test checks values over three windows and compares actual callback thread identities. The test covers registered factories, with no runtime plugin discovery or stable binary ABI requirement.
