# Andormu Edge

Follow the [delivery checklist](docs/DELIVERY.zh-CN.md) for verified scope and open production checks. See [continuous CPU execution](docs/ROLLING.zh-CN.md), [operator registration](docs/OPERATORS.zh-CN.md), [Linux deployment](docs/PROCESSES.zh-CN.md), [Mock service recovery](docs/SERVICE.zh-CN.md) and the [candidate release process](docs/RELEASE.zh-CN.md).

**C++17 · Architecture v0.11 · Host reference implementation**

[Runtime and standby diagram](docs/architecture.zh-CN.svg) · [8 CPU data flow with local IMU](docs/autodrive-8cpu.zh-CN.svg) · [8 CPU data flow with local vehicle status](docs/autodrive-chassis.zh-CN.svg) · [Host measurements](docs/ACCEPTANCE.zh-CN.md#车辆状态与下游同进程)

Andormu Edge targets real-time computation on a vehicle computer. The host reference expands periodic templates, compiles finite graphs, independently checks static reservations and runs either virtual replay or real C++ callbacks on explicitly registered CPU lanes. Linux hosts can run CPU slices in separate processes. A static Global Scheduler controls exclusive grants. GPU Exec supports a scripted backend and an optional CUDA backend in one exclusive GPU lane, including a Linux worker in a separate process. This reference sends no vehicle commands.

The [autonomous driving DAG](docs/AUTODRIVE.zh-CN.md) separates [topology](applications/autodrive/dag.yaml), [deployment](applications/autodrive/deployment.yaml) and [mock data](applications/autodrive/mock.yaml). All 15 modules use test data. Each JSON line identifies the task, upstream instances, logical time and output fields. See the [DAG review and diagrams](review/DAG.zh-CN.md) for the original C++ test graphs and CUDA process assignments.

With yaml-cpp providing `yaml-cpp::yaml-cpp` and Python 3.8+ for tests, run the following from `edge/`. Omit `--windows 3` to run until Ctrl+C. The demo uses the controlled CPU clock. The results do not measure real-time performance.

```sh
cmake -S . -B build -DANDORMU_EDGE_YAML=ON
cmake --build build --parallel --target edge_dag
app=applications/autodrive
./build/edge_dag check "$app/dag.yaml" "$app/deployment.yaml"
./build/edge_dag diagram "$app/dag.yaml" "$app/deployment.yaml"
./build/edge_dag demo "$app/dag.yaml" "$app/deployment.yaml" "$app/mock.yaml" --windows 3
# Linux, persistent worker processes. Omit --windows to run until SIGINT or SIGTERM.
./build/edge_dag stream "$app/dag.yaml" "$app/deployment.yaml" "$app/mock.yaml" "$app/processes.yaml" --windows 8
```

For Linux CPU Mock deployments, see [YAML acceptance levels](docs/ACCEPTANCE.zh-CN.md) and the [sample profile](applications/autodrive/acceptance.yaml). Finite streams report strict timing by default. Run service restarts or disk takeover separately to measure recovery.

Use [steady-clock qualification](docs/QUALIFICATION.zh-CN.md) to measure host timing. The command below records every receipt, including missed slots and withheld outputs. Exit 3 means that the trace is complete and the strict timing check failed.

```sh
./build/edge_dag qualify "$app/dag.yaml" "$app/deployment.yaml" "$app/mock.yaml" --windows 100 > build/steady.jsonl
python3 tools/qualification_report.py --html build/report.html build/steady.jsonl
```

Append `--progress` to the qualification command for live retirement and failure counts on stderr. Add `--profile` before it to select [CPU and memory work](applications/autodrive/load.yaml), [additional CUDA work](applications/autodrive/cuda-load.yaml) or [sensor faults](applications/autodrive/faults.yaml). Pass multiple traces to the report tool for side-by-side measurements.

## Application SDK

Use [the C++17 SDK](docs/OPERATORS.zh-CN.md#独立构建与线程部署) to register your own operators and link `AndormuEdge::sdk`. The [counter application](applications/counter) runs the same DAG with [one worker](applications/counter/shared.yaml) or [two workers](applications/counter/split.yaml). Only the deployment changes. The [Mock adapter](applications/mock) and autonomous driving profiles are separate consumers of the runtime.

The [Linux CPU service supervisor](docs/STREAM_SERVICE.zh-CN.md) runs registered stateful operators across Master replacements. The [SDK-only recovery test](tests/stream_service.cpp) checks cross-process state and input continuity without the Mock host.

## Build and run

Use `--events` on `edge_dag qualify` for live JSONL timing warnings and errors on stderr. The [CPU timing observer](docs/CPU_EXEC.zh-CN.md) can flag an overdue callback while it is still running. The scheduler drains the callback and discards its expired output.

On Linux, add `--supervised --events` to run the configured DAG in a separate CPU worker and receive verified timing events from [Runtime Master](docs/RUNTIME.zh-CN.md). Set `spec.timeout_policy` in the DAG YAML and override individual limits per node. The [qualification guide](docs/QUALIFICATION.zh-CN.md) covers the fault injection command and how to interpret a policy stop.

From this directory, use CMake 3.16 or later and a C++17 toolchain.

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --parallel
(cd build && ctest --output-on-failure)
./build/edge_replay
./build/edge_periodic
./build/edge_cpu
```

The [CPU example](examples/cpu.cpp) runs a 10 Hz producer and a 20 Hz consumer on two worker threads. It reports worker start delay, completion time and the exact source of each computed value. See the [CPU execution contract](docs/CPU_EXEC.zh-CN.md) for cancellation, shutdown and failure handling.

The [virtual example](examples/replay.cpp) compiles one trajectory producer and one control tick. With the same plan, inputs registered at 55 or 74 ms become visible at 80 ms. Registration at 75 ms misses the exclusive cutoff.

| Entry point | What it checks |
|---|---|
| [Graph and bindings](include/andormu/edge/graph.hpp) | Expanded instance IDs, lanes, timing, source stamps and exact typed inputs |
| [expand](include/andormu/edge/periodic.hpp) | Bounded periodic releases, exact producer ticks, initial state and cross-window inputs |
| [validate](include/andormu/edge/validator.hpp) | Candidate identity, lane occupancy, dependency timing, input lineage and slack |
| [compile](include/andormu/edge/compiler.hpp) | Dependency and resource cycles, scheduling windows, deadlines and immutable reservations |
| [resolve](include/andormu/edge/inputs.hpp) | Whole-group input selection, age, skew, calibration and clock epoch |
| [Timeline](include/andormu/edge/timeline.hpp) | Exclusive starts and contiguous retirement through cancellations |
| [LocalScheduler](include/andormu/edge/cpu.hpp) | Plan admission, CPU callbacks, immutable input values, cancellation and completion receipts |
| [RuntimeMaster](include/andormu/edge/runtime.hpp) | Linux process registration, synchronized activation, validated CPU progress and ordered shutdown |
| [RuntimeReconciler](include/andormu/edge/reconciliation.hpp) | Verified CPU receipt replay, bounded gap handling and contiguous per-lane release across snapshots |
| [recover_runtime](include/andormu/edge/reconciliation.hpp) | [Durable Linux CPU evidence](docs/RECOVERY.zh-CN.md) after Master loss, worker exit or an interrupted shutdown |
| [GlobalScheduler](include/andormu/edge/global.hpp) | Static exclusive grants, tail reservations, cancellation, isolation and confirmed release |
| [BufferPool](include/andormu/edge/pool.hpp) | Bounded, generation-checked storage, device access and per-reader reclamation |
| [GpuExec](include/andormu/edge/gpu.hpp) | Checked submission and generation-matched asynchronous completion |
| [GpuRecovery](include/andormu/edge/gpu_recovery.hpp) | Same-boot GPU grant history, exact buffer holds and quarantined submissions after a Master crash |
| [RemoteGpu](include/andormu/edge/gpu_ipc.hpp) | Linux grant handoff, mapped pool references and completion from a separate process |
| [assess_transition](include/andormu/edge/modes.hpp) | Offline service gap, recovery deadline, receipt capacity and simultaneous memory demand for one [fault scenario](docs/MODES.zh-CN.md) |
| [StateStore](include/andormu/edge/state.hpp) | Sequential state versions and publication of an output and its state as one operation |
| [RetiredLane](include/andormu/edge/checkpoint.hpp) | Linux checkpoint of a sealed and drained GPU lane, with fresh standby installation and a single recorded transition request |
| [ModeManager](include/andormu/edge/transition.hpp) | Single-lane change of authority, checkpoint verification, installation acknowledgements and activation at a common logical tick |
| [EpochArbiter](include/andormu/edge/arbiter.hpp) | Linux supervisor with a preinstalled policy, peer credentials and optional [durable decisions](docs/RECOVERY.zh-CN.md) across process restarts |
| [simulate](include/andormu/edge/simulator.hpp) | Fixed starts, injected durations, cancellations, missed outputs and trace ordering |

The [periodic example](examples/periodic.cpp) expands two trajectory producers and 20 control ticks, validates the plan and prints the exact input at each tick. The [multi-rate regression](tests/multirate.cpp) compares a hand-built 20/10/100 Hz graph to its generated plan and resumes at a window boundary. See [periodic scheduling](docs/PERIODIC.zh-CN.md) for the assumptions behind finite-window validation. On Linux, run `ctest --test-dir build -V -R runtime` to see [process execution](docs/RUNTIME.zh-CN.md) and separate worker wake and receipt delays.

### Linux process recovery

For [guarded execution](docs/RUNTIME.zh-CN.md), construct `RuntimeMaster(run, StartupGate{policy, trial_directory, supervisor_pid, std::move(channel)})` and pass the activation directory to `run`. Each worker supplies its own receipt directory and the independently pinned `policy.witness.volume` and maximum lease to `serve_cpu`. The [supervisor](include/andormu/edge/admission.hpp) calls `supervise_runtime(channel, master_pid, policy, guard, timeout)` with an already verified, still-held NVIDIA reset guard. Keep the guard until safe handoff. This profile runs CPU slices while the old GPU domain remains isolated. No runtime check issues a reset.

The default lease is one second. Choose a duration longer than startup lead and allow for scheduling, storage and renewal latency. The Master requests renewal halfway through each lease and checks each worker's progress independently. A closed channel, stale reply, expired lease or failed health check stops new dispatch. Workers preserve in-flight receipts. Supervisor approval is also required at orderly shutdown. Inspect `RuntimeReport::fault`, `failed_domain` and `renewals`. The original one-argument constructor keeps the CPU reference path without an external supervisor.

To supervise local GPU resources for the same run, obtain [one permit](include/andormu/edge/permit.hpp) before starting the Master. Pass it to both owners.

```cpp
auto permit = master.permit();
auto authority = GlobalScheduler::create(run, graph, plan, leases, clock, StartMode::Active, permit);
auto pool = CudaPool::create(spec, StartMode::Active, permit);
// For host buffers use BufferPool::create(spec, Storage::Host, StartMode::Active, permit).
```

Run the Master on a separate thread in the same process. Call `GpuExec::check_supervision()` on the device owner thread even when idle. Admission opens at activation and closes permanently at the earliest missed deadline, a fault or shutdown. The next scheduler access cancels unused grants across all lanes. The device owner quarantines unresolved submissions and retains their pins for verified drain. A permit cannot revoke an existing mapping or stop a kernel. Use a separate available device while the guarded endpoint remains isolated. Resources created without a permit remain independent.

For [supervised GPU IPC](docs/GPU_IPC.zh-CN.md), set `peer.watch = master.gpu_watch()` **before fork and before starting threads**. Stop setup if the result is null. Both `RemoteGpu::connect` and `serve_gpu` need the same inherited watch. The exporter uses the same Master's permit for its scheduler and pool. Connect after activation. A permit-bound pool rejects an absent or mismatched watch. Volatile peers use v2 with supervision and v1 without it. Durable peers use GPU v3.

The Linux importer reads a sealed shared page and checks the broker socket, current supervision deadline and original launch deadline immediately before handing work to the backend. Renewals only extend eligibility for new launches. Use the separate recovery channel to confirm drain and unmapping. The [process tests](tests/gpu_supervision.cpp) cover delayed packets without requiring CUDA.

Recovery is opt-in. Use separate, pre-created private directories for the Master activation record, each worker receipt log, the arbiter and each retired GPU lane. The [process tests](tests/recovery.cpp) show the complete CPU setup. Supply the original run identity, complete set of domain plans and trusted minimum sequence numbers when reopening. Only an intact report with every worker stopped returns Ok. A report never grants permission to reissue work.

For a dedicated GPU lane, call `GpuRecovery::provision(directory, scheduler, lane, pool)` before using its pool or creating the Exec. Stop setup on failure. Keep the original grants in generation order and independently record a lower bound from `GpuRecovery::revision(pool)`. The [journal](docs/RECOVERY.zh-CN.md) synchronously commits ownership changes and submission intent. Include the I/O in timing budgets.

After the old writer exits, call `GpuRecovery::recover(directory, spec, grants, minimum_revision)`. Check the returned object before inspecting `report()`. Uncertain commands stay Unknown. The replacement can reconcile evidence and record individually verified returns. It cannot reopen the old lane or restore device pointers, payloads or state. See the [crash tests](tests/gpu_recovery.cpp).

For a journaled export, set `peer.retirement_directory` on both peers to a second, private, pre-created directory per connection. Fork before provisioning the Master journal. The importer records the last verified launch only after drain and unmap. The replacement calls `reconcile(retirement_directory)` to check the exact evidence. A missing receipt leaves the mapping quarantined. Follow the platform's allocation lifetime rules even if the exporter crashes. See the [process tests](tests/gpu_crash.cpp).

After a Linux reboot, use `GpuRecovery::inspect_after_power_loss(source, previous_boot)` for read-only inspection. Supply a trusted boot ID and a `GpuJournalSource` with the original pool, ordered grants and a positive revision floor. If you name an importer directory, its exact retirement receipt must match the original boot. Historical evidence alone leaves all unresolved work quarantined.

Use `GpuRecovery::recover_after_power_loss(source, restart, verify)` with a fresh `ColdStart`. An independent supervisor must verify exclusion, drain or reset and invalidation of every old mapping. The returned journal records the permitted target for reconciliation only. A process restart on this boot uses `resume_after_power_loss(source, restart)` with the same target. Confirm remaining holders individually. A further reboot requires renewed verification and a higher epoch. See [GPU reboot tests](tests/gpu_power.cpp) and the [recovery guide](docs/RECOVERY.zh-CN.md).

For a GPU deployment, close the recovery writers and pass the supervisor's complete `ColdGpuLane` inventory to `EpochArbiter::recover_with_gpu`. It locks every listed journal, checks drainage and the common target, and holds those locks through the independent supervisor check and arbiter write. The resulting pending target still requires normal installation and commitment. Never fall back to CPU-only arbitration after a GPU check fails.

A journal bound to a guarded Master's permit inherits its witnessed volume and checks that the trial covered the largest possible image. Set `GpuPeer::required_volume` on both endpoints. Supply the volume on same-boot recovery and use `source.storage = GpuStorage{witness, trial_directory}` for cold recovery. The importer, GPU journal and GPU-aware arbiter must use that volume. See the [recovery decision](adr/0004-gpu-cold-recovery.md) and [target qualification checklist](review/GPU_COLD_RECOVERY.md).

For independent rollback protection, pass a synchronous `GpuJournalWitness` as the last argument to `provision` and `recover`, and set `source.witness` for cold recovery. Build the [Linux witness service and client](review/GPU_WITNESS.md) with `-DANDORMU_EDGE_WITNESS=ON` and OpenSSL 3. Deploy it outside the GPU host's failure domain. Provision the exact pool, lane, plan digest, GPU boot and mutual TLS credentials. The service durably records each next revision and accepts exact duplicates. Use its latest confirmed positive revision as the floor. A refusal or lost reply stops the writer before further handoffs. Recovery presents the saved receipt again. Include witness latency in both launch and linked publication budgets. If permission expires during a successful write, Edge withholds new buffer rights and attempts to record their withdrawal. A confirmed completion can return `Isolated` if supervision ended during the write. See the [qualification checks](review/GPU_COLD_RECOVERY.md#repeatable-host-checks).

For [power-loss recovery](docs/RECOVERY.zh-CN.md), use a [ColdStart](include/andormu/edge/power.hpp) with the trusted previous Linux boot ID, original authority, minimum transition and a fresh session at a higher epoch. The independent arbiter checks platform exclusion before persisting its permitted target. Standby installation and a new decision are still required. A sealed checkpoint may supply state. Missing state requires an approved reset of every partition. Pass the prior boot ID to `recover_runtime` to inspect historical CPU evidence.

The [Linux platform guide](docs/PLATFORM.zh-CN.md) describes the read-only `edge_gpu_probe` and the separate [NvidiaReset](include/andormu/edge/pci_reset.hpp) supervisor API for an approved, dedicated VFIO endpoint. The API can perform a physical function reset. Tests use fixtures and never issue a hardware reset.

On Linux, run `./build/edge_storage_probe inspect build` to check the direct PCIe NVMe and ext4 profile. Use `./build/edge_storage_probe run build/trial-01 128 16384` to measure saves and verify readback in a new, dedicated directory. The [platform guide](docs/PLATFORM.zh-CN.md) covers budgets and the independent `arm` and `verify` protocol for a power-cut bench. Keep the witness outside the tested failure domain. With the witness build enabled, the [two-host storage trial](docs/PLATFORM.zh-CN.md#双机存储试验) can persist each receipt through a dedicated mutual TLS service and extract the last confirmed generation offline. No test cuts power. Sample maxima do not establish deployment latency bounds.

### Repeatable fault campaign

The default static Linux test build includes a [fault campaign](tests/fault_campaign.cpp). CTest runs one round. To repeat the entire matrix with a specific seed, run the following from the Edge directory.

```sh
(cd build && ctest -L campaign --output-on-failure)
./build/test_fault_campaign 43129 10
```

Each round injects 150 faults, 25 each for the CPU journal, GPU journal, cold recovery, witness receipts and boot authorization, witness handoff, and linked state publication. It also runs one clean deployment and 1,024 buffer reclamations under capacity pressure. The publication cases interrupt staging, withdrawal and return of an output whose deadline expired during acknowledgement. The cold cases interrupt migration and holder return across two simulated reboots, then interrupt the arbiter write. The executable prints the seed, round, save number and injection point before each group of tests. Replay with the same binary, seed and round count. Only the test binary intercepts system calls. The campaign uses temporary logs and a simulated device, with no GPU reset or physical power cut.

With the witness enabled, use `edge_gpu_witness trial-manifest` and `edge_gpu_witness trial` for the [two-host timing procedure](review/GPU_WITNESS.md#measure-journal-and-witness-latency). It exercises the real scheduler, pool and durable GPU journal with a scripted device and a dedicated witness scope. The local `witness_trial` test runs both processes on loopback.

## Optional CUDA hardware tests

The default build needs no CUDA installation. To enable [CUDA passes](docs/GPU_EXEC.zh-CN.md), use a host with CUDA driver headers, the driver library and a GPU capable of running the test PTX (sm_75 or later). The test uses the Driver API and JIT compilation, so the C++ compiler builds the entire project.

```sh
cmake -S . -B build-cuda -DCMAKE_BUILD_TYPE=Release -DANDORMU_EDGE_CUDA=ON
cmake --build build-cuda --parallel
(cd build-cuda && ctest --output-on-failure)
```

Set `EDGE_CUDA_INCLUDE_DIR` to the directory containing `cuda.h` and `EDGE_CUDA_DRIVER` to the driver library if discovery fails. The [hardware test](tests/cuda.cpp) holds one stream open, verifies that the other cannot retire the grant, then checks both kernel results before reusing the workspace. [Linux GPU IPC](docs/GPU_IPC.zh-CN.md) uses a dedicated channel for a trusted worker with its own submission context.

On Linux the [CUDA IPC test](tests/cuda_ipc.cpp) uses two processes and a dedicated 2 MiB allocation on one GPU. It verifies the result of five alternating grants and confirms that the importer closes its mapping before the exporter frees the allocation. This path requires CUDA IPC support and a trusted peer. The driver maps the entire allocation. See [buffer ownership](docs/BUFFER_POOL.zh-CN.md) and [GPU sharing](docs/GPU_IPC.zh-CN.md) for the lifetime and isolation rules.

The `cuda_retire` test closes the command socket with a CUDA stream still pending. A second socket carries the worker's final drain and unmap record. The exporter retires the old command, preserves an unrelated diagnostic reference and keeps the old pool sealed. A crashed worker cannot supply this evidence.

The `cuda_supervision` test adds a CPU worker and binds the GPU scheduler and exporter to the reference Master's permit. The CPU worker exits during a remote CUDA submission. Both shared slots remain quarantined until the importer drains and confirms unmapping. This test requires no VFIO device or storage witness.

The `cuda_durable` test exits the Master after the CUDA importer unmaps, before the Master consumes its retirement receipt. An independent process recovers the exact two accesses from disk and verifies that a diagnostic reader still needs to return its reference. The [host process test](tests/gpu_crash.cpp) covers earlier loss during an active device query using a test double.

`cuda_durable_power` uses the same real CUDA handoff and unmapping, then simulates a previous Linux boot on the closed test journals. It rejects a mixed-boot proof, checks that a supervisor denial blocks migration, and reopens the retired history. The test simulates platform authorization and leaves the host running.

Two variants test the boundaries of the same handoff. `cuda_queued` pauses the importer until the launch is queued and supervision ends, then verifies the remote pass never runs. `cuda_completion` revokes supervision after the exporter receives Done, before the scheduler commits the result. Both cases require a matching retirement receipt before releasing device references. Neither publishes output.

The `cuda_isolation` test uses [managed child isolation](docs/GPU_IPC.zh-CN.md) to force a stalled importer to exit. The broker pins the child identity at connection time. Process exit alone leaves the old allocation and grant quarantined.

The `cuda_local_isolation` test revokes a [local backend](docs/GPU_EXEC.zh-CN.md) after work was queued without a completion event. It verifies every stream has finished before destroying the streams and retiring the grant. No interrupted output is published.

The [CUDA transition test](tests/cuda_transition.cpp) runs an integer kernel in epoch 7, commits a checkpoint, and uses it in epoch 8 after a separate Linux arbiter approves the transition. The two modes have separate device pools in one context. The activation tick is simulated. Run `ctest --test-dir build-cuda -V -R '^cuda_transition$'` to inspect the result.

The `cuda_recovery` variant retires epoch 7, writes the final state, destroys its CUDA context and exits. A new process loads the checkpoint and gets approval from a recovered supervisor before running the next kernel in a new context. The test checks both durable records against the same transition key.

The `cuda_power` variant uses a simulated prior Linux boot ID and real CUDA contexts to verify that only the newly authorized session can consume the checkpoint.

## Review status

The [mode transition test](tests/transition.cpp) stages a higher epoch with both scheduler and pool in standby. It drains the old lane, checks inherited or explicitly reset state, collects installation acknowledgements and asks an arbiter for a decision. Only a matching commit at the agreed activation boundary can open the replacement. The test uses an injected clock and a scripted arbiter. See the [mode protocol](docs/MODES.zh-CN.md) for its failure cases.

The [design audit](review/AUDIT.zh-CN.md) found gaps in grant expiry, timed delivery, buffer reuse and takeover. The revised [execution protocol](adr/0002-execution-evidence.md) is proposed for review. Same-device takeover remains conditional on proving that all old submission and publication paths can be closed and outstanding work can be retired.

## Start here

[详细设计与实现顺序](docs/IMPLEMENTATION.zh-CN.md) · [Static reference decision](adr/0003-static-reference.md)

- [车端智驾 DAG 调度与执行系统](docs/DESIGN.zh-CN.md) covers graph compilation, deadlines, scheduling, execution, memory ownership, replay and fault containment.
- [协议推演与评审用例](docs/TRACES.zh-CN.md) follows concrete frames through GPU handoff, delayed receipts, schedule repair and takeover.
- [C++ runtime decision](adr/0001-native-runtime.md) records the implementation target.
- [Design review](review/DESIGN_REVIEW.md) lists open questions and the evidence needed to answer them.

## Intended device execution

1. The offline compiler binds pass dependencies, input selection rules, timing budgets and legal resource mappings to a base plan.
2. Runtime Master verifies the deployment and activates the plan. The Global Scheduler reserves shared capacity and can revise future assignments.
3. A Local Scheduler checks the selected input versions and grant. At the submission point, Exec rechecks the grant and consumes it atomically against cancellation. A matching completion receipt retires the device work.
4. The data runtime publishes an eligible result at its specified visibility boundary. A late result cannot overwrite an input already consumed by another frame.

## What to verify first

In the worked example, planning can finish at 53 ms or 72 ms. If the receiver validates and registers the candidate strictly before 75 ms, the control tick at 70 ms still consumes the previous trajectory and the tick at 80 ms consumes the new one. A delivery at or after the cutoff produces an explicit missing result.

The timing values illustrate a contract. Hardware timing bounds, isolation and fault response still require validation on the target system.
