# Andormu Edge

**C++ · Architecture v0.11 · Single SoC, multiple processes**

Andormu Edge schedules periodic and event-driven computation on a vehicle computer. The first design targets CPU workers and a shared GPU. A running application can advance locally without a network service.

## Review status

The [design audit](review/AUDIT.zh-CN.md) found gaps in grant expiry, timed delivery, buffer reuse and takeover. The revised [execution protocol](adr/0002-execution-evidence.md) is proposed for review. Same-device takeover remains conditional on proving that all old submission and publication paths can be closed and outstanding work can be retired.

## Start here

[详细设计与实现顺序](docs/IMPLEMENTATION.zh-CN.md) · [Static reference decision](adr/0003-static-reference.md)


- [车端智驾 DAG 调度与执行系统](docs/DESIGN.zh-CN.md) covers graph compilation, deadlines, scheduling, execution, memory ownership, replay and fault containment.
- [协议推演与评审用例](docs/TRACES.zh-CN.md) follows concrete frames through GPU handoff, delayed receipts, schedule repair and takeover.
- [C++ runtime decision](adr/0001-native-runtime.md) records the implementation target.
- [Design review](review/DESIGN_REVIEW.md) lists open questions and the evidence needed to answer them.

## How one frame progresses

1. The offline compiler binds pass dependencies, input selection rules, timing budgets and legal resource mappings to a base plan.
2. Runtime Master verifies the deployment and activates the plan. The Global Scheduler reserves shared capacity and can revise future assignments.
3. A Local Scheduler checks the selected input versions and grant. At the submission point, Exec rechecks the grant and consumes it atomically against cancellation. A matching completion receipt retires the device work.
4. The data runtime publishes an eligible result at its specified visibility boundary. A late result cannot overwrite an input already consumed by another frame.

## What to verify first

In the worked example, planning can finish at 53 ms or 72 ms. If the receiver validates and registers the candidate strictly before 75 ms, the control tick at 70 ms still consumes the previous trajectory and the tick at 80 ms consumes the new one. A delivery after the cutoff produces an explicit missing result.

The timing values illustrate a contract. Hardware timing bounds, isolation and fault response still require validation on the target system.
