# ADR-0001 — Native C++ runtime on the vehicle computer

**Status** Accepted

## Context

A pass may run on a CPU worker or submit asynchronous GPU work. The runtime must control buffer lifetimes, track completion across execution streams and expose resource usage to a local scheduling authority.

## Decision

Use C++ for the on-device runtime. Keep device calls behind execution interfaces so that scheduling can be exercised with a virtual clock and simulated completion events. Keep the graph, plans and running state on the device. A live session must operate without a remote service.

## Consequences

- Specify ownership of buffers, execution contexts and completion tokens at each process boundary.
- Select the language standard, compiler, build system and device integrations against the target platform.
- Validate dispatch latency, memory bounds and resource isolation on target hardware. The choice of language alone provides no timing guarantee.

The detailed scheduling and failover mechanisms in the [design proposal](../docs/DESIGN.zh-CN.md) remain under review.
