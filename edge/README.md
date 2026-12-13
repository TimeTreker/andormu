# Andormu edge DAG runtime

**Status** · Architecture proposal for review · Single SoC, multiple processes, shared accelerators

This directory explores a vehicle runtime alongside Andormu's durable workflow engine. The two systems can share rules for graph identity, dependencies and observed execution. Their clocks, recovery guarantees and resource owners differ. This proposal leaves the [existing platform boundary](../01-architecture/RESOURCE_BOUNDARY.md) and the [Phase 0 review](../../review/PHASE0_REVIEW.md) intact.

- [车端智驾 DAG 调度与执行系统 · 中文设计全文](DESIGN.zh-CN.md) covers compilation, rolling schedules, shared GPU execution, fault containment, replay and validation.
- [协议推演与评审用例 · Worked traces](TRACES.zh-CN.md) follows an instance from a compiled plan through execution, lost acknowledgements and takeover.

## What can be shared

| Question | Andormu backend | Edge runtime proposal |
|---|---|---|
| What is fixed at activation? | [ExecutionSnapshot](../../adr/0004-execution-snapshot-is-immutable.md) pins revisions for a run. | Pin the graph, binaries, clock and input contracts. Version scheduling patches separately. |
| What is one occurrence? | [TaskRun and TaskAttempt](../../adr/0005-taskrun-and-attempt-are-separate.md) separate identity from retries. | Bind a pass to a logical tick and state parent. A retransmission keeps its dispatch identity. |
| When may work start? | [Dependency evaluation](../01-architecture/DEPENDENCY_SEMANTICS.md) and logical admission precede dispatch. | Bind immutable inputs and verify the time window, grant, buffer availability and prior device release. |
| Who allocates compute? | [ADR 0003](../../adr/0003-resource-scheduling-is-external.md) assigns placement to the external Compute Platform. | A dedicated on-device scheduler allocates shared capacity. Each process executes through its own checked submission path. |
| Which facts survive failure? | The [execution model](../01-architecture/EXECUTION_MODEL.md) requires durable history before progress. | Use bounded records and checkpoints. A lost execution fact can force isolation, expiry or a new run. There is no implicit crash-resume guarantee. |
| What may be repeated? | [Recovery and redrive](../01-architecture/RECOVERY_REDRIVE.md) can preserve previous successful work. | Replay in an isolated environment. An expired physical output must never be reissued by recovery. |

**Proposed reuse boundary.** Start with shared examples for DAG validation, attempt identity, duplicate receipts and bounded expansion. Compare both designs against the same expected transitions. Defer any shared implementation until both sets of contracts are reviewed. In particular, an edge execution session has different durability semantics from a WorkflowRun.

## One integration example

A backend workflow can prepare a versioned scenario, request a replay session through an adapter, collect the session manifest and compare metrics. The local runtime expands the session into frames and passes. The adapter reports coarse progress and a result reference. No control tick needs a backend round trip. A backend retry must reconcile the prior session handle before creating a second session.

### Compatibility with the Timeways proposal

The separate [Timeways design branch](https://github.com/TimeTreker/andormu/blob/56bada02e0eee7c18069e7b8d1dd27effc732eba/docs/01-architecture/EXECUTION_BINDING.md) describes execution bindings. If adopted, a replay session fits an `EXTERNAL_RUNTIME` provider with `DEFERRED` completion. The backend pins a binding revision and tracks an opaque session handle. The edge pins its compiled plan and reports a terminal session result. Individual CUDA events stay local. Cancelling a session request must distinguish acknowledgement, quiescence and final artifact availability.

## Questions for reviewers

1. Which observations must be durable across a process restart, and which can be invalidated with the session?
2. Can every GPU submitter be fenced on the target platform? If any can bypass the guard, restrict the deployment or use a controlled service.
3. Which chains need isolated resources during planner loss? Establish the permitted service gap before choosing a grant horizon.
4. Does rolling repair beat a static schedule on deadline misses and data age after accounting for planning cost?

The timing examples illustrate the protocol. A target-specific safety case and timing analysis remain open.
