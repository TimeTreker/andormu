# ADR-0002 — Evidence required for dispatch, handoff and publication

**Status** Proposed · [Design](../docs/DESIGN.zh-CN.md) · [Failure traces](../docs/TRACES.zh-CN.md)

## Context

A worker can dequeue a command after its grant expires. A GPU can still be reading memory after a consumer rejects its output. A scheduler can receive a consumer report before the producer's completion. A single task status cannot resolve these cases.

## Proposed decision

Each transition has one owner and a specific piece of evidence. Messages can carry that evidence directly between processes. The global view tracks unconfirmed facts and gaps explicitly.

| Decision | Writer | Required evidence |
|---|---|---|
| Reserve a slot | Global Scheduler | A single successor for the resource generation, a valid budget and a matching plan decision |
| Start work | Checked submission path | Live grant at the point of consumption, correct owner, valid inputs, predecessor release and one unused slot, consumed atomically against cancellation |
| Hand off a resource | Current resource owner through its checked entry point | Contiguous retirement through the predecessor, based on matched completions, confirmed pre-submit closures or controlled recovery after isolation |
| Publish a state transition | State partition owner | Current business authority, eligible attempt, expected parent and a unique commit record |
| Bind a timed input | Receiving data runtime | Group validation with an exclusive registration cutoff and one seal, then activation at the configured visibility boundary |
| Reuse a buffer | Pool owner | All delivery references retired, no outstanding device access or diagnostic retention, matching generation |

An expired output can coexist with active device work. An old receipt can retire its own outstanding operation after an authority change. It cannot publish new state or clear another operation's reservation.

## Failure model

The initial design considers process crash, pauses, duplicate or delayed messages, bounded logs and partial plan delivery. A cooperative submission path assumes every device user respects the guard. If that assumption fails, an external exclusion mechanism is required for takeover on the same device. An inaccessible decision or an ambiguous submission leaves the affected scope closed. Unrelated scopes may proceed within existing grants.

## Alternatives and consequences

Routing every data edge through the planner adds a central round trip and still cannot prove physical completion after a worker crash. Reclaiming on timeout permits overlapping use. The proposed approach instead needs bounded ledgers, generation-aware receipts, spare capacity for recovery traffic and an explicit response when progress cannot be proved.

Acceptance requires the [target evidence](../review/DESIGN_REVIEW.md). This proposal leaves the choice of enforced submission mechanism, clock bounds and failure response open.
