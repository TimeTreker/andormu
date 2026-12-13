# ADR-0003 — Static reference implementation before online scheduling

**Status** Accepted for the host reference implementation

## Context

The architecture describes more behaviors than a first implementation can test together. In particular a cancelled middle reservation, an equal-time arrival and a partially valid fusion tuple can each invalidate an otherwise plausible schedule.

## Decision

Use C++17 and CMake for an independently buildable, single-threaded host reference. Take an already expanded finite graph with explicit per-lane order. Compile once and execute fixed start slots with a virtual clock. Keep the graph immutable after compilation. Report a conflict for that particular order. Search for alternative mappings is a later step.

Use exclusive registration cutoffs and a positive compilation guard. Freeze all required inputs together. Only a contiguous prefix of retired reservations can authorize the next start. These rules refine [ADR-0002](0002-execution-evidence.md) for this profile.

## Consequences

The host can use standard containers and allocate memory. The device hot path needs bounded storage and measured budgets before any deployment claim. A virtual completion is only a simulated event. Hardware exclusion, real clocks, fault recovery and target admission remain open. Changing the order, adding ready-time dispatch, or allowing a timed edge to arrive at the cutoff would change the baseline and require new comparisons.
