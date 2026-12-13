# Andormu Edge design review

**Status** Open. The [design](../docs/DESIGN.zh-CN.md) and [worked traces](../docs/TRACES.zh-CN.md) provide examples for review. No target-hardware acceptance results are recorded here.

| Question | Evidence to collect |
|---|---|
| Can timing jitter change a consumer's input? | Repeat the 20 Hz perception and 100 Hz control example with reordered completions. Compare frozen input IDs, parent state and late-delivery decisions. |
| Does the base plan remain feasible across periods? | Check release windows, state dependencies, protected reservations and peak simultaneous buffer use across the period boundary. |
| Is shared GPU access enforceable? | Inventory submission paths. Demonstrate exclusion under duplicate grants, process loss and a kernel that outlives its grant. |
| Does the global view recover after lost receipts? | Replay out-of-order observations and missing sequence numbers. Verify that uncertain ownership prevents early reuse. |
| Does rolling repair justify its cost? | Compare deadline misses, data age and planning overhead against a static plan using identical loads. Include thermal throttling and bursts. |
| What remains available after planner loss? | Measure detection, isolation, drain and takeover. Record the behavior when the remaining grant window is insufficient. |

Record the target platform, software revisions, workload, limits and observed violations with each result. Keep simulation evidence separate from device measurements.
