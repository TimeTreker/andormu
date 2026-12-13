# Small counterexample checks

These calculations accompany the [audit](AUDIT.zh-CN.md) and [worked traces](../docs/TRACES.zh-CN.md). They model one serialized submission point, integer milliseconds and immutable identities. They cannot establish that a real driver, shared-memory protocol or scheduler implements those assumptions.

From the Edge directory, extract the Python block and run it with Python 3 without optimization. No target hardware or additional packages are required.

```sh
sed -n '/^```python$/,/^```$/p' review/CHECKS.md | sed '1d;$d' | python3 -
```

```python
from itertools import permutations

# T1, T2, PATCH2. Brute-force permitted finish times vs the reverse bound.
deadline, visible, transfer, guard = 75, 80, 2, 1
legal = [t for t in range(40, 81) if t + transfer < deadline]
assert max(legal) == deadline - transfer - guard == 72
assert [t for t in range(40, visible - transfer - guard + 1) if t not in legal] == list(range(73, 78))
assert [finish + 2 < deadline for finish in (53, 72)] == [True, True]
assert 72 + 4 > deadline
assert [arrival < deadline for arrival in (74, 76)] == [True, False]

def sealed(events):
    candidate = False
    for time, event in events:
        if event == "seal" or event == "read":
            return candidate if event == "seal" else False
        if time < deadline:
            candidate = True
    raise AssertionError("missing seal or consumer")

for order in permutations(("arrival", "seal")):
    assert not sealed([(75, event) for event in order])
assert sealed([(74, "arrival"), (75, "seal")])
assert not sealed([(76, "arrival"), (78, "seal")])
assert not sealed([(73, "arrival"), (80, "read"), (81, "seal")])

# T3. Each control tick sees precisely one activation window after startup.
for tick in range(31):
    now = 10 * tick
    active = [i for i in range(4) if 100*i + 80 <= now < 100*(i+1) + 80]
    assert active == ([] if now < 80 else [(now - 80) // 100])

# G1. Two deliveries of one command race cancellation, expiry and completion.
# Each delivery here is a possible submission attempt, not a new grant.
races = 0
for order in permutations(("submit", "retry", "cancel", "expire", "finish")):
    status, valid, count = "accepted", True, 0
    for event in order:
        if event == "expire":
            valid = False
        elif event == "cancel" and status == "accepted":
            status = "closed"
        elif event in ("submit", "retry") and valid and status == "accepted":
            status, count = "busy", count + 1
        elif event == "finish" and status == "busy":
            status = "done"
    start = min(order.index("submit"), order.index("retry"))
    permitted = start < min(order.index("cancel"), order.index("expire"))
    assert count == int(permitted)
    if permitted:
        assert status == ("done" if start < order.index("finish") else "busy")
    else:
        assert status == "closed"
    races += 1

# G2. A lease ending at 50 does not cap work admitted at 49.
occupied_until = max(t + 8 for t in range(60) if t <= 49 and t < 50)
assert occupied_until == 57 and 52 - 8 == 44

# M2. Reader A returns twice. A stale generation cannot retire B.
returns = [(7, "A"), (7, "A"), (6, "B"), (7, "B")]
for order in set(permutations(returns)):
    holds = {(7, "A"), (7, "B")}
    for i, receipt in enumerate(order):
        holds.discard(receipt)
        assert (not holds) == all((7, r) in order[:i+1] for r in ("A", "B"))
    holds.add((8, "B"))
    holds.discard((7, "B"))
    assert holds == {(8, "B")}

# F1. Only the interval of proven service reduces the gap bound.
takeover = sum((5, 6, 15, 4, 2, 8, 3))
assert takeover == 43 and max(0, takeover - 5) == 38 > 20
print("PASS: 31 ticks, %d command orders, %d reader orders, timing bounds" %
      (races, len(set(permutations(returns)))))
```

Expected output is `PASS: 31 ticks, 120 command orders, 12 reader orders, timing bounds`. The early finish event in a permutation is deliberately invalid and has no effect. Actual concurrent linearization, decision recovery, IPC overflow and device fencing still need the [fault-injection plan](DESIGN_REVIEW.md).
