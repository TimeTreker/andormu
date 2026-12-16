"""Check the steady-clock trace without assuming a quiet CI host."""

import json
from pathlib import Path
import subprocess
import sys

exe, app = sys.argv[1], Path(sys.argv[2])
command = [exe, "qualify", app / "dag.yaml", app / "deployment.yaml", app / "mock.yaml"]


def run(*args, bad=False):
    result = subprocess.run([*command, *args], capture_output=True, text=True, timeout=10)
    if bad:
        assert result.returncode in (1, 2) and not result.stdout and result.stderr, result
        return
    assert result.returncode in (0, 3), result.stderr
    rows = [json.loads(line) for line in result.stdout.splitlines()]
    summary = rows.pop()
    assert summary["kind"] == "summary" and summary["clock"] == "steady" and summary["mock"]
    assert summary["horizon_us"] == 300000 and summary["tasks"] == len(rows) == 232
    assert summary["last_retired_us"] == max(r["retired_us"] for r in rows)
    assert summary["completed"] == sum(r["outcome"] == "completed" for r in rows)
    assert summary["missed_slots"] == sum(r["issue"] == "missed_slot" for r in rows)
    assert summary["missing_inputs"] == sum(r["issue"] == "missing_input" for r in rows)
    assert summary["overruns"] == sum(r["overrun"] for r in rows)
    assert summary["deadline_misses"] == sum(
        r["started_us"] is not None and r["finished_us"] > r["deadline_us"] for r in rows)
    clean = summary["completed"] == len(rows) and summary["overruns"] == 0
    assert summary["timing_pass"] == clean == (result.returncode == 0)
    seen = {}
    for r in rows:
        assert r["kind"] == "receipt" and r["task"] not in seen
        assert r["release_us"] <= r["planned_us"] <= r["decision_us"] <= r["retired_us"]
        assert r["planned_us"] < r["slot_end_us"] <= r["deadline_us"]
        assert (r["outcome"] == "completed") == (r["output"] is not None)
        if r["started_us"] is not None:
            assert r["decision_us"] <= r["dispatched_us"] <= r["started_us"] < r["slot_end_us"]
            assert r["started_us"] <= r["finished_us"] <= r["retired_us"]
            assert r["overrun"] == (r["finished_us"] > r["slot_end_us"])
            for task in r["bindings"].values():
                assert seen[task]["output"] is not None
                assert seen[task]["finished_us"] <= r["planned_us"]
        if r["output"] is not None:
            assert r["started_us"] is not None and r["finished_us"] <= r["deadline_us"]
        seen[r["task"]] = r
    assert seen["control/10"]["bindings"] == {
        "chassis": "vehicle_status/9", "ego": "localization/19", "trajectory": "planning/0"}
    assert seen["control/18"]["bindings"]["trajectory"] == "planning/1"
    return seen, summary


run("--windows", "3")
for args in ((), ("--windows", "0"), ("--windows", "3ms"), ("--slowdown", "2"),
             ("--windows", "9223372036854775807"), ("--windows", "2000")):
    run(*args, bad=True)
