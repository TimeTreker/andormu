"""Compare reservations across real rotations. Load may cause missed slots."""
import json
from pathlib import Path
import signal
import subprocess
import sys

exe, app = sys.argv[1], Path(sys.argv[2])
config = [app / f for f in ("dag.yaml", "deployment-pressure-poll.yaml", "mock.yaml")]


def finite(mode, *args):
    p = subprocess.run([exe, mode, *config, "--windows", "3", *args],
                       text=True, capture_output=True, timeout=10)
    assert p.returncode in (0, 3), p.stderr
    rows = [json.loads(line) for line in p.stdout.splitlines()]
    summary = rows.pop()
    assert summary["tasks"] == 232 and summary["timing_pass"] == (p.returncode == 0)
    return rows, summary


reference, _ = finite("qualify")
stream, total = finite("run", "--receipts")
summary = [r for r in stream if r["kind"] == "window"]
records = [r for r in stream if r["kind"] == "receipt"]
assert len(records) == len(reference) == 232
assert len(summary) == total["windows"] == 3 and not total["requested_stop"]
assert total["kind"] == "rolling_summary" and total["peak_history"] > 0
assert total["completed"] == sum(r["outcome"] == "completed" for r in records)
for key in ("completed", "overruns", "missed_slots", "tasks"):
    assert total[key] == sum(s[key] for s in summary)
for i, s in enumerate(summary):
    assert s["begin_us"] == i * 100000 and s["end_us"] == (i + 1) * 100000
    assert s["tasks"] == (80 if i else 72)
    assert bool(s["imports"]) == bool(i)
for r, ref in zip(records, reference):
    for key in ("task", "lane", "release_us", "planned_us", "slot_end_us",
                "min_execution_us", "cpu_start_limit_us", "deadline_us"):
        assert r[key] == ref[key], (key, r, ref)
    assert r["decision_us"] >= r["planned_us"]
    if r["output"] and ref["output"]:
        assert r["bindings"] == ref["bindings"] and r["output"] == ref["output"]

for args in (["--windows", "0"], ["--windows", "-1"], ["--windows", "1", "--windows", "2"],
             ["--slowdown", "2"], ["--receipts", "--receipts"]):
    p = subprocess.run([exe, "run", *config, *args], capture_output=True, timeout=5)
    assert p.returncode == 2 and not p.stdout and p.stderr

for sig in (signal.SIGINT, signal.SIGTERM):
    with subprocess.Popen([exe, "run", *config], text=True, stdout=subprocess.PIPE) as p:
        try:
            assert json.loads(p.stdout.readline())["kind"] == "window"
            p.send_signal(sig)
            end = json.loads(p.communicate(timeout=5)[0].splitlines()[-1])
            assert p.returncode in (0, 3) and end["requested_stop"] and end["windows"] >= 1
        finally:
            if p.poll() is None:
                p.kill()
