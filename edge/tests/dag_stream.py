"""Exercise finite and interrupted persistent process groups on the real DAG."""
import json
from pathlib import Path
import signal
import subprocess
import sys
from tempfile import TemporaryDirectory

exe, app = sys.argv[1], Path(sys.argv[2])
cmd = [exe, "stream", *[app / f for f in ("dag.yaml", "deployment.yaml", "mock.yaml", "processes.yaml")]]


def check(lines, code):
    rows = [json.loads(line) for line in lines]
    summary = rows.pop()
    assert rows and summary["kind"] == "stream_summary" and summary["mock"]
    assert summary["windows"] == len(rows)
    assert 0 < summary["pool_slots"] < summary["tasks"]
    assert summary["timing_pass"] == (code == 0) and code in (0, 3)
    assert summary["timing_pass"] == (summary["tasks"] == summary["completed"] and
                                      not summary["timing_events"])
    for key in ("tasks", "completed", "timing_events"):
        assert summary[key] == sum(row[key] for row in rows)
    origin = rows[0]["activation_us"]
    for i, row in enumerate(rows):
        assert row["kind"] == "stream_window" and row["index"] == i
        assert row["begin_us"] == 100000 * i == row["activation_us"] - origin
        assert row["tasks"] == (80 if i else 72)
        assert row["session"] == rows[0]["session"] and row["workers"] == rows[0]["workers"]
        assert len(set(row["workers"].values())) == 3
    return summary


p = subprocess.run([*cmd, "--windows", "8"], text=True, capture_output=True, timeout=10)
assert p.returncode in (0, 3), p.stderr
summary = check(p.stdout.splitlines(), p.returncode)
assert summary["windows"] == 8 and not summary["requested_stop"]
with TemporaryDirectory() as tmp:
    copy = Path(tmp) / "small.yaml"
    copy.write_text(cmd[-1].read_text().replace("slots: 4096", "slots: 1"))
    p = subprocess.run([*cmd[:-1], copy, "--windows", "3"], capture_output=True, timeout=5)
    assert p.returncode == 1 and not p.stdout and b"pool" in p.stderr
    for delay, spacing in ((-1, 0), (100000, 0), (2500, 0), (99999, 0), (2500, -1),
                           (2500, 32500), (2500, 32499), (2500, 2**63-1)):
        copy.write_text(cmd[-1].read_text().replace(
            "spec:", f"spec:\n  planner_delay_us: {delay}\n  planner_spacing_us: {spacing}"))
        p = subprocess.run([*cmd[:-1], copy, "--windows", "4"], capture_output=True, text=True, timeout=8)
        if min(delay, spacing) >= 0 and delay + 3*spacing < 100000:
            assert p.returncode in (0, 3), p.stderr
            assert check(p.stdout.splitlines(), p.returncode)["windows"] == 4
        else:
            assert p.returncode == 1 and not p.stdout

for sig in (signal.SIGINT, signal.SIGTERM):
    with subprocess.Popen(cmd, stdout=subprocess.PIPE, text=True) as p:
        try:
            first = [p.stdout.readline() for _ in range(3)]
            p.send_signal(sig)
            out, _ = p.communicate(timeout=5)
            summary = check(first + out.splitlines(), p.returncode)
            assert summary["requested_stop"] and summary["windows"] >= 3
        finally:
            if p.poll() is None:
                p.kill()
