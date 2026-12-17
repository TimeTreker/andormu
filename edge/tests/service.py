"""Interrupt only descendants of this test and reconcile two real launch generations."""
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
from tempfile import TemporaryDirectory
import time

binary, tool = sys.argv[1:]


def read(path):
    return json.loads(path.read_text())


def exercise(root, mode):
    state = root / mode
    cmd = [sys.executable, tool, binary, *files, "--state", state, "--windows", "6",
           "--restarts", "0" if mode == "exhausted" else "1"]
    with subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as p:
        deadline = time.monotonic() + 6
        while time.monotonic() < deadline:
            assert p.poll() is None, p.communicate()
            records = list(state.glob("*-running.json"))
            if records:
                master = read(records[0])["master"]
                children = Path(f"/proc/{master}/task/{master}/children")
                if children.exists():
                    workers = list(map(int, children.read_text().split()))
                    if len(workers) == 2:
                        break
            time.sleep(.005)
        else:
            raise AssertionError("workers did not start")
        time.sleep(.18)
        if mode == "journal":
            record = next(state.glob("*-intent.json"))
            record.write_text("{}")
        if mode == "changed":
            files[-1].write_text(original + "\n")
        victim = workers[0] if mode == "worker" else master
        assert os.getpgid(victim) == master and os.getpgid(master) == master
        assert int(Path(f"/proc/{master}/stat").read_text().rsplit(")", 1)[1].split()[1]) == p.pid
        sent = time.monotonic_ns() // 1000
        os.kill(victim, signal.SIGKILL)
        out, err = p.communicate(timeout=10)
        for pid in [master, *workers]:
            assert not Path(f"/proc/{pid}").exists()
    if mode == "changed":
        files[-1].write_text(original)
    records = sorted(state.glob("*-running.json"))
    if mode in ("journal", "changed", "exhausted"):
        assert p.returncode == 1 and len(records) == 1, (out, err)
        if mode == "exhausted":
            assert json.loads(out)["state"] == "blocked"
        else:
            assert "changed" in err
        return
    assert p.returncode == 0 and len(records) == 2, (out, err, list(state.iterdir()))
    end = json.loads(out)
    assert end["attempt"] == 1 and end["state"] == "completed"
    assert end["session"] != json.loads((state / "master-0.stderr").read_text().splitlines()[0])["session"]
    elapsed = end["activation_us"] - sent
    assert 0 < end["recovery_us"] <= elapsed
    print(mode, "signal_to_activation_us", elapsed, "detected_to_activation_us", end["recovery_us"])
    assert len(list(state.glob("*-reaped.json"))) == 2
    assert subprocess.run(cmd, capture_output=True, timeout=5).returncode == 1


with TemporaryDirectory() as tmp:
    root = Path(tmp)
    files = []
    for kind, spec in [
        ("DAG", """  nodes:
    a: {operator: read, source: true, period: 120000, budget: 40000, deadline: 60000, output: Reading}
    b: {operator: use, period: 120000, phase: 60000, budget: 40000, deadline: 55000, output: Copy,
        inputs: {x: {from: a, type: Reading, max_age: 100000}}}
"""),
        ("Deployment", """  lanes: {a: in, b: out}
  window_us: 120000
  clock_epoch: 1
  calibration: 1
"""),
        ("Mock", "  operators: {read: {n: tick}, use: {copy: x.n}}"),
        ("Processes", "  processes: {first: [in], second: [out]}\n  pool: {slots: 8, slot_bytes: 64}")
    ]:
        path = root / (kind + ".yaml")
        path.write_text(f"apiVersion: andormu.edge/v1\nkind: {kind}\nname: test\nrevision: 1\nspec:\n{spec}")
        files.append(path)
    original = files[-1].read_text()
    for case in ("worker", "master", "exhausted", "changed", "journal"):
        exercise(root, case)
