"""Separate recovery evidence from timing, with real Linux CPU Mock process losses."""
import json
import os
import signal
import socket
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

bench = Path(__file__).resolve().parents[1] / "benchmarks"
sys.path.insert(0, str(bench))
from recovery_acceptance import fresh, seamless, verdict
from restart_profiles import compare, counts
from stream_takeover import parse, validate_trace


def reject(fn, *args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("accepted invalid evidence")


def sample(role, elapsed):
    return dict(losses=[dict(role=role)], last_signal_to_activation_us=elapsed,
                terminal=dict(state="timing_failed"), summary=dict(timing_pass=False))


for limit in (100000, 1000000):
    plan = dict(restart_limit_us=limit)
    rows = [sample("master", limit), sample("worker", limit-1)]
    score = fresh(plan, rows, 1)
    assert score["recovery_pass"] and score["strict_timing_passed"] == 0
    rows[0] = sample("master", limit+1)
    assert not fresh(plan, rows, 1)["recovery_pass"]
    reject(fresh, plan, rows[::-1], 1)
    reject(fresh, plan, rows, 2)
    rows[0]["terminal"]["state"] = "blocked"
    reject(fresh, plan, rows, 1)
assert verdict(2, 0, 0, 0)["all_injected_passed"] is None
assert not verdict(2, 1, 1, 1)["recovery_pass"]
reject(verdict, 0, 0, 0, 0)
reject(verdict, 1, 0, 1, 1)

with TemporaryDirectory() as tmp:
    root = Path(tmp)
    capture = root / "takeover.jsonl"
    header = dict(rounds=2, max_first_start_us=1000, mode="hot", sha256={})
    first = dict(parse("cut 3000 300 200 120 60 1500 hot 80000 200 350 110 resumed 1000 1000",
                       0, 1000), index=0, exit=0)
    validate_trace(first, "reap_us 90 1100 310", "hot")
    last = dict(result="no_cut", index=1, exit=3, passed=False, failed_version=1)
    totals = dict(counts=dict(no_cut=1, resumed=1), passed=1, checks_pass=False)
    lines = list(map(json.dumps, (header, first, last, totals)))
    capture.write_text("\n".join(lines))
    score = seamless(capture, 2, 3)
    assert score["all_injected_passed"] and not score["recovery_pass"]
    assert score["not_injected"] == score["within_budget"] == 1
    reject(seamless, capture, 2, 0)
    load = dict(cpus=[1, 3], busy=[1])
    reject(seamless, capture, 2, 3, load)
    bound = dict(header, fixed_load=load, device=capture.stat().st_dev, sha256=dict(binary="probe"))
    capture.write_text("\n".join([json.dumps(bound), *lines[1:]]))
    assert seamless(capture, 2, 3, load, bound["sha256"])["within_budget"] == 1
    reject(seamless, capture, 2, 3, dict(load, busy=[]))
    reject(seamless, capture, 2, 3, load, dict(binary="other"))
    capture.write_text("\n".join([json.dumps(dict(bound, device=-1)), *lines[1:]]))
    reject(seamless, capture, 2, 3, load, bound["sha256"])
    capture.write_text("\n".join(lines[:-1]))
    reject(seamless, capture, 2, 3)

    if not hasattr(signal, "pidfd_send_signal"):
        sys.exit(77)

    def write(kind, spec):
        path = root / (kind + ".yaml")
        path.write_text(f"apiVersion: andormu.edge/v1\nkind: {kind}\nname: probe\nrevision: 1\nspec:\n" + spec)
        return path

    dag = write("DAG", """  nodes:
    x: {operator: measure, source: true, period: 100000, budget: 50000, deadline: 90000, output: Count}
    y: {operator: measure, source: true, period: 100000, budget: 50000, deadline: 90000, output: Count}
""")
    dep = write("Deployment", """  clock_epoch: 1
  calibration: 1
  window_us: 100000
  lanes: {x: first, y: second}
""")
    mock = write("Mock", "  operators: {measure: {number: tick}}")
    layout = write("Processes", "  processes: {alpha: [first], beta: [second]}")
    policy = write("Acceptance", "  timing: strict\n  recovery: standard")
    # Preparation may construct a pool and partition the graph. The
    # supervisor has not authorized a single worker at the ready barrier.
    for denial in (b"X", b"GG", None):
        parent, peer = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
        args = [sys.argv[1], "deploy", dag, dep, mock, layout, "--windows", "6", "--service-prepared"]
        with parent, peer, subprocess.Popen(args, stdin=peer, stdout=subprocess.PIPE,
                                             stderr=subprocess.PIPE) as proc:
            peer.close()
            parent.settimeout(5)
            assert parent.recv(2) == b"R"
            assert not Path(f"/proc/{proc.pid}/task/{proc.pid}/children").read_text().strip()
            if denial:
                parent.sendall(denial)
            parent.close()
            out, err = proc.communicate(timeout=5)
            assert proc.returncode == 1 and not out and b"launch not authorized" in err

    for prepared in (False, True):
        dest = root / ("prearmed" if prepared else "run")
        cmd = [sys.executable, "-B", bench / "recovery_acceptance.py", sys.argv[1], dag, dep, mock,
               layout, policy, "--directory", dest, "--windows", "6"]
        if prepared:
            cmd.extend(["--prepare-retry", "--competitors", "0"])
            invalid = subprocess.run([*cmd[:-1], "-1"], capture_output=True, timeout=4)
            assert invalid.returncode == 2 and not dest.exists()
        result = subprocess.run(cmd, capture_output=True, timeout=22)
        assert result.returncode in (0, 3), result.stderr
        manifest, master, worker, summary = map(json.loads, result.stdout.splitlines())
        assert manifest["prepare_retry"] is prepared
        if prepared:
            assert manifest["fixed_load"] == dict(cpus=sorted(os.sched_getaffinity(0)), busy=[])
        else:
            assert "fixed_load" not in manifest
        assert manifest["workers"] == 2 and manifest["windows"] == 6
        assert summary["injected"] == summary["reactivated"] == 2
        assert summary["recovery_pass"] == (result.returncode == 0)
        assert summary["within_budget"] == sum(
            r["last_signal_to_activation_us"] <= 1000000 for r in (master, worker))
        for row, role in ((master, "master"), (worker, "worker")):
            assert row["losses"][0]["role"] == role and len(set(row["sessions"])) == 2
            assert row["summary"]["tasks"] == 12 and row["restarts"] == 1
            delay = row["summary"]["start_delay"]
            assert delay["started"] == 12 and 0 <= delay["p95_us"] == delay["p99_us"] == delay["max_us"]
            assert delay["opening_missed"] == delay["first_window_missed"] == delay["missed_slots"] == 0
            state = dest / f"0-{role}"
            assert (state / "head").is_file()
            if prepared:
                retry = json.loads((state / "006-running.json").read_bytes())
                assert retry["prepared"] and retry["master"] == row["losses"][0]["prepared_master"]
        # Re-score the same complete evidence with a FAST limit. No new
        # injection is needed to exercise the offline consistency checks.
        head = dict(manifest, recovery="fast")
        score = fresh(dict(restart_limit_us=100000), [master, worker], 1)
        total = dict(kind="recovery_summary", recovery="fast", **score)
        batch = [head, master, worker, total]
        report, = compare(map(json.dumps, batch))
        assert report["score"] == score and report["totals"]["started"] == 24
        reject(compare, map(json.dumps, batch[:-1]))
        reject(compare, map(json.dumps, batch + batch))
        reject(compare, map(json.dumps, [head, master, worker, dict(total, within_budget=3)]))
        reject(compare, map(json.dumps, [head, worker, master, total]))
        for bad in (dict(opening_missed=1), dict(started=13), dict(p99_us=-1)):
            reject(counts, dict(worker["summary"], start_delay=dict(delay, **bad)))
        assert subprocess.run(cmd, capture_output=True, timeout=4).returncode == 1

    # The healthy path must retire its unused spare without naming its
    # logs or consuming a restart, even if a strict timing report fails.
    healthy = root / "healthy"
    p = subprocess.run([sys.executable, "-B", bench.parent / "tools/service.py", sys.argv[1],
                        dag, dep, mock, layout, "--windows", "4", "--prepare-retry",
                        "--state", healthy], capture_output=True, timeout=8)
    assert p.returncode in (0, 3) and json.loads(p.stdout)["attempt"] == 0, p.stderr
    assert not list(healthy.glob("master-1.*"))
    assert len(list(healthy.glob("*-running.json"))) == 1
