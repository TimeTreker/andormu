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
        assert row["end_us"] == 100000 * (i+1)
        assert row["tasks"] == (80 if i else 72)
        assert row["session"] == rows[0]["session"] and row["workers"] == rows[0]["workers"]
        assert len(set(row["workers"].values())) == 3
    return summary


p = subprocess.run([*cmd, "--windows", "8"], text=True, capture_output=True, timeout=10)
assert p.returncode in (0, 3), p.stderr
summary = check(p.stdout.splitlines(), p.returncode)
assert summary["windows"] == 8 and not summary["requested_stop"]
# A tighter polling window and prioritized sensor dispatch must keep
# the same time base, task instances and remote requirements.
for deployment, layout in (("deployment", "processes"), ("deployment-window-brief", "processes-low-latency")):
    args = [exe, "stream", cmd[2], app / f"{deployment}.yaml", cmd[4], app / f"{layout}.yaml",
            "--windows", "4", "--audit"]
    p = subprocess.run(args, text=True, capture_output=True, timeout=8)
    lines = p.stdout.splitlines()
    check(lines, p.returncode)
    windows = [json.loads(line) for line in lines[:-1]]
    assert [row["remote_required"] for row in windows] == [71, 79, 79, 79]
    assert [row["end_to_end_tasks"] for row in windows] == [2, 10, 10, 10]

# Moving a source should preserve every planned input and keep one
# persistent process for it across the same rolling activation boundaries.
for name, workers in (("split", 3), ("chassis", 4)):
    p = subprocess.run([*cmd[:-1], app / f"processes-receipt-{name}.yaml", "--windows", "3", "--audit"],
                       text=True, capture_output=True, timeout=10)
    assert p.returncode in (0, 3), p.stderr
    *frames, totals = map(json.loads, p.stdout.splitlines())
    assert totals["tasks"] == 232 and totals["windows"] == len(frames) == 3
    assert [row["begin_us"] for row in frames] == [0, 97000, 197000]
    assert sum(row["remote_required"] for row in frames) == 229
    for row in frames:
        assert row["workers"] == frames[0]["workers"] and len(set(row["workers"].values())) == workers
        assert ("vehicle" in row["workers"]) == (workers == 4)
sampler = Path(__file__).resolve().parents[1] / "benchmarks" / "stream.py"
sample = [sys.executable, sampler, exe, *cmd[2:], "--windows", "4", "--audit"]
for count in (1, 4):
    p = subprocess.run([sys.executable, sampler, exe, *cmd[2:-1], app / "processes-advance.yaml",
                        "--windows", str(count), "--audit"], text=True, capture_output=True, timeout=10)
    assert p.returncode in (0, 3), p.stderr
    *frames, totals = map(json.loads, p.stdout.splitlines())
    assert len(frames) == count and totals["tasks"] == 80*count-8
    assert totals["pool_slots"] == 95
    assert totals["remote_required"] == 79*count-8
    edges = [0, *(100000*i-5000 for i in range(1, count)), 100000*count]
    for i, row in enumerate(frames):
        assert [row["begin_us"], row["end_us"]] == edges[i:i+2]
        assert row["activation_us"] == frames[0]["activation_us"]+edges[i]
    assert [row["tasks"] for row in frames] == ([72] if count==1 else [70, 80, 80, 82])
for limit in ("1", "1000"):
    p = subprocess.run([*sample, "--max-threads", limit], text=True, capture_output=True, timeout=10)
    assert p.returncode in (0, 3), p.stderr
    *frames, totals = [json.loads(line) for line in p.stdout.splitlines()]
    assert len(frames) == 4 and totals["samples"] == 3
    assert (p.returncode == 0) == (totals["timing_pass"] and limit != "1")
    assert totals["exceeded"] == (["Threads"] if limit == "1" else [])
    assert totals["peak"]["Threads"] >= 4 and totals["peak"]["VmRSS"] > 0
    assert totals["end_to_end_tasks"] == 32 and totals["remote_required"] == 308
    assert 0 <= totals["end_to_end_started"] <= 32
    for key in ("started", "remote_absent", "remote_late", "missed_slots", "over_budget", "missing_inputs",
                "end_to_end_started"):
        assert totals[key] == sum(frame[key] for frame in frames)
    for key in ("start_delay_us", "end_to_end_us"):
        assert totals[key] == max((r[key] for r in frames if r[key] is not None), default=None)
    for i, row in enumerate(frames):
        assert row["end_to_end_tasks"] == (10 if i else 2)
        if row["end_to_end_started"]:
            assert row["end_to_end_us"] >= 0
        else:
            assert row["end_to_end_us"] is None
p = subprocess.run([*sample, "--windows", "1", "--max-threads", "1"], capture_output=True, timeout=5)
assert p.returncode == 2 and not p.stdout
for option in ("--max-start-delay-us", "--max-end-to-end-us"):
    p = subprocess.run([*sample, option, "0"], capture_output=True, timeout=5)
    assert p.returncode == 2 and not p.stdout
for limit in (1, 10000000):
    # A latency check requests audits even without an explicit --audit.
    p = subprocess.run([*sample[:-1], "--max-start-delay-us", str(limit),
                        "--max-end-to-end-us", str(limit)], text=True, capture_output=True, timeout=10)
    assert p.returncode in (0, 3), p.stderr
    *frames, totals = map(json.loads, p.stdout.splitlines())
    assert totals["latency_limits"] == {"start_delay_us": limit, "end_to_end_us": limit}
    assert totals["exceeded"] == [k for k in totals["latency_limits"]
                                  if totals[k] is not None and totals[k] > limit]
    assert ("start_delay_us" in totals["incomplete"]) == (totals["started"] < 312)
    assert ("end_to_end_us" in totals["incomplete"]) == (totals["end_to_end_started"] < 32)
    assert (p.returncode == 0) == totals["checks_pass"] == (totals["timing_pass"] and limit > 1)
p = subprocess.run([*cmd, "--service-events"], capture_output=True, timeout=5)
assert p.returncode == 2 and not p.stdout
with TemporaryDirectory() as tmp:
    copy = Path(tmp) / "small.yaml"
    # A graph without an end-to-end contract cannot pass a measurement gate.
    copy.write_text("\n".join(line for line in cmd[2].read_text().splitlines() if "end_to_end_us:" not in line))
    p = subprocess.run([*sample[:3], copy, *sample[4:-1], "--max-end-to-end-us", "10000000"],
                       text=True, capture_output=True, timeout=10)
    assert p.returncode == 3, p.stderr
    totals = json.loads(p.stdout.splitlines()[-1])
    assert totals["end_to_end_us"] is None and totals["incomplete"] == ["end_to_end_us"]
    assert not totals["checks_pass"] and not totals["exceeded"]
    for advance in (-1, 100000, 2**63-1, 20000, 4700):
        # 20000 excludes the first control release. 4700 splits an IMU reservation.
        copy.write_text(cmd[-1].read_text().replace("spec:", f"spec:\n  handoff_advance_us: {advance}"))
        p = subprocess.run([*cmd[:-1], copy, "--windows", "3"], capture_output=True, timeout=5)
        assert p.returncode == 1 and not p.stdout, p.stderr
    for order in ("start_limit", "task_id", "unknown"):
        copy.write_text(cmd[-1].read_text().replace("spec:", f"spec:\n  stream_order: {order}"))
        p = subprocess.run([*cmd[:-1], copy, "--windows", "3"], capture_output=True, text=True, timeout=8)
        if order == "unknown":
            assert p.returncode == 1 and not p.stdout
        else:
            assert check(p.stdout.splitlines(), p.returncode)["windows"] == 3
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
            # No parsed YAML input should be inherited by a live worker.
            inputs = {f.resolve() for f in cmd[2:]}
            for pid in [p.pid, *json.loads(first[-1])["workers"].values()]:
                fds = Path("/proc") / str(pid) / "fd"
                assert not inputs.intersection(f.resolve() for f in fds.iterdir())
            p.send_signal(sig)
            out, _ = p.communicate(timeout=5)
            summary = check(first + out.splitlines(), p.returncode)
            assert summary["requested_stop"] and summary["windows"] >= 3
        finally:
            if p.poll() is None:
                p.kill()

# Recheck raw ABBA evidence. Merge actual starts, never average run percentiles.
sys.dont_write_bytecode = True
sys.path.insert(0, str(sampler.parent))
import stream_pressure as pressure
import stream_handoff as handoff

expected = {}
schedule = b"0 a/0 1 0 5 0 0 0 0 0\n1 b/0 1 0 6 1 0 0 100 100 in a/0 99\n"
pressure.parse(schedule, False, 2, expected, 0, 0, schedule=True)
pressure.parse(schedule.replace(b"100 100", b"80 100"), False, 2, expected, 0, 0, schedule=True)
for old, new in ((b"1 0 5", b"1 0 -1"), (b"1 0 5", b"1 1 5"),
                 (b"100 100", b"100 101"), (b"in a/0", b"in a/1"), (b" 99", b" 98"),
                 (b"100 100", b"101 100"), (b"100 100", b"0 100"), (b"in a/0 99", b"")):
    try:
        pressure.parse(schedule.replace(old, new), False, 2, expected, 0, 0, schedule=True)
    except ValueError:
        pass
    else:
        raise AssertionError("changed or invalid schedule accepted")

# Records may be grouped by domain, not by planned time. One missed
# instance feeds two ports locally in time and another in the next window.
loss = (b"0 a/0 1 0 0 0 0 0 0 0\n"
        b"1 b/0 0 1 -1 2 2 0 100 120 x a/1 115 y a/1 119\n"
        b"1 a/1 0 0 -1 0 0 0 100 100 missed_slot\n"
        b"2 b/1 0 1 -1 2 1 1 200 200 x a/1 199 y a/0 195\n")
result = pressure.parse(loss, False, 3, {}, 3, 0, schedule=True)
assert result["absent_fanout"] == {"a": dict(instances=1, ports=3, prior_window=1,
                                             at_handoff=3, missed_slot=3, missing_input=0)}
for invalid in (loss.replace(b"x a/1 115", b"x a/9 115"),
                loss.replace(b"x a/1 115", b"x b/1 115"),
                loss.replace(b"2 2 0 100", b"2 1 0 100"),
                loss.replace(b"2 1 1 200", b"2 2 0 200")):
    try:
        pressure.parse(invalid, False, 3, {}, 3, 0, schedule=True)
    except ValueError:
        pass
    else:
        raise AssertionError("unexplained remote loss accepted")

with TemporaryDirectory() as tmp:
    root = Path(tmp)
    data = dict(cpus=[0, 1], windows=3, runs=[], audit_schedule=True)
    for load in (0, 1, 2):
        for label in "abba":
            (root / f"{len(data['runs']):02d}-{load}-{label}.txt").write_bytes(loss)
            data["runs"].append(dict(load=load, deployment=label, **result))
    for group in pressure.summarize(root, data):
        stats = group["absent_fanout"]["a"]
        assert (stats["instances"], stats["ports"], stats["prior_window"]) == (2, 6, 2)
    # Opposite ABBA series must agree on every reservation and binding.
    import stream_orders
    with TemporaryDirectory() as other:
        second = Path(other)
        for file in root.glob("*.txt"):
            (second / file.name).write_bytes(file.read_bytes())
        inputs = dict(a_binary="1"*64, b_binary="1"*64, a="2"*64, b="2"*64, dag="3"*64,
                      mock="4"*64, a_processes="5"*64, b_processes="6"*64)
        batch = dict(data, inputs=inputs, windows_b=3, groups=pressure.summarize(root, data))
        (root / "results.json").write_text(json.dumps(batch))
        swapped = dict(inputs, a_processes="6"*64, b_processes="5"*64)
        (second / "results.json").write_text(json.dumps(dict(batch, inputs=swapped)))
        outcomes = stream_orders.compare(root, second)["results"]
        assert len(outcomes) == 6
        for sample in outcomes:
            assert sample["totals"]["missing"] == 8 and sample["totals"]["absent"] == 12
            assert sample["nodes"]["a"]["absent_ports"] == 12
            assert sample["nodes"]["a"]["missed_slot"] == 4
        for change in (dict(inputs=inputs), dict(inputs=dict(swapped, a="7"*64)),
                       dict(cpus=[1, 0]), dict(groups=[]), dict(windows_b=4)):
            (second / "results.json").write_text(json.dumps(dict(dict(batch, inputs=swapped), **change)))
            try:
                stream_orders.compare(root, second)
            except ValueError:
                pass
            else:
                raise AssertionError("changed or misordered schedule series accepted")
    data["runs"][1]["absent_fanout"] = {}
    try:
        pressure.summarize(root, data)
    except ValueError as e:
        assert "changed absent fanout" in str(e)
    else:
        raise AssertionError("tampered producer counts accepted")

# Separate dispatcher and worker misses. The same publication is late at
# three different stages for three ports, and on time at exact equality.
timeline = (b"0 c/0 0 1 -1 2 2 0 0 90 -1 x a/0 85 -1 y a/1 89 -1\n"
            b"0 a/0 0 0 -1 0 0 0 0 0 -1 missed_slot\n"
            b"0 a/1 0 0 -1 0 0 0 0 10 20 missed_slot\n"
            b"0 a/2 1 0 1 0 0 0 0 70 78\n"
            b"1 c/1 0 1 -1 5 1 3 100 120 -1 m c/0 100 -1 "
            b"x a/2 70 81 y a/2 77 81 z a/2 80 81 w a/2 81 81\n")
result = pressure.parse(timeline, False, 2, {}, 3, 0, timeline=True)
assert result["producer_timing"] == {
    "a": dict(dispatcher_miss=1, worker_miss=1, late_start=1, late_finish=1, late_publish=1),
    "c": dict(missing_input=1)}
for old, new in ((b"70 78", b"70 70"), (b"10 20", b"10 9"), (b"70 78", b"70 -1"),
                 (b"20 missed_slot", b"20"), (b"85 -1", b"85 45"), (b"89 -1", b"89 -2"),
                 (b"5 1 3", b"5 1 2"), (b" 81\n", b" 82\n"), (b" 81", b" -1"),
                 (b" 81", b" 75"), (b" 81", b" 9223372036854775808"),
                 (b"missed_slot", b"missed_slot missed_slot"), (b" 78", b" 78 0")):
    try:
        pressure.parse(timeline.replace(old, new), False, 2, {}, 3, 0, timeline=True)
    except ValueError:
        pass
    else:
        raise AssertionError(f"invalid timeline accepted {old} -> {new}")

with TemporaryDirectory() as tmp:
    root = Path(tmp)
    data = dict(cpus=[0, 1], windows=2, runs=[], audit_schedule=True, audit_timeline=True)
    for load in (0, 1, 2):
        for label in "abba":
            (root / f"{len(data['runs']):02d}-{load}-{label}.txt").write_bytes(timeline)
            data["runs"].append(dict(load=load, deployment=label, **result))
    for group in pressure.summarize(root, data):
        assert group["producer_timing"]["a"]["worker_miss"] == 2
    data["runs"][1]["producer_timing"] = {}
    try:
        pressure.summarize(root, data)
    except ValueError as e:
        assert "changed producer timing" in str(e)
    else:
        raise AssertionError("tampered producer timing accepted")

# One producer fans out to ports at every exact stage boundary.
prefix = b"0 a/0 1 0 1 0 0 0 0 0 10\n1 b/0 0 1 -1 7 0 6 100 100 -1"
stages = prefix + b"".join(f" p{i} a/0 {i} 60 20 30 40 50".encode()
                           for i in (9, 10, 20, 30, 40, 50, 60)) + b"\n"
result = pressure.parse(stages, False, 2, {}, 3, 0, stages=True)
assert result["publication_stages"]["a"] == dict(
    published=7, late=6, before_receipt=1, before_check=1, control_check=1, retirement=1,
    notification=1, encoding=1, receipt_us=150, control_overlap_us=50,
    notification_us=50, encoding_us=50)
for check, overlap in ((b"2 15", 25), (b"1 9", 0)):
    parsed = pressure.parse(stages.replace(b"20 30", check), False, 2, {}, 3, 0, stages=True)
    assert parsed["publication_stages"]["a"]["control_overlap_us"] == overlap
for bad in (stages.replace(b"20 30", b"21 30", 1), stages.replace(b"20 30", b"31 30"),
            stages.replace(b"40 50", b"29 50"), stages.replace(b"40 50", b"40 61"),
            stages.replace(b"20 30 40 50", b"2 3 4 5"), stages.replace(b"40 50", b"40")):
    try:
        pressure.parse(bad, False, 2, {}, 3, 0, stages=True)
    except ValueError:
        pass
    else:
        raise AssertionError("invalid publication stages accepted")

absent = (b"0 a/0 0 0 -1 0 0 0 0 0 -1 missed_slot\n"
          b"1 b/0 0 1 -1 1 1 0 100 100 -1 p a/0 50 -1 -1 -1 -1 -1\n")
assert not pressure.parse(absent, False, 2, {}, 3, 0, stages=True)["publication_stages"]
try:
    pressure.parse(absent.replace(b"50 -1 -1", b"50 -1 0"), False, 2, {}, 3, 0, stages=True)
except ValueError as e:
    assert "stages on absent publication" in str(e)
else:
    raise AssertionError("absent producer with stage times accepted")

with TemporaryDirectory() as tmp:
    root = Path(tmp)
    data = dict(cpus=[0, 1], windows=2, runs=[], audit_schedule=True, audit_timeline=True,
                audit_publication=True)
    for load in (0, 1, 2):
        for label in "abba":
            (root / f"{len(data['runs']):02d}-{load}-{label}.txt").write_bytes(stages)
            data["runs"].append(dict(load=load, deployment=label, **result))
    for group in pressure.summarize(root, data):
        assert group["publication_stages"]["a"]["late"] == 12
    data["runs"][1]["publication_stages"] = {}
    for enabled, expected_error in ((False, "require a timeline"), (True, "changed publication stages")):
        data["audit_timeline"] = enabled
        try:
            pressure.summarize(root, data)
        except ValueError as e:
            assert expected_error in str(e)
        else:
            raise AssertionError("inconsistent publication audit accepted")

with TemporaryDirectory() as tmp:
    root = Path(tmp)
    data = dict(cpus=[0, 1], windows=1, runs=[])
    for load in (0, 1, 2):
        for i, label in enumerate("abba"):
            delays = [5]*1000
            if i < 2:
                delays[-3:] = [50, 60, 70]
            raw = "".join(f"0 task/{j} 1 0 {delay} 1 0 0\n" for j, delay in enumerate(delays)).encode()
            path = root / f"{len(data['runs']):02d}-{load}-{label}.txt"
            path.write_bytes(raw)
            result = pressure.parse(raw, True, 1, {}, 0, 0)
            data["runs"].append(dict(load=load, deployment=label, **result))
    groups = pressure.summarize(root, data)
    assert len(groups) == 6
    for group in groups:
        total = group["total"]
        assert (total["p99_us"], total["p999_us"], total["max_us"]) == (5, 50, 70)
        assert total["remote"]["required"] == 2000
    path.write_bytes(raw + b"\n")
    try:
        pressure.summarize(root, data)
    except ValueError as e:
        assert "changed receipts" in str(e)
    else:
        raise AssertionError("tampered ABBA evidence accepted")

queued = stages.replace(b"40 50", b"40 50 11 12 18 1 1")
qresult = pressure.parse(queued, False, 2, {}, 3, 0, receipts=True)
assert qresult["receipt_queue"]["a"] == dict(
    published=7, late=6, late_before_queue=2, late_after_dispatch=4, queued_us=4, dispatch_us=28)
for activity, sample, condition in (("timer", b"10 10 18 1 1", "after_signal"),
                                    ("poll", b"10 11 19 3 1", "before_signal"),
                                    ("control", b"21 -1 30 4 0", "coalesced"),
                                    ("observer", b"10 -1 20 5 1", "unobserved")):
    raw = queued.replace(b"11 12 18 1 1", sample)
    if activity == "control":
        raw = raw.replace(b"a/0 20 60", b"a/0 21 60")
    counts = pressure.parse(raw, False, 2, {}, 3, 0, receipts=True)["receipt_queue"]["a"]
    assert counts["late_" + activity] == counts["late_" + condition] == 1
for bad in (b"9 12 18 1 1", b"11 10 18 1 1", b"11 12 10 1 1", b"11 12 21 1 1",
            b"11 12 18 4 1", b"11 12 18 1 0", b"11 12 18 6 1", b"11 12 18 1 2",
            b"11 51 18 1 1", b"11 12 41 4 1", b"11 12 18 1"):
    try:
        pressure.parse(queued.replace(b"11 12 18 1 1", bad), False, 2, {}, 3, 0, receipts=True)
    except ValueError:
        pass
    else:
        raise AssertionError("invalid receipt sample accepted")
with TemporaryDirectory() as tmp:
    root = Path(tmp)
    data = dict(cpus=[0, 1], windows=2, runs=[], audit_schedule=True, audit_timeline=True,
                audit_publication=True, audit_receipts=True)
    for load in (0, 1, 2):
        for label in "abba":
            (root / f"{len(data['runs']):02d}-{load}-{label}.txt").write_bytes(queued)
            data["runs"].append(dict(load=load, deployment=label, **qresult))
    for group in pressure.summarize(root, data):
        assert group["receipt_queue"]["a"]["late_after_dispatch"] == 8
    import stream_publication
    data.update(groups=pressure.summarize(root, data), inputs={})
    replay = stream_publication.verify(root, data, ["a"])
    assert len(replay["groups"]) == 6
    for item in replay["groups"]:
        # Seven consumer ports, one published sample per run. The most
        # restrictive port determines whether that instance was late.
        assert item["counts"] == dict(bound=2, published=2, late=2)
        for stage, duration in dict(queue=7, receipt=30, notification=10, encoding=10,
                                    publication=50).items():
            assert item["latency"][stage]["p99_us"] == duration
            assert item["latency"][stage]["observed"] == 2
        assert "slow_queue" not in item
    for threshold, counts in ((7, {"timer": 2}), (8, {})):
        detail = stream_publication.verify(root, data, ["a"], queue_threshold_us=threshold)
        for item in detail["groups"]:
            slow = item["slow_queue"]
            assert slow["threshold_us"] == threshold and slow["by_activity"] == counts
            if counts:
                wakes = slow["receipt_wakes"]["timer"]
                assert wakes["before_us"]["observed"] == wakes["after_us"]["observed"] == 2
                assert wakes["before_us"]["max_us"] == 1 and wakes["after_us"]["max_us"] == 6
                assert not wakes["after_us"]["at_least"]
            else:
                assert "receipt_wakes" not in slow
            for stage, duration in dict(claim_to_finish=9, claim_to_publication=59,
                                        planned_to_publication=60, queue_during_control=0,
                                        queue_outside_control=7).items():
                assert item["latency"][stage]["p99_us"] == duration
    # A missing pre-notify reading and a coalesced receipt contribute no
    # durations. A late reading is clipped at acquisition, including ties.
    wakes = stream_publication.receipt_wakes([(1, -1, 9, 1, 0), (1, -1, 9, 1, 1),
                                              (1, 12, 9, 1, 1), (1, 9, 9, 1, 1),
                                              (1, 1, 9, 1, 1)], 8)
    assert wakes["unobserved"] == wakes["coalesced"] == wakes["acquired_before_notify"] == 1
    assert wakes["before_us"]["observed"] == 3 and wakes["before_us"]["at_least"] == 2
    assert wakes["after_us"]["at_least"] == 1 and wakes["after_us"]["p50_us"] == 0
    # Full audits read both stamps after drain. Preserve a worker returning
    # after collection, a tie, a missing live reading and a coalesced peer.
    wakes = stream_publication.receipt_wakes([(1, 2, 9, 1, 1, 2, 12), (1, 2, 9, 1, 1, 2, 9),
                                              (1, -1, 9, 1, 1, 11, 12), (1, 2, 9, 1, 1, 2, 3),
                                              (1, -1, 9, 1, 0, -1, -1)], 6)
    assert wakes["coalesced"] == wakes["recovered"] == wakes["acquired_before_notify"] == 1
    assert wakes["acquired_before_return"] == 2 and wakes["unobserved"] == 0
    assert wakes["signal_us"]["max_us"] == 10 and wakes["during_us"]["max_us"] == 7
    assert wakes["remaining_us"]["at_least"] == 1 and wakes["remaining_us"]["max_us"] == 6
    for row, first in (((10, 14), 1), ((13, 14), 1), ((-1, -1), 1), ((12, 14), 0)):
        try:
            pressure.worker_signal(row, (11, 12 if first else -1, 18, 1, first))
        except ValueError:
            pass
        else:
            raise AssertionError("invalid drained notification accepted")
    for invalid in (True, 0, -1, 1.5):
        try:
            stream_publication.verify(root, data, ["a"], queue_threshold_us=invalid)
        except ValueError:
            pass
        else:
            raise AssertionError("invalid queue threshold accepted")
    for nodes in (["a","a"], ["unknown"], []):
        try:
            stream_publication.verify(root, data, nodes)
        except ValueError:
            pass
        else:
            raise AssertionError("invalid publication query accepted")
    data["runs"][1]["receipt_queue"] = {}
    try:
        pressure.summarize(root, data)
    except ValueError as e:
        assert "changed receipt queue" in str(e)
    else:
        raise AssertionError("tampered receipt queue accepted")
    # A control enqueue can occur during the check or after it has
    # returned but before the dispatcher gets its lock back.
    for posted, overlap in ((21, 9), (30, 0), (32, 0)):
        control = queued.replace(b"11 12 18 1 1", f"{posted} -1 36 4 0".encode())
        for i, run in enumerate(data["runs"]):
            (root / f"{i:02d}-{run['load']}-{run['deployment']}.txt").write_bytes(control)
            run.update(pressure.parse(control, False, 2, {}, 3, 0, receipts=True))
        data["groups"] = pressure.summarize(root, data)
        for group in stream_publication.verify(root, data, ["a"], queue_threshold_us=4)["groups"]:
            assert group["slow_queue"]["by_activity"] == {"control": 2}
            assert group["latency"]["queue_during_control"]["p99_us"] == overlap
            assert group["latency"]["queue_outside_control"]["p99_us"] == 36 - posted - overlap

    data["audit_locks"] = True
    locked = control.replace(b"36 4 0", b"36 4 0 7 31 1010 1 0")
    for i, run in enumerate(data["runs"]):
        (root / f"{i:02d}-{run['load']}-{run['deployment']}.txt").write_bytes(locked)
        run.update(pressure.parse(locked, False, 2, {}, 3, 0, locks=True))
    data["groups"] = pressure.summarize(root, data)
    for group in stream_publication.verify(root, data, ["a"], queue_threshold_us=4)["groups"]:
        segments = group["slow_queue"]["control_segments"]
        assert segments["relock"]["at_least"] == 2
        assert sum(item["max_us"] for item in segments.values()) == 4
        assert group["slow_queue"]["relock"] == dict(slow=2, measured=2, voluntary=2,
                                                     involuntary=0, cpu_ns=2020, elapsed_us=10)
        for stage, duration in dict(claim_to_post=6, worker_post=3, control_relock=5,
                                    queue_during_relock=4).items():
            assert group["latency"][stage]["p99_us"] == duration
    # One posting precedes the control callback. The four clipped
    # intervals partition the queue only, even with multiple consumers.
    early = locked.replace(b"32 -1 36 4 0", b"16 -1 36 4 0")
    for i, run in enumerate(data["runs"]):
        (root / f"{i:02d}-{run['load']}-{run['deployment']}.txt").write_bytes(early)
        run.update(pressure.parse(early, False, 2, {}, 3, 0, locks=True))
    data["groups"] = pressure.summarize(root, data)
    for group in stream_publication.verify(root, data, ["a"], queue_threshold_us=4)["groups"]:
        segments = group["slow_queue"]["control_segments"]
        for phase, duration in dict(before_check=4, check=10, after_check=1, relock=5).items():
            assert segments[phase]["observed"] == 2
            assert segments[phase]["max_us"] == duration
            assert segments[phase]["at_least"] == (2 if duration >= 4 else 0)
    for bad in (b"0 31 1010 1 0", b"11 31 1010 1 0", b"7 29 1010 1 0", b"7 37 1010 1 0",
                b"7 31 6000 1 0", b"7 31 -1 1 0", b"7 31 1010 2147483648 0", b"8 31 1010 1 0"):
        try:
            pressure.parse(locked.replace(b"7 31 1010 1 0", bad, 1), False, 2, {}, 3, 0, locks=True)
        except ValueError:
            pass
        else:
            raise AssertionError("invalid or inconsistent receipt lock interval")
    pressure.parse(locked.replace(b"1010 1 0", b"-1 -1 -1"), False, 2, {}, 3, 0, locks=True)
    # Reuse the relock time for observer enqueues, including enqueues
    # while trying to reacquire. Legacy observers did not record a return.
    for returned, before, after in ((-1, None, None), (9, 0, 7), (14, 3, 4), (18, 7, 0)):
        observer = queued.replace(b"11 12 18 1 1", f"11 12 18 5 1 7 {returned} -1 -1 -1".encode())
        for i, run in enumerate(data["runs"]):
            (root / f"{i:02d}-{run['load']}-{run['deployment']}.txt").write_bytes(observer)
            run.update(pressure.parse(observer, False, 2, {}, 3, 0, locks=True))
        data["groups"] = pressure.summarize(root, data)
        for group in stream_publication.verify(root, data, ["a"], queue_threshold_us=4)["groups"]:
            for field, expected in (("queue_during_observer", before), ("queue_after_observer", after)):
                assert group["latency"].get(field, {}).get("p99_us") == expected
            assert "control_relock" not in group["latency"]
    for bad in (b"19 -1 -1 -1", b"-2 -1 -1 -1", b"18 0 0 0"):
        try:
            pressure.parse(observer.replace(b"18 -1 -1 -1", bad), False, 2, {}, 3, 0, locks=True)
        except ValueError:
            pass
        else:
            raise AssertionError("invalid observer return accepted")

empty_queue = absent.rstrip() + b" -1 -1 -1 -1 -1\n"
absent_samples = {}
assert not pressure.parse(empty_queue, False, 2, {}, 3, 0, receipts=True,
                          publications=absent_samples)["receipt_queue"]
assert len(absent_samples) == 1 and next(iter(absent_samples.values()))["published"] == -1
for raw, reason in ((empty_queue.rstrip()[:-2] + b"0\n", "queue on absent publication"),
                    (queued.replace(b"11 12 18", b"11 12 17", 1), "conflicting receipt queue")):
    try:
        pressure.parse(raw, False, 2, {}, 3, 0, receipts=True)
    except ValueError as e:
        assert reason in str(e)
    else:
        raise AssertionError("conflicting receipt sample accepted")

# The retained subset can be checked without retaining every on-time port.
import stream_late
batch = dict(audit_receipts=True, cpus=[0, 1], runs=[])
observations = []
for load in (0, 1, 2):
    for label in "abba":
        for i in (9, 10, 20, 30, 40, 50):
            observations.append(dict(batch="case", run_index=len(batch["runs"]), side=label,
                                     load=load, producer="a/0", consumer="b/0", port=f"p{i}",
                                     latest_us=i, finished_us=10, published_us=60, checking_us=20,
                                     checked_us=30, retired_us=40, encoding_us=50, queued_us=11,
                                     notifying_us=12, acquired_us=18, activity=1, first=1))
        batch["runs"].append(dict(load=load, deployment=label, **qresult))
assert stream_late.verify({"case": batch}, observations)["case"]["late"] == 72
for change in (dict(consumer="a/0"), dict(batch="other"), dict(run_index=-1), dict(side="b"), dict(load=1),
               dict(queued_us=9), dict(port="p10"), dict(acquired_us=19), dict(checked_us=31),
               dict(published_us=61), dict(first=True), dict(latest_us=60)):
    try:
        stream_late.verify({"case": batch}, [dict(observations[0], **change), *observations[1:]])
    except ValueError:
        pass
    else:
        raise AssertionError("corrupt retained port accepted")
for bad in (observations[1:], observations + observations[:1]):
    try:
        stream_late.verify({"case": batch}, bad)
    except ValueError:
        pass
    else:
        raise AssertionError("wrong port count accepted")
for bad in (dict(batch, audit_receipts=False), dict(batch, runs=batch["runs"][:-1])):
    try:
        stream_late.verify({"case": bad}, observations)
    except ValueError:
        pass
    else:
        raise AssertionError("incomplete audit accepted")

# Invalid queue data must not partially update a pooled comparison.
unchanged = {}
try:
    pressure.parse(queued.replace(b"11 12 18", b"11 12 9"), False, 2, unchanged, 3, 0,
                   pooled={}, receipts=True)
except ValueError as e:
    assert "invalid receipt queue" in str(e) and not unchanged
else:
    raise AssertionError("bad queue updated aggregate")

# A worker loses the first reservation. The same uncommitted version
# reaches a remote consumer, then a local consumer in the next window.
chain = (b"0 a/0 0 0 -1 0 0 0 0 0 3 0 missed_slot\n"
         b"0 b/0 0 1 -1 1 1 0 0 10 -1 0 sensor sensor a/0 9" + b" -1"*10 +
         b"\n1 c/0 0 1 -1 0 0 0 20 20 -1 1 pose b/0 pose\n")
# The last timer return includes reacquiring the mutex. A late
# activation without a timer has a distinct, explicit representation.
def opening_rows(rows, samples):
    traced = []
    assert len(rows.splitlines()) == len(samples)
    for row, sample in zip(rows.splitlines(), samples):
        fields = row.split()
        traced.append(b" ".join(fields[:11] + [sample] + fields[11:]))
    return b"\n".join(traced)


samples = [b"1 -15 -5 -2 0 3", b"2 1 - - 2 3", b"2 -1 0 1 2 3"]
traced = opening_rows(chain, samples)
reference = {}
info = pressure.parse(traced, False, 2, reference, 3, 0, openings=True)
assert info["openings"][0]["misses"] == {"a/0": "worker_miss"}
assert info["openings"][1]["timer_us"] is None and info["openings"][2]["window"] == 1
# Ready can overlap another domain's registration. No Activate may
# precede the last Ready, even when one receiver gets CPU time much later.
initial_transition = (b"@activation 0 0 - -50 -49 -48 -47 6 7 2"
                      b" 1 -49 -46 -43 -42 -41 -40 -33 -26 -25 -15 4 5"
                      b" 2 -48 -45 -44 -43 -41 -38 -28 -24 -20 1 4 6\n")
next_transition = (b"@activation 1 20 8 9 10 11 12 26 27 2"
                   b" 1 9 10 12 12 14 15 16 16 18 18 24 25"
                   b" 2 10 11 13 13 14 15 16 17 19 19 25 26\n")
recorded = initial_transition + next_transition + traced
parsed_transitions = pressure.parse(recorded, False, 2, {}, 3, 0, activation=True)
assert parsed_transitions["openings"] == info["openings"]
first_window, shifted_window = parsed_transitions["transitions"]
assert first_window["previous_retired_us"] is None
assert shifted_window["previous_retired_us"] == 8
assert shifted_window["domains"][1]["activate_received_us"] == 19
# The Master can observe Register while the sending dispatcher is
# preempted. The following wait can begin before Stopped is observed.
def with_workers(prefix, suffix):
    return prefix.rstrip()+b" workers "+suffix+b"\n"


cold_workers = with_workers(initial_transition,
                            b"1 - -51 -50 -48 -44 -42 -1 -1 -1 2 - -49 -49 -47 -44 -43 -1 -1 -1")
hot_workers = with_workers(next_transition, b"1 4 4 9 10 13 14 300 0 1 2 5 10 10 11 12 12 -1 -1 -1")
extended = cold_workers + hot_workers + traced
worker_rows = pressure.parse(extended, False, 2, {}, 3, 0, activation=True)["transitions"]
assert worker_rows[0]["domains"][0]["preparation"]["previous_served_us"] is None
assert worker_rows[1]["domains"][0]["preparation"]["activity"]["involuntary"] == 1
assert worker_rows[1]["domains"][1]["preparation"]["activity"] is None


def check_prepare_order():
    cold = pressure.activation_row(cold_workers.decode(), None)
    hot = hot_workers.decode().strip()
    tied = hot.replace("2 5 10 10 11", "2 5 10 9 11")
    assert pressure.activation_row(tied+" prepare_order 2 1", cold)["prepare_order"] == [2, 1]
    assert pressure.activation_row(hot+" prepare_order 1 2", cold)["prepare_order"] == [1, 2]
    for line, prior in [(hot+" prepare_order "+order, cold)
                        for order in ("", "2", "1 1", "0 1", "2 1", "1 2 3")] + [
            (cold_workers.decode().strip()+" prepare_order 2 1", None),
            (hot, dict(cold, window=1, prepare_order=[1, 2]))]:
        try:
            pressure.activation_row(line, prior)
        except ValueError:
            pass
        else:
            raise AssertionError("invalid Prepare order accepted")


check_prepare_order()


def check_dispatch_path():
    import stream_activation
    opening = dict(window=1, domain=2, accepted_us=-10, opened_us=2)
    command = dict(window=1, domain=2, rank=0, checking_us=24, checked_us=25, decision_us=25,
                   dispatched_us=26, claimed_us=28, start_limit_us=28,
                   wait=dict(kind="timeout", begin_us=5, until_us=18, returned_us=22))
    for threshold, stage in [(2, "wait_return"), (4, "checking"), (5, "checked"),
                             (6, "dispatched"), (8, "claimed"), (9, None)]:
        path = stream_activation.dispatch_path(opening, 20, True, command, threshold)
        assert path["crossing"] == stage and path["missed"]
        assert sum(path["intervals_us"].values()) == 38 and path["start_limit_us"] == 28
    denied = dict(command, dispatched_us=-1, claimed_us=-1, wait=None)
    path = stream_activation.dispatch_path(dict(opening, accepted_us=22, opened_us=23), 20, True, denied, 2)
    assert path["crossing"] == "activation" and "claimed" not in path["margin_us"]
    for bad in (dict(opening, window=2), dict(opening, opened_us=6)):
        try:
            stream_activation.dispatch_path(bad, 20, True, command, 5)
        except ValueError:
            pass
        else:
            raise AssertionError("inconsistent dispatch accepted")


check_dispatch_path()

# The sender may return before or after the Master observes Stopped.
cold_send = (cold_workers.rstrip()+b" sends 1 2 3 4 -47 -43 2 3 3500 0 1"
             b" 2 -1 7 4 -46 -44 -1 -1 -1 -1 -1\n")
hot_send = (hot_workers.rstrip()+b" sends 1 3 1 24 10 13 3 3 1100 0 1 4 4 2 3 150 0 0 4 4 3 3 100 0 0"
            b" 2 9 4 25 11 12 8 9 350 1 0 4 5 7 7 820 1 0 5 5 7 7 0 0 0\n")
sent = cold_send+hot_send+traced
sent_windows = pressure.parse(sent, False, 2, {}, 3, 0, activation=True)["transitions"]
assert sent_windows[0]["domains"][1]["sends"]["registration"]["activity"] is None
assert sent_windows[1]["domains"][0]["sends"]["previous_close"]["activity"]["cpu_ns"] == 100
for bad in (cold_send+hot_workers+traced, cold_workers+hot_send+traced,
            sent.replace(b"sends 1 2", b"sends 2 2"), sent.replace(b"1 2 3 4 -47", b"1 2 3 5 -47"),
            sent.replace(b"1 3 1 24", b"1 3 1 26"), sent.replace(b"3 3 1100", b"3 -2 1100"),
            sent.replace(b"10 13 3 3", b"10 12 3 3"), sent.replace(b"4 5 7 7", b"4 6 7 7"),
            sent.replace(b"5 5 7 7", b"4 5 7 7"), sent.replace(b"3500 0 1", b"5000 0 1"),
            sent.replace(b"150 0 0", b"150 0"), sent.replace(b"820 1 0", b"820 -1 0")):
    try:
        pressure.parse(bad, False, 2, {}, 3, 0, activation=True)
    except ValueError:
        pass
    else:
        raise AssertionError("invalid send evidence accepted")
# The first two registrations arrive in opposite batches. Later a
# single poll observes both Ready messages, processed in domain order.
def reception(batch, begin, end, at, done):
    return (f" {batch} 0 {at} {begin} {end} 2 2 90 0 0 {end} {done} 2 3 130 0 1").encode()

cold_rx = (cold_send.rstrip()+b" receptions 1"+reception(2, -43, -43, -43, -43)+
           reception(3, -42, -35, -34, -33)+b" 2"+reception(1, -47, -45, -44, -44)+
           reception(4, -32, -30, -29, -28)+b"\n")
hot_rx = (hot_send.rstrip()+b" receptions 1"+reception(1, 12, 12, 12, 12)+
          reception(3, 14, 15, 15, 16)+b" 2"+reception(2, 12, 12, 13, 13)+
          reception(3, 14, 15, 16, 16)+b"\n")
rx_record = cold_rx+hot_rx+traced
rx_windows = pressure.parse(rx_record, False, 2, {}, 3, 0, activation=True)["transitions"]
for bad in (cold_rx+hot_send+traced, cold_send+hot_rx+traced,
            rx_record.replace(b"receptions 1", b"receptions 2"),
            rx_record.replace(b"1 0 -44 -47", b"1 0 -44 -48"),
            rx_record.replace(b"3 0 16 14 15", b"3 0 16 13 15"),
            rx_record.replace(b"3 0 16 14", b"3 0 15 14"),
            rx_record.replace(b"3 0 16 14", b"2 0 16 14"),
            rx_record.replace(b"3 0 16 14", b"3 2 16 14"),
            rx_record.replace(b"2 0 13 12", b"2 0 13 11"),
            rx_record.replace(b"2 2 90", b"2 2 2000"),
            rx_record.replace(b"130 0 1\n", b"130 0\n")):
    try:
        pressure.parse(bad, False, 2, {}, 3, 0, activation=True)
    except ValueError:
        pass
    else:
        raise AssertionError("invalid Master batch accepted")

queue_cold = cold_rx.replace(b" receptions", b" master_queue 1 45 -1 2 123 99 receptions")
queue_hot = hot_rx.replace(b" receptions", b" master_queue 1 -1 110 2 0 110 receptions")
queue_raw = queue_cold+queue_hot+traced
queue_rows = pressure.parse(queue_raw, False, 2, {}, 3, 0, activation=True)["transitions"]
queue_points = [d["receptions"] for d in queue_rows[1]["domains"]]
assert queue_points[0]["register"]["wait"]["queue_ns"] is None
assert queue_points[1]["register"]["wait"]["queue_ns"] == 0
assert all(p["ready"]["wait"]["queue_ns"] == 110 for p in queue_points)
for bad in (queue_cold+hot_rx+traced, cold_rx+queue_hot+traced,
            queue_raw.replace(b"2 0 110 receptions", b"2 0 111 receptions"),
            queue_raw.replace(b"1 -1 110", b"1 -2 110"),
            queue_raw.replace(b"1 -1 110", b"1 9223372036854775808 110"),
            queue_raw.replace(b"1 -1 110", b"2 -1 110"),
            queue_raw.replace(b"1 -1 110", b"1 110")):
    try:
        pressure.parse(bad, False, 2, {}, 3, 0, activation=True)
    except ValueError:
        pass
    else:
        raise AssertionError("invalid Master queue evidence accepted")

worker_cold = queue_cold.replace(b" receptions",
    b" worker_queue 1 120 100 -43 -41 2 2 100 1 0 2 -1 0 -44 -41 7 7 900 0 1 receptions")
worker_hot = queue_hot.replace(b" receptions",
    b" worker_queue 1 900 0 13 15 3 4 500 0 1 2 -1 -1 12 14 -1 -1 -1 -1 -1 receptions")
with_queue = worker_cold+worker_hot+traced
dispatcher_rows = pressure.parse(with_queue, False, 2, {}, 3, 0, activation=True)["transitions"]
assert dispatcher_rows[1]["domains"][0]["sends"]["registration"]["queue_ns"] == 900
assert dispatcher_rows[1]["domains"][0]["sends"]["load"]["queue_ns"] == 0
assert dispatcher_rows[1]["domains"][1]["sends"]["load"]["queue_ns"] is None
worker_only = with_queue.replace(b" master_queue 1 45 -1 2 123 99", b"").replace(
    b" master_queue 1 -1 110 2 0 110", b"")
assert pressure.parse(worker_only, False, 2, {}, 3, 0, activation=True)["transitions"][0][
    "domains"][0]["sends"]["load"]["queue_ns"] == 100
for bad in (queue_cold+worker_hot+traced, worker_cold+queue_hot+traced,
            with_queue.replace(b"1 900 0", b"1 -2 0"), with_queue.replace(b"1 900 0", b"2 900 0"),
            with_queue.replace(b"1 900 0", b"1 900 9223372036854775808"),
            with_queue.replace(b"1 900 0", b"1 900"), with_queue.replace(b"13 15 3 4", b"12 15 3 4"),
            with_queue.replace(b"13 15 3 4", b"13 16 3 4"), with_queue.replace(b"13 15 3 4", b"13 13 3 4"),
            with_queue.replace(b"12 14 -1 -1 -1", b"13 14 -1 -1 -1")):
    try:
        pressure.parse(bad, False, 2, {}, 3, 0, activation=True)
    except ValueError:
        pass
    else:
        raise AssertionError("invalid worker queue evidence accepted")

# Both Ready sends can return after the Master has already accepted them.
def with_ready_work(raw, row):
    fields = ["ready_work"]
    for d in row["domains"]:
        start = d["sends"]["load"]["end_us"]
        send = d["ready_sent_us"]
        end = d["activate_received_us"]
        fields.extend([d["domain"], -1, 500, start, start, start, send, end, end,
                       start, send, 1, 1, 0, 0, 0, send, end, 1, 2, 0, 0, 1])
    return raw.replace(b" receptions", (" "+" ".join(map(str, fields))+" receptions").encode())


work_cold = with_ready_work(worker_cold, dispatcher_rows[0])
work_hot = with_ready_work(worker_hot, dispatcher_rows[1])
work_log = work_cold+work_hot+traced
work_windows = pressure.parse(work_log, False, 2, {}, 3, 0, activation=True)["transitions"]
work = work_windows[1]["domains"][1]
assert work["sends"]["ready"]["queue_ns"] == 500 and work["sends"]["setup"]["queue_ns"] is None
assert work["preparation"]["ready_returned_us"] == 19 > work["ready_received_us"]
for bad in (worker_cold+work_hot+traced, work_cold+worker_hot+traced,
            work_log.replace(b"ready_work 1", b"ready_work 2"),
            work_log.replace(b"ready_work 1 -1", b"ready_work 1 -2"),
            work_log.replace(b"ready_work 1 -1 500", b"ready_work 1 -1 9223372036854775808"),
            work_log.replace(b"500 14 14 14 15", b"500 14 15 14 15"),
            work_log.replace(b"500 14 14 14 15", b"500 13 14 14 15"),
            work_log.replace(b"15 19 19 14 15", b"15 14 19 14 15"),
            work_log.replace(b"15 19 19 14 15", b"15 19 20 14 15"),
            work_log.replace(b"15 19 19 14 15", b"15 19 18 14 15"),
            work_log.replace(b"500 14 14 14 15", b"500 14 14 15")):
    assert bad != work_log
    try:
        pressure.parse(bad, False, 2, {}, 3, 0, activation=True)
    except ValueError:
        pass
    else:
        raise AssertionError("invalid Ready work accepted")

def with_activate_wait(raw, row):
    fields = ["activate_wait"]
    for d in row["domains"]:
        at = d["activate_received_us"]
        fields.extend([d["domain"], row["window"], 0, at, -1, 300,
                       at, at, 1, 1, 0, 0, 0, at, at, 2, 2, 0, 0, 1])
    return raw.replace(b" receptions", (" "+" ".join(map(str, fields))+" receptions").encode())


wait_cold = with_activate_wait(work_cold, work_windows[0])
wait_hot = with_activate_wait(work_hot, work_windows[1])
wait_log = wait_cold+wait_hot+traced
wait_windows = pressure.parse(wait_log, False, 2, {}, 3, 0, activation=True)["transitions"]
poll_cold = wait_cold.replace(b" receptions", b" load_poll 1 0 - - 2 0 - - receptions")
poll_hot = wait_hot.replace(b" receptions", b" load_poll 1 4 - 14 2 3 12 14 receptions")
load_log = poll_cold + poll_hot + traced
load_windows = pressure.parse(load_log, False, 2, {}, 3, 0, activation=True)["transitions"]
assert load_windows[1]["domains"][0]["load_poll"] == dict(budget_us=4, first_us=None, fallback_us=14)
assert load_windows[1]["domains"][1]["load_poll"] == dict(budget_us=3, first_us=12, fallback_us=14)
for invalid in (wait_cold+poll_hot+traced, poll_cold+wait_hot+traced,
                load_log.replace(b"load_poll 1 0 - -", b"load_poll 1 1 - -"),
                load_log.replace(b"load_poll 1 4", b"load_poll 2 4"),
                load_log.replace(b"load_poll 1 4", b"load_poll 1 0"),
                load_log.replace(b"load_poll 1 4 - 14", b"load_poll 1 4 14 -"),
                load_log.replace(b"2 3 12 14 receptions", b"2 3 11 14 receptions"),
                load_log.replace(b"2 3 12 14 receptions", b"2 3 12 13 receptions"),
                load_log.replace(b"2 3 12 14 receptions", b"2 3 12 15 receptions"),
                load_log.replace(b"2 3 12 14 receptions", b"2 3 - - receptions"),
                load_log.replace(b"2 3 12 14 receptions", b"2 3 12 receptions")):
    assert invalid != load_log
    try:
        pressure.parse(invalid, False, 2, {}, 3, 0, activation=True)
    except ValueError:
        pass
    else:
        raise AssertionError("invalid Load polling evidence accepted")
try:
    pressure.load_poll_trace("1 5 14 - 2 3 12 14".split(), wait_windows[1], load_windows[1])
except ValueError:
    pass
else:
    raise AssertionError("changed Load budget accepted")

aw = wait_windows[1]["domains"][0]["activation"]
assert aw["staged"] == 1 and aw["unused"] == 0 and aw["returned_us"] == 18
assert aw["wait"]["queue_ns"] == 300 and aw["notification"]["queue_ns"] is None
for bad in (work_cold+wait_hot+traced, wait_cold+work_hot+traced,
            wait_log.replace(b"activate_wait 1 0 0", b"activate_wait 1 1 0"),
            wait_log.replace(b"activate_wait 1 1 0", b"activate_wait 1 1 2"),
            wait_log.replace(b"activate_wait 1 1 0", b"activate_wait 1 17 0"),
            wait_log.replace(b"activate_wait 1 1 0", b"activate_wait 2 1 0"),
            wait_log.replace(b"18 -1 300", b"18 -1 9223372036854775808"),
            wait_log.replace(b"18 -1 300", b"18 -2 300"),
            wait_log.replace(b"18 -1 300", b"17 -1 300"),
            wait_log.replace(b"18 -1 300", b"19 -1 300"),
            wait_log.replace(b"300 18 18", b"300 17 18"),
            wait_log.replace(b"300 18 18", b"300 18 19"),
            wait_log.replace(b"300 18 18", b"300 18")):
    assert bad != wait_log
    try:
        pressure.parse(bad, False, 2, {}, 3, 0, activation=True)
    except ValueError:
        pass
    else:
        raise AssertionError("invalid Activate wait accepted")

# A shared nonblocking poll can receive two Ready messages in one attempt.
hot_poll = hot_rx.replace(b" receptions", b" ready_poll 213 1 2 receptions")
hot_poll = hot_poll.replace(b" 3 0 15 14", b" 3 1 15 14").replace(b" 3 0 16 14", b" 3 1 16 14")
ready_record = cold_rx+hot_poll+traced
poll_info = pressure.parse(ready_record, False, 2, {}, 3, 0, activation=True)["transitions"][1]["ready_poll"]
assert poll_info == dict(budget_us=200, attempts=1, received=2)
register_rx = hot_poll.replace(b" ready_poll", b" register_poll 12 112 3 2 ready_poll")
register_rx = register_rx.replace(b" 1 0 12 12", b" 1 1 12 12").replace(b" 2 0 13 12", b" 2 1 13 12")
both = cold_rx+register_rx+traced
both_window = pressure.parse(both, False, 2, {}, 3, 0, activation=True)["transitions"][1]
assert both_window["register_poll"] == dict(start_us=12, budget_us=100, attempts=3, received=2)
assert both_window["ready_poll"] == poll_info
first_rx = hot_poll.replace(b" ready_poll", b" register_poll 12 112 1 1 first ready_poll")
first_rx = first_rx.replace(b" 2 0 13 12", b" 2 1 13 12")
first_log = cold_rx+first_rx+traced
first_reg = pressure.parse(first_log, False, 2, {}, 3, 0, activation=True)["transitions"][1]
assert first_reg["register_poll"] == dict(start_us=12, budget_us=100, attempts=1, received=1, after_first=True)
assert first_reg["ready_poll"] == poll_info
for invalid in (first_log.replace(b"12 112 1 1 first", b"13 113 1 1 first"),
                first_log.replace(b"1 1 first", b"1 1 bogus"),
                first_log.replace(b"1 1 first", b"1 2 first"),
                both.replace(b"3 2 ready_poll", b"3 2 first ready_poll")):
    try:
        pressure.parse(invalid, False, 2, {}, 3, 0, activation=True)
    except ValueError:
        pass
    else:
        raise AssertionError("invalid first Register trace accepted")
single_reg = dict(first_reg, domains=first_reg["domains"][:1])
pressure.register_poll_trace([12, 112, 0, 0, "first"], single_reg, first_window, 1)
for fields, previous in (([12, 112, 1, 0, "first"], first_window), ([12, 112, 0, 0, "first"], both_window)):
    try:
        pressure.register_poll_trace(fields, single_reg, previous, 1)
    except ValueError:
        pass
    else:
        raise AssertionError("unexpected single-batch Register polling")
# In the last Register batch a fast peer can also reach Ready. Its
# nonblocking Ready belongs to neither phase's count of target messages.
mixed = dict(both_window)
mixed["domains"] = [dict(d, receptions=dict(d["receptions"])) for d in both_window["domains"]]
mixed["domains"][0]["receptions"]["ready"] = dict(
    mixed["domains"][1]["receptions"]["register"])
mixed["domains"][0].update(ready_received_us=12, load_received_us=12, ready_sent_us=12)
pressure.register_poll_trace([12, 112, 2, 2], mixed, first_window, 2)
pressure.ready_poll_trace([213, 1, 1], mixed, first_window, 2)
assert mixed["ready_poll"]["received"] == 1
for bad in (both.replace(b" register_poll 12 112 3 2", b""),
            both.replace(b"12 112 3 2", b"12 112 1 2"), both.replace(b"12 112 3 2", b"12 112 3 1"),
            both.replace(b"12 112 3 2", b"11 112 3 2"), both.replace(b"12 112 3 2", b"13 112 3 2"),
            both.replace(b"12 112 3 2", b"12 1013 3 2"), both.replace(b"12 112 3 2", b"12 12 3 2"),
            cold_rx+hot_rx.replace(b" receptions", b" register_poll 12 112 0 0 receptions")+traced,
            cold_rx.replace(b" receptions", b" register_poll -47 -46 0 0 receptions")+hot_rx+traced):
    try:
        pressure.parse(bad, False, 2, {}, 3, 0, activation=True)
    except ValueError:
        pass
    else:
        raise AssertionError("invalid Register poll accepted")
expired = cold_rx+hot_rx.replace(b" receptions", b" ready_poll 14 0 0 receptions")+traced
assert pressure.parse(expired, False, 2, {}, 3, 0, activation=True)["transitions"][1]["ready_poll"]["budget_us"] == 1
for bad in (queue_cold+hot_poll.replace(b" receptions", b" master_queue 1 45 0 2 123 0 receptions")+traced,
            ready_record.replace(b" ready_poll 213 1 2", b""),
            ready_record.replace(b"213 1 2", b"213 0 2"), ready_record.replace(b"213 1 2", b"213 1 1"),
            ready_record.replace(b"213 1 2", b"13 1 2"), ready_record.replace(b"213 1 2", b"1014 1 2"),
            ready_record.replace(b"2 0 13 12", b"2 1 13 12"),
            ready_record.replace(b"3 1 15 14", b"3 0 15 14"),
            expired.replace(b"14 0 0 receptions", b"15 0 0 receptions"),
            cold_rx.replace(b" receptions", b" ready_poll 20 1 0 receptions")+hot_poll+traced):
    try:
        pressure.parse(bad, False, 2, {}, 3, 0, activation=True)
    except ValueError:
        pass
    else:
        raise AssertionError("invalid Ready poll accepted")
loaded_rx = ready_record.replace(b"213 1 2 receptions", b"213 1 2 loaded 14 receptions")
gated = pressure.parse(loaded_rx, False, 2, {}, 3, 0, activation=True)["transitions"][1]
assert gated["ready_poll"]["first_attempt_us"] == max(d["load_received_us"] for d in gated["domains"])
slept = cold_rx+hot_rx.replace(b" receptions", b" ready_poll 213 0 0 loaded - receptions")+traced
assert pressure.parse(slept, False, 2, {}, 3, 0, activation=True)["transitions"][1]["ready_poll"]["first_attempt_us"] is None
for bad in (loaded_rx.replace(b"loaded 14", b"loaded 13"), loaded_rx.replace(b"loaded 14", b"loaded 15"),
            loaded_rx.replace(b"loaded 14", b"loaded -"), loaded_rx.replace(b"loaded 14", b"partial 14"),
            loaded_rx.replace(b"213 1 2 loaded", b"14 1 2 loaded"), slept.replace(b"loaded -", b"loaded 14")):
    try:
        pressure.parse(bad, False, 2, {}, 3, 0, activation=True)
    except ValueError:
        pass
    else:
        raise AssertionError("invalid Load observation accepted")
last_drain = cold_workers.replace(b"-20 1 4 6", b"-20 1 5 6")
polled = last_drain.rstrip()+b" stop_poll 2 55 4 1\n"+hot_workers+traced
stop = pressure.parse(polled, False, 2, {}, 3, 0, activation=True)["transitions"][0]["stop_poll"]
assert stop == dict(domain=2, budget_us=50, attempts=4, received=True)
expired_poll = polled.replace(b"55 4 1", b"55 0 0")
assert not pressure.parse(expired_poll, False, 2, {}, 3, 0, activation=True)["transitions"][0]["stop_poll"]["received"]
for invalid in (polled.replace(b"2 55 4 1", b"2 55 0 1"), polled.replace(b"2 55 4 1", b"1 55 4 1"),
                polled.replace(b"2 55 4 1", b"2 1006 4 1"), polled.replace(b"2 55 4 1", b"2 5 4 1"),
                polled.replace(b"2 55 4 1", b"2 55 -1 0"), polled.replace(b"2 55 4 1", b"2 55 1"),
                polled.replace(b"-20 1 5 6", b"-20 1 4 6"), cold_workers+hot_workers.rstrip()+
                b" stop_poll 2 75 1 1\n"+traced):
    try:
        pressure.parse(invalid, False, 2, {}, 3, 0, activation=True)
    except ValueError:
        pass
    else:
        raise AssertionError("invalid stop poll accepted")
for invalid in (cold_workers+next_transition+traced, initial_transition+hot_workers+traced,
                extended.replace(b"1 - -51", b"1 0 -51"), extended.replace(b"1 4 4 9", b"1 3 4 9"),
                extended.replace(b"1 4 4 9", b"1 5 4 9"), extended.replace(b"2 5 10 10", b"2 5 11 10"),
                extended.replace(b"1 4 4 9", b"1 4 4 10"), extended.replace(b"10 13 14", b"11 13 14"),
                extended.replace(b"10 13 14", b"10 9 14"), extended.replace(b"10 13 14", b"10 13 15"),
                extended.replace(b"300 0 1", b"1000 0 1"), extended.replace(b"300 0 1", b"300 -1 1"),
                extended.replace(b"300 0 1", b"300 0"), extended.replace(b"2 5 10 10", b"1 5 10 10")):
    try:
        pressure.parse(invalid, False, 2, {}, 3, 0, activation=True)
    except ValueError:
        pass
    else:
        raise AssertionError("bad worker timeline accepted")

for bad in (traced, next_transition+traced, initial_transition+recorded,
            recorded.replace(b"0 0 - -50", b"0 0 0 -50"),
            recorded.replace(b"20 8 9", b"20 6 9"), recorded.replace(b"20 8 9", b"21 8 9"),
            recorded.replace(b"1 9 10 12", b"2 9 10 12"),
            recorded.replace(b"-33 -26", b"-33 -29"), recorded.replace(b"16 17 19", b"16 15 19"),
            recorded.replace(b"-25 -15", b"-25 -16"), recorded.replace(b"19 19 25 26", b"19 19 22 26"),
            recorded.replace(b"16 17 19", b"16 17 20"), recorded.replace(b"-49 -48", b"-49 -52"),
            recorded.replace(b"25 26\n", b"25\n")):
    try:
        pressure.parse(bad, False, 2, {}, 3, 0, activation=True)
    except ValueError:
        pass
    else:
        raise AssertionError("invalid window handshake accepted")
assert pressure.parse(traced.replace(b"0 0 3 1 -15", b"0 0 -1 1 -15"), False, 2, reference, 3, 0,
                      openings=True)["openings"][0]["misses"] == {"a/0": "dispatcher_miss"}
for bad in (b"1 -15 -5 - 0 3", b"1 -15 -5 -6 0 3", b"1 -15 1 2 2 3", b"1 -15 - - 0 4",
            b"1 -15 0 1 0 3", b"1 -15 - - 3 2", b"1 -15 -16 -2 0 3", b"0 -15 - - 0 3",
            b"2 -15 - - 0 3", b"3 -15 - - 0 3", b""):
    try:
        pressure.parse(traced.replace(samples[0], bad), False, 2, reference.copy(), 3, 0, openings=True)
    except ValueError:
        pass
    else:
        raise AssertionError("invalid opening trace accepted")

with TemporaryDirectory() as tmp:
    root = Path(tmp)
    data = dict(cpus=[0, 1], windows=2, runs=[], audit_schedule=True, audit_timeline=True,
                audit_publication=True, audit_receipts=True, audit_bindings=True, audit_openings=True)
    for load in (0, 1, 2):
        for label in "abba":
            (root / f"{len(data['runs']):02d}-{load}-{label}.txt").write_bytes(traced)
            data["runs"].append(dict(load=load, deployment=label, **info))
    import stream_opening
    data["groups"] = pressure.summarize(root, data)
    data["inputs"] = {}
    with TemporaryDirectory() as activation_dir:
        activated = Path(activation_dir)
        replay = dict(data, audit_activation=True, runs=[])
        for i, r in enumerate(data["runs"]):
            (activated / f"{i:02d}-{r['load']}-{r['deployment']}.txt").write_bytes(recorded)
            replay["runs"].append(dict(load=r["load"], deployment=r["deployment"], **parsed_transitions))
        assert pressure.summarize(activated, replay) == data["groups"]
        import stream_activation
        source, dest = (row["domains"][0] for row in dispatcher_rows)
        overlap = stream_activation.send_path(source, dest)
        assert overlap["same_cpu"] and overlap["return_after_load_start_us"] == 1
        assert overlap["register"]["queue_ns"] == 900 and overlap["load"]["queue_ns"] == 0
        assert overlap["load"]["begin_cpu"] == 3 and overlap["load"]["end_cpu"] == 4
        # The first dispatcher has not recorded its send return even
        # though the Master has already begun Load. Preserve both facts.
        audited = dispatcher_rows[1]
        late = stream_activation.readiness_crossings(audited, 13, stream_activation.master_path(audited))
        assert late[0]["stage"] == "load_entry"
        assert late[0]["peer"] == dict(worker="register_send", master="ready", queue_ns=900,
                                       begin_cpu=3, end_cpu=3, register_return_margin_us=0,
                                       load_start_margin_us=1, load_receive_margin_us=-1)
        assert late[1]["peer"]["worker"] == "load_wait" and late[1]["peer"]["queue_ns"] is None
        assert late[1]["peer"]["master"] == "registration"
        assert stream_activation.peer_progress(dest, 14)["worker"] == "load_setup"
        assert stream_activation.peer_progress(dest, 15)["worker"] == "ready_setup"
        assert stream_activation.peer_progress(dest, 16)["worker"] == "ready_delivery"
        two = [dict(transitions=dispatcher_rows, deployment=side, load=4) for side in "ab"]
        selected = [dict(run=i, window=1) for i in (0, 1)]
        import stream_placement as placement
        from copy import deepcopy
        control = dict(processes={"z": ["a"], "a": ["b"]}, stream_master_cpus=["2", "3"])
        mask = placement.masks(dict(control, stream_separate_dispatchers=["z"]), range(1, 5))
        assert mask == ({2, 3}, [("a", {1, 2, 3, 4}), ("z", {1, 4})])
        shared = dict(control, stream_dispatcher_placement="shared")
        for mode in ("master_only", "master_with_planner"):
            bound = dict(control, stream_dispatcher_placement=mode)
            assert placement.masks(bound, range(1, 5)) == (
                {2, 3}, [("a", {1, 2, 3, 4}), ("z", {1, 2, 3, 4})])
            assert placement.masks(bound, [2, 3]) == placement.masks(shared, [2, 3])
        assert placement.masks(shared, [2, 3]) == ({2, 3}, [("a", {2, 3}), ("z", {2, 3})])
        one = dict(shared, stream_shared_dispatchers=["z"])
        assert placement.masks(one, range(1, 5)) == ({2, 3}, [("a", {1, 2, 3, 4}), ("z", {2, 3})])
        for bad in (dict(shared, stream_separate_dispatchers=["z"]), dict(shared, stream_master_cpu=2),
                    dict(one, stream_separate_dispatchers=["a"]), dict(one, stream_shared_dispatchers=[]),
                    dict(one, stream_shared_dispatchers=["b"]), dict(one, stream_shared_dispatchers=["a", "a"]),
                    dict(one, stream_shared_dispatchers="z"), dict(one, stream_dispatcher_placement="separate"),
                    dict(shared, stream_master_cpus=[4]), dict(shared, stream_master_cpus=[2, 2]), control):
            try:
                placement.masks(bad, [2, 3])
            except ValueError:
                pass
            else:
                raise AssertionError("inconsistent CPU masks accepted")

        separated = dict(one, stream_exclude_dispatcher_lanes=["a"])
        assert placement.masks(separated, range(1, 5)) == placement.masks(one, range(1, 5))
        exclusions = [(separated, [2, 3]), (dict(control, stream_exclude_dispatcher_lanes=["a"]), [1, 2, 3])]
        for bad in ([], "a", ["a", "a"], ["b"], ["missing"]):
            exclusions.append((dict(one, stream_exclude_dispatcher_lanes=bad), [1, 2, 3]))
        for spec, cpus in exclusions:
            try:
                placement.masks(spec, cpus)
            except ValueError:
                pass
            else:
                raise AssertionError("invalid worker exclusion accepted")

        def check_cpus(dispatch, claim):
            poll = dict(dispatch_cpu=dispatch, claim_cpu=claim)
            rows = [("a/0", 0, True, {}), ("a/1", 10, False, dict(receipt_poll=poll))]
            return placement.check_receipt_placement(rows, {2, 3}, {1, 2, 3, 4})

        assert check_cpus(2, 4) == 1
        for cpus in ((1, 4), (2, 3), (3, -1), (2, 5)):
            try:
                check_cpus(*cpus)
            except ValueError:
                pass
            else:
                raise AssertionError("invalid worker CPU accepted")
        poll_layout = dict(control, stream_prepare_poll_us="20", stream_prepare_lead_us="30",
                           stream_prepare_poll_processes=["z"])
        policy = placement.prepare_policy(poll_layout)
        assert policy == {"a": None, "z": (-30, -10)}
        assert placement.prepare_policy(dict(control, stream_prepare_poll_us=1)) == dict(a=(0, 1), z=(0, 1))

        def prepare_wait(send, wait, received=100, name="z"):
            return placement.prepare_wait(dict(preparation=dict(waiting_us=wait, sending_us=send),
                                               prepare_received_us=received), 100, policy[name])

        assert prepare_wait(69, 30)["phase"] == "early"
        assert prepare_wait(70, 30) == dict(phase="inside", sending_us=-30, worker_lag_us=0, delivery_us=30)
        assert prepare_wait(30, 89)["phase"] == "inside"
        assert prepare_wait(70, 90) == dict(phase="expired", sending_us=-30, worker_lag_us=20, delivery_us=10)
        assert prepare_wait(70, 90, name="a")["phase"] == "blocking"
        values = [("z", prepare_wait(70, t)) for t in (30, 80, 90)]
        expired, inside = placement.prepare_stats(values, 30)
        assert expired["phase"] == "expired" and expired["count"] == 1
        assert inside["delivery_us"] == dict(p50=20, p99=30, maximum=30, at_least=1)
        for invalid in (lambda: prepare_wait(101, 0), lambda: prepare_wait(10, 101),
                        lambda: prepare_wait(None, 0), lambda: prepare_wait(1, True),
                        lambda: placement.prepare_policy(dict(poll_layout, stream_prepare_poll_us=0)),
                        lambda: placement.prepare_policy(dict(control, stream_prepare_lead_us=1)),
                        lambda: placement.prepare_policy(dict(poll_layout, stream_prepare_poll_processes=["q"]))):
            try:
                invalid()
            except ValueError:
                pass
            else:
                raise AssertionError("invalid Prepare sample accepted")

        trigger = dict(control, stream_register_poll_us="100", stream_register_poll_start="first")
        assert placement.register_policy(trigger) == (100, True)
        assert placement.register_policy(control) == (0, False)
        registered = deepcopy(first_reg)
        for d, sent, queue in zip(registered["domains"], [13, 11], [2000, None]):
            d["preparation"] = dict(register_sent_us=sent)
            d["receptions"]["register"]["wait"]["queue_ns"] = queue
        point = placement.registration(registered, (100, True))
        assert point["spread_us"] == 1 and point["first_us"] == 0
        assert point["messages"][0]["return_to_accept_us"] == -1
        assert point["messages"][1]["return_to_accept_us"] == 2
        stats = placement.registration_stats([point], 2)
        assert stats["initial"]["accepted_before_return"] == 1 and stats["later"]["nonblocking"] == 1
        assert stats["later"]["slow"] == stats["later"]["queue_unknown"] == 1
        assert not stats["counts"]["single_batch"]
        peers = deepcopy(registered)
        peers["domains"][1]["receptions"]["register"] = peers["domains"][0]["receptions"]["register"]
        sample = placement.registration(peers, (100, True))
        stats = placement.registration_stats([sample], 2)
        assert stats["counts"]["single_batch"] == 1 and not stats["later"]
        assert stats["initial"]["messages"] == 2 and stats["initial"]["queued"] == 1
        for bad in (lambda: placement.register_policy(dict(trigger, stream_register_poll_us=0)),
                    lambda: placement.register_policy(dict(trigger, stream_register_poll_start="other")),
                    lambda: placement.registration(registered, (100, False)),
                    lambda: placement.registration(registered, (200, True))):
            try:
                bad()
            except ValueError:
                pass
            else:
                raise AssertionError("invalid Master polling policy accepted")

        loads = dict(control, stream_load_poll_us="3", stream_load_poll_processes=["z"])
        assert placement.load_policy(loads) == dict(a=0, z=3)
        assert placement.load_policy(dict(control, stream_load_poll_us=3)) == dict(a=3, z=3)
        a, b = load_windows[1]["domains"]
        assert placement.load_sample(a, 4)["path"] == "expired"
        point = placement.load_sample(b, 3)
        assert point["path"] == "fallback" and point["entry"] == 2 and point["received"] == 0
        direct = dict(b, load_poll=dict(b["load_poll"], fallback_us=None))
        assert placement.load_sample(direct, 3)["path"] == "nonblocking"
        assert placement.load_sample(wait_windows[0]["domains"][0], 0) is None
        assert placement.load_sample(load_windows[0]["domains"][0], 0) == dict(path="disabled")
        reading = dict(wait_us=dict(registration=1, before_send=0, delivery=1), queue_ns=2000)
        one_load, = placement.load_stats([("z", point, reading)], 2)
        assert one_load["counts"]["queued"] == one_load["counts"]["slow"] == 1
        assert one_load["counts"]["received_expired"] == 1 and "slow_delivery" not in one_load["counts"]
        assert not placement.load_stats([("z", None, reading)], 2)
        for invalid in (lambda: placement.load_sample(b, 0), lambda: placement.load_sample(b, 4),
                        lambda: placement.load_policy(dict(loads, stream_load_poll_us="0")),
                        lambda: placement.load_policy(dict(loads, stream_load_poll_processes=["a", "a"])),
                        lambda: placement.load_policy(dict(loads, stream_load_poll_processes=["bad"]))):
            try:
                invalid()
            except ValueError:
                pass
            else:
                raise AssertionError("wrong Load budget accepted")

        def split_wait(start):
            return placement.load_wait(dict(preparation=dict(load_waiting_us=start),
                                            register_received_us=10, load_sending_us=12, load_received_us=14))
        assert split_wait(8) == dict(registration=2, before_send=2, delivery=2)
        assert split_wait(11) == dict(registration=0, before_send=1, delivery=2)
        assert split_wait(13) == dict(registration=0, before_send=0, delivery=1)
        observed = deepcopy(wait_windows[1])
        for index, d in enumerate(observed["domains"]):
            for rx in d["receptions"].values():
                rx["batch"] = 1 if rx["batch"] <= 2 else 2
                rx["wait"].update(begin_cpu=2, end_cpu=3, queue_ns=1000)
            d["sends"]["load"].update(begin_cpu=3, end_cpu=4, queue_ns=1000 if index else None)
        normal = placement.masks(dict(processes=control["processes"]), range(1, 10))
        readings = placement.observe(observed, normal)
        sample = placement.totals([readings], 1)
        assert sample["counts"] == dict(endpoints=52, polls=2, poll_cpu_changed=2, poll_queued=2,
                                        poll_changed_and_queued=2, slow_delivery=1, also_queued=1)
        assert sample["p99_us"] == dict(registration=1, before_send=0, delivery=1)
        for change in (observed["domains"][0]["receptions"]["ready"]["work"],
                       observed["domains"][1]["sends"]["previous_close"]):
            old = change["end_cpu"]
            for invalid in (-1, 10):
                change["end_cpu"] = invalid
                try:
                    placement.observe(observed, normal)
                except ValueError:
                    pass
                else:
                    raise AssertionError("unverified placement accepted")
            change["end_cpu"] = old

        import stream_waits as waits
        config = dict(processes={"p": ["io", "pose"], "q": ["image"]},
                      interior_poll_us="40", interior_poll_lanes=["pose"])
        lanes = dict(a="io", b="pose", c="image")
        pause = dict(kind="timeout", begin_us=10, until_us=60, returned_us=130)

        def release(node, rank, limit, *, floor=0, sample=None, domain=1, offset=100):
            info = dict(window=3, domain=domain, rank=rank, checking_us=131,
                        wait=sample, interior_floor_us=floor, start_limit_us=limit)
            return node+"/5", offset, limit <= 130, info

        # A later peer requests the floor. Only the first command gets
        # the wait. Even an identical offset in another domain is separate.
        a = release("a", 4, 150, floor=40, sample=pause)
        b = release("b", 5, 130)
        c = release("c", 0, 160, domain=2)
        def read_waits(log, spec=config):
            return list(waits.observe(log, lanes, waits.policy(spec), {"b/5": 3}))

        group = read_waits([b, c, a])
        summary = waits.stats(group)
        assert summary["counts"] == dict(first=2, commands=3, missed=1, floor_group=2, peer_wait=1, consumers=3)
        assert summary["waits"] == {"timeout": 1} and summary["return_late_p99_us"] == 30
        assert waits.stats(read_waits([release("b", 0, 129, floor=40, sample=pause)]))["counts"]["own_wait"] == 1
        assert not read_waits([release("b", 0, 120, offset=0)])
        assert not read_waits([release("a", 4, 150), b], dict(config, interior_poll_scope="single"))[0]["floor"]
        for log in ([release("a", 4, 150), b], [a, release("b", 5, 130, sample=pause)],
                    [a, release("b", 5, 130, floor=40)], [a, release("b", 5, 100)],
                    [release("b", 5, 130, domain=2)], [release("unknown", 5, 130)]):
            try:
                read_waits(log)
            except ValueError:
                pass
            else:
                raise AssertionError("inconsistent wait group accepted")

        import stream_first_dispatch as first_dispatch

        def command(task, rank, sent, claimed, domain=1):
            info = dict(window=1, domain=domain, rank=rank, dispatched_us=sent, claimed_us=claimed)
            return task, 0, rank == 2, info

        lane_map = {"a": "io", "b": "io", "c": "other", "d": "idle"}
        log = [command("a/1", 3, 14, 20), command("a/0", 0, -1, -1),
               command("b/0", 2, 11, 12), command("c/0", 0, 15, 17, 2),
               command("d/0", 1, -1, -1)]
        check_first = first_dispatch.first_grants
        grants = check_first(wait_windows, log, lane_map)
        assert grants[0]["grants"] == {"io": (2, 1, True)} and grants[0]["lanes"] == 2
        counts = first_dispatch.summarize_lanes(grants)
        assert counts["lanes"]["io"] == dict(grants=1, missed=1, p99_us=1, max_us=1)
        assert counts["staged"] == 2 and counts["ungranted"] == 1 and counts["unused"] == 0
        for bad in (log[:1], log + [command("unknown/0", 4, 16, 20)],
                    log + [command("b/1", 1, 19, 20, 2)], log + [command("a/2", 4, 21, 20)]):
            try:
                check_first(wait_windows, bad, lane_map)
            except ValueError:
                pass
            else:
                raise AssertionError("inconsistent first grants accepted")
        activate = stream_activation.activation_wait_path
        observed_domain = wait_windows[1]["domains"][0]
        assert activate(observed_domain, 18)["wait_after_send_us"] == 2
        assert activate(observed_domain, 18)["crossing"] == "through_ready"
        assert activate(observed_domain, 19)["crossing"] is None
        sample = dict(observed_domain, sends=dict(ready=dict(end_us=10)),
                      preparation=dict(activate_waiting_us=15), accepted_us=22, activate_received_us=21,
                      activation=dict(aw, notification=dict(begin_us=11, end_us=13, queue_ns=None),
                                      wait=dict(begin_us=14, end_us=20, queue_ns=0), returned_us=19))
        for index, stage in enumerate(("before_notify", "notify", "notify", "before_wait", "wait_sample",
                                       "waiting_for_master", "receiving", "receiving", "receiving",
                                       "after_receive", "before_check", "check_and_relock"), 11):
            path = activate(sample, index)
            assert path["crossing"] == stage and path["wait_after_send_us"] == -1
            assert sum(path["intervals_us"].values()) == 12
        early = activate(dict(sample, activate_sending_us=12), 16)
        assert early["intervals_us"]["waiting_for_master"] == 0 and early["crossing"] == "receiving"
        try:
            activate(dict(sample, activate_sending_us=20), 16)
        except ValueError:
            pass
        else:
            raise AssertionError("Activate returned before send")
        logged = [dict(transitions=wait_windows, deployment="a", load=4)]
        counters = stream_activation.worker_stats(logged, selected[:1], 1)[0]
        assert counters["staged"] == counters["wait_after_send"] == 1 and counters["unused"] == 0
        assert counters["activate_wait"]["max_us"] == counters["notification"]["max_us"] == 0
        operations = stream_activation.send_path(work_windows[0]["domains"][1], work)
        assert operations["setup"]["elapsed_us"] == 1 and operations["ready"]["queue_ns"] == 500
        spans = stream_activation.ready_path(work, 15)
        assert spans["crossing"] == "submit" and spans["return_after_receive_us"] == 3
        assert sum(spans["intervals_us"].values()) == 5
        assert stream_activation.peer_progress(work, 16)["ready_work"]["crossing"] == "send"
        assert stream_activation.ready_path(work, 14)["crossing"] == "before_load_return"
        assert stream_activation.ready_path(work, 20)["crossing"] is None
        ready_runs = [dict(transitions=work_windows, deployment="a", load=4)]
        observed = stream_activation.worker_stats(ready_runs, selected[:1], 4)
        assert observed[1]["ready"]["slow"] == dict(count=1, cpu_changed=1, returned_after_receive=1)
        assert observed[1]["setup"]["p99_us"] == 1
        try:
            stream_activation.worker_stats(ready_runs + [two[0]], selected, 4)
        except ValueError:
            pass
        else:
            raise AssertionError("inconsistent Ready samples accepted")
        stats = stream_activation.worker_stats(two, selected, 2)
        assert len(stats) == 4 and stats[0]["windows"] == 1 and stats[-1]["deployment"] == "b"
        assert stats[0]["register"] == dict(p99_us=3, max_us=3,
                                             slow=dict(count=1, same_cpu=1, returned_after_load_start=1))
        assert stats[0]["load_wait"]["slow"] == dict(count=0)
        assert stats[1]["load_wait"]["slow"] == dict(count=1, queue_unknown=1, cpu_unknown=1)
        assert stats[1]["load_wait"]["p99_us"] == 2
        for rows, threshold in ((selected, 0), (selected, True), (selected*2, 1),
                                ([dict(run=0, window=0)], 1), ([dict(run=-1, window=1)], 1),
                                ([dict(run=0, window=-1)], 1), ([dict(run=1, window=2)], 1)):
            try:
                stream_activation.worker_stats(two, rows, threshold)
            except ValueError:
                pass
            else:
                raise AssertionError("invalid worker summary accepted")
        for changed, limit in ((dest, 17), (dict(dest, load_received_us=16), 13),
                               (dict(dest, load_sending_us=11), 13),
                               (dict(dest, preparation=dict(dest["preparation"], register_sent_us=14)), 14)):
            try:
                stream_activation.peer_progress(changed, limit)
            except ValueError:
                pass
            else:
                raise AssertionError("invalid dispatcher crossing accepted")
        assert [b["batch"] for b in stream_activation.master_path(rx_windows[0])] == [1, 2, 3, 4]
        first_rx, second_rx, ready_rx = stream_activation.master_path(rx_windows[1])
        assert sum(first_rx["messages"][0]["intervals_us"].values()) == 0
        assert second_rx["messages"][0]["intervals_us"]["dispatch"] == 1
        assert [m["domain"] for m in ready_rx["messages"]] == [1, 2]
        assert ready_rx["wait"]["activity"]["cpu_ns"] == 90
        batches = [first_rx, second_rx, ready_rx]
        duration = dict(between=1, blocking=1, nonblocking=0, handling=2)
        for limit, batch, stage in ((13, 2, "handling"), (14, 3, "between"),
                                    (15, 3, "blocking"), (16, 3, "handling")):
            assert stream_activation.master_timeline(rx_windows[1], batches, limit) == dict(
                intervals_us=duration, crossing=dict(batch=batch, stage=stage))
        for limit in (12, 17):
            assert stream_activation.master_timeline(rx_windows[1], batches, limit)["crossing"] is None
        polled_batches = stream_activation.master_path(both_window)
        assert stream_activation.master_timeline(both_window, polled_batches, 15) == dict(
            intervals_us=dict(between=1, blocking=0, nonblocking=1, handling=2),
            crossing=dict(batch=3, stage="nonblocking"))
        for bad in (batches[:-1], batches[1:], batches[:1]+batches, batches[::-1]):
            try:
                stream_activation.master_timeline(rx_windows[1], bad, 15)
            except ValueError:
                pass
            else:
                raise AssertionError("invalid Master intervals accepted")
        assert stream_activation.readiness_crossings(rx_windows[1], 16, batches) == [
            dict(domain=1, stage="ready_receive", batch=3, master_stage="receive"),
            dict(domain=2, stage="ready_receive", batch=3, master_stage="dispatch")]
        for outside in (12, 17):
            try:
                stream_activation.readiness_crossings(rx_windows[1], outside, batches)
            except ValueError:
                pass
            else:
                raise AssertionError("crossing outside Ready accepted")
        assert ready_rx["messages"][1]["work"]["activity"]["involuntary"] == 1
        observed, = stream_activation.samples([dict(parsed_transitions, transitions=sent_windows, deployment="a")],
                                                {"c/0": (20, 2)}, "c", 1, worker=1)
        ops = observed["worker"]["operations"]
        assert ops["register"]["master_cpu"] == 3 and ops["register"]["end_after_receive_us"] == 1
        assert ops["stopped"]["master_cpu"] == 3 and ops["stopped"]["end_after_receive_us"] == -1
        assert ops["after_close_us"] == 0 and ops["close"]["activity"]["cpu_ns"] == 100
        path = stream_activation.worker_path(worker_rows[1], 1)
        assert path["wait_lead_us"] == 5 and path["retirement_us"] == 0
        assert path["register_return_us"] == 3 and path["activity"]["cpu_ns"] == 300
        assert sum(path["intervals_us"].values()) == 7
        assert path["intervals_us"]["register_send"] == 0 and path["intervals_us"]["load_entry"] == 2
        for window, number in ((worker_rows[0], 1), (shifted_window, 1), (worker_rows[1], 0),
                               (worker_rows[1], 3)):
            try:
                stream_activation.worker_path(window, number)
            except ValueError:
                pass
            else:
                raise AssertionError("invalid preparation query accepted")
        rows = stream_activation.verify(activated, replay, "c", 1, "c")["samples"]
        assert len(rows) == 12
        assert all(s["crossing"] is None and s["margin_us"] == 2 and
                   s["ready_domains"] == [1, 2] and s["last_ready_us"] is None and
                   s["intervals_us"]["ready"] == 4 and not s["consumers"] for s in rows)
        for limit, key in ((4, "drained"), (11, "plan_taken"), (16, "ready"), (19, "received")):
            assert stream_activation.trace(first_window, shifted_window, 2, limit)["crossing"] == key
        moved = dict(shifted_window, domains=[dict(shifted_window["domains"][0], ready_received_us=15),
                                              shifted_window["domains"][1]])
        assert stream_activation.trace(first_window, moved, 2, 17)["last_ready_us"]["load_received"] == 1
        def shift(row):
            return {k: v+20 if k.endswith("_us") else v for k, v in row.items()}
        third = dict(shift(shifted_window), window=2, domains=list(map(shift, shifted_window["domains"])))
        sparse = dict(parsed_transitions, deployment="b", load=1, transitions=[first_window, shifted_window,
                      third], missing_bindings={"c/1": {"root": "a/2"}})
        selected, = stream_activation.samples([sparse], {"a/2": (40, (1, 2)), "a/3": (41, (1, 2))},
                                              "a", 3, "c")
        assert selected["window"] == selected["domain"] == 2 and selected["consumers"] == 1
        for batch, node, threshold, consumer in ((data, "c", 1, None), (replay, "c", 0, None),
                                                  (replay, "unknown", 1, None), (replay, "c", 1, "unknown"),
                                                  (dict(replay, groups=[]), "c", 1, None)):
            try:
                stream_activation.verify(activated, batch, node, threshold, consumer)
            except ValueError:
                pass
            else:
                raise AssertionError("invalid activation query accepted")
        replay["runs"][0]["transitions"] = []
        try:
            pressure.summarize(activated, replay)
        except ValueError as error:
            assert "activation" in str(error)
        else:
            raise AssertionError("changed activation trace accepted")
    groups = stream_opening.verify(root, data, "a", 3)["groups"]
    cold = stream_opening.verify(root, data, "a", 3, first_release=True)["activation"]
    assert all(row["samples"] == 0 and row["p99_us"] is None for row in cold)
    rolling = stream_opening.verify(root, data, "c", 3, first_release=True)["activation"]
    assert len(rolling) == 6 and all(row["samples"] == 2 and row["max_us"] == -1 for row in rolling)
    # Same reservations, different boundary. Count only the first release
    # even when this node runs twice in one window.
    contract = {"a/0": (0, {}, {}, 1), "a/1": (20, {}, {}, 1), "a/2": (25, {}, {}, 1)}
    def shifted(begin):
        return dict(load=0, deployment="a", openings=[
            dict(begin_us=0, domain=1, accepted_us=-10),
            dict(begin_us=begin, domain=1, accepted_us=3)])
    result, = stream_opening.activation([shifted(15), shifted(20)], contract, "a", 3)
    assert result == dict(load=0, deployment="a", samples=2, late=1, at_limit=1,
                          p50_us=-2, p99_us=3, max_us=3)
    assert len(groups) == 6
    for group in groups:
        assert group["missed"] == 2
        assert group["stages"] == [dict(stage="checked", outcome="worker_miss", instances=2)]
    assert all(not row["stages"] for row in stream_opening.verify(root, data, "b", 1)["groups"])
    impacts = stream_opening.verify(root, data, "a", 3, "c")
    assert impacts["consumer"] == "c"
    for group in impacts["groups"]:
        assert group["stages"] == [dict(stage="checked", outcome="worker_miss", instances=2, consumers=2)]
    # Repeated root IDs in a different run must not link to the first run.
    sample = dict(info, load=0, deployment="a")
    links = {**sample["missing_bindings"], "c/1": sample["missing_bindings"]["c/0"]}
    group, = stream_opening.crossings([dict(sample, missing_bindings=links),
                                      dict(sample, missing_bindings={})], "a", 3, "c")
    assert group["stages"][0]["consumers"] == 2
    try:
        stream_opening.verify(root, data, "a", 3, "unknown")
    except ValueError:
        pass
    else:
        raise AssertionError("unknown impact consumer accepted")
    assert stream_opening.classify(info["openings"][1], 1) == "accepted"
    for threshold, stage in enumerate(["returned", "opened", "checked", "not_observed"], 2):
        assert stream_opening.classify(dict(accepted_us=-1, returned_us=2, opened_us=3,
                                            checked_us=4), threshold) == stage
    assert stream_opening.classify(info["openings"][1], 2) == "opened"
    for bad, node, threshold in (({"audit_openings": False}, "a", 1), ({"groups": []}, "a", 1),
                                 ({}, "unknown", 1), ({}, "a", 0), ({}, "a", -1)):
        try:
            stream_opening.verify(root, {**data, **bad}, node, threshold)
        except ValueError:
            pass
        else:
            raise AssertionError("bad crossing query accepted")
    # The declared move is checked on every recording, including B's
    # second sample. It never permits changes to other domains or bindings.
    change = dict(node="a", a=1, b=3)
    moved = traced.replace(samples[0], b"3 -15 -5 -2 0 3")
    for i, run in enumerate(data["runs"]):
        if run["deployment"] == "b":
            (root / f"{i:02d}-{run['load']}-b.txt").write_bytes(moved)
            run.update(pressure.parse(moved, False, 2, {}, 3, 0, openings=True))
    moved_groups, moved_contract = pressure.summarize(root, dict(data, move_owner=change), with_contract=True)
    assert moved_groups == data["groups"] and moved_contract["a/0"][-1] == (1, 3)
    for invalid in ({}, dict(move_owner=None), dict(move_owner=dict(change, b=1)),
                    dict(move_owner=dict(change, a=True)), dict(move_owner=dict(change, b=4)),
                    dict(move_owner=dict(change, node="unknown")), dict(move_owner=change, audit_openings=False)):
        try:
            pressure.summarize(root, {**data, **invalid})
        except ValueError:
            pass
        else:
            raise AssertionError("unexpected domain change accepted")
    for bad in (traced, moved.replace(samples[2], b"4 -1 0 1 2 3"),
                moved.replace(b"sensor a/0 9", b"sensor a/0 8")):
        try:
            pressure.parse(bad, False, 2, moved_contract.copy(), 3, 0, openings=True, move=change, side="b")
        except ValueError:
            pass
        else:
            raise AssertionError("changed reservation contract accepted")
    other = dict(shifted(15), deployment="b")
    other["openings"] = [dict(s, domain=3) for s in other["openings"]]
    plan = {k: (*v[:-1], (1, 3)) for k, v in contract.items()}
    activations = stream_opening.activation([shifted(20), other], plan, "a", 3)
    assert [r["p50_us"] for r in activations] == [3, -2]
    data["move_owner"] = change
    data["runs"][-1]["openings"] = []
    for flags in ({}, {"audit_bindings": False}, {"audit_openings": False}):
        try:
            pressure.summarize(root, {**data, **flags})
        except ValueError:
            pass
        else:
            raise AssertionError("changed opening audit accepted")

# Two equal-start commands, reported by name but dispatched in reverse.
# The first worker claims after publication and before notify_one.
burst = (b"0 a/0 1 0 12 0 0 0 0 0 15 1 -5 -1 0 0 1 1 7 8 9 10 11 0\n"
         b"0 z/0 1 0 3 0 0 0 0 0 8 1 -5 -1 0 0 1 0 1 2 3 4 6 0\n")
ordered = pressure.parse(burst, False, 1, {}, 0, 0, handoffs=True)
shared = burst.replace(b"3 4 6 0", b"3 -2 -2 0")
paired = pressure.parse(shared, False, 1, {}, 0, 0, handoffs=True)
assert paired["handoffs"]["z/0"]["shared_with"] == "a/0"
# Unpublished callbacks can have claimed before their own notification
# or the partner signal. Clip both endpoints on the same window clock.
unpublished = dict(planned=100, start=103, finish=110)
def absent_signal(rows, sample=unpublished):
    return stream_publication.absent_timing(sample, {k: (0, v) for k, v in rows.items()}, "z/0")
assert absent_signal(ordered["handoffs"]) == (7, 2)
# A deferred signal stays with its original recipient. Its return must
# precede the partner's own signal, even with equal microsecond stamps.
deferred = burst.replace(b"3 4 6 0", b"3 9 10 deferred 0")
pair_log = []
independent = pressure.parse(deferred, False, 1, {}, 0, 0, handoffs=True, command_log=pair_log)
assert independent["handoffs"]["z/0"]["deferred_past"] == "a/0"
assert independent["handoffs"]["a/0"]["flushed_us"] == 10
assert absent_signal(independent["handoffs"]) == (7, 1)
assert handoff.coincident_counts(pair_log, ["z", "a"], 20)["deferred"] == 1
for bad in (deferred.splitlines()[1], deferred.replace(b"9 10 deferred", b"8 10 deferred"),
            deferred.replace(b"9 10 deferred", b"9 11 deferred"),
            deferred.replace(b"9 10 11 0", b"9 10 11 deferred 0"),
            deferred.replace(b"9 10 deferred", b"-2 -2 deferred"),
            deferred.replace(b"1 7 8 9", b"1 2 8 9"),
            deferred.replace(b"9 10 11 0", b"-1 -1 -1 0")):
    try:
        pressure.parse(bad, False, 1, {}, 0, 0, handoffs=True)
    except ValueError:
        pass
    else:
        raise AssertionError("invalid private pair accepted")
assert absent_signal(paired["handoffs"]) == (7, 0)
assert absent_signal(paired["handoffs"], dict(unpublished, finish=115)) == (12, 1)
# Query all physical signals on one dispatcher. Ignore a timer and
# another domain, include a later peer, and clip both ends of the wait.
def signal_cmd(left, right, domain=1):
    return dict(window=1, domain=domain, notifying_us=left, notified_us=right, notification=None)
calls = {"a": (10, signal_cmd(-3, -3)), "b": (12, signal_cmd(15, 22)),
         "c": (12, dict(signal_cmd(22, 32), peer_releasing_us=21)),
         "d": (10, signal_cmd(11, 35, 2))}
signal_index = stream_publication.WakeSignals(calls)
hits = signal_index.overlaps("a", 110, 119, 128)
assert [(r["task"], r["overlap_us"], r["peer_release"]) for r in hits] == [("b", 3, False), ("c", 6, True)]
assert not signal_index.overlaps("a", 110, 132, 135)
assert not signal_index.overlaps("a", 110, 115, 115)
try:
    stream_publication.WakeSignals(dict(calls, e=(10, signal_cmd(20, 25))))
except ValueError:
    pass
else:
    raise AssertionError("overlapping signals accepted")


def check_release_group():
    # Same-offset claims are relative to the producer window. Exclude a
    # different domain, offset and window, and preserve ungranted decisions.
    cohort = {
        "sensor": (12, dict(signal_cmd(14, 20), rank=1, decision_us=12, dispatched_us=13,
                            claimed_us=15, mailbox_releasing_us=14, execution=dict(posting_us=122),
                            receipt_poll=dict(dispatch_cpu=7, claim_cpu=7),
                            control_unlock=dict(releasing_us=117, released_us=129))),
        "timer": (12, dict(signal_cmd(-3, -3), rank=0, decision_us=12, dispatched_us=12,
                           claimed_us=14, timer_wake=True)),
        "blocked": (12, dict(signal_cmd(-1, -1), rank=2, decision_us=21, dispatched_us=-1,
                             claimed_us=-1)),
        "later": (13, signal_cmd(-1, -1)),
        "prior": (12, dict(signal_cmd(-1, -1), window=0)),
        "remote": (12, signal_cmd(12, 16, 2)),
    }
    release_index = stream_publication.WakeSignals(cohort)
    receipt = dict(planned=112, start=115, locks=dict(posting=122))
    burst = release_index.release_group("sensor", receipt)
    assert [v["task"] for v in burst] == ["timer", "sensor", "blocked"]
    assert [v["wake"] for v in burst] == ["timer", "signal", "none"]
    assert burst[0]["notifying_us"] is None and burst[0]["claimed_us"] == 114
    assert burst[1]["claimed_us"] == 115 and burst[1]["mailbox_releasing_us"] == 114
    assert burst[1]["notified_us"] == 120 and burst[1]["posting_us"] == 122
    assert burst[1]["released_us"] == 129 and burst[1]["dispatch_cpu"] == burst[1]["claim_cpu"] == 7
    assert burst[2]["dispatched_us"] is None and burst[2]["posting_us"] is None
    for bad in (dict(receipt, start=116), dict(receipt, locks=dict(posting=123))):
        try:
            release_index.release_group("sensor", bad)
        except ValueError:
            pass
        else:
            raise AssertionError("unrelated producer receipt accepted")


check_release_group()

# A due timer has no notification interval. It is only valid after
# the opening, on an actual handoff, with no notification counters.
timed_row = (b"0 z/0 1 0 3 0 0 0 0 20 28 1 -5 -1 0 0 1 "
             b"0 21 22 23 -3 -3 19 1 0 0 -1 -1 -1 0\n")
timed_log = []
pressure.parse(timed_row, False, 1, {}, 0, 0, dispatch=True, command_log=timed_log)
assert timed_log[0][3]["timer_wake"] and timed_log[0][3]["notification"] is None
tagged = timed_row.replace(b"-3 -3 19", b"-3 -3 receipt 28 45 100 19")
signal_log = []
pressure.parse(tagged, False, 1, {}, 0, 0, dispatch=True, locks=True, command_log=signal_log)
assert signal_log[0][3]["receipt_notified_us"] == 45 and signal_log[0][3]["interior_floor_us"] == 100
for bad in (b"-1 44 0", b"27 47 0", b"45 44 1", b"28 45 1001", b"28 45 -1"):
    try:
        pressure.parse(tagged.replace(b"28 45 100", bad), False, 1, {}, 0, 0, dispatch=True, locks=True)
    except ValueError:
        pass
    else:
        raise AssertionError("invalid signal tag accepted")
# Include callbacks dropped before publication. The worker clock is
# window-relative on the wire, with the original logical epoch restored.
measured = tagged.replace(b"100 19", b"100 execution 23 26 27 1550 0 1 19")
executed = []
pressure.parse(measured, False, 1, {}, 0, 0, dispatch=True, locks=True, command_log=executed)
assert executed[0][3]["execution"] == dict(begin_us=23, end_us=26, posting_us=27,
                                          activity=dict(cpu_ns=1550, voluntary=0, involuntary=1))
missing_activity = pressure.worker_execution([3, 6, 7, -1, -1, -1], 23, 28, 20)
assert missing_activity == dict(begin_us=23, end_us=26, posting_us=27, activity=None)
for bad in (b"22 26 27 1 0 0", b"26 23 27 1 0 0", b"23 26 25 1 0 0", b"23 26 29 1 0 0",
            b"23 26 27 4000 0 1", b"23 26 27 -1 0 0"):
    try:
        pressure.parse(measured.replace(b"23 26 27 1550 0 1", bad), False, 1, {}, 0, 0, dispatch=True, locks=True)
    except ValueError:
        pass
    else:
        raise AssertionError("invalid worker execution accepted")
activity_rows = [(executed[0][3]["execution"], dict(start=23, finish=28, published=51)),
                 (missing_activity, dict(start=23, finish=50, published=-1))]
execution_rows = stream_publication.execution_stats(activity_rows, 3)
assert execution_rows["published"]["slow_callbacks"] == dict(slow=1, measured=1, cpu_ns=1550,
                                                            voluntary=0, involuntary=1)
assert execution_rows["absent"]["slow_callbacks"] == {"slow": 1}
assert execution_rows["absent"]["phases"]["post_to_finish"]["at_least"] == 1
assert sum(v["max_us"] for v in execution_rows["absent"]["phases"].values()) == 27
try:
    stream_publication.execution_stats([(missing_activity, dict(start=24, finish=51, published=55))], 3)
except ValueError:
    pass
else:
    raise AssertionError("inconsistent callback and receipt clocks accepted")
peer_row = tagged.replace(b"-3 -3 receipt 28 45 100", b"23 24 receipt 28 45 100 peer_release 23")
peer_log = []
pressure.parse(peer_row, False, 1, {}, 0, 0, dispatch=True, locks=True, command_log=peer_log)
assert peer_log[0][3]["peer_releasing_us"] == 23
for bad in (peer_row.replace(b"peer_release 23", b"peer_release 22"),
            peer_row.replace(b"peer_release 23", b"peer_release 24"),
            peer_row.replace(b"23 24 receipt", b"-3 -3 receipt")):
    try:
        pressure.parse(bad, False, 1, {}, 0, 0, dispatch=True, locks=True)
    except ValueError:
        pass
    else:
        raise AssertionError("invalid peer release accepted")
poll_row = tagged.replace(b"100 19", b"100 poll 12 14 100 1 1 2 24 123 28 1 12 15 19")
poll_log = []
pressure.parse(poll_row, False, 1, {}, 0, 0, dispatch=True, locks=True, command_log=poll_log)
poll = poll_log[0][3]["receipt_poll"]
assert poll["exit"] == "interrupt" and poll["count"] == 2 and poll["after_claim"]
assert poll["skipped"] == 1 and poll["begin_us"] == 24 and poll["end_cpu"] == 15


def check_receipt_timer():
    row = poll_row.replace(b"100 poll", b"100 limit 50 poll").replace(
        b"12 15 19", b"12 15 timer_wait 40 4 21 50 22 23 19")
    log = []
    pressure.parse(row, False, 1, {}, 0, 0, dispatch=True, locks=True, command_log=log)
    command = log[0][3]
    assert command["start_limit_us"] == 50 and command["receipt_timer"] == dict(
        budget_us=40, armed_us=4, expired_us=21, until_us=50, relocking_us=22, relocked_us=23)
    sample = dict(planned=120, start=123, finish=128, deadline=140, published=141, queue=(129, 130, 135, 0, 1))
    absent = dict(sample, start=-1, finish=150, published=-1)
    rows = [(20, command, sample), (20, dict(command, claimed_us=50), absent),
            (20, dict(claimed_us=50, dispatched_us=50, start_limit_us=50), absent),
            (20, dict(claimed_us=-1, dispatched_us=-1, start_limit_us=50), dict(absent, finish=-1))]
    groups = stream_publication.grant_stats(rows, 5)
    matched = groups["spin_matched"]
    assert matched["bound"] == 2 and matched["late"] == matched["slow_queue"] == 1
    assert matched["expired_in_transit"] == matched["absent"] == matched["delayed_claim"] == 1
    assert matched["latency"]["margin_at_grant"]["max_us"] == 27
    assert groups["other"]["expired_at_grant"] == groups["rejected"]["absent"] == 1
    assert groups["rejected"]["latency"] == {}
    try:
        stream_publication.grant_stats([(20, command, dict(sample, planned=121))], 5)
    except ValueError:
        pass
    else:
        raise AssertionError("unrelated producer accepted")
    assert pressure.receipt_timer([8, 1, 22, 28, 29, 30], 20, 60, 31, 35, 31)["until_us"] == 28
    assert pressure.receipt_timer([0, 1, 21, -1, -1, -1], 20, 60, 31, 35, 31)["until_us"] == -1
    assert pressure.receipt_timer([0, 0, -1, -1, -1, -1], 20, 60, 31, 35, -3)["armed_us"] == 0
    early = row.replace(b"timer_wait 40 4 21", b"timer_lead 8 timer_wait 40 4 15")
    log = []
    pressure.parse(early, False, 1, {}, 0, 0, dispatch=True, locks=True, command_log=log)
    assert log[0][3]["receipt_timer"] == dict(command["receipt_timer"], lead_us=8, expired_us=15)
    for bad in (early.replace(b"lead 8", b"lead 0"), early.replace(b"lead 8", b"lead 961"),
                early.replace(b"40 4 15", b"40 4 11"), early.replace(b"40 4 15", b"40 12 15"),
                early.replace(b"40 4 15", b"0 4 15"), early.replace(b"timer_wait ", b""),
                row.replace(b"limit 50 ", b""), row.replace(b"limit 50", b"limit 23"),
                row.replace(b"40 4", b"1001 4"), row.replace(b"40 4", b"40 20"),
                row.replace(b"4 21 50", b"4 19 50"), row.replace(b"4 21 50", b"4 21 60"),
                row.replace(b"22 23 19", b"22 22 19"), row.replace(b"22 23 19", b"22 24 19"),
                row.replace(b"-3 -3 receipt", b"23 24 receipt")):
        try:
            pressure.parse(bad, False, 1, {}, 0, 0, dispatch=True, locks=True)
        except ValueError:
            pass
        else:
            raise AssertionError("invalid receipt timer accepted")


check_receipt_timer()

mailbox_row = poll_row.replace(b"12 15 19", b"12 15 mailbox 23 interval 24 30 1200 0 1 19")
mailbox_log = []
pressure.parse(mailbox_row, False, 1, {}, 0, 0, dispatch=True, locks=True, command_log=mailbox_log)
assert mailbox_log[0][3]["mailbox_releasing_us"] == 23
assert mailbox_log[0][3]["dispatch_interval"]["activity"]["involuntary"] == 1
park_row = mailbox_row.replace(b"1200 0 1 19", b"1200 0 1 park 8 25 26 27 29 0 19")
park_log = []
pressure.parse(park_row, False, 1, {}, 0, 0, dispatch=True, locks=True, command_log=park_log)
park_span = park_log[0][3]["dispatch_interval"]
assert park_span["park"] == dict(budget_us=8, until_us=25, parking_us=26, relocking_us=27,
                                  relocked_us=29, timeout=False)
later = pressure.receipt_park((8, 25, -1, 27, 29, 0), dict(begin_us=124, end_us=130), 100)
assert later["parking_us"] is None and later["relocked_us"] == 129
for bad in (b"0 25 26 27 29 0", b"8 33 26 27 29 0", b"8 25 24 27 29 0",
            b"8 25 -1 27 29 1", b"8 25 26 29 27 0", b"8 25 26 27 31 0", b"8 25 26 27 29 2"):
    try:
        pressure.parse(park_row.replace(b"8 25 26 27 29 0", bad), False, 1, {}, 0, 0,
                       dispatch=True, locks=True)
    except ValueError:
        pass
    else:
        raise AssertionError("invalid receipt wait accepted")
for before, bad in ((b"mailbox 23", b"mailbox 22"), (b"mailbox 23", b"mailbox 24"),
                    (b"24 30 1200", b"22 30 1200"), (b"24 30 1200", b"31 30 1200"),
                    (b"24 30 1200", b"24 30 8000")):
    try:
        pressure.parse(mailbox_row.replace(before, bad), False, 1, {}, 0, 0, dispatch=True, locks=True)
    except ValueError:
        pass
    else:
        raise AssertionError("invalid mailbox or dispatcher interval accepted")
post_row = poll_row.replace(b"12 15 19", b"12 15 post 2 8 26 34 unlock 23 24 29 30 1010 0 1 19")
post_log = []
pressure.parse(post_row, False, 1, {}, 0, 0, dispatch=True, locks=True, command_log=post_log)
entry = post_log[0][3]
assert entry["receipt_post"] == dict(path="retry", budget_us=8, begin_us=26, until_us=34)
assert entry["control_unlock"]["released_us"] == 29
assert entry["control_unlock"]["activity"]["involuntary"] == 1
# Clip the queue overlap without attributing a whole switch count to it.
def slow_span(state, queued, **details):
    trace = queued, -1, 35, pressure.DISPATCHER_ACTIVITY.index(state), 1
    return stream_publication.dispatcher_interval(dict(queue=trace, locks=details))

assert slow_span("control", 25) is None
for queued, segments in ((25, (2, 2, 6)), (28, (0, 1, 6)), (29, (0, 0, 6))):
    measured = slow_span("timer", queued, interval=park_span)["park"]
    assert tuple(measured[i + "_relock_us"] for i in ("before", "during", "after")) == segments
    assert sum(segments) == 35-queued
for state, queued in (("timer", 30), ("observer", 25)):
    try:
        slow_span(state, queued, interval=park_span)
    except ValueError:
        pass
    else:
        raise AssertionError("inconsistent receipt wait accepted")
for queued, overlap, before in ((25, 5, 4), (29, 1, 0), (32, 0, 0)):
    detail = slow_span("control", queued, unlock=entry["control_unlock"])
    assert (detail["phase"], detail["overlap_us"], detail["until_return_us"]) == ("unlock", overlap, before)
    assert detail["activity"]["cpu_ns"] == 1010 and detail["span_us"] == 7
span = mailbox_log[0][3]["dispatch_interval"]
assert slow_span("timer", 26, interval=span)["overlap_us"] == 4
assert "until_return_us" not in slow_span("observer", 26, interval=span)
assert slow_span("observer", 26, interval=span, observer_return=25)["until_return_us"] == 0
assert slow_span("observer", 26, interval=dict(span, activity=None))["activity"] is None
for state, queued, record in (("timer", 31, {}), ("control", 25, {}),
                              ("observer", 25, dict(observer_return=31))):
    try:
        slow_span(state, queued, interval=span, **record)
    except ValueError:
        pass
    else:
        raise AssertionError("invalid slow receipt interval")
assert pressure.receipt_post([3, 8, 26, 24], 23, 28)["path"] == "blocking"
assert pressure.receipt_post([1, 8, 26, 26], 23, 28)["path"] == "immediate"
for before, bad in ((b"2 8 26 34", b"2 0 26 26"), (b"2 8 26 34", b"2 1001 26 34"),
                    (b"2 8 26 34", b"2 8 26 35"), (b"2 8 26 34", b"3 8 26 34"),
                    (b"2 8 26 34", b"2 8 26 26"), (b"2 8 26 34", b"1 8 29 32"),
                    (b"2 8 26 34", b"4 8 26 34"), (b"23 24 29 30", b"22 24 29 30"),
                    (b"23 24 29 30", b"23 30 29 30"), (b"23 24 29 30", b"23 24 29 28"),
                    (b"1010 0 1", b"8100 0 1")):
    try:
        pressure.parse(post_row.replace(before, bad), False, 1, {}, 0, 0, dispatch=True, locks=True)
    except ValueError:
        pass
    else:
        raise AssertionError("invalid post or unlock accepted")
other_row = poll_row.replace(b"12 15 19", b"12 15 different_cpu 3 19")
other_log = []
pressure.parse(other_row, False, 1, {}, 0, 0, dispatch=True, locks=True, command_log=other_log)
other_poll = other_log[0][3]["receipt_poll"]
assert other_poll["other_cpu"] and other_poll["cpu_skips"] == 3
for corrupt in (other_row.replace(b"12 15 different", b"14 15 different"),
                other_row.replace(b"12 15 different", b"-1 15 different"),
                other_row.replace(b"12 14 100", b"12 -1 100"),
                other_row.replace(b"100 1 1 2", b"100 0 0 2"),
                other_row.replace(b"different_cpu 3", b"different_cpu -1")):
    try:
        pressure.parse(corrupt, False, 1, {}, 0, 0, dispatch=True, locks=True)
    except ValueError:
        pass
    else:
        raise AssertionError("invalid CPU placement accepted")
poll_sample = dict(published=83, deadline=82, queue=(28, 28, 78, 1, 1))
placed = stream_publication.poll_stats([(other_log[0][3], poll_sample)], 50)["different"]
assert placed["different_cpu_policy"] == placed["skipped_cpu"] == 1
poll_rows = [(poll_log[0][3], poll_sample)]
for cpu in (12, -1):
    updated = dict(poll, after_claim=False, claim_cpu=cpu, skipped=0)
    poll_rows.append((dict(poll_log[0][3], claimed_us=73, receipt_poll=updated), dict(published=-1)))
cpu_stats = stream_publication.poll_stats(poll_rows, 50)
assert cpu_stats["different"]["interrupt"] == cpu_stats["different"]["changed_poll_cpu"] == 1
assert cpu_stats["different"]["late"] == cpu_stats["different"]["slow_queue"] == 1
for placement in ("same", "unknown"):
    assert cpu_stats[placement]["absent"] == cpu_stats[placement]["claim_delayed"] == 1
    assert cpu_stats[placement]["grant_to_claim"]["max_us"] == 50
    assert cpu_stats[placement]["claim_after_poll"] == 1
# CPU labels describe the two endpoints. Only the activity sample can
# establish an involuntary switch in the surrounding unlock observation.
observations = []
for release, switches, sample in ((78, 2, poll_sample), (77, 1, poll_sample),
                                  (88, 0, dict(published=-1)), (88, None, poll_sample)):
    unlock = dict(releasing_us=28, released_us=release,
                  activity=None if switches is None else dict(involuntary=switches))
    observations.append((dict(poll_log[0][3], control_unlock=unlock), sample))
stats = stream_publication.poll_stats(observations, 50)["different"]
assert stats["control_unlocks"] == 4 and stats["sampled_unlocks"] == 3
assert stats["slow_unlocks"] == 3 and stats["involuntary_unlocks"] == 2
assert stats["slow_involuntary_unlocks"] == 1 and stats["slow_unlock_overlap"] == 2
assert stats["absent"] == 1 and stats["slow_queue"] == 3
empty_poll = [-1, -1, 100, 1, 2, 0, -1, -1, -1, 0, -1, -1]
assert "exit" not in pressure.receipt_poll(empty_poll, 23, 24)
record = [12, 12, 100, 1, 0, 1, 24, 123, 130, 2, 12, 12]
assert pressure.receipt_poll(record, 23, 24)["exit"] == "budget"
for reason, name in ((3, "check"), (4, "release")):
    assert pressure.receipt_poll(record[:7]+[33, 33, reason, 12, 12], 23, 24)["exit"] == name
for i, bad in ((0, -2), (1, 2**31), (2, 0), (2, 1001), (3, 2), (4, -1), (5, 0),
               (6, 23), (7, 124), (7, 122), (8, 122), (9, 0), (9, 5), (10, -2)):
    corrupt = record.copy()
    corrupt[i] = bad
    try:
        pressure.receipt_poll(corrupt, 23, 24)
    except ValueError:
        pass
    else:
        raise AssertionError("invalid poll accepted")
# An interior pair is classified by actual grant order, not argument order.
# Count a late claim only once, even when both claims miss.
for first_timer, second_timer, kind in ((False, False, "neither"), (True, False, "first"),
                                        (False, True, "second"), (True, True, "both")):
    def observation(rank, timer):
        signal = -3 if timer else 24 + rank
        return dict(timed_log[0][3], rank=rank, timer_wake=timer, notifying_us=signal,
                    notified_us=signal, claimed_us=28)
    log = [("z/0", 20, True, observation(0, first_timer)),
           ("a/0", 20, True, observation(1, second_timer))]
    stats = handoff.coincident_counts(log, ["a", "z"], 8)
    log[0][3]["start_limit_us"] = 27
    try:
        handoff.coincident_counts(log, ["a", "z"], 8)
    except ValueError:
        pass
    else:
        raise AssertionError("mismatched simultaneous slot limits accepted")
    log[0][3]["start_limit_us"] = 28
    assert stats["interior_grants"] == stats[f"timer_{kind}"] == stats[f"missed_timer_{kind}"] == 1
    denied = dict(log[1][3], claimed_us=-1, decision_us=28, timer_wake=False,
                  notifying_us=-1, notified_us=-1)
    log[1] = ("a/0", 20, True, denied)
    assert handoff.coincident_counts(log, ["a", "z"], 8)["interior_grants"] == 0
assert handoff.coincident_counts(pair_log, ["a", "z"], 20)["interior_grants"] == 0
for bad in (timed_row.replace(b"-3 -3", b"-3 -1"), timed_row.replace(b"-1 -1 -1", b"0 0 0"),
            timed_row.replace(b"0 20 28", b"0 0 28")):
    try:
        pressure.parse(bad, False, 1, {}, 0, 0, dispatch=True)
    except ValueError:
        pass
    else:
        raise AssertionError("invalid timer signal accepted")
assert stream_publication.absent_timing(dict(unpublished, planned=120, start=123, finish=140),
                                        {"z/0": (20, timed_log[0][3])}, "z/0") == (17, 0)
assert stream_publication.signal_overlap(None, 100, 120) == 0
assert stream_publication.signal_overlap((101, 111), 104, 120) == 7
assert stream_publication.signal_overlap((101, 111), 90, 100) == 0
other = paired["handoffs"]
for invalid in (dict(other, **{"a/0": dict(other["a/0"], domain=2)}),
                dict(other, **{"z/0": dict(other["z/0"], claimed_us=9)})):
    try:
        absent_signal(invalid)
    except ValueError:
        pass
    else:
        raise AssertionError("inconsistent unpublished handoff accepted")
for invalid in (shared.replace(b"9 10 11", b"9 -2 -2"), shared.replace(b"3 -2 -2", b"3 -2 4"),
                shared.replace(b"1 7 8", b"1 2 8"), shared.splitlines()[1]):
    try:
        pressure.parse(invalid, False, 1, {}, 0, 0, handoffs=True)
    except ValueError:
        pass
    else:
        raise AssertionError("invalid shared notification accepted")
assert ordered["handoffs"]["a/0"]["rank"] == 1
assert ordered["handoffs"]["z/0"] == dict(window=0, domain=1, rank=0, checked_us=1, decision_us=2, dispatched_us=3,
                                          notifying_us=4, notified_us=6, claimed_us=3)
for bad in (b"0 7 8 9 10 11", b"2 7 8 9 10 11", b"1 5 8 9 10 11", b"1 7 6 9 10 11",
            b"1 7 8 13 14 15", b"1 7 8 9 8 11", b"1 7 8 9 12 11", b"1 7 8 -1 -1 -1", b""):
    try:
        pressure.parse(burst.replace(b"1 7 8 9 10 11", bad), False, 1, {}, 0, 0, handoffs=True)
    except ValueError:
        pass
    else:
        raise AssertionError("invalid handoff order accepted")
handoff_rows = opening_rows(chain, [samples[0]+b" 0 3 3 3 4 5", samples[1],
                                   samples[2]+b" 0 3 5 -1 -1 -1"])
reported = pressure.parse(handoff_rows, False, 2, {}, 3, 0, handoffs=True)["handoffs"]
assert reported["a/0"]["claimed_us"] == 3 and reported["c/0"]["dispatched_us"] == -1
assert "b/0" not in reported


def crossing_sample(row, limit):
    sample = pressure.parse(row, False, 1, {}, 3, 0, handoffs=True)
    group, = handoff.crossings([dict(load=0, deployment="a", **sample)], ["a"], limit)
    return group["crossings"]


# Check equality at the deadline, a previous notification after a
# successful claim, and that the previous worker's claim never gates us.
late = burst.replace(b"1 0 12 0 0 0 0 0 15", b"0 0 -1 0 0 0 0 0 12").replace(
    b"10 11 0\n", b"10 11 0 missed_slot\n")
reject = late.replace(b"0 0 12 1 -5", b"0 0 -1 1 -5").replace(b"8 9 10 11", b"8 -1 -1 -1")
assert crossing_sample(reject, 6) == {"previous_notified": 1}
fallback = reject.replace(b"3 4 6 0", b"3 9 11 0")
assert crossing_sample(fallback, 8) == {"decision": 1}
flushed = pressure.parse(fallback, False, 1, {}, 3, 0, handoffs=True)["handoffs"]
assert flushed["z/0"]["deferred_past"] == "a/0" and flushed["a/0"]["flushed_us"] == 11
for corrupt in (fallback.replace(b"3 9 11", b"3 7 11"), fallback.replace(b"1 7 8", b"1 2 8"),
                fallback + b"0 c/0 1 0 14 0 0 0 0 0 15 1 -5 -1 0 0 1 2 10 11 12 13 14 0\n"):
    try:
        pressure.parse(corrupt, False, 1, {}, 3, 0, handoffs=True)
    except ValueError:
        pass
    else:
        raise AssertionError("invalid deferred wake chronology accepted")
assert crossing_sample(reject, 7) == {"checked": 1}
assert crossing_sample(reject, 8) == {"decision": 1}
assert crossing_sample(late, 9) == {"dispatched": 1}
assert crossing_sample(late, 12) == {"claim": 1}
assert crossing_sample(reject.replace(b"1 0 3 0", b"1 0 8 0"), 7) == {"checked": 1}
assert crossing_sample(reject, 1) == {"first_check": 1}
rejected = pressure.parse(reject, False, 1, {}, 3, 0, handoffs=True)
sample = dict(load=0, deployment="b", **rejected)
affected = {"c/0": {"root": "a/0"}, "c/1": {"root": "a/0"}, "d/1": {"root": "a/0"}}
group, = handoff.crossings([dict(sample, missing_bindings=affected), sample], ["a"], 6, "c")
assert group["consumers"] == {"previous_notified": 2} and group["counts"]["dispatcher_miss"] == 2
for row, limit in ((reject, 9), (late, 13), (late, 8), (late, 0)):
    try:
        crossing_sample(row, limit)
    except ValueError:
        pass
    else:
        raise AssertionError("incompatible start limit accepted")

with TemporaryDirectory() as tmp:
    root = Path(tmp)
    data = dict(cpus=[0, 1], windows=1, runs=[], audit_schedule=True, audit_timeline=True,
                audit_publication=True, audit_receipts=True, audit_bindings=True, audit_openings=True,
                audit_handoffs=True)
    for load in (0, 1, 2):
        for label in "abba":
            (root / f"{len(data['runs']):02d}-{load}-{label}.txt").write_bytes(burst)
            data["runs"].append(dict(load=load, deployment=label, **ordered))
    assert len(pressure.summarize(root, data)) == 6
    data.update(groups=pressure.summarize(root, data), inputs={})
    assert len(handoff.verify(root, data, ["a", "z"], 20)["groups"]) == 12
    for nodes, limit in ((["a"], 12), (["z", "missing"], 20)):
        try:
            handoff.verify(root, data, nodes, limit)
        except ValueError:
            pass
        else:
            raise AssertionError("unknown opening or inconsistent limit accepted")
    data["runs"][-1]["handoffs"] = {}
    for flags in ({}, {"audit_openings": False}):
        try:
            pressure.summarize(root, {**data, **flags})
        except ValueError:
            pass
        else:
            raise AssertionError("bad handoff audit accepted")

# Dispatcher CPU spans are bounded by independently rounded timestamps.
counters = b"6 1999 0 1 1001 1 0"
observed = burst.replace(b"10 11 0", b"10 11 " + counters + b" 0").replace(
    b"4 6 0", b"4 6 0 23 0 0 -1 -1 -1 0")
activity_run = pressure.parse(observed, False, 1, {}, 0, 0, activity=True)
# Later decisions share the window clock, even when their task names
# sort before the commands at the boundary.
miss = (b"0 a/1 0 0 -1 0 0 0 0 20 -1 1 -5 -1 0 0 1 "
        b"2 22 23 -1 -1 -1 19 30 0 1 -1 -1 -1 0 missed_slot\n")
opening_waits = observed.replace(b" 0\n", b" 0 -1 -1 -1 0\n")


def parse_wait(fields):
    timed = miss.replace(b" 0 missed_slot", b" " + fields + b" 0 missed_slot")
    return pressure.parse(opening_waits + timed, False, 1, {}, 3, 0, waits=True)


for code, expected in ((1, "timeout"), (2, "wake"), (3, "poll")):
    timed = parse_wait(f"{code} 13 17 19".encode())
    assert timed["handoffs"] == activity_run["handoffs"]
    assert timed["missed_dispatches"]["a/1"]["wait"] == dict(kind=expected, begin_us=13,
                                                             until_us=17, returned_us=19)
assert parse_wait(b"2 13 20 18")["missed_dispatches"]["a/1"]["wait"]["returned_us"] == 18
for invalid in (b"1 10 17 19", b"1 12 20 19", b"2 13 21 19", b"2 13 17 20", b"3 14 13 19",
                b"3 13 17 12", b"4 13 17 19", b"0 13 17 19", b""):
    try:
        parse_wait(invalid)
    except ValueError:
        pass
    else:
        raise AssertionError("invalid wait accepted")
later_run = pressure.parse(miss + observed, False, 1, {}, 3, 0, dispatch=True)
assert later_run["handoffs"] == activity_run["handoffs"]
row = later_run["missed_dispatches"]["a/1"]
assert row["offset_us"] == 20 and row["previous_us"] == 11 and not row["simultaneous"]
assert row["decision_us"] == 23 and row["supervision"]["involuntary"] == 1
for invalid in (miss.replace(b"20 -1", b"24 -1"), miss.replace(b"2 22", b"3 22"),
                miss.replace(b"19 30", b"10 30"), miss.replace(b"19 30", b"24 30")):
    try:
        pressure.parse(observed + invalid, False, 1, {}, 3, 0, dispatch=True)
    except ValueError:
        pass
    else:
        raise AssertionError("invalid later release accepted")
assert activity_run["handoffs"]["a/0"]["supervision"] == dict(cpu_ns=1999, voluntary=0, involuntary=1)
assert activity_run["handoffs"]["z/0"]["notification"] is None
for bad in (b"5 23 0 1 1001 1 0", b"8 23 0 1 1001 1 0", b"6 2000 0 1 1001 1 0",
            b"6 23 -1 0 1001 1 0", b"6 23 0 1 -1 -1 0", b"6 23 0 1 2000 0 0", b""):
    try:
        pressure.parse(observed.replace(counters, bad), False, 1, {}, 0, 0, activity=True)
    except ValueError:
        pass
    else:
        raise AssertionError("invalid thread reading accepted")

with TemporaryDirectory() as tmp:
    root = Path(tmp)
    data = dict(cpus=[0, 1], windows=1, runs=[], audit_schedule=True, audit_timeline=True,
                audit_publication=True, audit_receipts=True, audit_bindings=True, audit_openings=True,
                audit_handoffs=True, audit_activity=True)
    for load in (0, 1, 2):
        for label in "abba":
            (root / f"{len(data['runs']):02d}-{load}-{label}.txt").write_bytes(observed)
            data["runs"].append(dict(load=load, deployment=label, **activity_run))
    assert len(pressure.summarize(root, data)) == 6
    import stream_activity
    with TemporaryDirectory() as other:
        location = Path(other)
        series = dict(data, runs=[], audit_dispatch=True)
        for run in data["runs"]:
            label, load = run["deployment"], run["load"]
            (location / f"{len(series['runs']):02d}-{load}-{label}.txt").write_bytes(miss + observed)
            series["runs"].append(dict(later_run, load=load, deployment=label))
        assert len(pressure.summarize(location, series)) == 6
        series.update(groups=pressure.summarize(location, series), inputs={})
        pairs = handoff.verify(location, series, ["a", "z"], 20, coincident=True)["coincident"]
        assert [r["index"] for r in pairs] == list(range(12))
        assert all(r["same_start"] == r["adjacent"] == 1 and not r["crossed_in_first_signal"]
                   and not r["joined"] and not r["either_missed"] for r in pairs)
        for names in (["a"], ["a", "a"], ["a", "unknown"], ["a", "z"]):
            try:
                handoff.verify(location, series, names, 6, coincident=True)
            except ValueError:
                pass
            else:
                raise AssertionError("invalid pair accepted")
        log = []
        pressure.parse(shared, False, 1, {}, 0, 0, handoffs=True, command_log=log)
        stats = handoff.coincident_counts(log, ["a", "z"], 20)
        assert stats["joined"] == 1 and not stats["crossed_in_first_signal"]
        # The second command misses during a solo notification. Both
        # commands miss at the next common release in the same window.
        earlier = dict(ordered["handoffs"]["z/0"])
        skipped = dict(rank=1, window=0, domain=1, claimed_us=-1, decision_us=8)
        log = [("z/0", 0, False, earlier), ("a/0", 0, True, skipped),
               ("a/1", 20, True, dict(skipped, rank=2, decision_us=26,
                                       notifying_us=-1, notified_us=-1)),
               ("z/1", 20, True, dict(skipped, rank=3, decision_us=27))]
        stats = handoff.coincident_counts(log, ["z", "a"], 6)
        assert stats["both_missed"] == stats["crossed_in_first_signal"] == 1
        assert stats["either_missed"] == 2 and stats["missed"] == {"a": 2, "z": 1}
        later = handoff.verify(location, series, ["a"], 2, later=True)["later_misses"]
        assert len(later) == 6
        for result in later:
            assert result["crossings"] == {"supervision": 2}
            assert result["counts"] == dict(missed=2, supervision_measured=2, supervision_switched=2)
        source = dict(series["runs"][0], missing_bindings={"z/1": {"root": "a/1"}})
        for change, label in ((dict(offset_us=8, simultaneous=True), "same_release"),
                              (dict(offset_us=8), "earlier_release"), (dict(offset_us=17), "before_check"),
                              (dict(offset_us=21), "decision"),
                              (dict(claimed_us=25, dispatched_us=24, offset_us=22), "dispatched"),
                              (dict(claimed_us=25, dispatched_us=23, offset_us=23), "claim")):
            run = dict(source, missed_dispatches={"a/1": dict(row, **change)})
            result, = handoff.later_crossings([run], ["a"], 2, "z")
            assert result["crossings"] == result["consumers"] == {label: 1}
        for fields, label in ((b"1 13 17 19", "timeout_crossed"), (b"2 13 20 18", "after_wait"),
                              (b"3 13 20 19", "poll_crossed"), (b"0 -1 -1 -1", "no_wait")):
            entry = parse_wait(fields)["missed_dispatches"]["a/1"]
            run = dict(source, missed_dispatches={"a/1": dict(entry, offset_us=17)})
            result, = handoff.later_crossings([run], ["a"], 2)
            assert result["counts"][label] == 1
        for node, limit in (("absent", 2), ("a", 0), ("a", 4)):
            try:
                handoff.later_crossings([source], [node], limit)
            except ValueError:
                pass
            else:
                raise AssertionError("incorrect limit or unknown node accepted")
        series["runs"][-1]["missed_dispatches"] = {}
        try:
            pressure.summarize(location, series)
        except ValueError:
            pass
        else:
            raise AssertionError("changed missed dispatch accepted")
    data.update(groups=pressure.summarize(root, data), inputs={})
    stats = stream_activity.verify(root, data, 11)["groups"]
    assert len(stats) == 12
    for row in stats:
        if row["phase"] == "notification":
            assert row["total"]["intervals"] == 4 and row["total"]["measured"] == 2
            assert row["crossing"] == dict(intervals=2, measured=2, median_us=1, max_us=1,
                                          median_cpu_ns=1001, voluntary=2, involuntary=0, either=2)
        else:
            assert row["total"]["involuntary"] == 2 and not row["crossing"]["intervals"]
    # At the exact start of the notification the threshold has already
    # been reached. A missing reading must not be counted as zero CPU.
    assert not any(s["crossing"]["intervals"] for s in stream_activity.intervals(data["runs"], 10))
    absent = stream_activity.intervals(data["runs"], 6)[0]["crossing"]
    assert absent["intervals"] == 2 and not absent["measured"] and absent["median_cpu_ns"] is None
    # Canonical order is reversed. Between notification return and
    # entering the next check, measure a gap without billing either call.
    gap = observed.replace(b"1 7 8 9 10 11 6 1999", b"1 8 8 9 10 11 7 1999")
    gap_run = dict(pressure.parse(gap, False, 1, {}, 0, 0, activity=True), load=0, deployment="a")
    first, later = sorted(stream_activity.before_checks([gap_run], 7), key=lambda r: not r["first"])
    assert first["first"] and not first["crossing"]["intervals"]
    assert not later["first"] and later["crossing"] == dict(intervals=1, median_us=1, max_us=1)
    assert not any(g["crossing"]["intervals"] for g in stream_activity.before_checks([gap_run], 6))
    assert not any(g["crossing"]["intervals"] for g in stream_activity.intervals([gap_run], 7))
    assert stream_activity.verify(root, data, 7)["before_checks"] == stream_activity.before_checks(data["runs"], 7)
    # Track windows independently, even if a concurrent claim comes late.
    later_rows = {key: dict(r, window=1, claimed_us=99) for key, r in gap_run["handoffs"].items()}
    mixed = dict(gap_run, openings=gap_run["openings"] + [dict(gap_run["openings"][0], window=1)],
                 handoffs={**gap_run["handoffs"], **{key + "x": r for key, r in later_rows.items()}})
    assert stream_activity.before_checks([mixed], 7)[0]["crossing"] == dict(intervals=2, median_us=1, max_us=1)
    # An earlier skipped dispatch has no notification.
    skipped = {**gap_run["handoffs"]["z/0"], "notified_us": -1, "claimed_us": -1,
               "dispatched_us": -1, "notifying_us": -1, "notification": None}
    modified = dict(gap_run, handoffs={**gap_run["handoffs"], "z/0": skipped})
    assert stream_activity.before_checks([modified], 3)[0]["crossing"]["median_us"] == 5
    stopped = {**skipped, "checking_us": -1, "checked_us": -1, "supervision": None}
    assert not stream_activity.before_checks([dict(gap_run, handoffs={"z/0": stopped})], 1)
    for bad in (dict(audit_activity=False), dict(groups=[])):
        try:
            stream_activity.verify(root, {**data, **bad}, 11)
        except ValueError:
            pass
        else:
            raise AssertionError("invalid dispatcher interval evidence accepted")
    data["runs"][-1]["handoffs"]["a/0"]["notification"]["voluntary"] = 2
    for flags in ({}, {"audit_handoffs": False}):
        try:
            pressure.summarize(root, {**data, **flags})
        except ValueError:
            pass
        else:
            raise AssertionError("changed thread activity accepted")

contract = {}
linked = pressure.parse(chain, False, 2, contract, 3, 0, bindings=True)
links = linked["missing_bindings"]
assert links["b/0"] == dict(port="sensor", producer="a/0", scope="remote", root="a/0",
                             outcome="worker_miss", hops=1, prior_window=False)
assert links["c/0"] == dict(port="pose", producer="b/0", scope="local", root="a/0",
                             outcome="worker_miss", hops=2, prior_window=True)
for invalid in (chain.replace(b"sensor sensor", b"wrong sensor"),
                chain.replace(b"pose b/0", b"pose c/0"), chain.replace(b"pose b/0", b"pose a/0"),
                chain.replace(b"1 pose", b"2 pose b/0 pose"), chain.replace(b"1 pose", b"-1 pose"),
                chain.replace(b"0 sensor sensor", b"1 sensor a/0 sensor sensor")):
    try:
        pressure.parse(invalid, False, 2, contract.copy(), 3, 0, bindings=True)
    except ValueError:
        pass
    else:
        raise AssertionError("changed local binding accepted")
with TemporaryDirectory() as tmp:
    root = Path(tmp)
    data = dict(cpus=[0, 1], windows=2, runs=[], audit_schedule=True, audit_timeline=True,
                audit_publication=True, audit_receipts=True, audit_bindings=True)
    for load in (0, 1, 2):
        for label in "abba":
            (root / f"{len(data['runs']):02d}-{load}-{label}.txt").write_bytes(chain)
            data["runs"].append(dict(load=load, deployment=label, **linked))
    import stream_impact
    # Across builds the binary and process layout must move together, even
    # when the layout is unchanged. Rebuild every chain from raw receipts.
    with TemporaryDirectory() as other:
        second = Path(other)
        for file in root.glob("*.txt"):
            (second / file.name).write_bytes(file.read_bytes())
        binaries = [root / "before", root / "after"]
        for file in binaries:
            file.write_bytes(file.name.encode())
        old, new = (pressure.sha(file.read_bytes()) for file in binaries)
        inputs = dict(a_binary=old, b_binary=new, a="2"*64, b="2"*64, dag="3"*64,
                      mock="4"*64, a_processes="5"*64, b_processes="5"*64)
        batch = dict(data, inputs=inputs, windows_b=2, groups=pressure.summarize(root, data))
        (root / "results.json").write_text(json.dumps(batch))
        swapped = dict(inputs, a_binary=new, b_binary=old)
        reverse = dict(batch, inputs=swapped)
        (second / "results.json").write_text(json.dumps(reverse))
        paired = stream_orders.compare(root, second, binaries)
        rows = paired["results"]
        assert len(rows) == 6 and {row["binary"] for row in rows} == {old, new}
        for row in rows:
            for consumer in ("b", "c"):
                assert row["missing_roots"][consumer] == {"a": 4}
                assert row["nodes"][consumer]["missing"] == 4
        assert not stream_orders.check_loss(paired, "a", ["b", "c"])["regressions"]
        for names in ([], ["absent"], ["a"], ["b", "b"]):
            try:
                stream_orders.check_loss(paired, "a", names)
            except ValueError:
                pass
            else:
                raise AssertionError("invalid loss check accepted")
        # A different failure can hide missing input. Check completion too.
        trial = json.loads(json.dumps(paired))
        for row in trial["results"]:
            row["nodes"]["c"]["tasks"] += 1
            row["nodes"]["c"]["completed"] += 1
        after = next(x for x in trial["results"] if x["load"] == 0 and x["binary"] == new)
        after["missing_roots"]["c"]["a"] -= 1
        after["nodes"]["c"]["missing"] -= 1
        after["nodes"]["c"]["completed"] -= 1
        regressions = stream_orders.check_loss(trial, "a", ["b", "c"])["regressions"]
        assert len(regressions) == 1 and regressions[0]["metric"] == "uncompleted"
        assert regressions[0]["node"] == "c" and regressions[0]["load"] == 0
        after["nodes"]["c"]["completed"] += 1
        after["nodes"]["b"]["absent_ports"] += 1
        after["nodes"]["a"]["absent_ports"] += 1
        assert [item["metric"] for item in stream_orders.check_loss(
            trial, "a", ["c"])["regressions"]] == ["absent_ports"]
        edited = json.loads(json.dumps(reverse))
        edited["groups"][0]["missing_roots"]["c"] = {"b": 2}
        for changes, paths in ((reverse, None), (reverse, binaries[::-1]), (batch, binaries),
                               (dict(reverse, audit_receipts=False), binaries), (edited, binaries)):
            (second / "results.json").write_text(json.dumps(changes))
            try:
                stream_orders.compare(root, second, paths)
            except ValueError:
                pass
            else:
                raise AssertionError("unverified paired binding series accepted")
    shifted = {1: dict(window=4, domain=1, begin_us=90, accepted_us=8, opened_us=9, checked_us=11),
               2: dict(window=4, domain=2, begin_us=90, accepted_us=15, opened_us=17, checked_us=18)}
    missed = dict(window=4, domain=1, offset_us=10, decision_us=12)
    # A shifted release and its threshold are both relative to the
    # producer's opening. Equality already exhausts the start budget.
    claim = dict(missed, checking_us=11, checked_us=11, dispatched_us=12, claimed_us=15, rank=0, start_limit_us=15)
    crossed = stream_impact.missed_path(shifted[1], claim)
    assert crossed["crossing"] == "claimed" and crossed["margin_us"]["claimed"] == 0
    assert crossed["limit_us"] == 15
    denied = dict(claim, checked_us=-1, dispatched_us=-1, claimed_us=-1, start_limit_us=12)
    assert stream_impact.missed_path(shifted[1], denied)["crossing"] == "decision"
    cold = dict(denied, offset_us=0, start_limit_us=8)
    assert stream_impact.missed_path(shifted[1], cold)["crossing"] == "activation"
    for invalid in (missed, dict(claim, window=5), dict(claim, domain=2), dict(claim, start_limit_us=10),
                    dict(claim, start_limit_us=16)):
        try:
            stream_impact.missed_path(shifted[1], invalid)
        except ValueError:
            pass
        else:
            raise AssertionError("invalid missed root accepted")
    try:
        stream_impact.verify(root, data, "c", start_limits=True)
    except ValueError as e:
        assert "wait audits" in str(e)
    else:
        raise AssertionError("root deadline analysis without recorded limits")
    assert stream_impact.opening_delays(shifted, missed, 100) == dict(
        observed_domains=2, first_accepted_us=-2, last_accepted_us=5, accepted_us=-2,
        opened_us=-1, checked_us=1, decision_us=2)
    assert stream_impact.opening_delays(shifted, dict(domain=2, window=4, decision_us=20), 90)["accepted_us"] == 15
    for change in (dict(domain=3), dict(window=5), dict(offset_us=11), dict(decision_us=10)):
        try:
            stream_impact.opening_delays(shifted, {**missed, **change}, 100)
        except ValueError:
            pass
        else:
            raise AssertionError("wrong root opening")
    data["groups"] = pressure.summarize(root, data)
    data["inputs"] = {}
    for group in data["groups"]:
        assert group["missing_roots"] == {"b": {"a": 2}, "c": {"a": 2}}
    impacts = stream_impact.verify(root, data, "c")["groups"]
    assert len(impacts) == 6
    assert all(r["instances"] == r["consumers"] == 2 and r["max_consumers"] == 1
               and r["root"] == "a" and r["outcome"] == "worker_miss" for r in impacts)
    assert not stream_impact.verify(root, data, "a")["groups"]
    # The missing chain crosses a window and must use the root's time.
    observed = stream_impact.verify(root, data, "c", peer="b")
    assert observed["peer"] == "b" and observed["groups"] == impacts
    assert sorted(observed["root_timings"], key=lambda x: x["run"]) == [
        dict(run=i, root="a/0", consumers=1, planned_us=0, start_us=-1, finish_us=3,
             limits=["missed_slot"]) for i in range(12)]
    timing = {}
    pressure.parse(chain.replace(b"-1 0 0 0 0 0 3 0 missed_slot", b"1 0 0 0 0 0 3 0 budget deadline"),
                   False, 2, {}, 3, 0, bindings=True, root_log=timing)
    assert timing == {"a/0": dict(planned_us=0, start_us=1, finish_us=3, limits=["budget", "deadline"])}
    try:
        pressure.parse(chain, False, 2, {}, 3, 0, root_log={})
    except ValueError as e:
        assert "binding audit" in str(e)
    else:
        raise AssertionError("accepted root timing without bindings")
    assert len(observed["reservations"]) == 18
    for row in observed["reservations"]:
        assert row["planned"] == 2
        assert row["reservation"] == ("self" if row["root"] == "b" else "other")
        if row["root"] == "a":
            assert row["instances"] == row["consumers"] == 2
            assert row["outcomes"] == {"worker_miss": 2}
        else:
            assert not row["instances"] and not row["consumers"] and not row["outcomes"]
    try:
        stream_impact.verify(root, data, "c", peer="unknown")
    except ValueError as e:
        assert "unknown peer" in str(e)
    else:
        raise AssertionError("unknown peer accepted")
    sample = dict(load=0, deployment="a", missing_bindings={"c/0": links["c/0"], "c/1": links["c/0"]})
    split = stream_impact.reservations([sample, sample],
        {"a/0": (10,), "a/1": (110,), "b/0": (10,), "c/0": (20,), "c/1": (120,)}, "c", "b")
    same, = [r for r in split if r["reservation"] == "same"]
    assert same["root"] == "a" and same["planned"] == same["instances"] == 2
    assert same["consumers"] == 4 and same["max_consumers"] == 2
    assert same["outcomes"] == {"worker_miss": 2}
    assert stream_impact.impact([sample, sample], "c") == [
        dict(load=0, deployment="a", root="a", outcome="worker_miss",
             instances=2, consumers=4, max_consumers=2)]
    for bad, node in ((dict(data, audit_bindings=False), "c"), (dict(data, groups=[]), "c"), (data, "z")):
        try:
            stream_impact.verify(root, bad, node)
        except ValueError:
            pass
        else:
            raise AssertionError("unverified root evidence accepted")
    data["runs"][0]["missing_bindings"] = {}
    try:
        pressure.summarize(root, data)
    except ValueError as e:
        assert "changed missing bindings" in str(e)
    else:
        raise AssertionError("changed first missing port accepted")
