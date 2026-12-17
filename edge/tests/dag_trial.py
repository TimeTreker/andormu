"""Exercise real workers on a small roomy plan so fault outcomes are observable."""

import json
from pathlib import Path
import runpy
import subprocess
import sys
from tempfile import TemporaryDirectory

exe, mode = sys.argv[1:]
header = "apiVersion: andormu.edge/v1\nname: sensor\nrevision: 1\n"
with TemporaryDirectory() as work:
    root = Path(work)

    def write(kind, spec):
        path = root / (kind + ".yaml")
        path.write_text(header + f"kind: {kind}\nspec:\n" + spec)
        return path

    dag = write("DAG", """  nodes:
    source: {operator: input, output: Sample, source: true, period: 100000, budget: 25000, deadline: 30000}
    sink:
      operator: consume
      output: Data
      period: 100000
      phase: 60000
      budget: 25000
      deadline: 30000
      inputs: {in: {from: source, type: Sample, max_age: 65000}}
""")
    deployment = write("Deployment", """  window_us: 100000
  clock_epoch: 1
  calibration: 1
  lanes: {source: producer, sink: consumer}
""")
    mock = write("Mock", """  operators:
    input: {id: tick}
    consume: {result: in.id}
""")

    script = Path(__file__).resolve().parents[1] / "tools" / "qualification_report.py"
    checks = runpy.run_path(str(script))

    def verify_events(proc, stream, stopped):
        trace = root / "supervised.jsonl"
        log = root / "events.jsonl"
        trace.write_text(proc.stdout)
        log.write_text(proc.stderr)
        cmd = [sys.executable, script, "--event-log", log, "--require-pass", trace]
        verdict = subprocess.run(cmd, capture_output=True, text=True, timeout=5)
        assert verdict.returncode == (1 if stopped else proc.returncode), verdict
        if stopped:
            return
        assert checks["measure"](trace, log)["counts"]["verified_events"] == len(stream)
        if not stream:
            return
        warn, late = stream
        different = "1" if warn["session"] != "1" else "2"
        for invalid in ([], [warn], [late, warn], [warn, warn, late],
                        [warn, dict(late, task="other/0")], [dict(warn, output="published"), late],
                        [warn, dict(late, boot="0")], [dict(warn, domain=True), late],
                        [dict(warn, session=different), dict(late, session=different)],
                        [warn, dict(late, excess_us=-1)], [warn, dict(late, exclusive=True)],
                        [dict(warn, action="drop"), late], [warn, dict(late, in_flight=1)]):
            log.write_text("".join(json.dumps(e)+"\n" for e in invalid))
            try:
                checks["measure"](trace, log)
            except ValueError:
                continue
            raise AssertionError(f"invalid event stream accepted: {invalid}")

    def run(profile, code, events=False, supervised=False, deadline_action="drop", worker_time=False):
        file = write("Qualification", profile)
        proc = subprocess.run([exe, "qualify", dag, deployment, mock, "--windows", "5",
                               "--profile", file, *(["--events"] if events else []),
                               *(["--worker-time"] if worker_time else []),
                               *(["--supervised"] if supervised else [])],
                              capture_output=True, text=True, timeout=20)
        assert proc.returncode == code, (proc.stderr, proc.stdout)
        if code == 1:
            assert not proc.stdout and proc.stderr, proc
            return
        records = [json.loads(line) for line in proc.stdout.splitlines()]
        summary = records.pop()
        assert summary["tasks"] == len(records) == 10
        assert summary["clock"] == "steady" and summary["supervised"] == supervised
        assert summary["worker_time"] == worker_time
        for row in records:
            assert ("worker_time" in row) == (worker_time and row["started_us"] is not None)
        if events:
            stream = [json.loads(line) for line in proc.stderr.splitlines()]
            if supervised:
                verify_events(proc, stream, summary["timing_stopped"])
            if code == 0:
                assert not stream and summary["events"]
                return {r["task"]: r for r in records}, summary
            assert summary["events"] and len(stream) == 2, stream
            assert [e["constraint"] for e in stream] == ["budget", "deadline"]
            assert [e["severity"] for e in stream] == ["warning", "error"]
            assert [e["action"] for e in stream] == ["warn", deadline_action]
            if supervised:
                assert all(e[key] == summary[key] for e in stream for key in ("domain", "session", "boot"))
                assert all(e["domain"] == 1 and int(e["boot"]) and int(e["session"]) for e in stream)
            assert stream[1]["output"] == "suppressed" and stream[1]["limit_us"] == 330000
            for event in stream:
                assert event["task"] == "source/3" and event["lane"] == "producer"
                assert event["excess_us"] == event["observed_us"] - event["limit_us"] > 0
        return {r["task"]: r for r in records}, summary

    gpu = "  workloads: {source: {gpu_bytes: 65536, gpu_passes: 8}}"
    if mode == "cuda":
        data, summary = run(gpu, 0)
        load = summary["workloads"]["source"]
        assert load["gpu_bytes"] == 65536 and load["gpu_passes"] == 8
        assert load["runs"] == 5 and load["gpu_errors"] == 0
        assert data["sink/4"]["output"] == {"result": 4}
        for i in range(5):
            row = data[f"source/{i}"]
            job = row["gpu"]
            assert job["status"] == "completed" and job["generation"] == i+1
            assert row["started_us"] <= job["consumed_us"] <= job["latest_us"]
            assert job["consumed_us"] <= job["completed_us"] <= row["finished_us"]
        explicit = "  gpu_lanes: {producer: {device: 0}}\n" + gpu
        if sys.platform.startswith("linux"):
            data, summary = run(explicit, 0, supervised=True)
            assert summary["workloads"]["source"]["runs"] == 5
            assert data["sink/4"]["output"] == {"result": 4}
            assert data["source/4"]["gpu"]["status"] == "completed"
        data, summary = run("""  gpu_lanes: {consumer: {device: 0}}
  workloads: {sink: {gpu_bytes: 65536, gpu_passes: 8}}
  faults: [{source: source, tick: 1, action: drop}, {source: source, tick: 4, action: drop}]
""", 3)
        for i in (1, 4):
            skipped = data[f"sink/{i}"]["gpu"]
            assert skipped["status"] == "cancelled" and "consumed_us" not in skipped
        assert data["sink/2"]["gpu"]["status"] == "completed"
        assert summary["workloads"]["sink"]["runs"] == 3
        # Exactly zero grant slack. CPU work guarantees the submit is too late.
        dag.write_text(dag.read_text().replace("deadline: 30000}", "deadline: 25000}"))
        data, summary = run(explicit.replace("gpu_bytes:", "cpu_iterations: 200000, gpu_bytes:"), 3)
        assert summary["workloads"]["source"]["gpu_errors"] == 5
        for i in range(5):
            row = data[f"source/{i}"]
            assert row["gpu"]["status"] == "expired" and "consumed_us" not in row["gpu"]
            assert row["output"] is None
        sys.exit(0)
    if mode == "cpu":
        run(gpu, 1)
        if sys.platform.startswith("linux"):
            run(gpu, 1, supervised=True)

    for bad in ("workloads: {absent: {cpu_iterations: 1}}", "workloads: {sink: {gpu_bytes: 4}}",
                "workloads: {sink: {cpu_iterations: 0}}", "workloads: {sink: {memory_bytes: 16777217}}",
                "workloads: {sink: {gpu_bytes: 3, gpu_passes: 2}}",
                "gpu_lanes: {producer: {device: -1}}\n" + gpu,
                "gpu_lanes: {consumer: {device: 0}}\n" + gpu,
                "gpu_lanes: {producer: {device: 0}, consumer: {device: 0}}\n" + gpu,
                "faults: [{source: sink, tick: 1, action: drop}]",
                "faults: [{source: source, tick: 4, action: reorder}]",
                "faults: [{source: source, tick: 0, action: delay, delay_us: 1000001}]",
                "faults: [{source: source, tick: 0, action: drop, delay_us: 1}]",
                "faults: [{source: source, tick: 1, action: reorder}, {source: source, tick: 2, action: drop}]"):
        run("  " + bad, 1)

    data, s = run("""  workloads:
    source: {cpu_iterations: 30, memory_bytes: 1024}
  faults:
    - {source: source, tick: 0, action: drop}
    - {source: source, tick: 1, action: reorder}
    - {source: source, tick: 3, action: delay, delay_us: 45000}
""", 3, events=True)
    assert s["fault_events"] == s["applied_events"] == 4 and not s["timing_pass"]
    assert s["workloads"]["source"]["runs"] == 5
    assert s["workloads"]["source"]["digest"] != 1
    assert data["source/0"]["issue"] == data["source/1"]["issue"] == "callback_failed"
    assert data["source/2"]["fault"]["earlier"] == "source/1"
    assert data["source/2"]["fault"]["action"] == "reject_old"
    assert data["source/3"]["issue"] == "deadline" and data["source/3"]["output"] is None
    for k in (0, 1, 3):
        assert data[f"sink/{k}"]["issue"] == "missing_input"
        assert data[f"sink/{k}"]["output"] is None
    for k in (2, 4):
        assert data[f"sink/{k}"]["output"] == {"result": k}

    # Policies apply without the JSONL event observer. A stopped run retires
    # unissued slots early and must remain readable by the report tool.
    spec = dag.read_text()
    if sys.platform.startswith("linux"):
        run("  workloads: {source: {cpu_iterations: 30}}", 0, events=True, supervised=True)
    for action in ("degrade", "stop"):
        dag.write_text(spec.replace("  nodes:", f"  timeout_policy: {{deadline: {action}}}\n  nodes:")
                           .replace("operator: consume", "operator: consume\n      skip_on_degrade: true"))
        data, totals = run("  faults: [{source: source, tick: 1, action: delay, delay_us: 45000}]", 3)
        assert totals["degraded"] == (action == "degrade")
        assert totals["timing_stopped"] == (action == "stop")
        assert data["source/1"]["issue"] == "deadline" and data["source/1"]["output"] is None
        assert data["sink/4"]["outcome"] == "cancelled"
        assert data["source/4"]["outcome"] == ("cancelled" if action == "stop" else "completed")
        trace = root / "run.jsonl"
        trace.write_text("".join(json.dumps(r)+"\n" for r in [*data.values(), totals]))
        subprocess.run([sys.executable, script, "--html", root / "report.html", trace], check=True)
        if sys.platform.startswith("linux"):
            data, totals = run("  faults: [{source: source, tick: 3, action: delay, delay_us: 45000}]",
                               3, events=True, supervised=True, deadline_action=action)
            assert totals["degraded"] == (action == "degrade")
            assert totals["timing_stopped"] == (action == "stop")
            assert data["source/3"]["issue"] == "deadline" and data["source/3"]["output"] is None
            assert data["sink/4"]["outcome"] == "cancelled"
            assert data["source/4"]["outcome"] == ("cancelled" if action == "stop" else "completed")

    if sys.platform.startswith("linux"):
        deployment.write_text(deployment.read_text().replace("  lanes:",
            "  cpu:\n    adaptive_wait: {min_us: 300, max_us: 500, max_polling_workers: 1, "
            "poll_policy: fair_share, worker_lead: {min_us: 50, max_us: 200}, pressure: {window: 1, late_us: 40000, "
            "enter: 1, exit: 0, dispatcher_min_us: 400, worker_max_us: 100}}\n  lanes:"))
        data, totals = run("  faults: [{source: source, tick: 3, action: delay, delay_us: 45000}]",
                           3, events=True, supervised=True, deadline_action="stop")
        wait = totals["cpu"]["adaptive_wait"]
        assert wait["samples"] > 0
        assert wait["worker_lead"] == dict(min_us=50, max_us=200)
        assert wait["poll_policy"] == "fair_share"
        assert wait["pressure"]["late"] == 0  # callback delay alone does not count
        assert wait["pressure"]["samples"] == sum(
            r["dispatched_us"] is not None or r["issue"] == "missed_slot" for r in data.values())
        assert 50 <= wait["worker_min_us"] <= wait["worker_max_us"] == 200
        assert 300 <= wait["dispatcher_min_us"] <= wait["dispatcher_max_us"] == 500
        assert totals["timing_stopped"] and data["source/4"]["outcome"] == "cancelled"

        # Independent lanes, disjoint nominal reservations. A late callback
        # holds the permit through both timing events until its receipt.
        dag.write_text(spec.replace("      inputs: {in: {from: source, type: Sample, max_age: 65000}}",
                                    "      source: true\n      min_execution_us: 1000"))
        mock.write_text(mock.read_text().replace("result: in.id", "result: tick"))
        deployment.write_text(deployment.read_text().replace("  cpu:\n",
            "  cpu:\n    admission: {max_in_flight: 1, reserve_cpus: 0}\n"))
        for supervised in (False, True):
            data, totals = run("  faults: [{source: source, tick: 1, action: delay, delay_us: 80000}]",
                               3, supervised=supervised, worker_time=True)
            sample = data["source/1"]["worker_time"]
            wall = sample["returned_us"] - sample["entered_us"]
            assert wall >= 79999 and 0 <= sample["cpu_ns"] < (wall - 40000)*1000
            assert totals["cpu"]["admission"] == dict(max_in_flight=1, reserve_cpus=0, peak_in_flight=1)
            assert totals["capacity_rejections"] == 1 and totals["missed_slots"] == 0
            stats = totals["receipts"]
            assert stats["inline_retired"] == (0 if supervised else 9)
            if supervised:
                assert stats["scheduler_syncs"] == 9
            else:
                assert stats["scheduler_syncs"] <= 1
            assert data["sink/1"]["issue"] == "capacity" and data["sink/1"]["dispatched_us"] is None
            assert "pressure_order" not in data["sink/1"]
            pressure = totals["cpu"]["adaptive_wait"]["pressure"]
            assert pressure["samples"] == 9 and pressure["late"] == 0
            assert data["sink/1"]["cpu_start_limit_us"] == 184001
            assert data["sink/2"]["output"] == {"result": 2}
            def changed_wait(**updates):
                cpu = totals["cpu"]
                return dict(totals, cpu=dict(cpu, adaptive_wait={**cpu["adaptive_wait"], **updates}))

            for total, expected in ((totals, 0), (dict(totals, capacity_rejections=0), 1),
                                    (changed_wait(worker_max_us=201), 1),
                                    (changed_wait(dispatcher_min_us=299), 1),
                                    (changed_wait(max_lead_us=200), 1),
                                    (changed_wait(worker_lead={"min_us": 0, "max_us": 200}), 1),
                                    (dict(totals, cpu={}), 1)):
                trace.write_text("".join(json.dumps(r)+"\n" for r in [*data.values(), total]))
                cli = subprocess.run([sys.executable, script, "--html", root / "report.html", trace],
                                     capture_output=True, text=True)
                assert cli.returncode == expected, cli.stderr
