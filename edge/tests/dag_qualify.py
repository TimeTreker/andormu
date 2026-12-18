"""Check the steady-clock trace without assuming a quiet CI host."""

import json
from collections import Counter
import runpy
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

exe, app = sys.argv[1], Path(sys.argv[2])
command = [exe, "qualify", app / "dag.yaml", app / "deployment.yaml", app / "mock.yaml"]


def run(*args, bad=False, deployment="deployment.yaml"):
    cmd = command.copy()
    cmd[3] = app / deployment
    result = subprocess.run([*cmd, *args], capture_output=True, text=True, timeout=10)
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
    assert summary["end_to_end_misses"] == sum(
        r["started_us"] is not None and r["end_to_end_deadline_us"] is not None and
        r["finished_us"] > r["end_to_end_deadline_us"] for r in rows)
    clean = summary["completed"] == len(rows) and summary["overruns"] == 0
    assert summary["timing_pass"] == clean == (result.returncode == 0)
    if "--events" in args:
        messages = [json.loads(line) for line in result.stderr.splitlines()]
        timers = [m for m in messages if m["kind"] == "timing"]
        assert len({(m["task"], m["constraint"]) for m in timers}) == len(timers)
        for name, key in (("budget", "overruns"), ("deadline", "deadline_misses"),
                          ("end_to_end", "end_to_end_misses"),
                          ("missed_slot", "missed_slots")):
            assert sum(m["constraint"] == name for m in timers) == summary[key]
        if "--progress" in args:
            assert messages[-1]["kind"] == "progress" and messages[-1]["retired"] == 232
    elif "--progress" in args:
        affected = sum(r["outcome"] != "completed" or r["overrun"] for r in rows)
        assert f"retired=232/232 affected={affected}" in result.stderr
    seen = {}
    for r in rows:
        assert r["kind"] == "receipt" and r["task"] not in seen
        assert r["release_us"] <= r["planned_us"] <= r["decision_us"] <= r["retired_us"]
        assert r["planned_us"] < r["slot_end_us"] <= r["deadline_us"]
        assert (r["outcome"] == "completed") == (r["output"] is not None)
        if r["started_us"] is not None:
            oldest = min((seen[p]["origin_us"] for p in r["bindings"].values()), default=r["release_us"])
            assert r["origin_us"] == oldest
            if r["task"].startswith("control/"):
                assert r["end_to_end_deadline_us"] == oldest + 172000
                assert r["output"] is None or r["finished_us"] <= oldest + 172000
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


_, baseline = run("--windows", "3")
_, warm = run("--windows", "3", "--wake-ahead-us", "500")
assert baseline["plan"] == warm["plan"] and warm["wake_ahead_us"] == 500
assert baseline["wake_ahead_us"] == 0 and not baseline["progress"]
timed, adaptive = run("--windows", "3", "--profile", app / "load.yaml",
                      deployment="deployment-adaptive.yaml")
assert adaptive["plan"] != baseline["plan"] and adaptive["wake_ahead_us"] == 0
wait = adaptive["cpu"]["adaptive_wait"]
assert wait["max_polling_workers"] == 6 and wait["samples"] > 0
assert wait["min_us"] <= wait["min_lead_us"] <= wait["max_lead_us"] == wait["max_us"]
run("--windows", "3", "--wake-ahead-us", "1", deployment="deployment-adaptive.yaml", bad=True)
run("--windows", "3", "--wake-ahead-us", "1001", bad=True)
samples, totals = run("--windows", "3", "--progress")
assert totals["progress"]
run("--windows", "3", "--events", "--progress")
with TemporaryDirectory() as folder:
    path = Path(folder)
    trace, report, html = path/"test.jsonl", path/"report.json", path/"report.html"
    script = Path(__file__).resolve().parents[1]/"tools"/"qualification_report.py"
    checks = runpy.run_path(str(script))

    # A rejected mailbox claim may precede the scheduler's next observation.
    claim = dict(task="job/0", lane="unit", issue="missed_slot", cpu_start_limit_us=7, output=None,
                 dispatched_us=1, started_us=None, finished_us=8, bindings={})
    alert = dict(lane="unit", limit_us=7, observed_us=8, excess_us=1, in_flight=True, action="drop",
                 severity="error", output="suppressed", exclusive=True, port="")
    checks["check_events"](claim, {"missed_slot": alert})
    checks["check_events"](claim, {"missed_slot": dict(alert, observed_us=7, excess_us=0)})
    for invalid in (dict(observed_us=12, excess_us=5), dict(in_flight=False, observed_us=7, excess_us=0),
                    dict(limit_us=8, excess_us=0), dict(output="pending"), dict(action="warn", severity="warning")):
        try:
            checks["check_events"](claim, {"missed_slot": {**alert, **invalid}})
        except ValueError:
            continue
        raise AssertionError("inconsistent missed start accepted")

    def reject(entries):
        trace.write_text("".join(json.dumps(entry)+"\n" for entry in entries))
        try:
            checks["measure"](trace)
        except ValueError:
            return
        raise AssertionError("invalid scheduling trace accepted")

    def render(entries, expected):
        trace.write_text("".join(json.dumps(entry)+"\n" for entry in entries))
        proc = subprocess.run([sys.executable, script, "--json", report, "--html", html, trace],
                              capture_output=True, text=True, timeout=5)
        assert proc.returncode == expected, proc.stderr

    render([*timed.values(), adaptive], 0)
    assert "自适应" in html.read_text(encoding="utf-8")
    for invalid in (dict(min_lead_us=0), dict(worker_polls=-1), dict(increases=wait["samples"]+1),
                    dict(max_polling_workers=0, worker_fallbacks=1)):
        corrupt = dict(adaptive, cpu=dict(adaptive_wait={**wait, **invalid}))
        render([*timed.values(), corrupt], 1)
    receipts, controlled = run("--windows", "3", deployment="deployment-pressure.yaml")
    mode = controlled["cpu"]["adaptive_wait"]
    assert mode["poll_policy"] == "oldest"
    pressure = mode["pressure"]
    rows = list(receipts.values())
    issued = [r for r in rows if r["dispatched_us"] is not None or r["issue"] == "missed_slot"]
    assert pressure["dispatch_misses"] == sum(r["dispatched_us"] is None for r in issued)
    assert len(issued) == pressure["samples"] and len(issued) >= 2
    assert sorted(r["pressure_order"] for r in issued) == list(range(1, len(issued)+1))
    render([*rows, controlled], 0)
    assert "压力模式" in html.read_text(encoding="utf-8")
    assert 'class="bars pressure"' in html.read_text(encoding="utf-8")
    # Trigger the low lead with two late receipts. Timer selection can
    # race retirement, so assert bounds independently of the host load.
    quota = path / "quota.yaml"
    quota.write_text((app / "deployment-pressure.yaml").read_text()
                     .replace("max_polling_workers: 2", "max_polling_workers: 4")
                     .replace("worker_max_us: 300", "worker_max_us: 55\n        normal_polling_workers: 2")
                     .replace("window: 64", "window: 1").replace("late_us: 300", "late_us: 1")
                     .replace("enter: 6", "enter: 1").replace("exit: 1", "exit: 0"))
    for flags in ((), ("--supervised",) if sys.platform.startswith("linux") else ("--events",)):
        batch, summary = run("--windows", "3", *flags, deployment=quota)
        a = summary["cpu"]["adaptive_wait"]
        p = a["pressure"]
        assert p["normal_polling_workers"] == 2 and a["max_polling_workers"] == 4
        assert p["extra_polls"] <= p["extra_selections"] <= p["adjustments"]
        assert summary["plan"] != controlled["plan"]
        if "--supervised" in flags:
            assert a["activation_polling"] is True
            initial = [r for r in batch.values() if r["planned_us"] == 0]
            assert len(initial) > 2 and sum(r["poll_offer"] for r in initial) == 2
            reject([*batch.values(), dict(summary, cpu=dict(adaptive_wait=dict(a, activation_polling=False)))])
        else:
            assert all(row.get("poll_offer") == receipts[key].get("poll_offer") for key, row in batch.items())
        render([*batch.values(), summary], 0)
        assert "额外轮询" in html.read_text(encoding="utf-8")
        for bad in (dict(normal_polling_workers=0), dict(normal_polling_workers=4),
                    dict(normal_polling_workers=True), dict(normal_polling_workers=3),
                    dict(extra_selections=p["selections"]+1), dict(extra_polls=p["extra_selections"]+1),
                    dict(extra_selections=-1), dict(extra_polls=False)):
            invalid = dict(a, pressure={**p, **bad})
            reject([*batch.values(), dict(summary, cpu={**summary["cpu"], "adaptive_wait": invalid})])
        for key in ("normal_polling_workers", "extra_selections", "extra_polls"):
            invalid = dict(a, pressure={k: v for k, v in p.items() if k != key})
            reject([*batch.values(), dict(summary, cpu={**summary["cpu"], "adaptive_wait": invalid})])
    if sys.platform.startswith("linux"):
        limited = path / "initial.yaml"
        limited.write_text(quota.read_text().replace("adaptive_wait:", "adaptive_wait:\n      initial_release_only: true"))
        for flags in ((), ("--supervised",)):
            batch, summary = run("--windows", "3", *flags, deployment=limited)
            a = summary["cpu"]["adaptive_wait"]
            assert a["initial_release_only"] and summary["supervised"] == bool(flags)
            for row in batch.values():
                active = bool(flags) and row["planned_us"] == 0
                assert ("poll_offer" in row) == active
                assert ("pressure_order" in row) == (active and (row["dispatched_us"] is not None or
                                                                 row["issue"] == "missed_slot"))
            render([*batch.values(), summary], 0)
            reject([*batch.values(), dict(summary, cpu=dict(adaptive_wait=dict(a, initial_release_only=False)))])
        scoped = path / "window.yaml"
        scoped.write_text(limited.read_text().replace("initial_release_only", "window_release_only"))
        batch, summary = run("--windows", "3", "--supervised", deployment=scoped)
        a = summary["cpu"]["adaptive_wait"]
        assert a["window_release_only"] and "initial_release_only" not in a
        assert all(("poll_offer" in r) == (r["planned_us"] == 0) for r in batch.values())
        render([*batch.values(), summary], 0)
        for bad in (dict(initial_release_only=True), dict(window_release_only=1), dict(window_release_only=False)):
            reject([*batch.values(), dict(summary, cpu=dict(adaptive_wait=dict(a, **bad)))])
    short, short_summary = run("--windows", "3", deployment="deployment-short-poll.yaml")
    config = short_summary["cpu"]["adaptive_wait"]
    assert controlled["plan"] != short_summary["plan"] and short.keys() == receipts.keys()
    assert config["worker_lead"] == dict(min_us=55, max_us=90)
    assert config["pressure"]["worker_max_us"] == 55
    assert max(Counter(r["planned_us"] for r in short.values()).values()) == config["max_polling_workers"] == 6
    for task, row in short.items():
        assert "poll_offer" not in row
        for key in ("lane", "planned_us", "release_us", "slot_end_us", "cpu_start_limit_us",
                    "min_execution_us", "deadline_us", "end_to_end_deadline_us", "bindings"):
            assert row[key] == receipts[task][key]
        if row["output"] is not None and receipts[task]["output"] is not None:
            assert row["output"] == receipts[task]["output"]
    render([*short.values(), short_summary], 0)
    spans = [dict(active=i%2 == 0, retired_us=at)
             for i, at in enumerate((5, 20, 25, 25, 27, 29, 29))]
    assert checks["pressure_bars"](spans, 35, 10, 4) == [5, 10, 3, 5]
    fair, fair_summary = run("--windows", "3", deployment="deployment-fair.yaml")
    fair_mode = fair_summary["cpu"]["adaptive_wait"]
    assert fair_mode["poll_policy"] == "fair_share" and controlled["plan"] != fair_summary["plan"]
    render([*fair.values(), fair_summary], 0)
    assert "提前等待机会" in html.read_text(encoding="utf-8")
    offers = checks["measure"](trace)["poll_offers"]
    assert sum(v["offered"] for v in offers.values()) == 2*sum(
        at > 0 and size > 2 for at, size in Counter(r["planned_us"] for r in fair.values()).items())
    assert offers["imu_io"]["longest_skip"] > 0
    selected = next(r for r in fair.values() if r.get("poll_offer"))
    for bad in (False, 1, None):
        reject([*(dict(r, poll_offer=bad) if r is selected else r for r in fair.values()), fair_summary])
    early = next(r for r in fair.values() if r["planned_us"] == 0)
    reject([*(dict(r, poll_offer=False) if r is early else r for r in fair.values()), fair_summary])
    reject([{k: v for k, v in selected.items() if k != "poll_offer"} if r is selected else r
            for r in fair.values()] + [fair_summary])
    for policy in ("oldest", "wrong", None):
        altered = dict(fair_summary, cpu=dict(adaptive_wait=dict(fair_mode, poll_policy=policy)))
        reject([*fair.values(), altered])
    # A trace recorded before polling attribution had neither field.
    prior = dict(mode)
    del prior["poll_policy"]
    render([{k: v for k, v in row.items() if k != "poll_offer"} for row in rows]
           + [dict(controlled, cpu=dict(adaptive_wait=prior))], 0)
    for bad in (dict(enter=1), dict(window=0), dict(late_us=True), dict(worker_max_us=501),
                dict(dispatch_misses=pressure["dispatch_misses"]+1),
                dict(dispatcher_min_us=199), dict(samples=len(issued)+1), dict(late=pressure["late"]+1),
                dict(active_samples=pressure["active_samples"]+1), dict(entries=pressure["entries"]+1),
                dict(exits=pressure["exits"]+1), dict(adjustments=pressure["selections"]+1)):
        invalid = dict(mode, pressure={**pressure, **bad})
        reject([*rows, dict(controlled, cpu=dict(adaptive_wait=invalid))])
    for index in (True, 0, len(issued)+1, issued[1]["pressure_order"], None):
        corrupt = dict(issued[0], pressure_order=index)
        if index is None:
            del corrupt["pressure_order"]
        reject([*(corrupt if r is issued[0] else r for r in rows), controlled])
    without = list(timed.values())
    reject([dict(without[0], pressure_order=1), *without[1:], adaptive])
    reverse = [dict(row, pressure_order=len(issued)+1-row["pressure_order"])
               if "pressure_order" in row else row for row in rows]
    reject([*reverse, controlled])
    check_pressure = checks["check_pressure"]
    # Equal retirement times, first entry at 4, recovery at 6 and a partial tail.
    claims = {i: (500, delay) for i, delay in enumerate((200, 0, 200, 0, 0, 0, 200), 1)}
    example = dict(pressure, window=2, late_us=200, enter=1, exit=0, samples=7, late=3, active_samples=2,
                   entries=1, exits=1, selections=1, adjustments=1)
    assert check_pressure(example, claims, 7, 7, mode, mode.get("worker_lead", mode)) == [
        dict(sample=4, retired_us=500, active=True), dict(sample=6, retired_us=500, active=False)]
    entries = list(samples.values())
    assert all(r["min_execution_us"] == 1 and r["cpu_start_limit_us"] == r["slot_end_us"]
               for r in entries)
    legacy = [{k: v for k, v in r.items() if k not in ("min_execution_us", "cpu_start_limit_us")}
              for r in entries]
    render(legacy + [totals], 0)
    for bad in (dict(entries[0], min_execution_us=2), dict(legacy[0], min_execution_us=1)):
        render([bad, *entries[1:], totals], 1)
    issued = sum(r["dispatched_us"] is not None for r in entries)
    assert totals["receipts"] == dict(inline_retired=0, scheduler_syncs=issued)
    for invalid in (dict(inline_retired=issued, scheduler_syncs=0),
                    dict(inline_retired=0, scheduler_syncs=issued+1),
                    dict(inline_retired=0, scheduler_syncs=-1)):
        render(entries + [dict(totals, receipts=invalid)], 1)
    render(entries + [{k: v for k, v in totals.items() if k != "receipts"}], 0)
    if sys.platform.startswith("linux"):
        run("--windows", "3", "--worker-time", "--worker-time", bad=True)
        profiled, summary = run("--windows", "3", "--worker-time")
        measured = list(profiled.values())
        render(measured + [summary], 0)
        result = json.loads(report.read_text())[0]
        counts = result["counts"]
        assert counts["worker_samples"] == counts["started"] > 0
        assert counts["retired_after_slot"] == sum(
            r["retired_us"] > r["slot_end_us"] for r in measured if "worker_time" in r)
        for name, module in result["modules"].items():
            times = [r["retired_us"]-r["worker_time"]["returned_us"] for r in measured
                     if "worker_time" in r and r["task"].split("/")[0] == name]
            assert module["return_to_retire_max"] == max(times, default=None)
        # A producer can post on time but cannot feed a decision before retirement.
        consumer = next(r for r in entries if r["bindings"] and r["started_us"] is not None)
        parent = next(iter(consumer["bindings"].values()))
        later = consumer["decision_us"]+1
        render([dict(r, retired_us=later) if r["task"] == parent else r for r in entries] +
               [dict(totals, last_retired_us=max(later, totals["last_retired_us"]))], 1)
        assert sum(counts.get(phase+"_overruns", 0) for phase in ("pre_body", "body", "post_body")) == summary["overruns"]
        assert "回调计时" in html.read_text(encoding="utf-8")
        render(measured + [dict(summary, worker_time=False)], 1)
        first = next(row for row in measured if row["started_us"] is not None)
        first["worker_time"]["returned_us"] = first["finished_us"]+1
        render(measured + [summary], 1)
        del first["worker_time"]
        render(measured + [summary], 1)
    render(entries + [totals], 0)
    handoff = runpy.run_path(str(script.parents[1] / "benchmarks/cadence/handoff.py"))
    plan, row = handoff["summarize"](trace, "candidate", 0)
    assert plan == totals["plan"] and row["completed"] == totals["completed"]
    starts = [e for e in entries if e["started_us"] is not None]
    assert row["started"] == len(starts)
    assert row["wake"][-1] == max(e["decision_us"]-e["planned_us"] for e in starts)
    assert row["handoff"][-1] == max(e["started_us"]-e["dispatched_us"] for e in starts)
    try:
        handoff["summarize"](trace, "candidate", 500)
    except ValueError:
        pass
    else:
        raise AssertionError("mixed wake-ahead profiles")
    run_data = json.loads(report.read_text())[0]
    assert run_data["summary"] == totals
    assert run_data["modules"]["control"]["tasks"] == 22
    assert sum(m["worker_misses"] for m in run_data["lanes"].values()) == run_data["counts"]["worker_misses"]
    assert sum(m["dispatched"] for m in run_data["lanes"].values()) == run_data["counts"]["dispatched"]
    worker = Counter()
    for at, issue in [(1, "missed_slot"), (None, "capacity"), (None, "missed_slot"),
                      (5, "missed_slot"), (9, None), (12, "missed_slot")]:
        checks["observe_lane"](worker, dict(dispatched_us=at, issue=issue))
    assert worker == dict(dispatched=4, worker_misses=3, longest_worker_miss_streak=2,
                          dispatch_misses=1, capacity_rejections=1, streak=1)
    peak = checks["InFlight"]()
    for at, end in [(1, 4), (2, 5), (4, 7), (8, 8)]:
        peak.handoff(at, end)
    assert (peak.low, peak.high) == (2, 3)
    for invalid in (1, 4):
        try:
            checks["check_cpu"](dict(cpu=dict(admission=dict(max_in_flight=4, reserve_cpus=0,
                                                             peak_in_flight=invalid))), Counter(), peak, {})
        except ValueError:
            pass
        else:
            raise AssertionError("impossible occupancy accepted")
    assert run_data["counts"]["affected"] == sum(run_data["bins"].values())
    assert "imu" in html.read_text(encoding="utf-8") and totals["plan"] in html.read_text(encoding="utf-8")
    render(entries, 1)
    render(entries + [totals, totals], 1)
    render(entries + [dict(totals, timing_pass=not totals["timing_pass"])], 1)
    render(entries + [dict(totals, end_to_end_misses=totals["end_to_end_misses"]+1)], 1)
    render([dict(r, end_to_end_deadline_us=1) if r["task"]=="control/17" else r
            for r in entries] + [totals], 1)
    render(entries[1:] + [totals], 1)
    render([entries[0], *entries, totals], 1)

for args in ((), ("--windows", "0"), ("--windows", "3ms"), ("--slowdown", "2"),
             ("--windows", "9223372036854775807"), ("--windows", "2000")):
    run(*args, bad=True)
