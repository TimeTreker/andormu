"""Check the steady-clock trace without assuming a quiet CI host."""

import json
import os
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
    measured = subprocess.run([sys.executable, script.parents[1] / "benchmarks/cadence/handoff.py",
                               exe, exe, "--windows", "1", "--profile", app / "load.yaml"],
                              text=True, capture_output=True, timeout=15)
    assert measured.returncode == 0, measured.stderr
    loaded = json.loads(measured.stdout)
    assert loaded["workloads"]["planning"]["cpu_iterations"] == 50000
    assert [r["version"] for r in loaded["runs"]] == list(handoff["ORDER"])*2
    if sys.platform.startswith("linux"):
        script = script.parents[1] / "benchmarks/cadence/groups.py"
        groups = runpy.run_path(str(script))
        counters = path / "stat"
        counters.write_text("cpu 999\ncpu0 999\ncpu2 10 0 0 0 0 0 0 0 2 0\ncpu5 0 0 1 0 0 0 0 0\n")
        initial = groups["cpu_ticks"]([2, 5], counters)
        counters.write_text("cpu2 12 1 1 3 1 1 1 0 3 1\ncpu5 0 0 2 8 0 0 0 1\n")
        final = groups["cpu_ticks"]([2, 5], counters)
        assert groups["cpu_load"](initial, final) == dict(busy_ticks=7, total_ticks=20, busy_percent=35)
        for check, inputs in [(groups["cpu_ticks"], ([2, 4], counters)),
                              (groups["cpu_load"], (initial, initial)),
                              (groups["cpu_load"], (initial, {"cpu2": final["cpu2"]})),
                              (groups["cpu_load"], (final, initial))]:
            try:
                check(*inputs)
            except ValueError:
                pass
            else:
                raise AssertionError("invalid CPU load sample accepted")
        phases = runpy.run_path(str(script.with_name("pressure.py")))["phases"]
        series = [dict(pressure_order=i, retired_us=at) for i, at in
                  enumerate([9, 10, 20, 29, 30, 50, 60], 1)]
        transitions = [dict(sample=3), dict(sample=6)]
        coverage = phases(reversed(series), transitions, [20, 25, 40, 50], 10)
        assert coverage == dict(before=dict(samples=1, active=0), loaded=dict(samples=1, active=1),
                                after=dict(samples=2, active=1), uncertain=dict(samples=3, active=1))
        try:
            phases(series, transitions, [20, 25, 40, 50], 15)
        except ValueError:
            pass
        else:
            raise AssertionError("ambiguous phase accepted")
        facts = groups["simultaneous"]([dict(planned_us=p, started_us=s) for p, s in
                                        [(1, 5), (3, 4), (3, 12), (4, None), (4, 8)]])
        assert facts["complete_groups"] == facts["incomplete_groups"] == 1
        assert facts["last_start"] == [9]*3 and facts["skew"] == [8]*3 and facts["started"] == 4
        assert facts["all_slots_p99_us"] is None and facts["all_groups_p99_us"] is None
        # The nearest rank at 99% is 99 for both 99 and 100 reservations.
        # One missing start is tolerable only in the latter case.
        coverage = groups["coverage_p99"]
        assert coverage(list(range(98)), 99) is None
        assert coverage(list(reversed(range(99))), 100) == 98
        assert coverage(list(range(100)), 100) == 98 and coverage([], 0) is None
        batch = [dict(planned_us=i, started_us=i+offset) for i in range(100) for offset in (1, 3)]
        batch[0]["started_us"] = None
        batch[2]["started_us"] = None
        facts = groups["simultaneous"](batch)
        assert facts["all_slots_p99_us"] == 3 and facts["all_groups_p99_us"] is None
        facts = groups["simultaneous"]([dict(planned_us=10, started_us=None)]*2)
        assert facts["incomplete_groups"] == 1 and facts["skew"] == [None]*3
        stats = groups["phases"]([
            dict(issue=None, planned_us=4, decision_us=5, dispatched_us=6,
                 started_us=8, finished_us=11, retired_us=15),
            dict(issue="missed_slot", dispatched_us=None, started_us=None),
            dict(issue="missed_slot", planned_us=4, dispatched_us=8, started_us=None, slot_end_us=12),
            dict(issue="missed_slot", planned_us=4, dispatched_us=8, started_us=None, slot_end_us=12,
                 cpu_start_limit_us=11),
            dict(issue="missed_slot", planned_us=4, dispatched_us=13, started_us=None, slot_end_us=12)])
        assert stats["dispatch_misses"] == 1 and stats["worker_misses"] == 3
        assert stats["worker_misses_with_half_window"] == 1 and stats["missed_start_window_us"] == [3, 4, 4]
        assert groups["phases"]([])["missed_start_window_us"] == [None]*3
        # Compare consecutive reservations on the same lane, including a
        # late claim, but do not bridge an unissued reservation.
        claims = groups["claims"]([
            dict(lane="a", planned_us=0, dispatched_us=0, started_us=0),
            dict(lane="b", planned_us=0, dispatched_us=1, started_us=8),
            dict(lane="a", planned_us=10, dispatched_us=11, started_us=None, finished_us=16),
            dict(lane="a", dispatched_us=None),
            dict(lane="a", planned_us=30, dispatched_us=31, started_us=31),
            dict(lane="b", planned_us=40, dispatched_us=41, started_us=42)])
        assert claims["claim_handoff_us"] == [1, 7, 7] and claims["claim_delay_us"] == [2, 8, 8]
        assert claims["claim_jitter_us"] == [6]*3 and claims["claim_pairs"] == 2
        assert groups["claims"]([])["claim_jitter_us"] == [None]*3
        # One worker handles both nodes. An unissued b must not break a's
        # consecutive claims, and an unissued a must not be bridged.
        shared_lane = [dict(task=task, lane="one", planned_us=at, dispatched_us=at if delay else None,
                            started_us=at+delay if delay else None)
                       for task, at, delay in (("a/0", 0, 1), ("b/0", 5, None), ("a/1", 10, 4),
                                               ("a/2", 20, None), ("a/3", 30, 15))]
        nodes = groups["node_metrics"](shared_lane, {"a": Counter(), "b": Counter()}, False)
        assert nodes["a"]["claim_jitter_us"] == [3]*3 and nodes["a"]["claim_pairs"] == 1
        assert nodes["b"]["claim_delay_us"] == [None]*3
        for index, phase in enumerate(("decision", "handoff", "execution", "retire"), 1):
            assert stats[phase] == [index]*3
        assert groups["order"](False, True, 0) == (*groups["MODES"], "alternate")
        assert groups["order"](True, False, 1) == (
            "candidate_fixed", "base_fixed", "adaptive", "base_adaptive", "candidate", "base")
        assert groups["order"](True, True, 1, "alternate") == ("alternate", "base_alternate")
        assert groups["order"](False, False, 1, "default") == ("candidate",)
        assert groups["order"](False, False, 1, "fixed") == ("candidate_fixed",)
        args = [sys.executable, script, exe, exe, "--windows", "1", "--rounds", "1",
                "--workers", "1", "--raw", path, "--alternate", app / "deployment-shared.yaml", "--paired"]
        probe = subprocess.run(args, text=True, capture_output=True, timeout=15)
        assert probe.returncode == 0, probe.stderr
        comparison = json.loads(probe.stdout)
        assert len(set(comparison["plans"].values())) == 3
        assert [r["mode"] for r in comparison["runs"]] == [
            "base", "candidate", "base_fixed", "candidate_fixed", "base_adaptive", "adaptive",
            "base_alternate", "alternate"]
        shared = comparison["runs"][-1]["adaptive_wait"]
        assert shared["max_polling_workers"] == shared["worker_polls"] == 0
        assert 80 <= shared["min_lead_us"] <= shared["max_lead_us"] == 250
        for row in comparison["runs"]:
            assert "cpu_load" not in row
            nodes = row["by_node"]
            assert {"imu", "vehicle_status", "control"} <= nodes.keys()
            for key in ("completed", "started", "dispatched", "missed_slots", "overruns", "worker_misses",
                        "dispatch_misses", "deadline_misses", "end_to_end_misses", "missing_inputs"):
                assert sum(node[key] for node in nodes.values()) == row[key]
            assert all("worker_time" not in node for node in nodes.values())
            assert row["receipts"]["inline_retired"] == row["dispatched"]
            if row["mode"] not in ("base_alternate", "alternate"):
                assert row["receipts"]["scheduler_syncs"] <= 1
            assert row["complete_groups"] + row["incomplete_groups"] > 0
            assert row["completed"] <= row["started"] <= row["tasks"] and row["cpu_ms"] >= 0
            assert row["dispatch_misses"] + row["worker_misses"] == row["missed_slots"]
            assert row["dispatched"] == row["started"] + row["worker_misses"]
            assert (row["claim_jitter_us"][0] is None) == (row["claim_pairs"] == 0)
            assert 0 <= row["claim_pairs"] <= row["dispatched"]
            assert sum(row["worker_misses_by_lane"].values()) == row["worker_misses"]
            assert 0 <= row["worker_misses_with_half_window"] <= row["worker_misses"]
            assert (row["missed_start_window_us"][0] is None) == (row["worker_misses"] == 0)
            assert row["longest_worker_miss_streak"] <= row["worker_misses"]
            assert row["capacity_rejections"] == 0
            assert row["voluntary"] >= 0 and row["involuntary"] >= 0
            assert len(row["retire"]) == 3
            assert (row["all_slots_p99_us"] is not None) == (row["started"]*100 >= row["tasks"]*99)
            total = row["complete_groups"] + row["incomplete_groups"]
            assert (row["all_groups_p99_us"] is not None) == (row["complete_groups"]*100 >= total*99)
        assert subprocess.run(args + ["--workers", "9"], capture_output=True).returncode == 2
        pair = [sys.executable, script, exe, exe, "--windows", "1", "--rounds", "1", "--only", "alternate"]
        assert subprocess.run(pair, capture_output=True).returncode == 2
        assert subprocess.run(pair + ["--paired"], capture_output=True).returncode == 2
        focused = subprocess.run(pair + ["--paired", "--cpu-load", "--alternate", app / "deployment-shared.yaml"],
                                 capture_output=True, text=True, timeout=10)
        assert focused.returncode == 0, focused.stderr
        runs = json.loads(focused.stdout)["runs"]
        assert [r["mode"] for r in runs] == ["base_alternate", "alternate"]
        for row in runs:
            sample = row["cpu_load"]
            assert 0 <= sample["busy_ticks"] <= sample["total_ticks"]
            assert sample["busy_percent"] == round(100*sample["busy_ticks"]/sample["total_ticks"], 2)
        split = app / "deployment-staggered.yaml"
        assert subprocess.run(pair + ["--alternate", split, "--base-alternate", split],
                              capture_output=True).returncode == 2
        different = subprocess.run(pair + ["--paired", "--base-alternate", app / "deployment-adaptive.yaml",
                                            "--alternate", split], capture_output=True, text=True, timeout=10)
        assert different.returncode == 0, different.stderr
        paired = json.loads(different.stdout)
        assert paired["plans"]["base_alternate"] != paired["plans"]["alternate"]
        base, candidate = (r["adaptive_wait"] for r in paired["runs"])
        assert "worker_lead" not in base and candidate["worker_lead"] == dict(min_us=200, max_us=300)
        reuse = args + ["--base-alternate", app / "deployment-adaptive.yaml"]
        reuse[reuse.index("--raw")+1] = path / "reused"
        reused = subprocess.run(reuse, capture_output=True, text=True, timeout=15)
        assert reused.returncode == 0, reused.stderr
        plans = json.loads(reused.stdout)["plans"]
        assert plans["base_alternate"] == plans["adaptive"] != plans["alternate"]
        if len(os.sched_getaffinity(0)) >= 8:
            limited = subprocess.run(pair + ["--alternate", app / "deployment-limited.yaml", "--worker-time"],
                                     capture_output=True, text=True, timeout=10)
            assert limited.returncode == 0, limited.stderr
            single, = json.loads(limited.stdout)["runs"]
            assert single["mode"] == "alternate" and single["admission"]["max_in_flight"] == 6
            assert single["admission"]["peak_in_flight"] <= 6
            meter = single["worker_time"]
            for item in single["by_node"].values():
                per_node = item["worker_time"]
                assert sum(per_node[p+"_overruns"] for p in ("pre_body", "body", "post_body")) == item["overruns"]
                assert (per_node["body_us"][1] is None) == (item["started"] == 0)
            assert sum(item["worker_time"]["retired_after_slot"] for item in single["by_node"].values()) == meter["retired_after_slot"]
            assert all(gap is None or 0 <= gap <= elapsed*1000
                       for gap, elapsed in zip(meter["wall_minus_cpu_ns"], meter["body_us"]))
            assert meter["retired_after_slot"] >= single["overruns"]
            assert all(total is None or (total >= post and total >= retire)
                       for total, post, retire in zip(meter["return_to_retire_us"],
                                                       meter["post_body_us"], single["retire"]))
            assert sum(meter[key] for key in ("pre_body_overruns", "body_overruns", "post_body_overruns")) == single["overruns"]
            assert len(meter["thread_cpu_ns"]) == len(meter["body_us"]) == 3
        try:
            groups["summarize"](path/"1-adaptive.jsonl", "candidate", 0, {})
        except ValueError:
            pass
        else:
            raise AssertionError("adaptive deployment mislabeled as default")
for args in ((), ("--windows", "0"), ("--windows", "3ms"), ("--slowdown", "2"),
             ("--windows", "9223372036854775807"), ("--windows", "2000")):
    run(*args, bad=True)
