"""Check the handoff and simultaneous release benchmark tools independently of trace validation."""

import json
import os
from collections import Counter
import runpy
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

exe, app = sys.argv[1], Path(sys.argv[2])
handoff_path = Path(__file__).resolve().parents[1] / "benchmarks/cadence/handoff.py"
handoff = runpy.run_path(str(handoff_path))
with TemporaryDirectory() as folder:
    path = Path(folder)
    measured = subprocess.run([sys.executable, handoff_path,
                               exe, exe, "--windows", "1", "--profile", app / "load.yaml"],
                              text=True, capture_output=True, timeout=15)
    assert measured.returncode == 0, measured.stderr
    loaded = json.loads(measured.stdout)
    assert loaded["workloads"]["planning"]["cpu_iterations"] == 50000
    assert [r["version"] for r in loaded["runs"]] == list(handoff["ORDER"])*2
    if sys.platform.startswith("linux"):
        script = handoff_path.with_name("groups.py")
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
        scaled = subprocess.run(pair + ["--paired", "--base-alternate", app / "deployment-pressure.yaml",
                                        "--alternate", app / "deployment-pressure-poll.yaml"],
                                capture_output=True, text=True, timeout=10)
        assert scaled.returncode == 0, scaled.stderr
        experiment = json.loads(scaled.stdout)
        assert len(set(experiment["plans"].values())) == 2
        reference, candidate = experiment["runs"]
        assert reference["poll_offers"] == candidate["poll_offers"]
        wait = candidate["adaptive_wait"]
        p = wait["pressure"]
        assert wait["max_polling_workers"] == 6 and p["normal_polling_workers"] == 2
        assert (p["window"], p["late_us"], p["enter"], p["exit"]) == (48, 250, 4, 0)
        # A single window has fewer than 96 claims, even with zero misses.
        assert p["worker_max_us"] == 145 and p["samples"] < 96
        assert p["entries"] == p["extra_selections"] == p["extra_polls"] == 0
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
