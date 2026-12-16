#!/usr/bin/env python3
"""Compare simultaneous Edge releases on Linux with bounded CPU competition."""
import argparse
from collections import defaultdict
from hashlib import sha256
import json
import os
from pathlib import Path
import platform
import runpy
import subprocess
import sys
from tempfile import TemporaryDirectory

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
load = runpy.run_path(str(HERE / "jitter.py"))
report = runpy.run_path(str(ROOT / "tools" / "qualification_report.py"))
MODES = ("base", "candidate", "base_fixed", "candidate_fixed", "adaptive")
STATIC = ("task", "lane", "release_us", "planned_us", "slot_end_us", "deadline_us",
          "end_to_end_us", "end_to_end_deadline_us", "bindings")


def quantiles(samples):
    return [report["percentile"](samples, p) for p in (50, 99, 100)]


def simultaneous(rows):
    groups = defaultdict(list)
    starts = []
    for r in rows:
        at, start = r["planned_us"], r["started_us"]
        groups[at].append(start)
        if start is not None:
            starts.append(start-at)
    tail, skew = [], []
    missing = 0
    for at, times in groups.items():
        if len(times) < 2:
            continue
        if None in times:
            missing += 1
            continue
        tail.append(max(times)-at)
        skew.append(max(times)-min(times))
    return dict(started=len(starts), start=quantiles(starts), complete_groups=len(tail),
                incomplete_groups=missing, last_start=quantiles(tail), skew=quantiles(skew))


def summarize(path, mode, code, digests):
    s = report["measure"](path)["summary"]
    lead = 500 if mode.endswith("_fixed") else 0
    cpu = s.get("cpu", {})
    adaptive = cpu.get("adaptive_wait")
    if (s["wake_ahead_us"] != lead or bool(adaptive) != (mode in ("adaptive", "alternate")) or
            cpu.get("workers") or set(cpu)-{"workers", "adaptive_wait"} or
            s["supervised"] or s["events"] or s["progress"] or s["fault_events"] or
            not s["workloads"] or code != (0 if s["timing_pass"] else 3)):
        raise ValueError(f"unexpected configuration or timing verdict in {path}")
    work = {}
    for name, w in s["workloads"].items():
        work[name] = {k: w[k] for k in ("cpu_iterations", "memory_bytes")}
        if (w["gpu_errors"] or w["gpu_bytes"] or w["gpu_passes"] or
                digests.setdefault((name, w["runs"]), w["digest"]) != w["digest"]):
            raise ValueError(f"incompatible CPU workload for {name} in {path}")
    with path.open(encoding="utf-8") as stream:
        rows = [r for r in map(json.loads, stream) if r["kind"] == "receipt"]
    shape = sha256()
    for row in rows:
        shape.update(json.dumps([row[k] for k in STATIC], sort_keys=True).encode())
    metrics = simultaneous(rows)
    if not metrics["complete_groups"] and not metrics["incomplete_groups"]:
        raise ValueError("DAG has no simultaneous releases")
    for k in ("tasks", "completed", "missed_slots", "overruns", "deadline_misses",
              "end_to_end_misses", "missing_inputs", "timing_pass"):
        metrics[k] = s[k]
    if adaptive:
        metrics["adaptive_wait"] = adaptive
    return s["plan"], (shape.hexdigest(), s["horizon_us"], work), metrics


def compare(cfg, folder):
    digests, plans, runs = {}, {}, []
    reference = None
    adaptive = {"adaptive": cfg.app / "deployment-adaptive.yaml"}
    if cfg.alternate:
        adaptive["alternate"] = cfg.alternate
    modes = MODES + (("alternate",) if cfg.alternate else ())
    with load["competition"](cfg.workers) as workers:
        for i in range(cfg.rounds):
            offset = i % len(modes)
            for mode in modes[offset:]+modes[:offset]:
                exe = cfg.base if mode.startswith("base") else cfg.candidate
                dep = adaptive.get(mode, cfg.app / "deployment.yaml")
                path = folder / f"{i+1}-{mode}.jsonl"
                cmd = [exe.resolve(), "qualify", cfg.app / "dag.yaml", dep,
                       cfg.app / "mock.yaml", "--windows", str(cfg.windows), "--profile", cfg.app / "load.yaml"]
                if mode.endswith("_fixed"):
                    cmd += ["--wake-ahead-us", "500"]
                with path.open("x", encoding="utf-8") as out:
                    before = load["child_seconds"]()
                    code = subprocess.run(cmd, stdout=out, timeout=15+cfg.windows).returncode
                    cpu_ms = round(1000*(load["child_seconds"]()-before), 3)
                if code not in (0, 3) or any(w.poll() is not None for w in workers):
                    raise ValueError(f"probe or load worker failed during {path}")
                plan, shape, metrics = summarize(path, mode, code, digests)
                group = mode if mode in adaptive else "default"
                if reference is None:
                    reference = shape
                if reference != shape or plans.setdefault(group, plan) != plan:
                    raise ValueError(f"plan, reservations or workload changed in {path}")
                runs.append(dict(round=i+1, mode=mode, cpu_ms=cpu_ms, **metrics))
    if len(set(plans.values())) != len(plans):
        raise ValueError("adaptive plans must have distinct identities")
    return dict(kernel=platform.release(), cpus=sorted(os.sched_getaffinity(0)), workers=cfg.workers,
                windows=cfg.windows, plans=plans, slots_sha256=reference[0], horizon_us=reference[1],
                workloads=reference[2], metrics_us=["p50", "p99", "max"], runs=runs)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("--workers", type=int, default=0)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--windows", type=int, default=30)
    parser.add_argument("--app", type=Path, default=ROOT / "applications" / "autodrive")
    parser.add_argument("--alternate", type=Path, help="also measure a second adaptive deployment")
    parser.add_argument("--raw", type=Path)
    cfg = parser.parse_args()
    if (not 0 <= cfg.workers <= min(8, len(os.sched_getaffinity(0))) or
            not 1 <= cfg.windows <= 1000 or not 1 <= cfg.rounds <= 20):
        parser.error("invalid workers, windows or rounds")
    try:
        with TemporaryDirectory() as tmp:
            folder = cfg.raw or Path(tmp)
            folder.mkdir(parents=True, exist_ok=True)
            print(json.dumps(compare(cfg, folder), indent=2))
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as exc:
        print(exc, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
