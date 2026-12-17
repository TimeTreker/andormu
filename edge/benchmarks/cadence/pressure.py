#!/usr/bin/env python3
"""Measure wake mode changes through a bounded CPU load step on one Edge epoch."""
from bisect import bisect_left
import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import runpy
import subprocess
import sys
import time

HERE = Path(__file__).resolve().parent
groups = runpy.run_path(str(HERE / "groups.py"))
app = HERE.parents[1] / "applications" / "autodrive"


def phases(rows, changes, markers, uncertainty):
    """Use only retirements definitely inside a phase for every possible epoch."""
    before, ready, stopping, after = markers
    if not (0 < before-uncertainty and before <= ready < stopping-uncertainty and stopping <= after):
        raise ValueError("load phases cannot be distinguished")
    result = {k: dict(samples=0, active=0) for k in ("before", "loaded", "after", "uncertain")}
    transitions = [item["sample"] for item in changes]
    for row in rows:
        if "pressure_order" not in row:
            continue
        at = row["retired_us"]
        if at + uncertainty < before:
            phase = "before"
        elif ready <= at and at + uncertainty < stopping:
            phase = "loaded"
        elif at >= after:
            phase = "after"
        else:
            phase = "uncertain"
        result[phase]["samples"] += 1
        # A change applies only after the sample that closed the block.
        result[phase]["active"] += bisect_left(transitions, row["pressure_order"]) % 2
    if not all(result[p]["samples"] for p in ("before", "loaded", "after")):
        raise ValueError("missing samples in a load phase")
    return result


def probe(cfg, path):
    cmd = [cfg.exe.resolve(), "qualify", app / "dag.yaml", cfg.deployment, app / "mock.yaml",
           "--windows", "60", "--profile", app / "load.yaml"]
    with path.open("x", encoding="utf-8") as out:
        origin = time.monotonic_ns()

        def elapsed():
            return (time.monotonic_ns()-origin)//1000

        with subprocess.Popen(cmd, stdout=out) as process:
            try:
                time.sleep(2)
                if process.poll() is not None:
                    raise ValueError("probe exited before CPU load")
                before = elapsed()
                with groups["load"]["competition"](cfg.workers) as workers:
                    ready = elapsed()+1
                    time.sleep(2)
                    stopping = elapsed()
                    if any(w.poll() is not None for w in workers):
                        raise ValueError("load worker exited early")
                after = elapsed()+1
                code = process.wait(timeout=15)
                elapsed_us = elapsed()+1
            finally:
                if process.poll() is None:
                    process.kill()
    measured = groups["report"]["measure"](path)
    summary = measured["summary"]
    if (summary["horizon_us"] != 6000000 or code != (0 if summary["timing_pass"] else 3)
            or summary["progress"] or summary["events"] or summary["supervised"]):
        raise ValueError("unexpected epoch or verdict")
    pressure = summary["cpu"]["adaptive_wait"]["pressure"]
    changes = measured["pressure_transitions"]
    # The epoch follows launch and precedes exit minus the last retirement.
    uncertainty = elapsed_us - summary["last_retired_us"]
    if uncertainty < 0:
        raise ValueError("inconsistent elapsed time")
    markers = [before, ready, stopping, after]
    with path.open(encoding="utf-8") as source:
        stats = phases(map(json.loads, source), changes, markers, uncertainty)
    if (sum(s["samples"] for s in stats.values()) != pressure["samples"] or
            sum(s["active"] for s in stats.values()) != pressure["active_samples"]):
        raise ValueError("inconsistent pressure coverage")
    return dict(plan=summary["plan"], markers_us=markers, epoch_uncertainty_us=uncertainty,
                phases=stats, transitions=changes, pressure=pressure, timing_pass=summary["timing_pass"],
                missed_slots=summary["missed_slots"], trace_sha256=sha256(path.read_bytes()).hexdigest())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("exe", type=Path)
    parser.add_argument("--deployment", type=Path, default=app / "deployment-pressure.yaml")
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--raw", type=Path, required=True)
    cfg = parser.parse_args()
    cpus = sorted(os.sched_getaffinity(0))
    if not 1 <= cfg.workers <= min(8, len(cpus)) or not 1 <= cfg.rounds <= 20:
        parser.error("invalid workers or rounds")
    try:
        cfg.raw.mkdir(parents=True, exist_ok=True)
        runs = [probe(cfg, cfg.raw / f"{i+1}-step.jsonl") for i in range(cfg.rounds)]
        if len({r["plan"] for r in runs}) != 1:
            raise ValueError("plan changed between probes")
        print(json.dumps(dict(cpus=cpus, workers=cfg.workers, runs=runs), indent=2))
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as error:
        print(error, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
