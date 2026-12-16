#!/usr/bin/env python3
"""Paired Linux Edge cadence measurements with optional competing processes."""
import argparse
from contextlib import ExitStack, contextmanager
import json
import os
from pathlib import Path
import platform
import resource
import runpy
import subprocess
import sys

HERE = Path(__file__).resolve().parent
measure = runpy.run_path(str(HERE / "compare.py"))["measure"]
order = runpy.run_path(str(HERE / "handoff.py"))["ORDER"]

# Each child inherits the benchmark CPU set. EOF on its private pipe also
# stops it if the runner dies. No priority or affinity changes in the runner.
LOAD = """
import select, sys
x = 1
print('ready', flush=True)
while not select.select([sys.stdin], [], [], 0)[0]:
    for _ in range(8192):
        x = (x * 1664525 + 1013904223) & 0xffffffff
"""


def child_seconds():
    r = resource.getrusage(resource.RUSAGE_CHILDREN)
    return r.ru_utime + r.ru_stime


@contextmanager
def competition(count):
    with ExitStack() as stack:
        workers = []
        for _ in range(count):
            worker = stack.enter_context(subprocess.Popen(
                [sys.executable, "-c", LOAD], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True))
            if worker.stdout.readline().strip() != "ready":
                raise ValueError("load worker did not start")
            workers.append(worker)
        yield workers


def compare(cfg):
    digest = {}
    runs = []
    total = cfg.samples + cfg.warmup
    if cfg.raw:
        cfg.raw.mkdir(parents=True, exist_ok=True)
    with competition(cfg.workers) as workers:
        for lead in (0, cfg.lead):
            for i, version in enumerate(order):
                cmd = [getattr(cfg, version).resolve(), str(cfg.period_ms), str(total),
                       str(cfg.iterations), HERE / "dag.yaml", HERE / "deployment.yaml"]
                if lead:
                    cmd += ["--wake-ahead-us", str(lead)]
                # Load workers remain alive and are excluded from reaped child CPU time.
                before = child_seconds()
                text = subprocess.check_output(cmd, text=True, timeout=10+total*0.02)
                cpu_ms = round(1000*(child_seconds()-before), 3)
                if any(w.poll() is not None for w in workers):
                    raise ValueError("load worker exited before the probe")
                data = measure(text, "edge", cfg)
                if digest.setdefault(data["callbacks"], data["digest"]) != data["digest"]:
                    raise ValueError("workload digest mismatch")
                if cfg.raw:
                    with (cfg.raw / f"{lead}-{i}-{version}.txt").open("x", encoding="utf-8") as f:
                        f.write(text)
                runs.append(dict(version=version, wake_ahead_us=lead, cpu_ms=cpu_ms, **data))
    return dict(kernel=platform.release(), cpus=sorted(os.sched_getaffinity(0)), workers=cfg.workers,
                period_ms=cfg.period_ms, iterations=cfg.iterations, warmup=cfg.warmup,
                samples=cfg.samples, runs=runs)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("--workers", type=int, default=0)
    parser.add_argument("--samples", type=int, default=500)
    parser.add_argument("--warmup", type=int, default=50)
    parser.add_argument("--lead", type=int, default=500)
    parser.add_argument("--raw", type=Path)
    cfg = parser.parse_args()
    cfg.period_ms, cfg.iterations = 10, 2048
    if (not 0 <= cfg.workers <= min(8, len(os.sched_getaffinity(0))) or
            not 1 <= cfg.lead <= 1000 or cfg.samples < 3 or cfg.warmup < 0 or
            cfg.samples + cfg.warmup > 10000):
        parser.error("invalid worker count, lead or sample count")
    try:
        print(json.dumps(compare(cfg), indent=2))
    except (OSError, ValueError, subprocess.SubprocessError) as exc:
        print(exc, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
