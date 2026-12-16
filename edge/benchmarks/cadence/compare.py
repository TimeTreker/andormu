#!/usr/bin/env python3
"""Compare periodic callback intervals. A missing middleware never gets a score."""

import argparse
import json
from pathlib import Path
import platform
import shutil
import subprocess
import sys

HERE = Path(__file__).resolve().parent


def measure(text, backend, cfg):
    lines = text.splitlines()
    expected = ["cadence-v1", backend, str(cfg.period_ms), str(cfg.samples + cfg.warmup),
                str(cfg.iterations)]
    head = lines[0].split() if lines else []
    if len(head) != 7 or head[:5] != expected:
        raise ValueError("probe version, backend or settings mismatch")
    digest, expired = map(int, head[5:])
    starts = list(map(int, lines[1:]))
    missed = cfg.samples + cfg.warmup - len(starts)
    if (missed < 0 or (backend != "edge" and (missed or expired)) or
            not 0 <= expired <= len(starts) or not 0 <= digest < 2**32 or
            any(a >= b for a, b in zip(starts, starts[1:]))):
        raise ValueError("invalid callback counts or timestamps")
    if len(starts) <= cfg.warmup + 1:
        raise ValueError("too few callbacks after warmup")
    times = starts[cfg.warmup:]
    period = cfg.period_ms * 1000000
    intervals = [b-a for a, b in zip(times, times[1:])]
    errors = sorted(abs(t-period) for t in intervals)
    def quantile(p):
        return errors[(p*len(errors)-1)//100]/1000

    return dict(callbacks=len(starts), digest=digest, missed=missed if backend == "edge" else None,
                expired=expired if backend == "edge" else None, intervals=len(intervals),
                p50_us=quantile(50), p99_us=quantile(99), max_us=errors[-1]/1000,
                gaps=sum(2*t > 3*period for t in intervals),
                drift_us=(times[-1]-times[0]-period*len(intervals))/1000)


def compare(cfg):
    engines = {"edge": cfg.edge, "ros2": cfg.ros2, "cyberrt": cfg.cyberrt}
    ready = {}
    results = {}
    for name, executable in engines.items():
        binary = shutil.which(executable)
        if not binary:
            if name == "edge":
                raise ValueError("Edge probe unavailable")
            results[name] = dict(status="unavailable")
            continue
        ready[name] = binary
        results[name] = dict(status="measured", runs=[])
    names = list(ready)
    total = cfg.warmup + cfg.samples
    reference = {}
    for i in range(cfg.rounds):
        # Rotate the first runtime on every pass. Never run probes concurrently.
        for name in names[i % len(names):] + names[:i % len(names)]:
            cmd = [ready[name], str(cfg.period_ms), str(total), str(cfg.iterations)]
            if name == "edge":
                cmd += [cfg.dag, cfg.deployment]
                if cfg.edge_wake_ahead_us:
                    cmd += ["--wake-ahead-us", str(cfg.edge_wake_ahead_us)]
            proc = subprocess.run(cmd, capture_output=True, text=True,
                                  timeout=15+2*total*cfg.period_ms/1000)
            if proc.returncode:
                raise ValueError(f"{name} probe exited {proc.returncode}: {proc.stderr[-500:]}")
            data = measure(proc.stdout, name, cfg)
            if reference.setdefault(data["callbacks"], data["digest"]) != data["digest"]:
                raise ValueError("workload digest mismatch")
            results[name]["runs"].append(data)
            if cfg.raw:
                cfg.raw.mkdir(parents=True, exist_ok=True)
                (cfg.raw / f"{name}-{i+1}.txt").write_text(proc.stdout, encoding="utf-8")
    return dict(kernel=platform.release(), arch=platform.machine(), period_ms=cfg.period_ms,
                warmup=cfg.warmup, samples=cfg.samples, iterations=cfg.iterations,
                rounds=cfg.rounds, edge_wake_ahead_us=cfg.edge_wake_ahead_us,
                edge_deployment=cfg.deployment.name, results=results)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--edge", default="edge_cadence")
    parser.add_argument("--ros2", default="cadence_ros2")
    parser.add_argument("--cyberrt", default="cadence_cyberrt")
    parser.add_argument("--dag", default=HERE / "dag.yaml", type=Path)
    parser.add_argument("--deployment", default=HERE / "deployment.yaml", type=Path)
    parser.add_argument("--edge-wake-ahead-us", type=int, default=0,
                        help="Edge only, bounded worker polling before a release")
    parser.add_argument("--samples", type=int, default=500)
    parser.add_argument("--warmup", type=int, default=50)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--period-ms", type=int, default=10)
    parser.add_argument("--iterations", type=int, default=2048)
    parser.add_argument("--raw", type=Path)
    parser.add_argument("--require-all", action="store_true")
    cfg = parser.parse_args()
    if (cfg.samples < 3 or cfg.warmup < 0 or cfg.samples+cfg.warmup > 100000 or
            not 1 <= cfg.rounds <= 100 or not 1 <= cfg.period_ms <= 1000 or
            not 0 <= cfg.iterations <= 1000000 or not 0 <= cfg.edge_wake_ahead_us <= 1000):
        parser.error("invalid count, duration or workload")
    try:
        report = compare(cfg)
    except (ValueError, OSError, subprocess.SubprocessError) as exc:
        print(exc, file=sys.stderr)
        return 1
    print(json.dumps(report, indent=2))
    if cfg.require_all and any(v["status"] != "measured" for v in report["results"].values()):
        return 3
    return 0


if __name__ == "__main__":
    sys.exit(main())
