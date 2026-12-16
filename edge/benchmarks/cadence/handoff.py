#!/usr/bin/env python3
"""Paired comparison of two Edge executables on identical mock DAG inputs."""
import argparse
import json
from pathlib import Path
import runpy
import subprocess
import sys
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[2]
report = runpy.run_path(str(ROOT / "tools" / "qualification_report.py"))
ORDER = ("base", "candidate", "candidate", "base", "base", "candidate")


def summarize(path, version, lead):
    summary = report["measure"](path)["summary"]
    if summary["wake_ahead_us"] != lead or summary["supervised"]:
        raise ValueError(f"incompatible scheduling settings in {path}")
    with path.open(encoding="utf-8") as f:
        live = [r for r in map(json.loads, f) if r.get("started_us") is not None]
    if not live:
        raise ValueError("no started callbacks")
    result = {key: summary[key] for key in
              ("tasks", "completed", "missed_slots", "overruns", "missing_inputs", "timing_pass")}
    result.update(version=version, started=len(live), wake_ahead_us=lead)
    if summary["fault_events"] or any(w["gpu_errors"] for w in summary["workloads"].values()):
        raise ValueError(f"fault injection or GPU error in {path}")
    result["workloads"] = summary["workloads"]
    for metric, begin, end in (("wake", "planned_us", "decision_us"),
                               ("prepare", "decision_us", "dispatched_us"),
                               ("handoff", "dispatched_us", "started_us"),
                               ("start", "planned_us", "started_us"),
                               ("retire", "finished_us", "retired_us")):
        values = [r[end]-r[begin] for r in live]
        result[metric] = [report["percentile"](values, p) for p in (50, 99, 100)]
    return summary["plan"], result


def compare(cfg, folder):
    plan = None
    work = None
    digests = {}
    runs = []
    for lead in (0, cfg.lead):
        for i, version in enumerate(ORDER):
            path = folder / f"{lead}-{i}-{version}.jsonl"
            cmd = [getattr(cfg, version).resolve(), "qualify", cfg.app / "dag.yaml", cfg.app / "deployment.yaml",
                   cfg.app / "mock.yaml", "--windows", str(cfg.windows)]
            if cfg.profile:
                cmd += ["--profile", cfg.profile]
            if lead:
                cmd += ["--wake-ahead-us", str(lead)]
            with path.open("x", encoding="utf-8") as output:
                code = subprocess.run(cmd, stdout=output).returncode
            if code not in (0, 3):
                raise ValueError(f"{version} failed with exit code {code}")
            current, data = summarize(path, version, lead)
            settings = {}
            for name, w in data.pop("workloads").items():
                settings[name] = {k: w[k] for k in ("cpu_iterations", "memory_bytes", "gpu_bytes", "gpu_passes")}
                if digests.setdefault((name, w["runs"]), w["digest"]) != w["digest"]:
                    raise ValueError(f"workload digest mismatch for {name} in {path}")
            if bool(settings) != bool(cfg.profile) or (work is not None and work != settings):
                raise ValueError(f"missing or mismatched workload in {path}")
            work = settings
            if plan is None:
                plan = current
            if plan != current or data["timing_pass"] != (code == 0):
                raise ValueError(f"inconsistent plan or timing verdict in {path}")
            runs.append(data)
    return dict(plan=plan, windows=cfg.windows, workloads=work,
                metrics_us=["p50", "p99", "max"], runs=runs)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("--app", type=Path, default=ROOT / "applications" / "autodrive")
    parser.add_argument("--profile", type=Path, help="qualification workload for both versions")
    parser.add_argument("--windows", type=int, default=30)
    parser.add_argument("--lead", type=int, default=500)
    parser.add_argument("--raw", type=Path)
    cfg = parser.parse_args()
    if cfg.windows < 1 or not 1 <= cfg.lead <= 1000:
        parser.error("invalid window count or wake-ahead interval")
    try:
        with TemporaryDirectory() as tmp:
            folder = cfg.raw or Path(tmp)
            folder.mkdir(exist_ok=True, parents=True)
            print(json.dumps(compare(cfg, folder), indent=2))
    except (OSError, ValueError, KeyError, TypeError) as exc:
        print(exc, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
