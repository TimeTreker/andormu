#!/usr/bin/env python3
"""Compare simultaneous Edge releases on Linux with bounded CPU competition."""
import argparse
from collections import defaultdict
from hashlib import sha256
import json
import os
from pathlib import Path
import platform
import resource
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


def cpu_ticks(cpus, source=Path("/proc/stat")):
    """Read only CPUs available to the probe. Guest ticks are already included in user/nice."""
    selected = {f"cpu{cpu}" for cpu in cpus}
    ticks = {}
    for line in source.read_text().splitlines():
        fields = line.split()
        if not fields or fields[0] not in selected:
            continue
        values = tuple(map(int, fields[1:9]))
        if len(values) != 8 or min(values) < 0 or fields[0] in ticks:
            raise ValueError(f"invalid CPU counters for {fields[0]}")
        ticks[fields[0]] = values
    if not ticks or ticks.keys() != selected:
        raise ValueError("missing CPU counters for probe affinity")
    return ticks


def cpu_load(before, after):
    if not before or before.keys() != after.keys():
        raise ValueError("CPU set changed during probe")
    busy = total = 0
    for cpu, start in before.items():
        delta = [end-begin for end, begin in zip(after[cpu], start)]
        # Linux can revise iowait down. Reject that interval instead of
        # interpreting a negative delta as additional execution time.
        if min(delta) < 0 or not sum(delta):
            raise ValueError(f"invalid CPU counter interval for {cpu}")
        total += sum(delta)
        busy += sum(delta[:3]) + delta[5] + delta[6]  # exclude idle, iowait and steal
    return dict(busy_ticks=busy, total_ticks=total, busy_percent=round(100*busy/total, 2))


def coverage_p99(samples, planned):
    """Smallest delay covering 99% of all reservations, counting absent starts last."""
    rank = (99*planned+99)//100
    return sorted(samples)[rank-1] if 0 < rank <= len(samples) else None


def claims(rows):
    """Include late workers. A missed handoff records its claim as finished_us."""
    last = {}
    handoff, delay, jitter = [], [], []
    for r in rows:
        lane = r["lane"]
        if r["dispatched_us"] is None:
            last.pop(lane, None)
            continue
        at = r["started_us"] if r["started_us"] is not None else r["finished_us"]
        handoff.append(at-r["dispatched_us"])
        offset = at-r["planned_us"]
        delay.append(offset)
        if lane in last:
            jitter.append(abs(offset-last[lane]))
        last[lane] = offset
    return dict(claim_handoff_us=quantiles(handoff), claim_delay_us=quantiles(delay),
                claim_jitter_us=quantiles(jitter), claim_pairs=len(jitter))


def phases(rows):
    started = [r for r in rows if r["started_us"] is not None]
    missed = [r for r in rows if r["issue"] == "missed_slot"]
    worker = [r for r in missed if r["dispatched_us"] is not None]
    # An unstarted command has no start latency. Measure how much of its
    # legal start window remained at handoff, before the worker missed it.
    remaining = []
    with_half = 0
    for r in worker:
        limit = r.get("cpu_start_limit_us", r["slot_end_us"])
        left = max(0, limit-r["dispatched_us"])
        remaining.append(left)
        with_half += 2*left >= limit-r["planned_us"]
    result = dict(dispatch_misses=len(missed)-len(worker), worker_misses=len(worker),
                  missed_start_window_us=quantiles(remaining), worker_misses_with_half_window=with_half)
    for name, first, last in (("decision", "planned_us", "decision_us"),
                              ("handoff", "dispatched_us", "started_us"),
                              ("execution", "started_us", "finished_us"),
                              ("retire", "finished_us", "retired_us")):
        result[name] = quantiles([r[last]-r[first] for r in started])
    return result


def order(paired, alternate, turn, only=None):
    if not paired:
        if only:
            return ({"default": "candidate", "fixed": "candidate_fixed"}.get(only, only),)
        modes = MODES + (("alternate",) if alternate else ())
        index = turn % len(modes)
        return modes[index:]+modes[:index]
    profiles = {"default": ("base", "candidate"), "fixed": ("base_fixed", "candidate_fixed"),
                "adaptive": ("base_adaptive", "adaptive")}
    if alternate:
        profiles["alternate"] = ("base_alternate", "alternate")
    pairs = [profiles[only]] if only else list(profiles.values())
    index = turn % len(pairs)
    return tuple(mode for pair in pairs[index:]+pairs[:index]
                 for mode in (pair[::-1] if turn % 2 else pair))


def profile(mode):
    return mode[5:] if mode.startswith("base_") else mode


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
                incomplete_groups=missing, last_start=quantiles(tail), skew=quantiles(skew),
                all_slots_p99_us=coverage_p99(starts, len(rows)),
                all_groups_p99_us=coverage_p99(tail, len(tail)+missing))


def worker_metrics(rows, counts):
    timed = [(r, r["worker_time"]) for r in rows if "worker_time" in r]
    return dict(
        pre_body_us=quantiles([t["entered_us"]-r["started_us"] for r, t in timed]),
        body_us=quantiles([t["returned_us"]-t["entered_us"] for _, t in timed]),
        thread_cpu_ns=quantiles([t["cpu_ns"] for _, t in timed]),
        wall_minus_cpu_ns=quantiles([max(0, (t["returned_us"]-t["entered_us"])*1000-t["cpu_ns"])
                                     for _, t in timed]),
        post_body_us=quantiles([r["finished_us"]-t["returned_us"] for r, t in timed]),
        return_to_retire_us=quantiles([r["retired_us"]-t["returned_us"] for r, t in timed]),
        retired_after_slot=sum(r["retired_us"] > r["slot_end_us"] for r, _ in timed),
        **{key: counts.get(key, 0) for key in ("pre_body_overruns", "body_overruns", "post_body_overruns")})


def node_metrics(rows, modules, worker_time):
    # Multiple periodic nodes can share a worker. Compare a node with its
    # own previous occurrence, never with an intervening peer on that lane.
    groups = defaultdict(list)
    for row in rows:
        groups[row["task"].rsplit("/", 1)[0]].append(row)
    result = {}
    for node, entries in groups.items():
        counts = modules[node]
        item = {k: counts[k] for k in ("tasks", "started", "completed", "dispatched", "missing_inputs",
                                       "missed_slots", "worker_misses", "overruns", "deadline_misses",
                                       "end_to_end_misses")}
        item["dispatch_misses"] = counts["missed_slots"]-counts["worker_misses"]
        item.update(claims(entries))
        if worker_time:
            item["worker_time"] = worker_metrics(entries, counts)
        result[node] = item
    return result


def summarize(path, mode, code, digests, worker_time=False):
    measured = report["measure"](path)
    s = measured["summary"]
    lead = 500 if mode.endswith("_fixed") else 0
    cpu = s.get("cpu", {})
    adaptive = cpu.get("adaptive_wait")
    if (s.get("worker_time", False) != worker_time or s["wake_ahead_us"] != lead or
            bool(adaptive) != (profile(mode) in ("adaptive", "alternate")) or
            cpu.get("workers") or set(cpu)-{"workers", "adaptive_wait", "admission"} or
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
        if row.get("min_execution_us", 1) != 1:
            shape.update(f'entry={row["min_execution_us"]}'.encode())
    metrics = simultaneous(rows)
    metrics.update(phases(rows))
    metrics.update(claims(rows))
    metrics["by_node"] = node_metrics(rows, measured["modules"], worker_time)
    metrics["longest_worker_miss_streak"] = max(
        lane["longest_worker_miss_streak"] for lane in measured["lanes"].values())
    metrics["worker_misses_by_lane"] = {
        name: lane["worker_misses"] for name, lane in measured["lanes"].items() if lane["worker_misses"]}
    metrics["capacity_rejections"] = measured["counts"]["capacity_rejections"]
    metrics["dispatched"] = measured["counts"]["dispatched"]
    if "receipts" in s:
        metrics["receipts"] = s["receipts"]
    if "admission" in cpu:
        metrics["admission"] = cpu["admission"]
    if worker_time:
        metrics["worker_time"] = worker_metrics(rows, measured["counts"])
    if not metrics["complete_groups"] and not metrics["incomplete_groups"]:
        raise ValueError("DAG has no simultaneous releases")
    for k in ("tasks", "completed", "missed_slots", "overruns", "deadline_misses",
              "end_to_end_misses", "missing_inputs", "timing_pass"):
        metrics[k] = s[k]
    if adaptive:
        metrics["adaptive_wait"] = adaptive
    if measured["poll_offers"]:
        metrics["poll_offers"] = measured["poll_offers"]
    return s["plan"], (shape.hexdigest(), s["horizon_us"], work), metrics


def compare(cfg, folder):
    digests, plans, runs = {}, {}, []
    reference = None
    cpus = sorted(os.sched_getaffinity(0))
    adaptive = {"adaptive": cfg.app / "deployment-adaptive.yaml"}
    if cfg.alternate:
        adaptive["alternate"] = cfg.alternate
    if cfg.base_alternate:
        adaptive["base_alternate"] = cfg.base_alternate
    with load["competition"](cfg.workers) as workers:
        for i in range(cfg.rounds):
            for mode in order(cfg.paired, cfg.alternate, i, cfg.only):
                exe = cfg.base if mode.startswith("base") else cfg.candidate
                group = mode if mode in adaptive else profile(mode)
                if group not in adaptive:
                    group = "default"
                dep = adaptive.get(group, cfg.app / "deployment.yaml")
                path = folder / f"{i+1}-{mode}.jsonl"
                cmd = [exe.resolve(), "qualify", cfg.app / "dag.yaml", dep,
                       cfg.app / "mock.yaml", "--windows", str(cfg.windows), "--profile", cfg.app / "load.yaml"]
                if mode.endswith("_fixed"):
                    cmd += ["--wake-ahead-us", "500"]
                if cfg.worker_time:
                    cmd += ["--worker-time"]
                with path.open("x", encoding="utf-8") as out:
                    # Competitors stay alive. Only the probe is reaped here.
                    if cfg.cpu_load:
                        if set(cpus) != os.sched_getaffinity(0):
                            raise ValueError("CPU set changed between probes")
                        ticks = cpu_ticks(cpus)
                    before = resource.getrusage(resource.RUSAGE_CHILDREN)
                    code = subprocess.run(cmd, stdout=out, timeout=15+cfg.windows).returncode
                    after = resource.getrusage(resource.RUSAGE_CHILDREN)
                    if cfg.cpu_load:
                        load_sample = cpu_load(ticks, cpu_ticks(os.sched_getaffinity(0)))
                if code not in (0, 3) or any(w.poll() is not None for w in workers):
                    raise ValueError(f"probe or load worker failed during {path}")
                plan, shape, metrics = summarize(path, mode, code, digests, cfg.worker_time)
                if cfg.cpu_load:
                    metrics["cpu_load"] = load_sample
                if reference is None:
                    reference = shape
                if reference != shape or plans.setdefault(group, plan) != plan:
                    raise ValueError(f"plan, reservations or workload changed in {path}")
                cpu = after.ru_utime + after.ru_stime - before.ru_utime - before.ru_stime
                runs.append(dict(round=i+1, mode=mode, cpu_ms=round(cpu*1000, 3),
                                 voluntary=after.ru_nvcsw-before.ru_nvcsw,
                                 involuntary=after.ru_nivcsw-before.ru_nivcsw, **metrics))
    # An explicit reference may reuse the built-in adaptive deployment.
    # It is still checked for a stable fingerprint on every round.
    profiles = [plan for key, plan in plans.items() if key != "base_alternate"]
    if len(set(profiles)) != len(profiles):
        raise ValueError("adaptive plans must have distinct identities")
    return dict(kernel=platform.release(), cpus=cpus, workers=cfg.workers,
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
    parser.add_argument("--base-alternate", type=Path,
                        help="compare --alternate to this adaptive deployment on the base binary")
    parser.add_argument("--paired", action="store_true", help="run both versions on every deployment")
    parser.add_argument("--worker-time", action="store_true", help="sample Linux callback wall and CPU times")
    parser.add_argument("--cpu-load", action="store_true",
                        help="measure aggregate system CPU use on the Linux probe affinity set")
    parser.add_argument("--only", choices=("default", "fixed", "adaptive", "alternate"),
                        help="run one candidate profile, or both versions with --paired")
    parser.add_argument("--raw", type=Path)
    cfg = parser.parse_args()
    if cfg.only == "alternate" and not cfg.alternate:
        parser.error("--only alternate needs --alternate")
    if cfg.base_alternate and not (cfg.paired and cfg.alternate and cfg.only in (None, "alternate")):
        parser.error("--base-alternate needs --paired and the alternate pair")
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
