"""Compare two rolling CPU deployments on the same Linux CPU set, in ABBA order."""
import argparse
from collections import Counter, defaultdict
import hashlib
import json
import math
import os
from pathlib import Path
import subprocess
import sys
import time


def sha(data):
    return hashlib.sha256(data).hexdigest()


def metrics(rows):
    jitter = sorted(d for _, _, d, _ in rows if d >= 0)
    events = Counter(e for _, _, _, ev in rows for e in ev)
    return dict(tasks=len(rows), completed=sum(c for c, *_ in rows),
                missing=sum(m for _, m, *_ in rows), started=len(jitter), events=dict(events),
                p99_us=jitter[math.ceil(len(jitter)*.99)-1] if jitter else None,
                p999_us=jitter[math.ceil(len(jitter)*.999)-1] if jitter else None,
                max_us=jitter[-1] if jitter else None)


def measure(args, binary, deployment, processes, count, output, expected):
    mode = "--stream-inputs" if args.audit_inputs else "--stream"
    cmd = ["taskset", "-c", args.cpus, binary, args.dag, deployment, args.mock,
           processes, str(count), "--stream-schedule" if args.audit_schedule else mode]
    start = time.monotonic()
    with output.open("xb") as f:
        p = subprocess.run(cmd, stdout=f, timeout=60)
    raw = output.read_bytes()
    if p.returncode not in (0, 3):
        raise RuntimeError(f"supervision failed (exit {p.returncode}), see {output}")
    return parse(raw, args.audit_inputs, count, expected, p.returncode, round(time.monotonic()-start, 3),
                 schedule=args.audit_schedule)


def parse(raw, audit, count, expected, code, elapsed, pooled=None, schedule=False):
    by_node = defaultdict(list)
    ids = {}
    windows = set()
    starts = {}
    last = {}
    remote = Counter(required=0, absent=0, late=0)
    for line in raw.decode().splitlines():
        index, key, done, missing, delay, *events = line.split()
        required = None
        if audit or schedule:
            required, absent, late = map(int, events[:3])
            events = events[3:]
            if min(absent, late) < 0 or absent + late > required or (int(delay) >= 0 and absent + late):
                raise ValueError(f"inconsistent remote inputs {line}")
            remote.update(required=required, absent=absent, late=late)
        if (key in ids or done not in ("0", "1") or missing not in ("0", "1") or int(delay) < -1 or
                (done == "1" and (missing == "1" or int(delay) < 0))):
            raise ValueError(f"invalid receipt {line}")
        index = int(index)
        if schedule:
            begin, planned = map(int, events[:2])
            events = events[2:]
            if (begin < 0 or planned < begin or starts.setdefault(index, begin) != begin or
                    len(events) < 3*required):
                raise ValueError(f"invalid reservation {line}")
            last[index] = max(planned, last.get(index, 0))
            ports = {}
            for i in range(0, 3*required, 3):
                port, producer, latest = events[i:i+3]
                if port in ports or int(latest) > planned:
                    raise ValueError(f"invalid binding {line}")
                ports[port] = (producer, int(latest))
            events = events[3*required:]
            ids[key] = (planned, ports)
        else:
            ids[key] = required
        windows.add(index)
        by_node[key.rsplit("/", 1)[0]].append((int(done), int(missing), int(delay), events))
    if windows != set(range(count)) or (expected and ids != expected):
        raise ValueError("changed task set, schedule, remote bindings or incomplete window sequence")
    if schedule and (starts[0] or any(last[i-1] >= starts[i] for i in range(1, count))):
        raise ValueError("overlapping or shifted window sequence")
    expected.update(ids)
    total = metrics([r for rows in by_node.values() for r in rows])
    if audit or schedule:
        total["remote"] = dict(remote)
    passed = total["tasks"] == total["completed"] and not total["events"]
    if code not in (0, 3) or (code == 0) != passed:
        raise ValueError("exit code does not match receipts")
    if pooled is not None:
        for key, rows in by_node.items():
            pooled[key].extend(rows)
    return dict(exit=code, elapsed_s=elapsed, sha256=sha(raw),
                total=total, nodes={k: metrics(v) for k, v in sorted(by_node.items())})


def summarize(root, data):
    """Recheck the original receipts, merging samples rather than averaging percentiles."""
    expected = {}
    groups = []
    counts = dict(a=data["windows"], b=data.get("windows_b", data["windows"]))
    n = len(data["cpus"])
    order = [(load, label) for load in (0, n//2, n) for label in "abba"]
    if [(r["load"], r["deployment"]) for r in data["runs"]] != order:
        raise ValueError("incomplete ABBA series")
    audit = "remote" in data["runs"][0]["total"]
    for load, label in dict.fromkeys(order):
        nodes = defaultdict(list)
        remote = Counter()
        for i, run in enumerate(data["runs"]):
            if order[i] != (load, label):
                continue
            raw = (root / f"{i:02d}-{load}-{label}.txt").read_bytes()
            if sha(raw) != run["sha256"]:
                raise ValueError("changed receipts")
            checked = parse(raw, audit, counts[label], expected, run["exit"], run["elapsed_s"], nodes,
                            schedule=data.get("audit_schedule", False))
            if audit:
                remote.update(checked["total"]["remote"])
            for key, value in run["total"].items():
                if value != checked["total"][key]:
                    raise ValueError("changed run totals")
        total = metrics([r for rows in nodes.values() for r in rows])
        if audit:
            total["remote"] = dict(remote)
        groups.append(dict(load=load, deployment=label, total=total,
                           nodes={k: metrics(v) for k, v in sorted(nodes.items())}))
    return groups


# Each optional competitor belongs to this benchmark and has a hard lifetime.
BUSY = """
import os, sys, time
os.sched_setaffinity(0, {int(sys.argv[1])})
end = time.monotonic() + 300
print("ready", flush=True)
while time.monotonic() < end and os.getppid() == int(sys.argv[2]):
    pass
"""


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for name in ("binary", "dag", "a", "b", "mock", "processes", "output"):
        p.add_argument(name, type=Path)
    p.add_argument("--windows", type=int, default=20)
    p.add_argument("--windows-b", type=int, help="compare another horizon over the same task instances")
    p.add_argument("--audit-inputs", action="store_true", help="audit exact cross-process bindings after drain")
    p.add_argument("--audit-schedule", action="store_true",
                   help="also require equal planned starts, remote versions and publication limits")
    p.add_argument("--binary-b", type=Path, help="optional second build for B")
    p.add_argument("--processes-b", type=Path, help="optional second process layout for B")
    p.add_argument("--cpus", required=True, help="comma-separated logical CPU numbers")
    args = p.parse_args()
    counts = dict(a=args.windows, b=args.windows if args.windows_b is None else args.windows_b)
    cpus = [int(i) for i in args.cpus.split(",")]
    if (not 2 <= len(cpus) <= 8 or len(set(cpus)) != len(cpus) or
            not set(cpus) <= os.sched_getaffinity(0) or
            any(not 1 <= count <= 200 for count in counts.values())):
        p.error("expected 2..8 distinct available CPUs and 1..200 windows")
    args.output.mkdir()
    paths = dict(a_binary=args.binary, b_binary=args.binary_b or args.binary,
                 dag=args.dag, a=args.a, b=args.b, mock=args.mock, a_processes=args.processes,
                 b_processes=args.processes_b or args.processes)
    hashes = {k: sha(path.read_bytes()) for k, path in paths.items()}
    runs = []
    expected = {}
    for load in (0, len(cpus)//2, len(cpus)):
        children = []
        try:
            for cpu in cpus[:load]:
                child = subprocess.Popen([sys.executable, "-c", BUSY, str(cpu), str(os.getpid())],
                                         stdout=subprocess.PIPE, text=True)
                children.append(child)
                if child.stdout.readline() != "ready\n":
                    raise RuntimeError("competitor did not start")
            for label in "abba":
                file = args.output / f"{len(runs):02d}-{load}-{label}.txt"
                run = measure(args, paths[label+"_binary"], paths[label],
                              paths[label+"_processes"], counts[label], file, expected)
                if any(child.poll() is not None for child in children):
                    raise RuntimeError("competitor exited early")
                runs.append(dict(load=load, deployment=label, **run))
                print(file.name, run["total"], flush=True)
        finally:
            for child in children:
                child.terminate()
                child.wait(timeout=5)
                child.stdout.close()
    if any(hashes[k] != sha(path.read_bytes()) for k, path in paths.items()):
        raise ValueError("benchmark input changed")
    data = dict(cpus=cpus, windows=args.windows, windows_b=counts["b"], inputs=hashes, runs=runs)
    data["audit_schedule"] = args.audit_schedule
    data["groups"] = summarize(args.output, data)
    (args.output / "results.json").write_text(json.dumps(data, indent=2) + "\n")
    return 3 if any(run["exit"] for run in runs) else 0


if __name__ == "__main__":
    sys.exit(main())
