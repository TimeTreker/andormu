"""Audit rolling dispatcher CPU samples and split the wait for Load."""
import argparse
from collections import Counter, defaultdict
import json
from pathlib import Path

from stream_pressure import sha, summarize


def masks(spec, cpus):
    """Mirror the sorted process order and launch-mask restrictions."""
    allowed = set(cpus)
    if not allowed or len(allowed) != len(cpus) or any(type(n) is not int or n < 0 for n in cpus):
        raise ValueError("invalid launch CPU set")
    master = allowed
    selected = set()
    if "stream_master_cpu" in spec:
        if "stream_master_cpus" in spec:
            raise ValueError("multiple Master masks")
        selected.add(int(spec["stream_master_cpu"]))
    if "stream_master_cpus" in spec:
        values = spec["stream_master_cpus"]
        if not isinstance(values, list) or not values:
            raise ValueError("empty Master mask")
        selected.update(map(int, values))
        if len(selected) != len(values):
            raise ValueError("duplicate Master CPU")
    if selected:
        if not selected <= allowed:
            raise ValueError("unavailable Master CPU")
        master = selected
    names = sorted(spec["processes"])
    mode = spec.get("stream_dispatcher_placement", "separate")
    if mode not in ("shared", "separate"):
        raise ValueError("invalid dispatcher placement")
    subset = names
    for policy in ("shared", "separate"):
        key = f"stream_{policy}_dispatchers"
        if key not in spec:
            continue
        subset = spec[key]
        if (mode != policy or "stream_master_cpus" not in spec or not isinstance(subset, list) or
                not subset or not all(isinstance(n, str) for n in subset) or
                len(set(subset)) != len(subset) or not set(subset) <= set(names)):
            raise ValueError("invalid dispatcher subset")
    if "stream_dispatcher_placement" in spec and "stream_master_cpus" not in spec:
        raise ValueError("missing Master CPU set")
    mask = master if mode == "shared" else allowed - selected
    if not mask:
        raise ValueError("empty dispatcher mask")
    return master, [(name, mask if name in subset else allowed) for name in names]


def load_wait(d):
    """Intersect the worker's local wait with the Master timeline, including overlap."""
    start, end = d["preparation"]["load_waiting_us"], d["load_received_us"]
    accepted, sending = d["register_received_us"], d["load_sending_us"]
    if not (start <= end and accepted <= sending <= end):
        raise ValueError("inverted Load timestamps")
    return dict(registration=max(0, accepted-start), before_send=max(0, sending-max(start, accepted)),
                delivery=end-max(start, sending))


def observe(window, placement):
    master, workers = placement
    if len(workers) != len(window["domains"]):
        raise ValueError("unmatched process count")
    readings = []
    register_cpus = set()
    for index, (d, (name, allowed)) in enumerate(zip(window["domains"], workers), 1):
        if index != d["domain"] or "activation" not in d:
            raise ValueError("missing dispatcher audit")
        sends = d["sends"]
        owner = [sends["register_cpu"], sends["stopped_cpu"]]
        for rx in d["receptions"].values():
            for op in (rx["wait"], rx["work"]):
                owner.extend((op["begin_cpu"], op["end_cpu"]))
        reg = sends["registration"]
        register_cpus.update((sends["register_cpu"], reg["begin_cpu"], reg["end_cpu"]))
        samples = [reg, sends["load"], sends["setup"], sends["ready"],
                   d["activation"]["notification"], d["activation"]["wait"]]
        if window["window"]:
            samples.extend((sends["previous_stop"], sends["previous_close"]))
        seen = {op[key] for op in samples for key in ("begin_cpu", "end_cpu")}
        if not set(owner) <= master or not seen <= allowed:
            raise ValueError(f"missing or out-of-mask CPU in window {window['window']} for {name}")
        readings.append(dict(process=name, endpoints=len(owner)+2*len(samples), wait_us=load_wait(d),
                             queue_ns=sends["load"]["queue_ns"]))
    # Count a successful Master wait only once even when several domains
    # have messages in the same poll. CPU readings are endpoints only.
    polls = {}
    for d in window["domains"]:
        for rx in d["receptions"].values():
            wait = rx["wait"]
            polls[rx["batch"]] = (wait["begin_cpu"] != wait["end_cpu"], wait["queue_ns"])
    return len(register_cpus), readings, polls


def totals(windows, slow_us):
    width = Counter()
    delays = defaultdict(list)
    counts = Counter()
    for size, readings, polls in windows:
        width[size] += 1
        for moved, queued in polls.values():
            counts["polls"] += 1
            counts["poll_cpu_changed"] += int(moved)
            if queued is None:
                counts["poll_queue_unknown"] += 1
            elif queued >= slow_us*1000:
                counts["poll_queued"] += 1
                counts["poll_changed_and_queued"] += int(moved)
        for r in readings:
            counts["endpoints"] += r["endpoints"]
            for k, t in r["wait_us"].items():
                delays[k].append(t)
            if r["wait_us"]["delivery"] >= slow_us:
                counts["slow_delivery"] += 1
                if r["queue_ns"] is None:
                    counts["queue_unknown"] += 1
                elif r["queue_ns"] >= slow_us*1000:
                    counts["also_queued"] += 1
    return dict(windows=len(windows), register_cpu_count=dict(sorted(width.items())), counts=dict(counts),
                p99_us={k: sorted(ts)[(99*len(ts)-1)//100] for k, ts in delays.items()})


def verify(directory, batch, a, b, slow_us):
    import yaml
    if (not batch.get("audit_worker_queue") or not batch.get("audit_master_queue") or
            type(slow_us) is not int or slow_us <= 0):
        raise ValueError("need both queue audits and a positive threshold")
    placement = {}
    for side, path in (("a", a), ("b", b)):
        raw = path.read_bytes()
        if sha(raw) != batch["inputs"][side+"_processes"]:
            raise ValueError("process layout hash mismatch")
        placement[side] = masks(yaml.load(raw, Loader=yaml.BaseLoader)["spec"], batch["cpus"])
    if summarize(directory, batch) != batch["groups"]:
        raise ValueError("changed pressure aggregate")
    grouped = defaultdict(list)
    checked = 0
    for run in batch["runs"]:
        side = run["deployment"]
        for w in run["transitions"]:
            row = observe(w, placement[side])
            checked += sum(r["endpoints"] for r in row[1])
            if w["window"]:
                grouped[run["load"], side].append(row)
    return dict(inputs=batch["inputs"], checked_endpoints=checked, slow_us=slow_us,
                successors=[dict(load=load, deployment=side, **totals(rows, slow_us))
                            for (load, side), rows in sorted(grouped.items())])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("processes_a", type=Path)
    parser.add_argument("processes_b", type=Path)
    parser.add_argument("--slow-us", type=int, default=1000)
    args = parser.parse_args()
    data = json.loads((args.directory/"results.json").read_bytes())
    print(json.dumps(verify(args.directory, data, args.processes_a, args.processes_b, args.slow_us), indent=2))
