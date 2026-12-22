"""Audit rolling CPU samples and split successor Prepare, Register and Load waits."""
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
    if mode not in ("shared", "separate", "master_only", "master_with_planner"):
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
    mask = allowed
    if mode == "shared":
        mask = master
    elif mode == "separate":
        mask = allowed - selected
    if not mask:
        raise ValueError("empty dispatcher mask")
    if "stream_exclude_dispatcher_lanes" in spec:
        lanes = spec["stream_exclude_dispatcher_lanes"]
        if (mode != "shared" or not allowed - selected or not isinstance(lanes, list) or not lanes or
                not all(isinstance(lane, str) for lane in lanes) or len(set(lanes)) != len(lanes)):
            raise ValueError("invalid worker exclusion")
        for lane in lanes:
            owners = [name for name in names if lane in spec["processes"][name]]
            if len(owners) != 1 or owners[0] not in subset:
                raise ValueError("excluded lane needs a shared dispatcher")
    return master, [(name, mask if name in subset else allowed) for name in names]


def check_receipt_placement(rows, master, allowed):
    """Only receipt-lane grants have worker CPU samples in a lock audit."""
    checked = 0
    workers = allowed - master
    for _, _, _, command in rows:
        if "receipt_poll" not in command:
            continue
        poll = command["receipt_poll"]
        if poll["dispatch_cpu"] not in master or poll["claim_cpu"] not in workers:
            raise ValueError("receipt grant outside the separated CPU sets")
        checked += 1
    return checked


def prepare_policy(spec):
    """Return each domain's configured interval relative to the next boundary."""
    budget = int(spec.get("stream_prepare_poll_us", 0))
    lead = int(spec.get("stream_prepare_lead_us", 0))
    names = sorted(spec["processes"])
    key = "stream_prepare_poll_processes"
    targets = spec.get(key, names)
    if (not 0 <= budget <= 1000 or lead < 0 or (not budget and (lead or key in spec)) or
            not isinstance(targets, list) or not targets or not all(isinstance(n, str) for n in targets) or
            len(set(targets)) != len(targets) or not set(targets) <= set(names)):
        raise ValueError("invalid Prepare polling policy")
    return {n: (-lead, budget-lead) if budget and n in targets else None for n in names}


def prepare_wait(d, boundary, interval):
    """The first possible rendezvous need not coincide with a running receiver."""
    sending = d["preparation"]["sending_us"]
    waiting = d["preparation"]["waiting_us"]
    received = d["prepare_received_us"]
    if (any(type(t) is not int for t in (sending, waiting, received, boundary)) or
            boundary <= 0 or sending > received or waiting > received):
        raise ValueError("invalid successor Prepare timestamps")
    earliest = max(sending, waiting)
    phase = "blocking"
    if interval is not None:
        start, end = interval
        if not 0 <= boundary + start < boundary + end:
            raise ValueError("invalid Prepare interval")
        offset = earliest - boundary
        phase = "early" if offset < start else "inside" if offset < end else "expired"
    return dict(phase=phase, sending_us=sending-boundary, worker_lag_us=earliest-sending,
                delivery_us=received-earliest)


def prepare_stats(samples, slow_us):
    groups = defaultdict(list)
    for name, point in samples:
        groups[name, point["phase"]].append(point)
    for (name, phase), rows in sorted(groups.items()):
        stats = {}
        for key in ("sending_us", "worker_lag_us", "delivery_us"):
            values = sorted(r[key] for r in rows)
            stats[key] = dict(p50=values[(len(values)-1)//2], p99=values[(99*len(values)-1)//100],
                              maximum=values[-1], at_least=sum(t >= slow_us for t in values))
        yield dict(process=name, phase=phase, count=len(rows), **stats)


def register_policy(spec):
    budget = int(spec.get("stream_register_poll_us", 0))
    start = spec.get("stream_register_poll_start", "supervision")
    if (not 0 <= budget <= 1000 or start not in ("supervision", "first") or
            (start == "first" and not budget)):
        raise ValueError("invalid Register polling policy")
    return budget, start == "first"


def registration(window, policy):
    """Partition by actual Master poll batch. Sender return is not packet arrival."""
    poll = window.get("register_poll", {})
    if (poll.get("budget_us", 0), poll.get("after_first", False)) != policy:
        raise ValueError("Register polling policy disagrees with manifest")
    # Descriptor order breaks ties within a batch even when timestamps coincide.
    def order(d):
        return d["receptions"]["register"]["batch"], d["domain"]

    domains = sorted(window["domains"], key=order)
    first = order(domains[0])[0]
    times = [d["register_received_us"] for d in domains]
    points = []
    for d, accepted in zip(domains, times):
        rx = d["receptions"]["register"]
        wait = rx["wait"]
        sent = d["preparation"]["register_sent_us"]
        points.append(dict(domain=d["domain"], batch=rx["batch"], initial=rx["batch"] == first,
                           nonblocking=rx["nonblocking"], queue_ns=wait["queue_ns"],
                           return_to_accept_us=accepted-sent,
                           poll_overlap_us=max(0, wait["end_us"]-max(sent, wait["begin_us"]))))
    return dict(first_us=times[0]-window["supervising_us"], spread_us=times[-1]-times[0],
                messages=points)


def registration_stats(rows, slow_us):
    counts = Counter()
    groups = {"initial": Counter(), "later": Counter()}
    for row in rows:
        points = row["messages"]
        counts["single_batch"] += int(points[-1]["initial"])
        counts["slow_first"] += int(row["first_us"] >= slow_us)
        counts["slow_spread"] += int(row["spread_us"] >= slow_us)
        for point in points:
            totals = groups["initial" if point["initial"] else "later"]
            totals["messages"] += 1
            totals["nonblocking"] += int(point["nonblocking"])
            totals["accepted_before_return"] += int(point["return_to_accept_us"] < 0)
            if point["return_to_accept_us"] < slow_us:
                continue
            totals["slow"] += 1
            totals["slow_poll_overlap"] += int(point["poll_overlap_us"] >= slow_us)
            if point["queue_ns"] is None:
                totals["queue_unknown"] += 1
            elif point["queue_ns"] >= slow_us*1000:
                totals["queued"] += 1
    return dict(windows=len(rows), counts=dict(counts), **{k: dict(v) for k, v in groups.items()})


def load_policy(spec):
    """Pin each successor's effective Load budget to the hashed process manifest."""
    names = sorted(spec["processes"])
    budget = int(spec.get("stream_load_poll_us", 0))
    key = "stream_load_poll_processes"
    selected = spec.get(key, names)
    if (not 0 <= budget <= 1000 or (key in spec and not budget) or
            not isinstance(selected, list) or not selected or not all(isinstance(n, str) for n in selected) or
            len(set(selected)) != len(selected) or not set(selected) <= set(names)):
        raise ValueError("invalid Load polling policy")
    return {name: budget if name in selected else 0 for name in names}


def load_sample(d, budget):
    """Relate the validated receive path to the signed send margins, not CPU residency."""
    poll = d.get("load_poll")
    if poll is None:
        return None  # Older probes did not record actual receive decisions.
    if poll["budget_us"] != budget:
        raise ValueError("Load budget disagrees with process selection")
    if not budget:
        return dict(path="disabled")
    until = d["registered_us"] + budget
    path = ("expired" if poll["first_us"] is None else
            "fallback" if poll["fallback_us"] is not None else "nonblocking")
    return dict(path=path, entry=until-d["preparation"]["load_waiting_us"],
                register=until-d["register_received_us"], sending=until-d["load_sending_us"],
                received=until-d["load_received_us"])


def load_stats(samples, slow_us):
    groups = defaultdict(Counter)
    for name, decision, reading in samples:
        if decision is None:
            continue
        counts = groups[name, decision["path"]]
        counts["samples"] += 1
        for key in ("entry", "register", "sending", "received"):
            if key in decision:
                counts[key + "_expired"] += int(decision[key] <= 0)
        delay = reading["wait_us"]
        if sum(delay.values()) >= slow_us:
            counts["slow"] += 1
            if reading["queue_ns"] is None:
                counts["queue_unknown"] += 1
            elif reading["queue_ns"] >= slow_us*1000:
                counts["queued"] += 1
        if delay["delivery"] >= slow_us:
            counts["slow_delivery"] += 1
    return [dict(process=name, path=path, counts=dict(c))
            for (name, path), c in sorted(groups.items())]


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
    placement, policies, budgets, triggers = {}, {}, {}, {}
    require_load_trace = False
    separated = {}
    for side, path in (("a", a), ("b", b)):
        raw = path.read_bytes()
        if sha(raw) != batch["inputs"][side+"_processes"]:
            raise ValueError("process layout hash mismatch")
        spec = yaml.load(raw, Loader=yaml.BaseLoader)["spec"]
        placement[side] = masks(spec, batch["cpus"])
        selected = set(spec.get("stream_receipt_lanes", []))
        if "stream_receipt_lane" in spec:
            selected.add(spec["stream_receipt_lane"])
        excluded = selected.intersection(spec.get("stream_exclude_dispatcher_lanes", []))
        if excluded:
            separated[side] = {i for i, name in enumerate(sorted(spec["processes"]), 1)
                               if excluded.intersection(spec["processes"][name])}
        policies[side] = prepare_policy(spec)
        budgets[side] = load_policy(spec)
        triggers[side] = register_policy(spec)
        require_load_trace |= "stream_load_poll_processes" in spec
    grants = Counter()

    def check(index, rows):
        side = batch["runs"][index]["deployment"]
        if side in separated:
            affected = (row for row in rows if row[3]["domain"] in separated[side])
            grants[side] += check_receipt_placement(affected, placement[side][0], set(batch["cpus"]))

    audit = check if separated and batch.get("audit_locks") else None
    if summarize(directory, batch, on_dispatch=audit) != batch["groups"]:
        raise ValueError("changed pressure aggregate")
    grouped = defaultdict(list)
    preparing = defaultdict(list)
    registering = defaultdict(list)
    decisions = defaultdict(list)
    observed = set()
    checked = 0
    for run in batch["runs"]:
        side = run["deployment"]
        for w in run["transitions"]:
            row = observe(w, placement[side])
            checked += sum(r["endpoints"] for r in row[1])
            if w["window"]:
                key = run["load"], side
                grouped[key].append(row)
                registering[key].append(registration(w, triggers[side]))
                for d, reading in zip(w["domains"], row[1]):
                    name = reading["process"]
                    point = prepare_wait(d, w["begin_us"], policies[side][name])
                    preparing[key].append((name, point))
                    decision = load_sample(d, budgets[side][name])
                    observed.add(decision is not None)
                    decisions[key].append((name, decision, reading))
    if len(observed) > 1 or (require_load_trace and False in observed):
        raise ValueError("incomplete Load decision coverage")
    return dict(inputs=batch["inputs"], checked_endpoints=checked, slow_us=slow_us,
                checked_separated_grants=dict(grants),
                successors=[dict(load=load, deployment=side, **totals(rows, slow_us),
                                 prepare=list(prepare_stats(preparing[load, side], slow_us)),
                                 register=registration_stats(registering[load, side], slow_us),
                                 load_poll=load_stats(decisions[load, side], slow_us))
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
