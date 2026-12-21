"""Recheck an audited ABBA directory and count distinct first-missing roots."""
import argparse
from collections import Counter, defaultdict
import json
from pathlib import Path

from stream_activation import dispatch_path
from stream_pressure import summarize
from stream_publication import WakeSignals


def impact(runs, node):
    # Instance IDs repeat in independent runs. Count one root within one
    # run only once, even if several consumers refer to it through a chain.
    affected = defaultdict(Counter)
    for index, run in enumerate(runs):
        for consumer, link in run["missing_bindings"].items():
            if consumer.rsplit("/", 1)[0] != node:
                continue
            root = link["root"]
            key = run["load"], run["deployment"], root.rsplit("/", 1)[0], link["outcome"]
            affected[key][index, root] += 1
    return [dict(load=load, deployment=side, root=source, outcome=outcome,
                 instances=len(counts), consumers=sum(counts.values()), max_consumers=max(counts.values()))
            for (load, side, source, outcome), counts in sorted(affected.items())]


def reservations(runs, contract, node, peer):
    """Group first-missing roots by their planned time, independent of dispatch order."""
    names = {task: task.rsplit("/", 1)[0] for task in contract}
    peer_times = {contract[t][0] for t, name in names.items() if name == peer}
    if not peer_times:
        raise ValueError("unknown peer node")
    # Use absolute reservations across windows, even for a missed peer.
    # A peer is not evidence that it contended with itself.
    keys = {t: (name, "self" if name == peer else
                "same" if contract[t][0] in peer_times else "other")
            for t, name in names.items()}
    planned = Counter(keys.values())
    totals = defaultdict(Counter)
    sizes = Counter()
    for run in runs:
        group = run["load"], run["deployment"]
        sizes[group] += 1
        affected = Counter((link["root"], link["outcome"])
                           for task, link in run["missing_bindings"].items() if names[task] == node)
        for (root, outcome), consumers in affected.items():
            counts = totals[group, keys[root]]
            counts["instances"] += 1
            counts["consumers"] += consumers
            counts["max_consumers"] = max(counts["max_consumers"], consumers)
            counts[outcome] += 1
    rows = []
    for group, size in sorted(sizes.items()):
        for key, count in sorted(planned.items()):
            counts = totals[group, key]
            rows.append(dict(load=group[0], deployment=group[1], root=key[0], reservation=key[1],
                             planned=count*size, instances=counts["instances"], consumers=counts["consumers"],
                             max_consumers=counts["max_consumers"],
                             outcomes={k: counts[k] for k in ("dispatcher_miss", "worker_miss",
                                                               "completed", "other_absent") if counts[k]}))
    return rows


def opening_delays(openings, handoff, planned):
    """Use the missed root's own window, including interior and shifted slots."""
    domain = handoff["domain"]
    offset = handoff.get("offset_us", 0)
    if domain not in openings or offset < 0 or any(
            row["begin_us"] + offset != planned or row["window"] != handoff["window"]
            for row in openings.values()):
        raise ValueError("opening does not match missed root")
    owner = openings[domain]
    if not owner["accepted_us"] <= owner["opened_us"] <= owner["checked_us"] <= handoff["decision_us"]:
        raise ValueError("invalid opening order for missed root")
    # Only domains with observations in this window count. Negative
    # values mean the domain was activated ahead of this reservation.
    accepted = [row["accepted_us"] - offset for row in openings.values()]
    return dict(observed_domains=len(accepted), first_accepted_us=min(accepted),
                last_accepted_us=max(accepted), accepted_us=owner["accepted_us"]-offset,
                opened_us=owner["opened_us"]-offset, checked_us=owner["checked_us"]-offset,
                decision_us=handoff["decision_us"]-offset)


def missed_path(opening, command):
    """Use the producer's recorded exclusive limit in its own window."""
    offset = command.get("offset_us", 0)
    limit = command.get("start_limit_us")
    if type(limit) is not int or offset < 0 or limit <= offset:
        raise ValueError("missing or invalid producer start limit")
    path = dispatch_path(opening, offset, True, command, limit-offset)
    if not path["crossing"]:
        raise ValueError("miss without an observed start limit crossing")
    return path


def verify(directory, data, node, *, peer=None, start_limits=False):
    if start_limits and not all(data.get(key) for key in ("audit_dispatch", "audit_waits", "audit_locks")):
        raise ValueError("start limit analysis needs lock and dispatch wait audits")
    if not data.get("audit_bindings"):
        raise ValueError("missing binding audit")
    timings = []
    trace_roots = peer is not None or start_limits
    trace_signals = trace_roots and data.get("audit_locks") and data.get("audit_dispatch")
    by_run = {}

    def index_signals(index, log):
        by_run[index] = WakeSignals({task: (offset, command) for task, offset, _, command in log})

    def record(index, roots):
        run = data["runs"][index]
        signals = by_run.pop(index) if trace_signals else None
        affected = Counter(link["root"] for task, link in run["missing_bindings"].items()
                           if task.rsplit("/", 1)[0] == node)
        windows = defaultdict(dict)
        if data.get("audit_dispatch") and affected:
            for sample in run["openings"]:
                windows[sample["window"]][sample["domain"]] = sample
        for root, consumers in sorted(affected.items()):
            item = dict(run=index, root=root, consumers=consumers, **roots[root])
            if data.get("audit_dispatch") and "missed_slot" in item["limits"]:
                # Interior misses and opening grants use different indexes.
                # Both are checked against original receipts by summarize().
                dispatch = run["missed_dispatches"].get(root)
                item["handoff"] = dispatch if dispatch is not None else run["handoffs"][root]
                handoff = item["handoff"]
                owner = windows[handoff["window"]]
                item["opening_delays"] = opening_delays(owner, handoff, item["planned_us"])
                if start_limits:
                    item["start_path"] = missed_path(owner[handoff["domain"]], handoff)
            if signals is not None and "execution" in item:
                item["post_signals"] = signals.overlaps(root, item["planned_us"], item["execution"]["posting_us"],
                                                        item["finish_us"])
            timings.append(item)

    groups, contract = summarize(directory, data, with_contract=True,
                                 on_dispatch=index_signals if trace_signals else None,
                                 on_roots=record if trace_roots else None)
    if groups != data["groups"]:
        raise ValueError("changed aggregate")
    if not all(node in group["nodes"] for group in data["groups"]):
        raise ValueError("unknown consumer node")
    result = dict(node=node, inputs=data["inputs"], groups=impact(data["runs"], node))
    if peer is not None:
        result.update(peer=peer, reservations=reservations(data["runs"], contract, node, peer))
    if trace_roots:
        result["root_timings"] = timings
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("node")
    parser.add_argument("--peer", help="split roots by whether this node also had a reservation at that time")
    parser.add_argument("--start-limits", action="store_true",
                        help="locate missed roots' first observed crossings using their recorded start limits")
    args = parser.parse_args()
    batch = json.loads((args.directory / "results.json").read_bytes())
    print(json.dumps(verify(args.directory, batch, args.node, peer=args.peer, start_limits=args.start_limits), indent=2))
