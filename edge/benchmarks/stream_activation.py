"""Locate threshold crossings before activation of a rolling window's first node release."""
import argparse
from bisect import bisect_left
from collections import Counter
import json
from pathlib import Path

from stream_pressure import summarize


def trace(previous, current, domain, limit):
    """Master's serial observations and a separate, overlapping worker handshake."""
    target = current["domains"][domain-1]
    last = max(current["domains"], key=lambda d: d["ready_received_us"])
    phases = [
        ("drained", max(d["drained_received_us"] for d in previous["domains"])),
        ("stopped", max(d["stopped_received_us"] for d in previous["domains"])),
        ("supervised", previous["supervised_us"]),
        ("retiring", previous["retiring_us"]),
        ("retired", current["previous_retired_us"]),
        ("preparing", current["preparing_us"]),
        ("prepare_sent", current["prepare_sent_us"]),
        ("plan_taken", current["plan_taken_us"]),
        ("supervising", current["supervising_us"]),
        ("ready", last["ready_received_us"]),
        ("sending", target["activate_sending_us"]),
        ("received", target["activate_received_us"]),
        ("accepted", target["accepted_us"]),
    ]
    crossing = next((key for key, at in phases if at >= limit), None)
    intervals = {key: at-start for (_, start), (key, at) in zip(phases, phases[1:])}
    # Ready timestamps can tie at microsecond precision. Do not attribute
    # a unique blocking domain or interval to a tie.
    latest = [d for d in current["domains"] if d["ready_received_us"] == last["ready_received_us"]]
    handshake = None
    if len(latest) == 1:
        start = current["preparing_us"]
        handshake = {}
        for key in ("prepare_received", "registered", "register_received", "load_sending",
                    "load_received", "ready_sent", "ready_received"):
            handshake[key] = last[key+"_us"] - start
            start = last[key+"_us"]
    return dict(crossing=crossing, intervals_us=intervals, last_ready_us=handshake,
                ready_domains=[d["domain"] for d in latest], margin_us=limit-target["accepted_us"])


def samples(runs, contract, node, threshold, consumer=None):
    if type(threshold) is not int or threshold <= 0:
        raise ValueError("expected positive threshold")
    tasks = sorted((plan[0], task, plan[-1]) for task, plan in contract.items()
                   if task.rsplit("/", 1)[0] == node)
    if not tasks:
        raise ValueError("unknown node")
    starts = [t[0] for t in tasks]
    result = []
    for i, run in enumerate(runs):
        windows = run["transitions"]
        affected = Counter(link["root"] for task, link in run["missing_bindings"].items()
                           if task.rsplit("/", 1)[0] == consumer)
        for j in range(1, len(windows)):
            slot = bisect_left(starts, windows[j]["begin_us"])
            if slot == len(tasks):
                break
            planned, task, owner = tasks[slot]
            if j+1 < len(windows) and planned >= windows[j+1]["begin_us"]:
                continue
            domain = owner[0 if run["deployment"] == "a" else 1] if isinstance(owner, tuple) else owner
            row = trace(windows[j-1], windows[j], domain, planned+threshold)
            if consumer is not None:
                row["consumers"] = affected[task]
            result.append(dict(run=i, window=j, task=task, domain=domain, **row))
    return result


def verify(directory, data, node, threshold, consumer=None):
    if not data.get("audit_activation"):
        raise ValueError("missing activation audit")
    groups, contract = summarize(directory, data, with_contract=True)
    if groups != data["groups"]:
        raise ValueError("changed aggregate")
    if consumer is not None and not all(consumer in g["nodes"] for g in groups):
        raise ValueError("unknown consumer")
    return dict(node=node, threshold_us=threshold, consumer=consumer, inputs=data["inputs"],
                samples=samples(data["runs"], contract, node, threshold, consumer))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("node")
    parser.add_argument("threshold_us", type=int)
    parser.add_argument("--consumer")
    args = parser.parse_args()
    batch = json.loads((args.directory / "results.json").read_bytes())
    print(json.dumps(verify(args.directory, batch, args.node, args.threshold_us, args.consumer)))
