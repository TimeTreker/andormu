"""Locate the first observed crossing of a window-relative threshold on missed slots."""
import argparse
from bisect import bisect_right
from collections import Counter, defaultdict
import json
from pathlib import Path

from stream_pressure import summarize


def classify(sample, threshold):
    # The timer return and first check include mutex reacquisition. A late
    # observation alone cannot distinguish preemption from contention.
    for stage in ("accepted", "returned", "opened", "checked"):
        at = sample[stage + "_us"]
        if at is not None and at >= threshold:
            return stage
    return "not_observed"


def crossings(runs, node, threshold, consumer=None):
    if type(threshold) is not int or threshold <= 0:
        raise ValueError("expected a positive threshold in microseconds")
    groups = defaultdict(Counter)
    impact = defaultdict(Counter)
    for run in runs:
        key = run["load"], run["deployment"]
        counts = groups[key]
        if consumer is not None:
            # Instance names repeat between runs. Only join within this run.
            affected = Counter(link["root"] for task, link in run["missing_bindings"].items()
                               if task.rsplit("/", 1)[0] == consumer)
        for sample in run["openings"]:
            for task, outcome in sample["misses"].items():
                if task.rsplit("/", 1)[0] == node:
                    phase = classify(sample, threshold), outcome
                    counts[phase] += 1
                    if consumer is not None:
                        impact[key][phase] += affected[task]
    results = []
    for (load, side), counts in sorted(groups.items()):
        stages = []
        for (stage, outcome), n in sorted(counts.items()):
            detail = dict(stage=stage, outcome=outcome, instances=n)
            if consumer is not None:
                detail["consumers"] = impact[load, side][stage, outcome]
            stages.append(detail)
        results.append(dict(load=load, deployment=side, missed=sum(counts.values()), stages=stages))
    return results


def activation(runs, contract, node, threshold):
    """Signed acceptance relative to the first planned node start per rolling window."""
    if type(threshold) is not int or threshold <= 0:
        raise ValueError("expected a positive threshold in microseconds")
    # ABBA requires identical reservations, but an advanced handoff changes
    # the window containing a given task. Join each run on its own boundaries.
    tasks = sorted((plan[0], plan[-1]) for key, plan in contract.items()
                   if key.rsplit("/", 1)[0] == node)
    if not tasks:
        raise ValueError("unknown node")
    grouped = defaultdict(list)
    for run in runs:
        samples = grouped[run["load"], run["deployment"]]
        openings = {(s["begin_us"], s["domain"]): s for s in run["openings"]}
        begins = sorted({at for at, _ in openings})
        previous = None
        for planned, owner in tasks:
            # Only an explicitly moved node has different owners in A and B.
            domain = owner[0 if run["deployment"] == "a" else 1] if isinstance(owner, tuple) else owner
            index = bisect_right(begins, planned) - 1
            if index < 0 or (begins[index], domain) not in openings:
                raise ValueError("missing activation for release")
            if not index or index == previous:
                continue  # Cold start uses its own lead time.
            previous = index
            start = begins[index]
            samples.append(start + openings[start, domain]["accepted_us"] - planned)
    results = []
    for (load, side), values in sorted(grouped.items()):
        values.sort()
        results.append(dict(load=load, deployment=side, samples=len(values),
                            late=sum(x > 0 for x in values),
                            at_limit=sum(x >= threshold for x in values),
                            p50_us=values[(len(values)-1)//2] if values else None,
                            p99_us=values[(len(values)*99-1)//100] if values else None,
                            max_us=values[-1] if values else None))
    return results


def verify(directory, data, node, threshold, consumer=None, *, first_release=False):
    if not data.get("audit_openings"):
        raise ValueError("missing opening audit")
    groups, contract = summarize(directory, data, with_contract=True)
    if groups != data["groups"]:
        raise ValueError("changed aggregate")
    if not all(node in group["nodes"] for group in data["groups"]):
        raise ValueError("unknown node")
    if consumer is not None and not all(consumer in group["nodes"] for group in data["groups"]):
        raise ValueError("unknown consumer")
    if first_release:
        if consumer is not None:
            raise ValueError("consumer attribution requires window-opening misses")
        return dict(node=node, threshold_us=threshold, inputs=data["inputs"],
                    activation=activation(data["runs"], contract, node, threshold))
    result = dict(node=node, threshold_us=threshold, inputs=data["inputs"],
                  groups=crossings(data["runs"], node, threshold, consumer))
    if consumer is not None:
        result["consumer"] = consumer
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("node")
    parser.add_argument("threshold_us", type=int, help="observation threshold, not a policy override")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--consumer", help="count first-missing chains rooted in these opening misses")
    mode.add_argument("--first-release", action="store_true",
                      help="measure activation relative to each rolling window's first node reservation")
    args = parser.parse_args()
    batch = json.loads((args.directory / "results.json").read_bytes())
    print(json.dumps(verify(args.directory, batch, args.node, args.threshold_us, args.consumer,
                            first_release=args.first_release), indent=2))
