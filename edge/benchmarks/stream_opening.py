"""Locate the first observed crossing of a window-relative threshold on missed slots."""
import argparse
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


def crossings(runs, node, threshold):
    if type(threshold) is not int or threshold <= 0:
        raise ValueError("expected a positive threshold in microseconds")
    groups = defaultdict(Counter)
    for run in runs:
        key = run["load"], run["deployment"]
        counts = groups[key]
        for sample in run["openings"]:
            for task, outcome in sample["misses"].items():
                if task.rsplit("/", 1)[0] == node:
                    counts[classify(sample, threshold), outcome] += 1
    return [dict(load=load, deployment=side, missed=sum(counts.values()),
                 stages=[dict(stage=stage, outcome=outcome, instances=n)
                         for (stage, outcome), n in sorted(counts.items())])
            for (load, side), counts in sorted(groups.items())]


def verify(directory, data, node, threshold):
    if not data.get("audit_openings"):
        raise ValueError("missing opening audit")
    if summarize(directory, data) != data["groups"]:
        raise ValueError("changed aggregate")
    if not all(node in group["nodes"] for group in data["groups"]):
        raise ValueError("unknown node")
    return dict(node=node, threshold_us=threshold, inputs=data["inputs"],
                groups=crossings(data["runs"], node, threshold))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("node")
    parser.add_argument("threshold_us", type=int, help="observation threshold, not a policy override")
    args = parser.parse_args()
    batch = json.loads((args.directory / "results.json").read_bytes())
    print(json.dumps(verify(args.directory, batch, args.node, args.threshold_us), indent=2))
