"""Recheck an audited ABBA directory and count distinct first-missing roots."""
import argparse
from collections import Counter, defaultdict
import json
from pathlib import Path

from stream_pressure import summarize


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


def verify(directory, data, node):
    if not data.get("audit_bindings"):
        raise ValueError("missing binding audit")
    if summarize(directory, data) != data["groups"]:
        raise ValueError("changed aggregate")
    if not all(node in group["nodes"] for group in data["groups"]):
        raise ValueError("unknown consumer node")
    return dict(node=node, inputs=data["inputs"], groups=impact(data["runs"], node))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("node")
    args = parser.parse_args()
    batch = json.loads((args.directory / "results.json").read_bytes())
    print(json.dumps(verify(args.directory, batch, args.node), indent=2))
