"""Measure receipt and publication tails once per bound producer in each run."""
import argparse
from collections import Counter, defaultdict
import json
from pathlib import Path

from stream_pressure import summarize


def percentiles(samples):
    values = sorted(samples)
    n = len(values)
    return dict(observed=n, p50_us=values[(n-1)//2], p95_us=values[(95*n-1)//100],
                p99_us=values[(99*n-1)//100], p999_us=values[(999*n-1)//1000], max_us=values[-1])


def verify(root, data, nodes):
    if not nodes or len(set(nodes)) != len(nodes):
        raise ValueError("expected distinct producer names")
    counts = defaultdict(Counter)
    intervals = defaultdict(lambda: defaultdict(list))

    def observe(index, publications):
        run = data["runs"][index]
        for producer, sample in publications.items():
            node = producer.rsplit("/", 1)[0]
            if node not in nodes:
                continue
            key = run["load"], run["deployment"], node
            total = counts[key]
            total["bound"] += 1
            published = sample["published"]
            if published < 0:
                total["absent"] += 1
                continue
            total["published"] += 1
            total["late"] += int(published > sample["deadline"])
            finish = sample["finish"]
            _, _, retired, encoding = sample["stages"]
            queued, _, acquired, _, _ = sample["queue"]
            costs = intervals[key]
            costs["queue"].append(acquired - queued)
            costs["receipt"].append(retired - finish)
            costs["notification"].append(encoding - retired)
            costs["encoding"].append(published - encoding)
            costs["publication"].append(published - finish)

    if summarize(root, data, on_publication=observe) != data["groups"]:
        raise ValueError("changed aggregate")
    groups = []
    for group in data["groups"]:
        for node in nodes:
            key = group["load"], group["deployment"], node
            if not counts[key]:
                raise ValueError(f"no remote bindings for {node}")
            groups.append(dict(load=key[0], deployment=key[1], node=node, counts=dict(counts[key]),
                               latency={k: percentiles(v) for k, v in intervals[key].items()}))
    return dict(inputs=data["inputs"], groups=groups)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("nodes", nargs="+")
    args = parser.parse_args()
    data = json.loads((args.directory / "results.json").read_bytes())
    print(json.dumps(verify(args.directory, data, args.nodes), indent=2))
