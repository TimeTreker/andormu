"""Check staged receiver counts against actual lane grants in a pressure batch."""
import argparse
from collections import defaultdict
import json
from pathlib import Path

from stream_pressure import sha, summarize


def first_grants(transitions, log, lanes):
    """Count once per active lane, including lanes without a successful grant."""
    by_domain = defaultdict(dict)
    owners = {}
    for task, _, missed, cmd in log:
        i, domain = cmd["window"], cmd["domain"]
        lane = lanes.get(task.rsplit("/", 1)[0])
        if (not lane or not 0 <= i < len(transitions) or
                not 1 <= domain <= len(transitions[i]["domains"])):
            raise ValueError("unmatched command or lane")
        if owners.setdefault(lane, domain) != domain:
            raise ValueError("lane changed domain")
        first = by_domain[i, domain]
        first.setdefault(lane, None)
        if cmd["dispatched_us"] < 0:
            continue
        if cmd["claimed_us"] < cmd["dispatched_us"]:
            raise ValueError("invalid claim order")
        if first[lane] is None or cmd["rank"] < first[lane][0]:
            first[lane] = cmd["rank"], cmd["claimed_us"]-cmd["dispatched_us"], missed

    result = []
    for i, window in enumerate(transitions):
        for d in window["domains"]:
            domain = d["domain"]
            first = by_domain[i, domain]
            if "activation" not in d:
                raise ValueError("missing Activate wait observations")
            a = d["activation"]
            granted = {lane: values for lane, values in first.items() if values is not None}
            # Timer or shared receivers can remain eager. Only compare
            # bounds that hold regardless of which lanes were staged.
            if (not 0 <= a["unused"] <= a["staged"] or
                    a["unused"] > len(first)-len(granted) or
                    a["staged"]-a["unused"] > len(granted) or (not i and a["staged"])):
                raise ValueError("receiver counts disagree with granted lanes")
            if i:
                result.append(dict(window=i, domain=domain, lanes=len(first), grants=granted,
                                   staged=a["staged"], unused=a["unused"]))
    return result


def summarize_lanes(samples):
    lanes = defaultdict(list)
    for sample in samples:
        for lane, (_, delay, missed) in sample["grants"].items():
            lanes[lane].append((delay, missed))
    stats = {}
    for lane, entries in sorted(lanes.items()):
        durations = sorted(t for t, _ in entries)
        stats[lane] = dict(grants=len(entries), missed=sum(m for _, m in entries),
                           p99_us=durations[(99*len(entries)-1)//100], max_us=durations[-1])
    return dict(staged=sum(s["staged"] for s in samples), unused=sum(s["unused"] for s in samples),
                ungranted=sum(s["lanes"]-len(s["grants"]) for s in samples), lanes=stats)


def deployment(path, digest):
    import yaml
    raw = path.read_bytes()
    if sha(raw) != digest:
        raise ValueError("deployment hash mismatch")
    # Use scalar spelling for lane names, including YAML 1.1 boolean words.
    lanes = yaml.load(raw, Loader=yaml.BaseLoader)["spec"]["lanes"]
    if not isinstance(lanes, dict) or not all(isinstance(v, str) and v for v in lanes.values()):
        raise ValueError("invalid lane mapping")
    return lanes


def verify(directory, data, a, b):
    if not data.get("audit_worker_queue") or not data.get("audit_dispatch"):
        raise ValueError("first grants need worker queue and dispatch audits")
    lanes = {side: deployment(path, data["inputs"][side]) for side, path in (("a", a), ("b", b))}
    grouped = defaultdict(list)

    def observe(index, log):
        run = data["runs"][index]
        side = run["deployment"]
        rows = first_grants(run["transitions"], log, lanes[side])
        grouped[run["load"], side].extend(rows)

    if summarize(directory, data, on_dispatch=observe) != data["groups"]:
        raise ValueError("changed aggregate")
    return dict(inputs=data["inputs"], groups=[
        dict(load=load, deployment=side, **summarize_lanes(rows))
        for (load, side), rows in sorted(grouped.items())])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("deployment_a", type=Path)
    parser.add_argument("deployment_b", type=Path)
    args = parser.parse_args()
    batch = json.loads((args.directory/"results.json").read_bytes())
    print(json.dumps(verify(args.directory, batch, args.deployment_a, args.deployment_b), indent=2))
