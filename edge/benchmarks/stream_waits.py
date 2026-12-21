"""Audit the last wait before each same-time group against deployed lane policy."""
import argparse
from collections import Counter, defaultdict
import json
from pathlib import Path

from stream_first_dispatch import deployment
from stream_pressure import sha, summarize


def policy(spec):
    owners = {}
    for domain, name in enumerate(sorted(spec["processes"]), 1):
        lanes = spec["processes"][name]
        if not isinstance(lanes, list) or not lanes or not all(isinstance(s, str) and s for s in lanes):
            raise ValueError("invalid process lanes")
        for lane in lanes:
            if lane in owners:
                raise ValueError("duplicate lane assignment")
            owners[lane] = domain
    floor = int(spec.get("interior_poll_us", 0))
    scope = spec.get("interior_poll_scope", "all")
    selected = spec.get("interior_poll_lanes")
    if scope not in ("all", "single") or not 0 <= floor <= 1000 or (scope == "single" and not floor):
        raise ValueError("invalid interior polling policy")
    if "interior_poll_lanes" in spec and (
            not floor or not isinstance(selected, list) or not selected or
            not all(isinstance(k, str) for k in selected) or
            len(set(selected)) != len(selected) or not set(selected) <= set(owners)):
        raise ValueError("invalid interior lane subset")
    return owners, floor, scope, set(selected or owners)


def observe(log, lanes, config, affected):
    """The first decision owns the wait, each command keeps its own limit."""
    owners, floor, scope, selected = config
    bursts = defaultdict(list)
    for task, offset, missed, cmd in log:
        node = task.rsplit("/", 1)[0]
        lane = lanes.get(node)
        if lane not in owners or owners[lane] != cmd["domain"]:
            raise ValueError("command disagrees with lane assignment")
        bursts[cmd["window"], cmd["domain"], offset].append((task, node, lane, missed, cmd))

    for (_, _, offset), commands in bursts.items():
        commands.sort(key=lambda item: item[-1]["rank"])
        enabled = offset > 0 and (scope == "all" or len(commands) == 1)
        expected = floor if enabled and any(c[2] in selected for c in commands) else 0
        wait = commands[0][-1].get("wait")
        for i, (task, node, _, missed, cmd) in enumerate(commands):
            if cmd.get("interior_floor_us") != (0 if i else expected):
                raise ValueError("interior polling floor disagrees with release group")
            if (i or not offset) and cmd.get("wait") is not None:
                raise ValueError("unexpected extra release wait")
            if not offset:
                continue
            limit = cmd.get("start_limit_us")
            if type(limit) is not int or limit <= offset:
                raise ValueError("missing or invalid start limit")
            crossed = wait is not None and wait["returned_us"] >= limit
            if wait is not None and 0 <= cmd["checking_us"] < wait["returned_us"]:
                raise ValueError("command check precedes group wait return")
            yield dict(node=node, first=i == 0, floor=expected, wait=wait if not i else None,
                       offset=offset, missed=missed, crossed=crossed and missed, consumers=affected.get(task, 0))


def stats(samples):
    counts, kinds = Counter(), Counter()
    lateness = []
    for row in samples:
        counts["commands"] += 1
        counts["missed"] += row["missed"]
        counts["floor_group"] += int(bool(row["floor"]))
        counts["first"] += row["first"]
        if row["crossed"]:
            counts["own_wait" if row["first"] else "peer_wait"] += 1
            counts["consumers"] += row["consumers"]
        if row["wait"] is not None:
            wait = row["wait"]
            kinds[wait["kind"]] += 1
            lateness.append(max(0, wait["returned_us"]-row["offset"]))
    lateness.sort()
    return dict(counts=dict(counts), waits=dict(kinds),
                return_late_p99_us=lateness[(99*len(lateness)-1)//100] if lateness else None,
                return_late_max_us=lateness[-1] if lateness else None)


def verify(directory, data, consumer, layouts):
    import yaml
    if not all(data.get(k) for k in ("audit_bindings", "audit_dispatch", "audit_waits", "audit_locks")):
        raise ValueError("need binding, lock and dispatch wait audits")
    if len(layouts) != 2:
        raise ValueError("expected one deployment and process layout per side")
    settings = {}
    for side, (tasks, processes) in zip("ab", layouts):
        raw = processes.read_bytes()
        if sha(raw) != data["inputs"][side+"_processes"]:
            raise ValueError("process layout hash mismatch")
        settings[side] = (deployment(tasks, data["inputs"][side]),
                          policy(yaml.load(raw, Loader=yaml.BaseLoader)["spec"]))
    grouped = defaultdict(list)

    def collect(index, log):
        run = data["runs"][index]
        affected = Counter(link["root"] for task, link in run["missing_bindings"].items()
                           if task.rsplit("/", 1)[0] == consumer)
        side = run["deployment"]
        for row in observe(log, *settings[side], affected):
            grouped[run["load"], side, row["node"]].append(row)

    groups = summarize(directory, data, on_dispatch=collect)
    if groups != data["groups"] or not all(consumer in g["nodes"] for g in groups):
        raise ValueError("changed aggregate or unknown consumer")
    return dict(inputs=data["inputs"], consumer=consumer, nodes=[
        dict(load=load, deployment=side, node=node, **stats(samples))
        for (load, side, node), samples in sorted(grouped.items())])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("consumer")
    parser.add_argument("deployment_a", type=Path)
    parser.add_argument("processes_a", type=Path)
    parser.add_argument("deployment_b", type=Path)
    parser.add_argument("processes_b", type=Path)
    args = parser.parse_args()
    batch = json.loads((args.directory/"results.json").read_bytes())
    print(json.dumps(verify(args.directory, batch, args.consumer,
                            [(args.deployment_a, args.processes_a), (args.deployment_b, args.processes_b)]), indent=2))
