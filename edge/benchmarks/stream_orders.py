"""Compare two opposite stream_pressure series using the original scheduled receipts."""
import argparse
from collections import Counter, defaultdict
import json
from pathlib import Path

from stream_pressure import sha, summarize


def read_batch(root, binaries=None):
    data = json.loads((root / "results.json").read_bytes())
    allowed = {"cpus", "windows", "windows_b", "inputs", "runs", "groups", "audit_schedule"}
    if data.get("audit_bindings") is True:
        allowed.update(("audit_timeline", "audit_publication", "audit_receipts", "audit_bindings"))
    if (set(data) != allowed or any(data[k] is not True for k in allowed if k.startswith("audit_")) or
            type(data["windows"]) is not int or not 1 <= data["windows"] <= 200 or
            type(data["windows_b"]) is not int or data["windows"] != data["windows_b"]):
        raise ValueError("expected equal horizons with schedule or binding audit")
    cpus = data["cpus"]
    if (not 2 <= len(cpus) <= 8 or any(type(i) is not int or i < 0 for i in cpus)
            or len(set(cpus)) != len(cpus)):
        raise ValueError("invalid launcher CPU list")
    inputs = data["inputs"]
    if (set(inputs) != {"a_binary", "b_binary", "dag", "mock", "a", "b", "a_processes", "b_processes"}
            or any(not isinstance(h, str) or len(h) != 64 or set(h) - set("0123456789abcdef")
                   for h in inputs.values())
            or inputs["a"] != inputs["b"]):
        raise ValueError("invalid comparison inputs")
    actual = inputs["a_binary"], inputs["b_binary"]
    if binaries is not None and actual != binaries:
        raise ValueError("unexpected binary order")
    if binaries is None and actual[0] != actual[1]:
        raise ValueError("different builds require explicit binaries")
    if inputs["a_processes"] == inputs["b_processes"] and actual[0] == actual[1]:
        raise ValueError("identical trial variants")
    groups, contract = summarize(root, data, with_contract=True)
    if groups != data["groups"]:
        raise ValueError("changed schedule summary")
    return data, groups, contract


def verify_layouts(report, paths):
    """Bind the two static YAML process maps. Schedule-only receipts omit runtime owner IDs."""
    import yaml

    maps = []
    for path, digest in zip(paths, report["batches"][0]["layouts"]):
        raw = path.read_bytes()
        if sha(raw) != digest:
            raise ValueError("process layout digest mismatch")
        processes = yaml.load(raw, Loader=yaml.BaseLoader)["spec"]["processes"]
        maps.append({process: sorted(lanes) for process, lanes in processes.items()})
    if len(maps) != 2 or maps[0] != maps[1]:
        raise ValueError("process ownership changed")
    report["processes"] = maps[0]


def compare(forward, reverse, binaries=None):
    """Keep percentiles per batch. Add only independent event and task counts."""
    batches = []
    reference = layouts = schedule = None
    totals = defaultdict(Counter)
    per_node = defaultdict(lambda: defaultdict(Counter))
    roots = defaultdict(lambda: defaultdict(Counter))
    builds = tuple(sha(p.read_bytes()) for p in binaries) if binaries else None
    for order, root in (("abba", forward), ("baab", reverse)):
        data, groups, contract = read_batch(root, builds[::-1] if builds and batches else builds)
        h = data["inputs"]
        common = dict(cpus=data["cpus"], windows=data["windows"], dag=h["dag"], mock=h["mock"],
                      deployment=h["a"])
        if builds:
            common["binaries"] = builds
        else:
            common["binary"] = h["a_binary"]
        if data.get("audit_bindings"):
            common["audit_bindings"] = True
        pair = [h["a_processes"], h["b_processes"]]
        if not batches:
            reference, layouts, schedule = common, pair, contract
        elif common != reference or pair != layouts[::-1] or schedule != contract:
            raise ValueError("expected reversed layouts and identical CPU, inputs and schedule")
        receipts = [{k: r[k] for k in ("load", "deployment", "exit", "sha256")} for r in data["runs"]]
        batches.append(dict(order=order, layouts=pair, receipts=receipts, groups=groups))
        for group in groups:
            side = group["deployment"]
            key = group["load"], h[side + "_processes"], h[side + "_binary"]
            stats = group["total"]
            totals[key].update({k: stats[k] for k in ("tasks", "started", "completed", "missing")})
            totals[key].update(stats["remote"])
            totals[key]["missed_slot"] += stats["events"].get("missed_slot", 0)
            for node, values in group["nodes"].items():
                dest = per_node[key][node]
                dest.update({k: values[k] for k in ("tasks", "completed", "missing")})
                dest["missed_slot"] += values["events"].get("missed_slot", 0)
                dest["absent_ports"] += group["absent_fanout"].get(node, {}).get("ports", 0)
                if data.get("audit_bindings"):
                    # Each missing task reports the first absent port at freeze.
                    # Attribute it exactly once, including across a window edge.
                    sources = group["missing_roots"].get(node, {})
                    if sum(sources.values()) != values["missing"]:
                        raise ValueError("unexplained missing task")
                    roots[key][node].update(sources)
    results = []
    for key, counts in totals.items():
        if sum(x["absent_ports"] for x in per_node[key].values()) != counts["absent"]:
            raise ValueError("unexplained missing ports")
        row = dict(load=key[0], layout=key[1], totals=counts, nodes=per_node[key])
        if builds:
            row["binary"] = key[2]
        if key in roots:
            row["missing_roots"] = roots[key]
        results.append(row)
    return dict(inputs=reference, batches=batches, results=results)


def check_loss(report, source, consumers):
    """Compare absolute counts for the same verified reservations at each load."""
    if (not report["inputs"].get("audit_bindings") or not consumers or
            len(set([source, *consumers])) != len(consumers) + 1):
        raise ValueError("loss check needs binding audit and distinct source and consumers")
    layouts = report["batches"][0]["layouts"]
    builds = report["inputs"].get("binaries", [None, None])
    sides = list(zip(layouts, builds))
    trials = defaultdict(dict)
    for row in report["results"]:
        side = sides.index((row["layout"], row.get("binary")))
        trials[row["load"]][side] = row

    regressions = []
    for load, pair in sorted(trials.items()):
        for node in (source, *consumers):
            if any(node not in pair[i]["nodes"] for i in (0, 1)):
                raise ValueError("unknown loss check node: " + node)
            before, after = (pair[i]["nodes"][node] for i in (0, 1))
            if before["tasks"] != after["tasks"]:
                raise ValueError("loss check task count mismatch")
            metrics = {"uncompleted": [s["tasks"] - s["completed"] for s in (before, after)]}
            if node == source:
                metrics["absent_ports"] = [s["absent_ports"] for s in (before, after)]
            else:
                metrics["missing"] = [s["missing"] for s in (before, after)]
                metrics["from_source"] = [pair[i]["missing_roots"][node].get(source, 0)
                                          for i in (0, 1)]
            for metric, (a, b) in metrics.items():
                if b > a:
                    regressions.append(dict(load=load, node=node, metric=metric, before=a, after=b))
    return dict(source=source, consumers=consumers, regressions=regressions)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("forward", type=Path)
    parser.add_argument("reverse", type=Path)
    parser.add_argument("--layouts", nargs=2, type=Path, help="also verify both process YAML maps in forward order")
    parser.add_argument("--binaries", nargs=2, type=Path, help="pin each tested executable in forward order")
    parser.add_argument("--check-loss", nargs="+", metavar="NODE",
                        help="source followed by consumers, exit 3 on a regression at any load")
    args = parser.parse_args()
    if args.check_loss and (not args.layouts or len(args.check_loss) < 2):
        parser.error("--check-loss needs --layouts, a source and at least one consumer")
    result = compare(args.forward, args.reverse, args.binaries)
    if args.layouts:
        verify_layouts(result, args.layouts)
    if args.check_loss:
        result["loss_check"] = check_loss(result, args.check_loss[0], args.check_loss[1:])
    print(json.dumps(result, separators=(",", ":")))
    if args.check_loss and result["loss_check"]["regressions"]:
        raise SystemExit(3)
