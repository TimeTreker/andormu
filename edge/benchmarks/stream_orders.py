"""Compare two opposite stream_pressure series using the original scheduled receipts."""
import argparse
from collections import Counter, defaultdict
import json
from pathlib import Path

from stream_pressure import sha, summarize


def read_batch(root):
    data = json.loads((root / "results.json").read_bytes())
    allowed = {"cpus", "windows", "windows_b", "inputs", "runs", "groups", "audit_schedule"}
    if (set(data) != allowed or data["audit_schedule"] is not True or
            type(data["windows"]) is not int or not 1 <= data["windows"] <= 200 or
            data["windows"] != data["windows_b"]):
        raise ValueError("expected two equal horizons with schedule audit only")
    cpus = data["cpus"]
    if (not 2 <= len(cpus) <= 8 or any(type(i) is not int or i < 0 for i in cpus)
            or len(set(cpus)) != len(cpus)):
        raise ValueError("invalid launcher CPU list")
    inputs = data["inputs"]
    if (set(inputs) != {"a_binary", "b_binary", "dag", "mock", "a", "b", "a_processes", "b_processes"}
            or any(not isinstance(h, str) or len(h) != 64 or set(h) - set("0123456789abcdef")
                   for h in inputs.values())
            or inputs["a_binary"] != inputs["b_binary"] or inputs["a"] != inputs["b"]
            or inputs["a_processes"] == inputs["b_processes"]):
        raise ValueError("only the two process layouts may differ")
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


def compare(forward, reverse):
    """Keep percentiles per batch. Add only independent event and task counts."""
    batches = []
    reference = layouts = schedule = None
    totals = defaultdict(Counter)
    per_node = defaultdict(lambda: defaultdict(Counter))
    for order, root in (("abba", forward), ("baab", reverse)):
        data, groups, contract = read_batch(root)
        h = data["inputs"]
        common = dict(cpus=data["cpus"], windows=data["windows"], dag=h["dag"], mock=h["mock"],
                      binary=h["a_binary"], deployment=h["a"])
        pair = [h["a_processes"], h["b_processes"]]
        if not batches:
            reference, layouts, schedule = common, pair, contract
        elif common != reference or pair != layouts[::-1] or schedule != contract:
            raise ValueError("expected reversed layouts and identical CPU, inputs and schedule")
        receipts = [{k: r[k] for k in ("load", "deployment", "exit", "sha256")} for r in data["runs"]]
        batches.append(dict(order=order, layouts=pair, receipts=receipts, groups=groups))
        for group in groups:
            key = group["load"], pair["ab".index(group["deployment"])]
            stats = group["total"]
            totals[key].update({k: stats[k] for k in ("tasks", "started", "completed", "missing")})
            totals[key].update(stats["remote"])
            totals[key]["missed_slot"] += stats["events"].get("missed_slot", 0)
            for node, values in group["nodes"].items():
                dest = per_node[key][node]
                dest.update({k: values[k] for k in ("tasks", "completed", "missing")})
                dest["missed_slot"] += values["events"].get("missed_slot", 0)
                dest["absent_ports"] += group["absent_fanout"].get(node, {}).get("ports", 0)
    results = []
    for key, counts in totals.items():
        if sum(x["absent_ports"] for x in per_node[key].values()) != counts["absent"]:
            raise ValueError("unexplained missing ports")
        results.append(dict(load=key[0], layout=key[1], totals=counts, nodes=per_node[key]))
    return dict(inputs=reference, batches=batches, results=results)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("forward", type=Path)
    parser.add_argument("reverse", type=Path)
    parser.add_argument("--layouts", nargs=2, type=Path, help="also verify both process YAML maps in forward order")
    args = parser.parse_args()
    result = compare(args.forward, args.reverse)
    if args.layouts:
        verify_layouts(result, args.layouts)
    print(json.dumps(result, separators=(",", ":")))
