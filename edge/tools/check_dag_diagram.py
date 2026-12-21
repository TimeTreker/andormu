"""Offline review of annotated Edge DAG SVGs against their YAML inputs."""
import argparse
from collections import Counter
from pathlib import Path
import xml.etree.ElementTree as ET

import yaml


def spec(path):
    return yaml.safe_load(path.read_text(encoding="utf-8"))["spec"]


def check(svg, dag, deployment, processes):
    root = ET.parse(svg)
    nodes = spec(dag)["nodes"]
    lanes = spec(deployment)["lanes"]
    owners = {}
    for domain, assigned in spec(processes)["processes"].items():
        for lane in assigned:
            if lane in owners:
                raise ValueError(f"duplicate lane {lane}")
            owners[lane] = domain
    drawn = [g for g in root.iter() if "data-process" in g.attrib]
    if Counter(g.get("id") for g in drawn) != Counter(nodes.keys()):
        raise ValueError("node list differs")
    for group in drawn:
        name = group.get("id")
        if group.get("data-process") != owners[lanes[name]]:
            raise ValueError(f"wrong process for {name}")
        rate = f"{1000000 / nodes[name]['period']:g} Hz"
        if not any(label.strip().split("·")[-1].strip() == rate for label in group.itertext()):
            raise ValueError(f"wrong rate for {name}")
    expected = Counter((binding["from"], name, port)
                       for name, node in nodes.items() for port, binding in node.get("inputs", {}).items())
    actual = Counter()
    for path in root.iter("{http://www.w3.org/2000/svg}path"):
        if "data-from" not in path.attrib and "data-to" not in path.attrib:
            continue
        source, target = path.attrib["data-from"], path.attrib["data-to"]
        label = path.findtext("{http://www.w3.org/2000/svg}title", "")
        prefix = f"{source} → {target} / "
        if not label.startswith(prefix):
            raise ValueError(f"wrong label for {source} → {target}")
        actual[source, target, label[len(prefix):]] += 1
        remote = owners[lanes[source]] != owners[lanes[target]]
        if remote != ("dash" in path.get("class", "").split()):
            raise ValueError(f"wrong process boundary for {label}")
    if actual != expected:
        raise ValueError(f"missing {expected - actual}, extra {actual - expected}")
    return len(drawn), sum(actual.values())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("svg", "dag", "deployment"):
        parser.add_argument(key, type=Path)
    parser.add_argument("processes", nargs="+", type=Path)
    args = parser.parse_args()
    for layout in args.processes:
        try:
            nodes, edges = check(args.svg, args.dag, args.deployment, layout)
        except (OSError, KeyError, ValueError, TypeError, AttributeError, ZeroDivisionError,
                ET.ParseError, yaml.YAMLError) as error:
            parser.error(f"{layout}: {error}")
        print(f"{layout}  {nodes} nodes  {edges} inputs")


if __name__ == "__main__":
    main()
