"""Locate the first observed crossing of a common start limit in opening bursts or later missed slots."""
import argparse
from collections import Counter, defaultdict
import json
from pathlib import Path

from stream_opening import classify
from stream_pressure import summarize


def _groups(totals, stages, impact, consumer):
    groups = []
    for k in sorted(totals):
        group = dict(load=k[0], deployment=k[1], node=k[2], counts=dict(totals[k]),
                     crossings=dict(stages[k]))
        if consumer is not None:
            group["consumers"] = dict(impact[k])
        groups.append(group)
    return groups


def crossings(runs, nodes, limit_us, consumer=None):
    """Attribute each opening miss to one interval, including earlier commands.

    Claims run concurrently. Only dispatcher timestamps advance the cursor
    for the next command. The timestamps bracket work and possible preemption.
    """
    if type(limit_us) is not int or limit_us <= 0 or not nodes:
        raise ValueError("expected a positive limit and at least one node")
    totals = defaultdict(Counter)
    stages = defaultdict(Counter)
    impact = defaultdict(Counter)
    for run in runs:
        if consumer is not None:
            affected = Counter(link["root"] for task, link in run["missing_bindings"].items()
                               if task.rsplit("/", 1)[0] == consumer)
        bursts = defaultdict(list)
        for task, entry in run["handoffs"].items():
            bursts[entry["window"], entry["domain"]].append((entry["rank"], task, entry))
        for opening in run["openings"]:
            sequence = bursts.pop((opening["window"], opening["domain"]), [])
            earlier = classify(opening, limit_us)
            if earlier == "not_observed":
                earlier = None
            elif earlier == "checked":
                earlier = "first_check"
            for _, task, entry in sorted(sequence):
                node = task.rsplit("/", 1)[0]
                # A worker can enter before notify_one returns. Keep its
                # concurrent claim separate from the serial dispatcher path.
                before = earlier
                for step in ("checked", "decision", "dispatched", "notifying", "notified"):
                    if earlier is None and entry[step + "_us"] >= limit_us:
                        earlier = "previous_" + step
                if node not in nodes:
                    continue
                key = run["load"], run["deployment"], node
                counts = totals[key]
                counts["samples"] += 1
                outcome = opening["misses"].get(task)
                claimed = entry["claimed_us"]
                if not outcome:
                    if claimed >= limit_us:
                        raise ValueError("start exceeds supplied limit")
                    counts["started" if claimed >= 0 else "unclaimed"] += 1
                    continue
                if outcome == "worker_miss":
                    if claimed < limit_us or entry["decision_us"] >= limit_us:
                        raise ValueError("worker miss disagrees with limit")
                    stage = "dispatched" if entry["dispatched_us"] >= limit_us else "claim"
                else:
                    if entry["decision_us"] < limit_us:
                        raise ValueError("dispatcher miss disagrees with limit")
                    stage = before or ("checked" if entry["checked_us"] >= limit_us else "decision")
                counts[outcome] += 1
                stages[key][stage] += 1
                if consumer is not None:
                    impact[key][stage] += affected[task]
        if bursts:
            raise ValueError("handoff outside opening audit")
    if {k[2] for k in totals} != set(nodes):
        raise ValueError("node has no opening commands")
    return _groups(totals, stages, impact, consumer)


def later_crossings(runs, nodes, limit_us, consumer=None):
    """Classify only missed slots after the window opening.

    The dispatcher's preceding return can predate this release. Its next
    check may straddle the release, or begin after the entire budget.
    """
    if type(limit_us) is not int or limit_us <= 0 or not nodes:
        raise ValueError("expected a positive limit and at least one node")
    totals = defaultdict(Counter)
    stages = defaultdict(Counter)
    impact = defaultdict(Counter)
    for run in runs:
        if "missed_dispatches" not in run or not set(nodes) <= run["nodes"].keys():
            raise ValueError("missing dispatch audit or unknown node")
        if consumer is not None:
            affected = Counter(link["root"] for task, link in run["missing_bindings"].items()
                               if task.rsplit("/", 1)[0] == consumer)
        for node in nodes:
            totals[run["load"], run["deployment"], node].setdefault("missed", 0)
        for task, entry in run["missed_dispatches"].items():
            node = task.rsplit("/", 1)[0]
            if node not in nodes:
                continue
            key = run["load"], run["deployment"], node
            counts = totals[key]
            counts["missed"] += 1
            threshold = entry["offset_us"] + limit_us
            if entry["claimed_us"] >= 0:
                if entry["claimed_us"] < threshold or entry["decision_us"] >= threshold:
                    raise ValueError("worker miss disagrees with limit")
                stage = "dispatched" if entry["dispatched_us"] >= threshold else "claim"
            elif entry["decision_us"] < threshold:
                raise ValueError("dispatcher miss disagrees with limit")
            elif entry["previous_us"] >= threshold:
                stage = "same_release" if entry["simultaneous"] else "earlier_release"
            elif entry["checking_us"] >= threshold:
                stage = "before_check"
                if "wait" in entry:
                    # No assumption about why the thread returned late.
                    # The interval includes scheduler mutex reacquisition.
                    wait = entry["wait"]
                    if wait is None:
                        counts["no_wait"] += 1
                    elif wait["returned_us"] < threshold:
                        counts["after_wait"] += 1
                    else:
                        counts[wait["kind"] + "_crossed"] += 1
            elif entry["checked_us"] >= threshold:
                stage = "supervision"
                activity = entry["supervision"]
                if activity is not None:
                    counts["supervision_measured"] += 1
                    counts["supervision_switched"] += int(bool(activity["voluntary"] or activity["involuntary"]))
            else:
                stage = "decision"
            stages[key][stage] += 1
            if consumer is not None:
                impact[key][stage] += affected[task]
    return _groups(totals, stages, impact, consumer)


def verify(directory, data, nodes, limit_us, consumer=None, *, later=False):
    if later and not data.get("audit_dispatch"):
        raise ValueError("missing full dispatch audit")
    if not data.get("audit_handoffs"):
        raise ValueError("missing handoff audit")
    if summarize(directory, data) != data["groups"]:
        raise ValueError("changed aggregate")
    if consumer is not None and not all(consumer in g["nodes"] for g in data["groups"]):
        raise ValueError("unknown consumer")
    if later:
        return dict(limit_us=limit_us, consumer=consumer, inputs=data["inputs"],
                    later_misses=later_crossings(data["runs"], nodes, limit_us, consumer))
    return dict(limit_us=limit_us, consumer=consumer, inputs=data["inputs"],
                groups=crossings(data["runs"], nodes, limit_us, consumer))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("limit_us", type=int)
    parser.add_argument("nodes", nargs="+")
    parser.add_argument("--consumer", help="count first-missing chains rooted in these misses")
    parser.add_argument("--later", action="store_true", help="classify only misses after the opening")
    args = parser.parse_args()
    batch = json.loads((args.directory / "results.json").read_bytes())
    print(json.dumps(verify(args.directory, batch, args.nodes, args.limit_us, args.consumer,
                            later=args.later), indent=2))
