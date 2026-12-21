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
                    if step == "notifying" and earlier is None and entry.get("flushed_us", -1) >= limit_us:
                        earlier = ("previous_notifying" if entry["flushing_us"] >= limit_us
                                   else "previous_notified")
                    if "deferred_past" in entry and step.startswith("notif"):
                        continue
                    if earlier is None and entry[step + "_us"] >= limit_us:
                        earlier = "previous_" + step
                if node not in nodes:
                    continue
                key = run["load"], run["deployment"], node
                counts = totals[key]
                counts["samples"] += 1
                if entry.get("start_limit_us", limit_us) != limit_us:
                    raise ValueError("opening disagrees with supplied start limit")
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
            if entry.get("start_limit_us", threshold) != threshold:
                raise ValueError("interior slot disagrees with supplied start limit")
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


def coincident_counts(log, nodes, limit_us):
    """Count equal releases within a domain once, in actual dispatch order."""
    if len(nodes) != 2 or len(set(nodes)) != 2 or type(limit_us) is not int or limit_us <= 0:
        raise ValueError("expected two distinct nodes and a positive common start limit")
    releases = defaultdict(dict)
    for task, offset, missed, entry in log:
        node = task.rsplit("/", 1)[0]
        if node not in nodes:
            continue
        release = releases[entry["window"], entry["domain"], offset]
        if node in release:
            raise ValueError("ambiguous simultaneous release")
        release[node] = task, missed, entry
    counts = Counter(same_start=0, adjacent=0, joined=0, either_missed=0, both_missed=0,
                     crossed_in_first_signal=0, interior_grants=0)
    timer_modes = ("neither", "first", "second", "both")
    for mode in timer_modes:
        counts[f"timer_{mode}"] = counts[f"missed_timer_{mode}"] = 0
    misses = dict.fromkeys(nodes, 0)
    for (_, _, offset), release in releases.items():
        if len(release) != 2:
            continue
        counts["same_start"] += 1
        threshold = offset + limit_us
        for node, (_, missed, entry) in release.items():
            if entry.get("start_limit_us", threshold) != threshold:
                raise ValueError("simultaneous slots disagree with common start limit")
            claim = entry["claimed_us"]
            if claim >= 0:
                if (claim >= threshold) != missed or entry["decision_us"] >= threshold:
                    raise ValueError("claim disagrees with common start limit")
            elif missed and entry["decision_us"] < threshold:
                raise ValueError("dispatcher miss disagrees with common start limit")
            misses[node] += int(missed)
        (_, a, first), (second_id, b, second) = sorted(release.values(), key=lambda row: row[2]["rank"])
        counts["either_missed"] += int(a or b)
        counts["both_missed"] += int(a and b)
        if first["rank"] + 1 != second["rank"]:
            continue
        counts["adjacent"] += 1
        # A denied permit or a window opening cannot be a timer fallback.
        if offset > 0 and first["claimed_us"] >= 0 and second["claimed_us"] >= 0:
            counts["interior_grants"] += 1
            mask = int(bool(first.get("timer_wake"))) + 2 * int(bool(second.get("timer_wake")))
            kind = timer_modes[mask]
            counts[f"timer_{kind}"] += 1
            counts[f"missed_timer_{kind}"] += int(a or b)
        counts["joined"] += int(first.get("shared_with") == second_id)
        if first.get("deferred_wake") and first.get("deferred_past") == second_id:
            counts["deferred"] += 1
        if 0 <= first["notifying_us"] < threshold <= first["notified_us"]:
            counts["crossed_in_first_signal"] += 1
    return dict(counts, missed=misses)


def verify(directory, data, nodes, limit_us, consumer=None, *, later=False, coincident=False):
    if coincident and (later or consumer is not None):
        raise ValueError("coincident audit counts releases without consumer attribution")
    if (later or coincident) and not data.get("audit_dispatch"):
        raise ValueError("missing full dispatch audit")
    if not data.get("audit_handoffs"):
        raise ValueError("missing handoff audit")
    pairs = []

    def observe(index, log):
        run = data["runs"][index]
        pairs.append(dict(index=index, load=run["load"], deployment=run["deployment"],
                          **coincident_counts(log, nodes, limit_us)))

    if summarize(directory, data, on_dispatch=observe if coincident else None) != data["groups"]:
        raise ValueError("changed aggregate")
    if coincident:
        if not any(r["same_start"] for r in pairs):
            raise ValueError("no coincident releases in the same domain")
        return dict(limit_us=limit_us, inputs=data["inputs"],
                    coincident=sorted(pairs, key=lambda r: r["index"]))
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
    parser.add_argument("--coincident", action="store_true",
                        help="compare two nodes at equal releases in the same process")
    args = parser.parse_args()
    batch = json.loads((args.directory / "results.json").read_bytes())
    print(json.dumps(verify(args.directory, batch, args.nodes, args.limit_us, args.consumer,
                            later=args.later, coincident=args.coincident), indent=2))
