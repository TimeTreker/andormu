"""Profile one hot takeover capture or compare layouts on the same probe and device."""
import argparse
from collections import Counter, defaultdict
import hashlib
import json
from pathlib import Path
from statistics import median
import sys

if __package__:
    from .stream_boundary import exit_intervals, summarize
else:
    from stream_boundary import exit_intervals, summarize


def distribution(samples):
    ordered = sorted(samples)
    n = len(ordered)
    return dict(n=n, median=median(ordered), p95=ordered[(95*n-1)//100], maximum=ordered[-1])


def longest_run(ticks):
    # Task IDs carry logical ticks. Receipts can arrive out of order.
    previous = None
    run = longest = 0
    for tick in sorted(ticks):
        run = run + 1 if previous is not None and tick == previous + 1 else 1
        longest = max(longest, run)
        previous = tick
    return longest


def presync_path(row):
    """Keep late saves without a recorded barrier out of observed-path comparisons."""
    if "presync_job" in row:
        return "during_release" if row["presync_split"]["image_end_us"] >= 0 else "directory_during_release"
    if "presync_pair" in row:
        return "parallel"
    if "presync_split" in row:
        return "serial" if row["presync_split"]["image_end_us"] >= 0 else "directory"
    # Missing telemetry is not evidence that sync took zero time.
    return "combined_only" if "presync" in row else "unobserved"


def profile(rows, sync_threshold_us=2000):
    if type(sync_threshold_us) is not int or sync_threshold_us <= 0:
        raise ValueError("expected positive sync threshold")
    # One failure can generate multiple receipts on the same node. Keep
    # module incidence separate from the event count and the trial total.
    affected, events, costs = Counter(), Counter(), defaultdict(list)
    misses = defaultdict(list)
    exit_costs = defaultdict(lambda: defaultdict(list))
    successes = Counter()
    committed = passed = traced = 0
    first, first_misses, opening_misses = Counter(), Counter(), Counter()
    for row in rows:
        if row["result"] == "no_cut":
            if "timing_details" in row:
                traced += 1
                nodes = []
                missed = defaultdict(set)
                initial = row.get("failed_version") == 1 and row.get("failed_begin_us") == 0
                if initial:
                    slots = [e for e in row["timing_details"] if e["constraint"] == "missed_slot"]
                    opening = sum(e["planned_us"] == 0 for e in slots)
                    first.update(traced_failures=1, missed_slots=len(slots), affected=int(bool(slots)),
                                 opening_missed=opening, opening_affected=int(bool(opening)))
                for event in row["timing_details"]:
                    name, _, tick = event["task"].rpartition("/")
                    indexed = name and tick.isdecimal()
                    node = name if indexed else event["task"]
                    nodes.append(node)
                    if initial and event["constraint"] == "missed_slot":
                        first_misses[node] += 1
                        if event["planned_us"] == 0:
                            opening_misses[node] += 1
                    if indexed and event["constraint"] == "missed_slot":
                        missed[name].add(int(tick))
                for name, ticks in missed.items():
                    misses[name].append(longest_run(ticks))
                affected.update(set(nodes))
                events.update(nodes)
            continue
        committed += 1
        passed += int(row["passed"])
        for field in ("collect_us", "save_us", "file_sync_us", "intent_us"):
            if row[field] >= 0:
                costs[field].append(row[field])
        if min(row.get(k, -1) for k in ("verify_us", "restore_us", "intent_us")) >= 0:
            # Compare the same completed path even if a page sync moves
            # from before release into verification under the lease.
            costs["verify_to_durable_us"].append(row["verify_us"] + row["restore_us"] + row["intent_us"])
        if row.get("restore_us", -1) >= 0:
            costs["restore_us"].append(row["restore_us"])
        if "standby_restore" in row:
            # Receive order is fixed. An inter-ack gap is the supervisor's
            # wait for that domain, not the duration of its callback.
            stamps = row["standby_restore"]
            last = stamps["sent_us"][-1]
            costs["restore_send_us"].append(last)
            for domain, observed_at in enumerate(stamps["acked_us"], 1):
                costs[f"restore_ack_{domain}_us"].append(observed_at - last)
                last = observed_at
            costs["restore_return_us"].append(row["restore_us"] - last)
        path = presync_path(row)
        successes[path] += int(row["passed"])
        observed = exit_intervals(row)
        master, workers = row["master_exit_us"], row["worker_reap_us"]
        observed.update(master_exit_us=master, worker_reap_us=workers, group_exit_us=master + workers)
        if "promotion" in row:
            gap = row["promotion"]["release_gap_us"]
            observed.update(release_gap_us=gap, exit_to_release_us=master + workers + gap)
        for field, duration in observed.items():
            costs[field].append(duration)
            exit_costs[path][field].append(duration)
        if "exit_usage" in row:
            usage = row["exit_usage"]
            costs["exit_cpu_us"].append(usage["after"]["cpu_us"] - usage["before"]["cpu_us"])
        if "storage" in row:
            # Account for a planner still staging at drain. Only the wait
            # after the request is on the path, not the whole prewrite.
            stage = row["storage"][-1]
            wait = stage["wait_to_collect_us"]
            # Direct writes can move delay from fsync to the transfer.
            # Always report the complete preparation interval as well.
            costs["stage_us"].append(stage["stage_us"])
            if "reserve_offset_us" in stage:
                costs["prewrite_to_reserve_us"].append(stage["reserve_offset_us"])
            if stage.get("intent_stage") != "reuse_4k":
                costs["prewrite_sync_us"].append(stage["intent_sync_us"])
            costs["wait_to_collect_us"].append(wait)
            costs["request_to_durable_us"].append(wait + row["collect_us"] + row["save_us"])
        saves = row.get("barriers", {}).get("save", [])
        if saves and "seal" in saves[-1]:
            costs["seal_sync_us"].append(saves[-1]["seal"]["elapsed_us"])
        intent = row.get("standby_intent")
        if intent and intent.get("mode") == "rewrite_4k":
            costs["intent_rewrite_sync_us"].append(intent["file_end_us"] - intent["file_begin_us"])
        elif intent and intent["directory_begin_us"] >= 0 and intent["directory_end_us"] >= 0:
            costs["intent_directory_us"].append(intent["directory_end_us"] - intent["directory_begin_us"])
    # Count spikes at the last committed cut, including rejected promotions.
    # Report the denominator per barrier. Directory sync may never be reached.
    barriers = ("prewrite_sync_us", "file_sync_us", "seal_sync_us", "intent_directory_us", "intent_rewrite_sync_us",
                "presync_image_us", "presync_directory_us", "load_image_us")
    spikes = {k: dict(observed=len(costs[k]), at_least=sum(v >= sync_threshold_us for v in costs[k]))
              for k in barriers if k in costs}
    return dict(attempts=len(rows), committed=committed, passed=passed, traced_no_cut=traced,
                first_window=dict(first), first_window_missed_by_node=dict(first_misses),
                opening_missed_by_node=dict(opening_misses),
                sync_threshold_us=sync_threshold_us, sync_spikes=spikes,
                timing_attempts=dict(affected), timing_events=dict(events),
                exit_by_presync={path: dict(committed=len(values["group_exit_us"]), passed=successes[path],
                                            latency={k: distribution(v) for k, v in values.items()})
                                 for path, values in exit_costs.items()},
                missed_slot_runs={k: dict(attempts=len(runs), consecutive_attempts=sum(n > 1 for n in runs),
                                          longest=max(runs)) for k, runs in misses.items()},
                latency={k: distribution(v) for k, v in costs.items()})


def compare(lines, sync_threshold_us=2000):
    records = iter(lines)
    reference = None
    layouts = defaultdict(list)
    for line in records:
        header = json.loads(line)
        digests = header["sha256"]
        a, b = digests["processes"], digests["alternate_processes"]
        if (header["mode"] != "hot" or digests["binary"] != digests["binary_b"] or
                not a or not b or a == b):
            raise ValueError("expected a hot comparison of two layouts using the same binary")
        # Apart from order, round count and series label, require identical
        # inputs, device, audit flags and acceptance threshold across batches.
        identity = {k: v for k, v in header.items() if k not in ("series", "rounds")}
        identity["sha256"] = dict(digests, processes=min(a, b), alternate_processes=max(a, b))
        if reference is not None and identity != reference:
            raise ValueError("mixed captures")
        reference = identity
        batch = [line]
        for _ in range(header["rounds"] + 1):
            batch.append(next(records, ""))
        # Validate the schedule, events, intervals and totals before grouping.
        _, = summarize(batch, timing=True, trace_slack=True, exits=True, sync_threshold_us=sync_threshold_us)
        for row in map(json.loads, batch[1:-1]):
            layouts[a if row["layout"] == "a" else b].append(row)
    if reference is None:
        raise ValueError("missing capture")
    return {key: profile(rows, sync_threshold_us) for key, rows in layouts.items()}


def single(lines, processes, sync_threshold_us=2000):
    """Bind one independent run to a Processes file, never pool it with A/B trials."""
    batch = list(lines)
    if not batch:
        raise ValueError("missing capture")
    header = json.loads(batch[0])
    digests = header["sha256"]
    key = hashlib.sha256(processes.read_bytes()).hexdigest()
    if (header["mode"] != "hot" or "binary_b" in digests or "alternate_processes" in digests or
            digests["processes"] != key or not digests["binary"]):
        raise ValueError("expected one hot capture matching the Processes file")
    if type(header["rounds"]) is not int or header["rounds"] <= 0 or len(batch) != header["rounds"] + 2:
        raise ValueError("expected exactly one complete capture")
    _, = summarize(batch, timing=True, trace_slack=True, exits=True, sync_threshold_us=sync_threshold_us)
    report = profile(list(map(json.loads, batch[1:-1])), sync_threshold_us)
    # Keep the original budget and load visible. This is a diagnostic view,
    # not a replacement for the independent recovery acceptance verdict.
    report["capture"] = header
    return {key: report}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("capture", type=Path)
    parser.add_argument("--single", type=Path, metavar="PROCESSES",
                        help="profile exactly one independent hot run after checking the layout digest")
    parser.add_argument("--sync-threshold-us", type=int, default=2000,
                        help="diagnostic spike threshold, independent of the acceptance gate")
    args = parser.parse_args()
    try:
        with args.capture.open(encoding="utf-8") as source:
            reports = (single(source, args.single, args.sync_threshold_us) if args.single
                       else compare(source, args.sync_threshold_us))
    except (OSError, KeyError, TypeError, ValueError, AttributeError, IndexError) as exc:
        parser.error(str(exc))
    print(json.dumps(reports, sort_keys=True, indent=2))
    return 0 if all(r["attempts"] == r["passed"] for r in reports.values()) else 3


if __name__ == "__main__":
    sys.exit(main())
