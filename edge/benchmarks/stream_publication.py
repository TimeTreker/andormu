"""Measure receipt and publication tails once per bound producer in each run."""
import argparse
from bisect import bisect_right
from collections import Counter, defaultdict
import json
from pathlib import Path

from stream_pressure import DISPATCHER_ACTIVITY, summarize


def percentiles(samples):
    values = sorted(samples)
    n = len(values)
    return dict(observed=n, p50_us=values[(n-1)//2], p95_us=values[(95*n-1)//100],
                p99_us=values[(99*n-1)//100], p999_us=values[(999*n-1)//1000], max_us=values[-1])


def receipt_wakes(rows, threshold):
    """Split validated slow enqueues at the worker's pre-notify timestamp."""
    totals = dict(coalesced=0, unobserved=0, acquired_before_notify=0)
    before, after = [], []
    duration, during, remaining = [], [], []
    for queued, notifying, acquired, _, first, *signal in rows:
        if not first:
            totals["coalesced"] += 1
        elif notifying < 0 and not signal:
            totals["unobserved"] += 1
        else:
            if signal:
                # The live cell may predate the worker's first timestamp.
                if notifying < 0:
                    totals["recovered"] = totals.get("recovered", 0) + 1
                notifying, returned = signal
                duration.append(returned - notifying)
                during.append(min(acquired, returned) - min(acquired, notifying))
                remaining.append(max(0, acquired - returned))
                totals.setdefault("acquired_before_return", 0)
                totals["acquired_before_return"] += int(acquired < returned)
            # The dispatcher can already have taken the receipt before
            # the worker gets CPU time to call notify_one.
            split = min(notifying, acquired)
            before.append(split - queued)
            after.append(acquired - split)
            totals["acquired_before_notify"] += int(acquired < notifying)
    for key, values in (("before_us", before), ("after_us", after), ("signal_us", duration),
                        ("during_us", during), ("remaining_us", remaining)):
        if values:
            totals[key] = dict(percentiles(values), at_least=sum(v >= threshold for v in values))
    return totals


def wake_interval(sample, commands, producer):
    """Return the real notification on the producer clock, or None for a due timer."""
    offset, command = commands[producer]
    begin = sample["planned"] - offset
    if begin + command["claimed_us"] != sample["start"]:
        raise ValueError("inconsistent producer claim")
    if "shared_with" in command:
        other, partner = commands[command["shared_with"]]
        if other != offset or any(partner[k] != command[k] for k in ("domain", "window")):
            raise ValueError("inconsistent shared wake")
        command = partner
    signal, returned = command["notifying_us"], command["notified_us"]
    if not 0 <= sample["start"] <= sample["finish"]:
        raise ValueError("invalid producer interval")
    if command.get("timer_wake"):
        if not offset or (signal, returned) != (-3, -3):
            raise ValueError("invalid timer wake")
        return None
    if not 0 <= signal <= returned:
        raise ValueError("invalid producer notification")
    return begin + signal, begin + returned


class WakeSignals:
    """Index actual calls on each window's dispatcher, including peer signals."""

    def __init__(self, commands):
        self.commands = commands
        self.calls = defaultdict(list)
        self.releases = defaultdict(list)
        for task, (offset, cmd) in commands.items():
            self.releases[cmd["window"], cmd["domain"], offset].append(task)
            left, right = cmd["notifying_us"], cmd["notified_us"]
            # No independent call for a timer, a shared wake or a rejection.
            if left >= 0 and right > left:
                self.calls[cmd["window"], cmd["domain"]].append((right, left, task))
        for calls in self.calls.values():
            calls.sort()
            if any(a[0] > b[1] for a, b in zip(calls, calls[1:])):
                raise ValueError("overlapping dispatcher signals")

    def release_group(self, task, sample):
        """Align peers on the same dispatcher, window and planned release."""
        offset, selected = self.commands[task]
        origin = sample["planned"] - offset
        if origin < 0 or origin + selected["claimed_us"] != sample["start"]:
            raise ValueError("inconsistent release group origin")
        rows = []
        for name in self.releases[selected["window"], selected["domain"], offset]:
            _, cmd = self.commands[name]
            # Dispatch stamps are window-relative. Execution and unlock
            # intervals have already been converted to the logical clock.
            def absolute(field):
                at = cmd.get(field, -1)
                return None if at < 0 else origin + at

            signal = cmd["notifying_us"]
            wake = {-3: "timer", -2: "shared", -1: "none"}.get(signal, "signal")
            row = dict(task=name, rank=cmd["rank"], wake=wake,
                       decision_us=absolute("decision_us"), dispatched_us=absolute("dispatched_us"),
                       notifying_us=absolute("notifying_us"), notified_us=absolute("notified_us"),
                       claimed_us=absolute("claimed_us"),
                       posting_us=cmd.get("execution", {}).get("posting_us"))
            for field in ("mailbox_releasing_us", "peer_releasing_us"):
                if field in cmd:
                    row[field] = absolute(field)
            if poll := cmd.get("receipt_poll"):
                row.update(dispatch_cpu=poll["dispatch_cpu"], claim_cpu=poll["claim_cpu"])
            if unlock := cmd.get("control_unlock"):
                row.update(releasing_us=unlock["releasing_us"], released_us=unlock["released_us"])
            if name == task and row["posting_us"] is not None and row["posting_us"] != sample["locks"]["posting"]:
                raise ValueError("receipt and release group disagree on post")
            rows.append(row)
        return sorted(rows, key=lambda row: row["rank"])

    def overlaps(self, task, planned, begin, end):
        """Convert on the producer's window clock, even across a binding boundary."""
        offset, cmd = self.commands[task]
        origin = planned - offset
        if not origin <= begin <= end:
            raise ValueError("invalid signal query")
        calls = self.calls[cmd["window"], cmd["domain"]]
        i = bisect_right(calls, (begin - origin, float("inf")))
        result = []
        while i < len(calls):
            right, left, source = calls[i]
            if origin + left >= end:
                break
            peer = self.commands[source][1]
            duration = min(end, origin + right) - max(begin, origin + left)
            if duration > 0:
                result.append(dict(task=source, begin_us=origin + left, end_us=origin + right,
                                   overlap_us=duration, activity=peer["notification"],
                                   peer_release="peer_releasing_us" in peer))
            i += 1
        return result


def signal_overlap(interval, start, end):
    if interval is None:
        return 0
    return max(0, min(end, interval[1]) - max(start, interval[0]))


def absent_timing(sample, commands, producer):
    """Intersect a started, unpublished callback with its own wake signal."""
    start, finish = sample["start"], sample["finish"]
    overlap = signal_overlap(wake_interval(sample, commands, producer), start, finish)
    return finish - start, overlap


def execution_stats(rows, threshold):
    """Partition completed worker intervals, keeping unpublished callbacks."""
    results = {}
    for status in ("published", "absent"):
        costs = defaultdict(list)
        switches = Counter()
        for execution, sample in rows:
            if (sample["published"] < 0) != (status == "absent"):
                continue
            left, right, post = (execution[k] for k in ("begin_us", "end_us", "posting_us"))
            if not 0 <= sample["start"] <= left <= right <= post <= sample["finish"]:
                raise ValueError("execution outside worker interval")
            costs["claim_to_begin"].append(left - sample["start"])
            costs["callback"].append(right - left)
            costs["end_to_post"].append(post - right)
            costs["post_to_finish"].append(sample["finish"] - post)
            if right - left >= threshold:
                switches["slow"] += 1
                if (activity := execution["activity"]) is not None:
                    switches["measured"] += 1
                    switches["cpu_ns"] += activity["cpu_ns"]
                    for key in ("voluntary", "involuntary"):
                        switches[key] += int(activity[key] > 0)
        if costs:
            results[status] = dict(
                phases={key: dict(percentiles(values), at_least=sum(v >= threshold for v in values))
                        for key, values in costs.items()},
                slow_callbacks=dict(switches))
    return results


def dispatcher_interval(sample):
    """Join one validated receipt to its dispatcher span, retaining whole-span counters."""
    locks = sample.get("locks", {})
    span = locks.get("unlock") or locks.get("interval")
    if not span:
        return None
    queued, _, acquired, state, _ = sample["queue"]
    name = DISPATCHER_ACTIVITY[state]
    begin, end = span["begin_us"], span["end_us"]
    if "unlock" in locks:
        if name != "control" or "interval" in locks or not begin <= span["releasing_us"] <= queued:
            raise ValueError("unexpected control unlock")
        phase = "unlock"
        returned = span["released_us"]
    else:
        if name not in ("timer", "observer") or queued > end:
            raise ValueError("unexpected dispatcher interval")
        phase = name
        returned = locks.get("observer_return") if name == "observer" else end
    if (not begin <= queued <= acquired or end > acquired or
            (returned is not None and not begin <= returned <= end)):
        raise ValueError("inconsistent dispatcher span")
    # A control enqueue can occur after unlock. An observer may have
    # returned before the post, while the dispatcher still needs its lock.
    result = dict(phase=phase, queued_us=queued, acquired_us=acquired, queue_us=acquired-queued,
                  begin_us=begin, end_us=end, span_us=end-begin,
                  overlap_us=max(0, end-queued), activity=span["activity"])
    if signal := sample.get("worker_signal"):
        if signal != (-1, -1):
            sending, sent = signal
            result["worker_signal"] = dict(begin_us=sending, end_us=sent,
                                           remaining_us=max(0, acquired-sent))
    if "park" in span:
        park = span["park"]
        if phase != "timer" or queued > park["relocked_us"]:
            raise ValueError("invalid park phase")
        relocking = max(queued, park["relocking_us"])
        result["park"] = dict(park, before_relock_us=relocking-queued,
                              during_relock_us=park["relocked_us"]-relocking,
                              after_relock_us=acquired-park["relocked_us"])
    if returned is not None:
        result["until_return_us"] = max(0, returned-queued)
    return result


def grant_stats(rows, threshold):
    """Join each bound producer to its own release, including rejected slots."""
    counts = defaultdict(Counter)
    costs = defaultdict(lambda: defaultdict(list))
    for offset, cmd, sample in rows:
        origin = sample["planned"] - offset
        sent, claim = cmd["dispatched_us"], cmd["claimed_us"]
        limit = cmd["start_limit_us"]
        started = sample["start"] >= 0
        received = sample["start"] if started else sample["finish"]
        if (origin < 0 or (received >= 0) != (claim >= 0) or
                (claim >= 0 and (origin + claim != received or started != (claim < limit))) or
                (not started and sample["published"] >= 0)):
            raise ValueError("receipt does not match producer start limit")
        timer = cmd.get("receipt_timer")
        timed = cmd.get("timer_wake", False)
        if sent < 0:
            key = "rejected"
        elif not offset:
            key = "opening"
        elif not timer:
            key = "other"
        elif timer["until_us"] >= 0:
            key = "spin_matched" if timed else "spin_fallback"
            costs[key]["relock"].append(timer["relocked_us"] - timer["relocking_us"])
            costs[key]["past_budget"].append(max(0, timer["relocking_us"] - timer["until_us"]))
        elif timed:
            key = "matched"
        elif timer["expired_us"] >= 0:
            key = "expired"
        else:
            key = "unarmed" if timer["armed_us"] < 0 else "interrupted"
        group = counts[key]
        group["bound"] += 1
        group["absent"] += int(sample["published"] < 0)
        group["late"] += int(sample["published"] > sample["deadline"])
        if sent < 0:
            continue
        group["expired_at_grant"] += int(sent >= limit)
        group["expired_in_transit"] += int(sent < limit <= claim)
        group["delayed_claim"] += int(claim - sent >= threshold)
        elapsed = costs[key]
        elapsed["release_to_grant"].append(sent - offset)
        elapsed["grant_to_claim"].append(claim - sent)
        elapsed["margin_at_grant"].append(limit - sent)
        if timer and timer["expired_us"] >= 0:
            elapsed["expiry_to_grant"].append(sent - timer["expired_us"])
        if sample["published"] >= 0:
            queued, _, acquired, _, _ = sample["queue"]
            group["slow_queue"] += int(acquired - queued >= threshold)
    return {key: dict(group, latency={k: percentiles(v) for k, v in costs[key].items()})
            for key, group in counts.items()}


def poll_stats(rows, threshold):
    """Group by point samples. A shared CPU ID does not prove preemption."""
    counts = defaultdict(Counter)
    delays = defaultdict(list)
    for command, sample in rows:
        poll = command["receipt_poll"]
        sent, claim = command["dispatched_us"], command["claimed_us"]
        a, b = poll["dispatch_cpu"], poll["claim_cpu"]
        key = "unknown" if min(a, b) < 0 else "same" if a == b else "different"
        group = counts[key]
        group["grants"] += 1
        delays[key].append(claim - sent)
        group["claim_delayed"] += int(claim - sent >= threshold)
        # One observation per bound grant, even when several receipts
        # returned during the same check. Unknown activity is not zero.
        unlock = command.get("control_unlock")
        if unlock:
            slow = unlock["released_us"] - unlock["releasing_us"] >= threshold
            group["control_unlocks"] += 1
            group["slow_unlocks"] += int(slow)
            activity = unlock["activity"]
            if activity is not None:
                switched = activity["involuntary"] > 0
                group["sampled_unlocks"] += 1
                group["involuntary_unlocks"] += int(switched)
                group["slow_involuntary_unlocks"] += int(slow and switched)
        group["skipped_unclaimed"] += int(poll["skipped"] > 0)
        if poll.get("other_cpu"):
            group["different_cpu_policy"] += 1
            group["skipped_cpu"] += int(poll["cpu_skips"] > 0)
        group["iterations"] += poll["count"]
        if poll["count"]:
            group["polled"] += 1
            group[poll["exit"]] += 1
            group["claim_after_poll"] += int(claim > poll["end_us"])
            start, stop = poll["begin_cpu"], poll["end_cpu"]
            if min(start, stop) >= 0:
                group["known_poll_cpu"] += 1
                group["changed_poll_cpu"] += int(start != stop)
        if sample["published"] < 0:
            group["absent"] += 1
        else:
            group["late"] += int(sample["published"] > sample["deadline"])
            queued, _, acquired, _, _ = sample["queue"]
            group["slow_queue"] += int(acquired - queued >= threshold)
            if unlock:
                overlap = min(acquired, unlock["released_us"]) - max(queued, unlock["releasing_us"])
                group["slow_unlock_overlap"] += int(overlap >= threshold)
    return {k: dict(group, grant_to_claim=percentiles(delays[k])) for k, group in counts.items()}


def verify(root, data, nodes, *, queue_threshold_us=None):
    if queue_threshold_us is not None and (type(queue_threshold_us) is not int or queue_threshold_us <= 0):
        raise ValueError("expected a positive queue threshold")
    if not nodes or len(set(nodes)) != len(nodes):
        raise ValueError("expected distinct producer names")
    counts = defaultdict(Counter)
    slow = defaultdict(lambda: defaultdict(list))
    lock_counts = defaultdict(Counter)
    polls = defaultdict(list)
    grants = defaultdict(list)
    executions = defaultdict(list)
    slow_signals = defaultdict(list)
    slow_intervals = defaultdict(list)
    slow_releases = defaultdict(list)
    control_segments = defaultdict(lambda: defaultdict(list))
    intervals = defaultdict(lambda: defaultdict(list))

    dispatch = data.get("audit_dispatch") and queue_threshold_us is not None
    pending = {}

    def handoffs(index, log):
        pending[index] = {task: (offset, cmd) for task, offset, _, cmd in log}

    def observe(index, publications):
        commands = pending.pop(index) if dispatch else None
        signals = WakeSignals(commands) if dispatch else None
        run = data["runs"][index]
        for producer, sample in publications.items():
            node = producer.rsplit("/", 1)[0]
            if node not in nodes:
                continue
            key = run["load"], run["deployment"], node
            total = counts[key]
            total["bound"] += 1
            if dispatch and "execution" in commands[producer][1]:
                executions[key].append((commands[producer][1]["execution"], sample))
            if dispatch and "peer_releasing_us" in commands[producer][1]:
                total["peer_released"] += 1
            if dispatch and "start_limit_us" in commands[producer][1]:
                offset, cmd = commands[producer]
                grants[key].append((offset, cmd, sample))
            if dispatch and "receipt_poll" in commands[producer][1]:
                polls[key].append((commands[producer][1], sample))
            if dispatch and "receipt_post" in commands[producer][1]:
                total["post_" + commands[producer][1]["receipt_post"]["path"]] += 1
            if dispatch and commands[producer][1].get("timer_wake"):
                total["timer_wake"] += 1
            published = sample["published"]
            if published < 0:
                total["absent"] += 1
                if dispatch and sample["start"] >= 0:
                    duration, overlap = absent_timing(sample, commands, producer)
                    total["absent_started"] += 1
                    total["absent_signal_threshold"] += int(overlap >= queue_threshold_us)
                    intervals[key]["absent_claim_to_finish"].append(duration)
                    intervals[key]["absent_during_signal"].append(overlap)
                continue
            total["published"] += 1
            total["late"] += int(published > sample["deadline"])
            finish = sample["finish"]
            checking, checked, retired, encoding = sample["stages"]
            queued, _, acquired, state, _ = sample["queue"]
            costs = intervals[key]
            if dispatch:
                interval = wake_interval(sample, commands, producer)
                during = signal_overlap(interval, queued, acquired)
                costs["queue_during_signal"].append(during)
                overlaps = signals.overlaps(producer, sample["planned"], queued, acquired)
                costs["queue_during_dispatch_signals"].append(sum(v["overlap_us"] for v in overlaps))
                if data.get("audit_locks"):
                    costs["queue_during_peer_release_signals"].append(
                        sum(v["overlap_us"] for v in overlaps if v["peer_release"]))
                if costs["queue_during_dispatch_signals"][-1] >= queue_threshold_us:
                    slow_signals[key].append(dict(run=index, producer=producer, queued_us=queued,
                                                  acquired_us=acquired, signals=overlaps))
                total["queue_signal_threshold"] += int(during >= queue_threshold_us)
            costs["queue"].append(acquired - queued)
            costs["receipt"].append(retired - finish)
            costs["notification"].append(encoding - retired)
            costs["encoding"].append(published - encoding)
            costs["publication"].append(published - finish)
            if "locks" in sample:
                lock = sample["locks"]
                if "park" in lock.get("interval", {}):
                    park = dispatcher_interval(sample)["park"]
                    total["park_observed"] += 1
                    total["park_wait_called"] += int(park["parking_us"] is not None)
                    total["park_timeout"] += int(park["timeout"])
                    for part in ("before_relock", "during_relock", "after_relock"):
                        costs["park_" + part].append(park[part + "_us"])
                costs["claim_to_post"].append(lock["posting"] - sample["start"])
                costs["worker_post"].append(finish - lock["posting"])
                if "unlock" in lock:
                    returned = max(queued, lock["unlock"]["released_us"])
                    costs["queue_during_unlock"].append(returned - queued)
                    costs["queue_after_unlock_before_check"].append(max(0, checking - returned))
                if "observer_return" in lock:
                    # Attribute only the part since this producer enqueued.
                    returned = max(queued, lock["observer_return"])
                    costs["queue_during_observer"].append(returned - queued)
                    costs["queue_after_observer"].append(acquired - returned)
                if "relocking" in lock:
                    # The dispatcher may already be trying to acquire the
                    # lock when this worker posts. Attribute only overlap.
                    delay = acquired - lock["relocking"]
                    shared = min(delay, acquired - queued)
                    costs["control_relock"].append(delay)
                    costs["queue_during_relock"].append(shared)
                    if queue_threshold_us is not None and shared >= queue_threshold_us:
                        counts_for_lock = lock_counts[key]
                        counts_for_lock["slow"] += 1
                        activity = lock["activity"]
                        if activity is not None:
                            counts_for_lock["measured"] += 1
                            for kind in ("voluntary", "involuntary"):
                                counts_for_lock[kind] += int(activity[kind] > 0)
                            counts_for_lock["cpu_ns"] += activity["cpu_ns"]
                            counts_for_lock["elapsed_us"] += delay
            if queue_threshold_us is not None:
                # A control check may finish before a worker posts, but the
                # dispatcher has not yet reacquired the mutex. Only count
                # the intersection with the observed check as overlap.
                overlap = max(0, min(checked, acquired) - max(checking, queued))
                costs["queue_during_control"].append(overlap)
                if "locks" in sample:
                    costs["queue_before_control"].append(max(0, min(acquired, checking) - queued))
                costs["queue_outside_control"].append(acquired - queued - overlap)
                costs["claim_to_finish"].append(finish - sample["start"])
                costs["claim_to_publication"].append(published - sample["start"])
                costs["planned_to_publication"].append(published - sample["planned"])
                if acquired - queued >= queue_threshold_us:
                    slow[key][DISPATCHER_ACTIVITY[state]].append(sample["queue"] + sample.get("worker_signal", ()))
                    if dispatch and "locks" in sample:
                        slow_releases[key].append(dict(
                            run=index, producer=producer, planned_us=sample["planned"],
                            activity=DISPATCHER_ACTIVITY[state], queued_us=queued, acquired_us=acquired,
                            late=published > sample["deadline"], commands=signals.release_group(producer, sample)))
                    if interval := dispatcher_interval(sample):
                        slow_intervals[key].append(dict(run=index, producer=producer, **interval))
                    if (relocking := sample.get("locks", {}).get("relocking")) is not None:
                        # Only control enqueues have a measured relock. Clip
                        # each interval to the queued part of this one check.
                        segments = control_segments[key]
                        segments["before_check"].append(max(0, checking - queued))
                        segments["check"].append(overlap)
                        segments["after_check"].append(max(0, relocking - max(queued, checked)))
                        segments["relock"].append(acquired - max(queued, relocking))

    if summarize(root, data, on_dispatch=handoffs if dispatch else None, on_publication=observe) != data["groups"]:
        raise ValueError("changed aggregate")
    groups = []
    for group in data["groups"]:
        for node in nodes:
            key = group["load"], group["deployment"], node
            if not counts[key]:
                raise ValueError(f"no remote bindings for {node}")
            groups.append(dict(load=key[0], deployment=key[1], node=node, counts=dict(counts[key]),
                               latency={k: percentiles(v) for k, v in intervals[key].items()}))
            if queue_threshold_us is not None:
                groups[-1]["slow_queue"] = dict(threshold_us=queue_threshold_us,
                                                 by_activity={k: len(v) for k, v in slow[key].items()})
                if slow_signals[key]:
                    groups[-1]["slow_queue"]["dispatcher_signals"] = slow_signals[key]
                if slow_releases[key]:
                    groups[-1]["slow_queue"]["releases"] = slow_releases[key]
                if slow_intervals[key]:
                    groups[-1]["slow_queue"]["dispatcher_intervals"] = slow_intervals[key]
                if executions[key]:
                    groups[-1]["worker_execution"] = execution_stats(executions[key], queue_threshold_us)
                if grants[key]:
                    groups[-1]["grants"] = grant_stats(grants[key], queue_threshold_us)
                if polls[key]:
                    groups[-1]["receipt_poll"] = poll_stats(polls[key], queue_threshold_us)
                if slow[key]:
                    groups[-1]["slow_queue"]["receipt_wakes"] = {
                        k: receipt_wakes(v, queue_threshold_us) for k, v in slow[key].items()
                    }
                if data.get("audit_locks"):
                    groups[-1]["slow_queue"]["relock"] = dict(lock_counts[key])
                    if control_segments[key]:
                        groups[-1]["slow_queue"]["control_segments"] = {
                            phase: dict(percentiles(values), at_least=sum(v >= queue_threshold_us for v in values))
                            for phase, values in control_segments[key].items()
                        }
    return dict(inputs=data["inputs"], groups=groups)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("nodes", nargs="+")
    parser.add_argument("--queue-threshold-us", type=int,
                        help="also measure from claim and release, count queue delays at or above this threshold")
    args = parser.parse_args()
    data = json.loads((args.directory / "results.json").read_bytes())
    print(json.dumps(verify(args.directory, data, args.nodes, queue_threshold_us=args.queue_threshold_us), indent=2))
