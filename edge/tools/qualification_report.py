#!/usr/bin/env python3
"""Validate Edge steady-clock JSONL and render an offline comparison."""
import argparse
from collections import Counter, defaultdict
import heapq
from html import escape
from itertools import groupby
import json
from pathlib import Path
import sys


def require(ok, message):
    if not ok:
        raise ValueError(message)


def percentile(items, percent):
    if not items:
        return None
    return sorted(items)[(len(items)*percent-1)//100]


class InFlight:
    """Bound the peak when serialized handoffs and retirements share a microsecond."""
    def __init__(self):
        self.definite, self.possible = [], []
        self.low = self.high = 0
        self.last = -1

    def handoff(self, dispatch, retired):
        require(self.last <= dispatch <= retired, "out-of-order CPU handoff")
        self.last = dispatch
        # At equal times a receipt could have been retired on either side of this handoff.
        while self.definite and self.definite[0] <= dispatch:
            heapq.heappop(self.definite)
        while self.possible and self.possible[0] < dispatch:
            heapq.heappop(self.possible)
        heapq.heappush(self.definite, retired)
        heapq.heappush(self.possible, retired)
        self.low = max(self.low, len(self.definite))
        self.high = max(self.high, len(self.possible))


def check_pressure(p, claims, issued, tasks, timer, worker):
    quota = ("normal_polling_workers", "extra_selections", "extra_polls")
    scaled = any(k in p for k in quota)
    if scaled:
        require(all(type(p.get(k)) is int for k in quota) and "poll_policy" in timer and
                1 <= p["normal_polling_workers"] < timer["max_polling_workers"],
                "invalid normal polling quota")
    fields = ("window", "late_us", "enter", "exit", "dispatcher_min_us", "worker_max_us",
              "samples", "late", "active_samples", "entries", "exits", "selections", "adjustments")
    require(isinstance(p, dict) and all(type(p.get(k)) is int and p[k] >= 0 for k in fields)
            and 0 <= p["exit"] < p["enter"] <= p["window"] <= 100000
            and 0 < p["late_us"] < 2**63
            and timer["min_us"] <= p["dispatcher_min_us"] <= timer["max_us"]
            and (1 if scaled else worker["min_us"]) <= p["worker_max_us"] <= worker["max_us"],
            "invalid pressure configuration")
    require(len(claims) == issued == p["samples"], "missing pressure samples")
    # Receipt order breaks ties between claims retired in the same microsecond.
    active = previous_high = False
    previous = late = total = active_samples = 0
    changes = []
    for i in range(1, issued+1):
        require(i in claims, "invalid pressure sample order")
        retired, delay = claims[i]
        require(retired >= previous, "out-of-order pressure receipt")
        previous = retired
        active_samples += active
        if delay >= p["late_us"]:
            late += 1
            total += 1
        if i % p["window"] == 0:
            high = late >= p["enter"]
            if (active and late <= p["exit"]) or (not active and previous_high and high):
                active = not active
                changes.append(dict(sample=i, retired_us=retired, active=active))
            previous_high, late = high, 0
    require(p["late"] == total and p["active_samples"] == active_samples and
            p["entries"] == (len(changes)+1)//2 and p["exits"] == len(changes)//2 and
            p["adjustments"] <= p["selections"] <= 2*tasks and
            (not p["selections"] or (changes and timer["max_lead_us"])),
            "inconsistent pressure statistics")
    if scaled:
        require(0 <= p["extra_polls"] <= p["extra_selections"] <= p["selections"]
                and p["extra_polls"] <= timer["worker_polls"]
                and (not p["extra_selections"] or 0 < timer["worker_min_us"] <= p["worker_max_us"])
                and (p["worker_max_us"] >= worker["min_us"] or
                     p["extra_selections"] <= p["adjustments"]), "invalid extra polling counts")
    return changes


def check_cpu(summary, counts, peak, claims):
    cpu = summary.get("cpu", {})
    require(isinstance(cpu, dict), "invalid CPU settings")
    if "receipts" in summary:
        stats = summary["receipts"]
        require(isinstance(stats, dict) and all(type(stats.get(key)) is int and stats[key] >= 0
                for key in ("inline_retired", "scheduler_syncs")), "invalid receipt statistics")
        inline, syncs = stats["inline_retired"], stats["scheduler_syncs"]
        issued = counts["dispatched"]
        observed = (summary.get("supervised") or summary.get("progress") or summary.get("events") or
                    cpu.get("dispatcher") or cpu.get("workers") or cpu.get("timer_slack_ns"))
        require(inline in (0, issued) and (not observed or not inline) and
                issued-inline <= syncs <= issued, "inconsistent receipt path")
    capacity = summary.get("capacity_rejections", 0)
    require(type(capacity) is int and capacity == counts["capacity_rejections"] and
            (not capacity or "admission" in cpu), "inconsistent capacity rejections")
    if "admission" in cpu:
        cap = cpu["admission"]
        require(isinstance(cap, dict) and all(type(cap.get(k)) is int and cap[k] >= 0
                for k in ("max_in_flight", "reserve_cpus", "peak_in_flight")),
                "invalid CPU admission fields")
        require(1 <= cap["max_in_flight"] <= 1024-cap["reserve_cpus"] and
                peak.low <= cap["peak_in_flight"] <= min(cap["max_in_flight"], peak.high) and
                (not capacity or cap["peak_in_flight"]), "invalid CPU admission counts")
    if "adaptive_wait" not in cpu:
        require(not claims, "unexpected pressure samples")
        return []
    a = cpu["adaptive_wait"]
    fields = ("min_us", "max_us", "max_polling_workers", "min_lead_us", "max_lead_us",
              "samples", "increases", "decreases", "worker_polls", "worker_fallbacks")
    require(isinstance(a, dict) and all(type(a.get(k)) is int and a[k] >= 0 for k in fields),
            "invalid adaptive wait fields")
    require(summary.get("wake_ahead_us") == 0 and 1 <= a["min_us"] <= a["max_us"] <= 1000 and
            a["max_polling_workers"] <= 1024, "invalid adaptive wait configuration")
    active = a.get("activation_polling", False)
    # qualify expands one finite plan, so either scope has one opening burst.
    initial = a.get("initial_release_only", False)
    window = a.get("window_release_only", False)
    limited = initial or window
    require(type(active) is bool and type(initial) is bool and type(window) is bool and
            not (initial and window) and
            (not active or summary.get("supervised") is True), "invalid polling scope")
    polls = a["worker_polls"] + a["worker_fallbacks"]
    if limited:
        require(polls <= (counts["initial_tasks"] if active else 0) and
                (active or not a["samples"]), "unexpected initial polling")
    require(a["increases"] + a["decreases"] <= a["samples"] and
            polls <= summary["tasks"] and (a["max_polling_workers"] or not polls),
            "invalid adaptive wait counts")
    role_fields = ("dispatcher_min_us", "dispatcher_max_us", "worker_min_us", "worker_max_us")
    require(not claims or "pressure" in a, "unexpected pressure samples")
    if "worker_lead" not in a and "pressure" not in a:
        require(not any(k in a for k in role_fields) and
                ((a["min_us"] <= a["min_lead_us"] <= a["max_lead_us"] == a["max_us"]) or
                 a["min_lead_us"] == a["max_lead_us"] == polls == a["samples"] == 0),
                "invalid adaptive wait bounds")
        return []
    worker = a.get("worker_lead", a)
    require(("worker_lead" not in a or a["max_polling_workers"]) and isinstance(worker, dict) and
            all(type(worker.get(k)) is int for k in ("min_us", "max_us")) and
            1 <= worker["min_us"] <= worker["max_us"] <= 1000 and
            all(type(a.get(k)) is int for k in role_fields), "invalid worker lead")
    changes = []
    if "pressure" in a:
        p = a["pressure"]
        require(isinstance(p, dict), "invalid pressure settings")
        # Earlier traces sampled only worker claims. New traces explicitly
        # include the decision delay when dispatch missed the slot.
        missed = p.get("dispatch_misses", 0)
        issued = counts["dispatched"]
        expected_misses = counts["missed_slots"]-counts["worker_misses"]
        if limited:
            issued = counts["initial_dispatched"] if active else 0
            expected_misses = counts["initial_misses"] if active else 0
            require(not counts["later_samples"], "unexpected pressure sample after activation")
        require(type(missed) is int and missed == counts["sampled_dispatch_misses"] and
                ("dispatch_misses" not in p or missed == expected_misses),
                "inconsistent pressure dispatch misses")
        changes = check_pressure(p, claims, issued+missed, counts["tasks"], a, worker)
    lows, highs = [], []
    for role, config in (("dispatcher", a), ("worker", worker)):
        low, high = a[role+"_min_us"], a[role+"_max_us"]
        if low == high == 0:
            continue
        maxima = {config["max_us"]}
        valid_low = low >= config["min_us"]
        if role == "worker" and changes and a["pressure"]["adjustments"]:
            # The first worker timer may have been selected under pressure.
            maxima.add(a["pressure"]["worker_max_us"])
            valid_low |= low == a["pressure"]["worker_max_us"]
        require(valid_low and low <= high and high in maxima, f"invalid {role} timer bounds")
        lows.append(low)
        highs.append(high)
    require(a["min_lead_us"] == min(lows, default=0) and a["max_lead_us"] == max(highs, default=0)
            and (a["max_polling_workers"] or not a["worker_max_us"])
            and (a["worker_max_us"] or not a["worker_polls"]) and (highs or not a["samples"]),
            "inconsistent timer ranges")
    return changes


def check_offers(settings, timers):
    """Reconstruct the plan's choices, independent of runtime wake order."""
    if "poll_policy" not in settings:
        require(all(t[3] is None for t in timers), "unexpected polling offer")
        return {}
    policy, peak = settings["poll_policy"], settings["max_polling_workers"]
    pressure = settings.get("pressure", {})
    limit = pressure.get("normal_polling_workers", peak)
    eligible = 0
    require(policy in ("oldest", "fair_share") and (limit or policy == "oldest"),
            "invalid polling policy")
    last, balance, skipped = Counter(), Counter(), Counter()
    unit = 1 << 24
    stats = {}
    for at, entries in groupby(timers, key=lambda t: t[0]):
        group = list(entries)
        limited = settings.get("initial_release_only") or settings.get("window_release_only")
        eligible_time = settings.get("activation_polling", False) if not at else not limited
        if not eligible_time or not limit or len(group) <= limit:
            require(all(t[3] is None for t in group), "uncontested polling offer")
            continue
        require(len({t[1] for t in group}) == len(group), "duplicate lane in polling group")
        eligible += min(peak, len(group)) - limit
        # Equal-start receipts already have stable plan order. The timestamp
        # is a strictly increasing ticket across contested groups.
        group.sort(key=lambda t: (-balance[t[1]], last[t[1]], t[2]))
        share = (unit*limit + len(group)//2)//len(group)
        for rank, (_, lane, _, offer) in enumerate(group):
            require(offer is (rank < limit), f"incorrect polling offer for {lane} at {at}")
            if policy == "fair_share":
                balance[lane] = max(-unit, min(unit, balance[lane]+share-unit*offer))
            if offer:
                last[lane] = at + 1  # zero denotes a lane with no previous offer
                skipped[lane] = 0
            else:
                skipped[lane] += 1
            item = stats.setdefault(lane, dict(contested=0, offered=0, longest_skip=0))
            item["contested"] += 1
            item["offered"] += offer
            item["longest_skip"] = max(item["longest_skip"], skipped[lane])
    require(pressure.get("extra_selections", 0) <= eligible, "too many extra timer selections")
    return stats


def observe_lane(stats, row):
    # A skipped dispatch never reaches the worker. Count consecutive failed
    # handoffs within one lane, even if other lanes make progress in between.
    missed = row["issue"] == "missed_slot"
    dispatched = row["dispatched_us"] is not None
    stats["dispatched"] += int(dispatched)
    stats["dispatch_misses"] += int(missed and not dispatched)
    stats["capacity_rejections"] += int(row["issue"] == "capacity")
    stats["worker_misses"] += int(missed and dispatched)
    if dispatched:
        stats["streak"] = stats["streak"]+1 if missed else 0
    stats["longest_worker_miss_streak"] = max(stats["longest_worker_miss_streak"], stats["streak"])


def read_events(path):
    """Group supervised events by task while preserving the order within each task."""
    alerts = defaultdict(dict)
    identity = None
    with path.open(encoding="utf-8") as stream:
        for line in stream:
            e = json.loads(line)
            require(e["kind"] == "timing", "expected supervised timing event")
            current = event_identity(e)
            if identity is None:
                identity = current
            require(identity == current, "mixed event sessions")
            task, key = e["task"], e["constraint"]
            require(key not in alerts[task], f"duplicate {key} at {task}")
            alerts[task][key] = e
    return alerts, identity


def event_identity(row):
    domain = row["domain"]
    ids = row["session"], row["boot"]
    require(type(domain) is int and 0 < domain < 2**64 and all(
        type(v) is str and v.isascii() and v.isdecimal() and not v.startswith("0") and
        len(v) <= 20 and int(v) < 2**64 for v in ids), "invalid event identity")
    return domain, *ids


def check_events(row, alerts):
    """Match the full set of crossings to this receipt, including pre-post rejection."""
    task = row["task"]
    terminal = row["finished_us"]
    expected = {}
    issue = row["issue"]
    if issue == "missed_slot":
        expected[issue] = row["cpu_start_limit_us"]
        if terminal is None:
            terminal = row["decision_us"]
    elif issue in ("not_visible", "age", "skew", "cutoff"):
        # Receipt files identify the failed constraint. The Master also has
        # the full binding and verifies the exact transfer and sample ages.
        expected["visibility" if issue == "not_visible" else issue] = (
            row["planned_us"] if issue == "not_visible" else None)
    elif row["started_us"] is not None:
        for key, field in (("budget", "slot_end_us"), ("deadline", "deadline_us"),
                           ("end_to_end", "end_to_end_deadline_us")):
            if row[field] is not None and terminal > row[field]:
                expected[key] = row[field]
    require(alerts.keys() == expected.keys(), f"incomplete or unexpected events at {task}")
    previous = None
    for key, e in alerts.items():
        bound, at = e["limit_us"], e["observed_us"]
        exclusive = key in ("missed_slot", "cutoff")
        live, action = e["in_flight"], e["action"]
        require(e["lane"] == row["lane"] and type(live) is bool and
                action in ("warn", "drop", "degrade") and
                e["severity"] == ("warning" if action == "warn" else "error") and
                (action != "warn" or key == "budget"), f"invalid event policy at {task}")
        require(all(type(v) is int and 0 <= v < 2**63 for v in (at, bound, e["excess_us"])) and
                (expected[key] is None or bound == expected[key]) and e["exclusive"] is exclusive and
                at - bound == e["excess_us"] and (exclusive or at > bound),
                f"invalid {key} crossing at {task}")
        port = key in ("cutoff", "visibility", "age")
        require((e["port"] in row["bindings"] if port else e["port"] == ""), f"wrong port at {task}")
        if key in ("deadline", "end_to_end"):
            require(previous and previous["observed_us"] <= at and (previous["in_flight"] or not live),
                    f"invalid crossing order at {task}")
        if live:
            require(key in ("missed_slot", "budget", "deadline", "end_to_end"),
                    f"in-flight freeze failure at {task}")
            require(row["dispatched_us"] is not None and row["dispatched_us"] <= at <= terminal and
                    (row["started_us"] is None or row["started_us"] <= at),
                    f"in-flight observation outside handoff at {task}")
        elif terminal is not None:
            require(at == terminal, f"terminal event time mismatch at {task}")
        output = "suppressed"
        if key == "budget" and action == "warn":
            if live and at <= row["deadline_us"] and (
                    row["end_to_end_deadline_us"] is None or at <= row["end_to_end_deadline_us"]):
                output = "pending"
            elif not live and row["output"] is not None:
                output = "published"
        require(e["output"] == output and (output != "suppressed" or row["output"] is None),
                f"event publication mismatch at {task}")
        previous = e


def measure(path, event_log=None):
    """Check a complete run, retaining only timing samples and compact dependency facts."""
    if event_log:
        alerts, identity = read_events(event_log)
        verified_events = sum(map(len, alerts.values()))
        degraded = any(e["action"] == "degrade" for group in alerts.values() for e in group.values())
    counts = Counter()
    modules = defaultdict(Counter)
    lanes = defaultdict(Counter)
    peak = InFlight()
    samples = defaultdict(lambda: defaultdict(list))
    terminal = {}
    claims = {}
    timers = []
    origins = {}
    generations = Counter()
    faults = []
    bins = Counter()
    summary = None
    last = 0
    order = (-1, "")
    with path.open(encoding="utf-8") as source:
        for line in source:
            row = json.loads(line)
            require(summary is None, "record after summary")
            if row["kind"] == "summary":
                summary = row
                continue
            require(row["kind"] == "receipt", "unexpected record")
            task = row["task"]
            node, tick = task.rsplit("/", 1)
            require(node and tick.isdigit() and task not in terminal, f"duplicate or invalid ID {task}")
            planned, slot_end = row["planned_us"], row["slot_end_us"]
            minimum = row.get("min_execution_us", 1)
            entry_limit = row.get("cpu_start_limit_us", slot_end)
            require(("min_execution_us" in row) == ("cpu_start_limit_us" in row)
                    and type(minimum) is int and 1 <= minimum <= slot_end-planned
                    and type(entry_limit) is int and entry_limit == slot_end-minimum+1,
                    f"invalid execution budget at {task}")
            decision, dispatch = row["decision_us"], row["dispatched_us"]
            start, finish, retired = row["started_us"], row["finished_us"], row["retired_us"]
            deadline = row["deadline_us"]
            require(order < (planned, task) and 0 <= row["release_us"] <= planned < slot_end <= deadline,
                    f"invalid plan order or reservation at {task}")
            order = planned, task
            if "poll_offer" in row:
                require(type(row["poll_offer"]) is bool, f"invalid poll_offer at {task}")
            timers.append((planned, row["lane"], entry_limit, row.get("poll_offer")))
            if planned == 0:
                counts["initial_tasks"] += 1
                counts["initial_dispatched"] += dispatch is not None
                counts["initial_misses"] += dispatch is None and row["issue"] == "missed_slot"
            elif "pressure_order" in row:
                counts["later_samples"] += 1
            cancelled = row["outcome"] == "cancelled"
            require(0 <= decision <= retired and (cancelled or planned <= decision),
                    f"invalid decision at {task}")
            if dispatch is not None:
                require(decision <= dispatch <= finish <= retired, f"invalid receipt at {task}")
                peak.handoff(dispatch, retired)
                require(start is not None or row["issue"] == "missed_slot", f"unstarted handoff at {task}")
            else:
                require(start is None and finish is None, f"unissued callback at {task}")
            if "pressure_order" in row:
                index = row["pressure_order"]
                require(type(index) is int and index > 0 and index not in claims,
                        f"invalid pressure sample at {task}")
                if dispatch is None:
                    require(row["issue"] == "missed_slot", f"unissued pressure sample at {task}")
                    counts["sampled_dispatch_misses"] += 1
                    at = decision
                else:
                    at = finish if start is None else start
                claims[index] = retired, at-planned
            last = max(last, retired)
            completed = row["outcome"] == "completed"
            require(completed == (row["output"] is not None) and
                    (completed or cancelled) == (row["issue"] is None) and
                    (not cancelled or dispatch is None),
                    f"contradictory publication at {task}")
            if completed:
                require(start is not None and finish <= deadline, f"expired publication at {task}")
            if "gpu" in row:
                gpu = row["gpu"]
                lane = row["lane"]
                status = gpu["status"]
                require(status in {"completed", "cancelled", "expired", "late", "isolated",
                                   "failed", "rejected"}, f"unknown GPU status at {task}")
                modules[node]["gpu_grants"] += 1
                modules[node]["gpu_"+status] += 1
                generations[lane] += 1
                require(gpu["generation"] == generations[lane] and gpu["latest_us"] >= planned,
                        f"invalid GPU grant at {task}")
                consumed, done = gpu.get("consumed_us"), gpu.get("completed_us")
                if consumed is not None:
                    require(status not in {"cancelled", "expired", "rejected"} and done is not None
                            and start is not None and start <= consumed <= gpu["latest_us"]
                            and consumed <= done <= finish, f"invalid GPU timeline at {task}")
                    samples[node]["gpu"].append(done-consumed)
                else:
                    require(done is None, f"unissued GPU completion at {task}")
                if gpu["status"] == "completed":
                    require(done is not None and done <= deadline and
                            done <= (row.get("end_to_end_deadline_us") or deadline),
                            f"late GPU completion at {task}")
                else:
                    require(not completed, f"publication without GPU success at {task}")
            metrics = samples[node]
            if not cancelled:
                metrics["decision"].append(decision-planned)
            if start is not None:
                require(dispatch <= start <= finish and start < entry_limit, f"invalid start at {task}")
                metrics["start"].append(start-planned)
                metrics["handoff"].append(start-dispatch)
                metrics["callback"].append(finish-start)
            if "worker_time" in row:
                time = row["worker_time"]
                require(start is not None and isinstance(time, dict) and
                        all(type(time.get(k)) is int and time[k] >= 0
                            for k in ("entered_us", "returned_us", "cpu_ns")),
                        f"invalid worker sample at {task}")
                entered, returned = time["entered_us"], time["returned_us"]
                require(start <= entered <= returned <= finish, f"invalid worker interval at {task}")
                metrics["pre_body"].append(entered-start)
                metrics["body"].append(returned-entered)
                metrics["thread_cpu_ns"].append(time["cpu_ns"])
                metrics["post_body"].append(finish-returned)
                metrics["retire"].append(retired-finish)
                metrics["return_to_retire"].append(retired-returned)
                counts["retired_after_slot"] += int(retired > slot_end)
                counts["worker_samples"] += 1
                if finish > slot_end:
                    phase = ("pre_body" if entered > slot_end else
                             "body" if returned > slot_end else "post_body")
                    counts[phase+"_overruns"] += 1
                    modules[node][phase+"_overruns"] += 1
            for parent in row["bindings"].values():
                require(parent in terminal, f"unknown input {parent} at {task}")
                if start is not None:
                    published = terminal[parent]
                    require(published is not None and published[0] <= planned and published[1] <= decision,
                            f"invalid input {parent} at {task}")
            origin = min((origins[p] for p in row["bindings"].values()), default=row["release_us"])
            origins[task] = origin
            if start is not None and "origin_us" in row:
                require(row["origin_us"] == origin, f"wrong sample origin at {task}")
            budget = row.get("end_to_end_us")
            end = row.get("end_to_end_deadline_us")
            require((budget is None and end is None) or
                    (type(budget) is int and budget > 0 and end == origin + budget and end >= slot_end),
                    f"invalid end-to-end deadline at {task}")
            stale = end is not None and start is not None and finish > end
            require(not (completed and stale), f"stale publication at {task}")
            if start is not None:
                metrics["end_to_end"].append(finish-origin)
            terminal[task] = (finish, retired) if completed else None
            overrun = start is not None and finish > slot_end
            require(row["overrun"] is overrun, f"inconsistent overrun at {task}")
            missed = row["issue"] == "missed_slot"
            capacity = row["issue"] == "capacity"
            if capacity:
                require(row["outcome"] == "rejected" and dispatch is None and decision < entry_limit,
                        f"invalid capacity rejection at {task}")
            if missed:
                require(row["outcome"] == "rejected" and start is None and
                        (finish if dispatch is not None else decision) >= entry_limit,
                        f"premature missed slot at {task}")
            if event_log:
                check_events(row, alerts.pop(task, {}))
            observe_lane(lanes[row["lane"]], row)
            event = row.get("fault")
            if event:
                faults.append(dict(task=task, issue=row["issue"], **event))
            fields = dict(tasks=1, completed=int(completed), started=int(start is not None),
                          dispatched=int(dispatch is not None), capacity_rejections=int(capacity),
                          cancelled=int(cancelled), early_cancel=int(cancelled and decision < planned),
                          missed_slots=int(missed), worker_misses=int(missed and dispatch is not None),
                          missing_inputs=int(row["issue"] == "missing_input"), overruns=int(overrun),
                          deadline_misses=int(start is not None and finish > deadline),
                          end_to_end_misses=int(stale),
                          affected=int(not completed or overrun))
            counts.update(fields)
            modules[node].update(fields)
            if fields["affected"]:
                bins[planned//100000] += 1
    require(summary and terminal and summary["clock"] == "steady" and summary["mock"] is True,
            "missing or incompatible summary")
    require(summary["last_retired_us"] == last, "incorrect retirement time")
    if event_log:
        observed_identity = event_identity(summary)
        require(summary["supervised"] is True and summary["events"] is True and
                summary["timing_stopped"] is False and summary["degraded"] is degraded and not alerts and
                (identity is None or identity == observed_identity),
                "event stream requires a complete supervised run with matching identity")
        counts["verified_events"] = verified_events
    timed = summary.get("worker_time", False)
    require(type(timed) is bool and counts["worker_samples"] == (counts["started"] if timed else 0),
            "missing or unexpected worker samples")
    changes = check_cpu(summary, counts, peak, claims)
    offers = check_offers(summary.get("cpu", {}).get("adaptive_wait", {}), timers)
    require(summary.get("end_to_end_misses", 0) == counts["end_to_end_misses"],
            "inconsistent end-to-end misses")
    require(not counts["early_cancel"] or summary.get("timing_stopped") is True,
            "early cancellation without a timing stop")
    require(not counts["cancelled"] or summary.get("timing_stopped") is True or
            summary.get("degraded") is True, "cancellation without policy action")
    for key in ("tasks", "completed", "missed_slots", "missing_inputs", "overruns", "deadline_misses"):
        require(summary[key] == counts[key], f"inconsistent {key}")
    require(summary["timing_pass"] is (counts["affected"] == 0), "inconsistent timing verdict")
    require(summary["fault_events"] == len(faults) and
            summary["applied_events"] == sum(f["applied"] for f in faults), "inconsistent fault totals")
    for node, workload in summary["workloads"].items():
        require(node in modules and workload["runs"] + workload["gpu_errors"] == modules[node]["started"],
                f"inconsistent work count at {node}")
    for node, metrics in samples.items():
        if metrics["gpu"]:
            modules[node]["gpu_p99"] = percentile(metrics["gpu"], 99)
        keys = ["decision", "start", "handoff", "callback", "end_to_end"]
        if timed:
            keys.extend(("pre_body", "body", "thread_cpu_ns", "post_body", "retire", "return_to_retire"))
        for key in keys:
            values = metrics[key]
            modules[node][key+"_p99"] = percentile(values, 99)
            modules[node][key+"_max"] = max(values, default=None)
    for lane in lanes.values():
        lane.pop("streak", None)
    return dict(name=path.stem, summary=summary, counts=dict(counts), modules=dict(modules), lanes=dict(lanes),
                faults=faults, bins=dict(bins), pressure_transitions=changes, poll_offers=offers)



def show(value):
    return "—" if value is None else f"{value:,}"


def table(headers, rows):
    parts = ['<div class="scroll"><table><thead><tr>']
    parts.extend(f"<th>{s}</th>" for s in headers.split())
    parts.append("</tr></thead><tbody>")
    for row in rows:
        parts.append("<tr>")
        parts.extend(f"<td>{x}</td>" for x in row)
        parts.append("</tr>")
    return "".join(parts) + "</tbody></table></div>"


def pressure_bars(changes, end, width, count):
    # Use the retirement of the closing sample as the observable boundary.
    # Equal retirement times can contain multiple transitions of zero length.
    totals = [0]*count
    # Replay always starts inactive, so even indices open an interval.
    for i in range(0, len(changes), 2):
        start = changes[i]["retired_us"]
        until = changes[i+1]["retired_us"] if i+1 < len(changes) else end
        while start < until:
            index = start//width
            stop = min(until, (index+1)*width)
            totals[index] += stop-start
            start = stop
    return totals


def timeline(run):
    # Share the time axis through the last retirement, including drain time.
    bins = run["bins"]
    summary = run["summary"]
    end = summary["last_retired_us"]
    n = max((max(summary["horizon_us"], end)+99999)//100000, max(bins, default=0)+1)
    size = (n+99)//100
    bars = [0]*((n+size-1)//size)
    for index, count in bins.items():
        bars[index//size] += count
    peak = max(bars)
    marks = []
    for i, count in enumerate(bars):
        height = 100*count/(peak or 1)
        tip = f"{i*size*100}–{(i+1)*size*100} ms · {count}"
        marks.append(f'<span title="{tip}"><i style="height:{height:.2f}%"></i></span>')
    chart = (f'<h3>未完成或超预算的任务 · 每格 {size*100} ms · 峰值 {peak}</h3>'
             '<div class="bars">' + "".join(marks) + '</div>')
    p = summary.get("cpu", {}).get("adaptive_wait", {}).get("pressure")
    if not p:
        return chart
    width = size*100000
    active = pressure_bars(run["pressure_transitions"], end, width, len(bars))
    marks = []
    for i, duration in enumerate(active):
        tip = f"{i*size*100}–{(i+1)*size*100} ms · 压力模式 {duration:,} µs"
        marks.append(f'<span title="{tip}"><i style="height:{100*duration/width:.2f}%"></i></span>')
    return (chart + f'<h3>压力模式占每格的时间 · 按回收时刻估算 · 压力样本 {p["active_samples"]}/{p["samples"]}</h3>'
            '<div class="bars pressure">' + "".join(marks) + '</div>')


def details(run, index):
    s = run["summary"]
    c = run["counts"]
    rows = []
    for name, m in sorted(run["modules"].items(), key=lambda item: (-item[1]["affected"], item[0])):
        rows.append([escape(name)] + [show(m[key]) for key in (
            "tasks", "completed", "missed_slots", "worker_misses", "capacity_rejections", "overruns", "deadline_misses",
            "end_to_end_misses", "missing_inputs", "decision_p99", "handoff_p99", "start_p99",
            "start_max", "callback_p99", "end_to_end_p99")])
    body = table("节点 总计 完成 错槽 其中线程错槽 容量拒绝 超预算 超期 端到端超期 缺输入 决策P99 交接P99 启动P99 启动最大 执行P99 端到端P99", rows)
    workers = [[escape(name)] + [show(m[key]) for key in (
        "dispatched", "dispatch_misses", "worker_misses", "longest_worker_miss_streak",
        "capacity_rejections")] for name, m in sorted(run["lanes"].items())]
    extra = "<h3>工作线程交接</h3>" + table("通道 已交接 派发前错槽 交接后错槽 最长连续交接后错槽 容量拒绝", workers)
    if offers := run["poll_offers"]:
        policy = s["cpu"]["adaptive_wait"]["poll_policy"]
        rows = [[escape(name), show(m["contested"]), show(m["offered"]), show(m["longest_skip"])]
                for name, m in sorted(offers.items())]
        extra += (f"<h3>提前等待机会 · {policy}</h3><p>只统计有竞争的预约。获得机会后仍可能迟醒或回退。</p>"
                  + table("通道 参与次数 获得机会 最长连续未获机会", rows))
    if s.get("worker_time"):
        phases = [[escape(name)] + [show(m.get(key)) for key in (
            "pre_body_p99", "body_p99", "thread_cpu_ns_p99", "post_body_p99",
            "retire_p99", "return_to_retire_p99")] +
            [show(m.get(phase+"_overruns", 0)) for phase in ("pre_body", "body", "post_body")]
            for name, m in sorted(run["modules"].items())]
        extra += ("<h3>回调计时</h3><p>各列独立计算。返回到投递包含结果封装、抢占和等锁。"
                  "线程 CPU 时间不包含睡眠和被调度出去的时间。</p>" + table(
                      "节点 领命到入口P99µs 回调P99µs 线程CPUP99ns 返回到投递P99µs 投递到回收P99µs 返回到回收P99µs "
                      "入口前超预算 回调中超预算 返回后超预算", phases))
    if run["faults"]:
        events = [[escape(f["task"]), escape(f["action"]), "已执行" if f["applied"] else "未执行",
                   show(f["delay_us"]), escape(f["issue"] or "—")] for f in run["faults"]]
        extra += "<h3>注入事件</h3>" + table("任务 操作 注入状态 延时µs 运行诊断", events)
    if s["workloads"]:
        work = [[escape(name)] + [show(w[key]) for key in (
            "cpu_iterations", "memory_bytes", "gpu_bytes", "gpu_passes", "runs", "gpu_errors")]
                for name, w in s["workloads"].items()]
        extra += "<h3>附加负载</h3>" + table("节点 CPU轮数 内存字节 GPU字节 GPU轮数 完成负载 GPU未成功", work)
    gpu = [[escape(name)] + [show(m[key]) for key in (
        "gpu_grants", "gpu_completed", "gpu_cancelled", "gpu_expired", "gpu_late",
        "gpu_failed", "gpu_isolated", "gpu_rejected")] + [show(m.get("gpu_p99"))]
        for name, m in sorted(run["modules"].items()) if m.get("gpu_grants")]
    if gpu:
        extra += "<h3>GPU Exec</h3>" + table(
            "节点 授权 完成 取消 授权过期 完成超期 失败 隔离 拒绝 消费到完成P99µs", gpu)
    duration = s["horizon_us"]/1000000
    lead = s.get("wake_ahead_us", 0)
    waiting = f"提前唤醒 {int(lead)} µs"
    if a := s.get("cpu", {}).get("adaptive_wait"):
        waiting = (f'自适应 {a["min_us"]}–{a["max_us"]} µs · 工作线程轮询上限 {a["max_polling_workers"]}'
                   f' · 定时样本 {a["samples"]} · 轮询 {a["worker_polls"]} · 回退 {a["worker_fallbacks"]}')
        worker, p = a.get("worker_lead"), a.get("pressure")
        if worker:
            waiting += f' · 工作线程配置 {worker["min_us"]}–{worker["max_us"]} µs'
        if p:
            waiting += (f' · 调度偏差 ≥{p["late_us"]} µs {p["late"]}/{p["samples"]}'
                        f' · 压力模式进入 {p["entries"]} 次，退出 {p["exits"]} 次'
                        f' · 调整提前量 {p["adjustments"]}/{p["selections"]} 次')
            if "normal_polling_workers" in p:
                waiting += (f' · 常态名额 {p["normal_polling_workers"]}'
                            f' · 额外轮询 {p["extra_polls"]}/{p["extra_selections"]} 次')
        if worker or p:
            waiting += (f' · 调度实际 {a["dispatcher_min_us"]}–{a["dispatcher_max_us"]} µs'
                        f' · 工作线程实际 {a["worker_min_us"]}–{a["worker_max_us"]} µs')
        elif a["max_lead_us"]:
            waiting += f' · 实际提前量 {a["min_lead_us"]}–{a["max_lead_us"]} µs'
    if stats := s.get("receipts"):
        waiting += (f' · 工作线程直接回收 {stats["inline_retired"]}/{c["dispatched"]}'
                    f' · 回执路径取得调度锁 {stats["scheduler_syncs"]} 次')
    if "verified_events" in c:
        waiting += f' · 已对账监督事件 {c["verified_events"]} 条'
    if cap := s.get("cpu", {}).get("admission"):
        waiting += (f' · 在途峰值 {cap["peak_in_flight"]}/{cap["max_in_flight"]}'
                    f' · CPU 余量要求 {cap["reserve_cpus"]} · 容量拒绝 {c["capacity_rejections"]}')
    mode = "跨进程监督" if s.get("supervised") else "本地调度"
    if s.get("degraded"):
        mode += " · 已降级"
    if s.get("timing_stopped"):
        mode += " · 超时停止"
    return (f'<details id="run{index}" {"open" if index==0 else ""}><summary>{escape(run["name"])}'
            f' · {mode} · 计划 {duration:g} s · {show(c["affected"])} 个任务未完成或超预算</summary>'
            f'<p>{escape(s["revision"])} · 计划 {escape(s["plan"])} · {waiting} · '
            f'最后回收 {show(s["last_retired_us"])} µs</p>'
            + timeline(run) + "<h3>节点时延与终态 · µs</h3>" + body + extra + "</details>")


def render(runs):
    overview = []
    for run in runs:
        s, c = run["summary"], run["counts"]
        verdict = '<strong class="ok">通过</strong>' if s["timing_pass"] else '<strong>未通过</strong>'
        overview.append([escape(run["name"]), f'{s["horizon_us"]/1000000:g}', show(c["tasks"]),
                         show(c["completed"]), f'{c["completed"]/c["tasks"]:.2%}',
                         show(c["missed_slots"]), show(c["overruns"]), show(c["deadline_misses"]),
                         show(c["missing_inputs"]), show(c["cancelled"]),
                         f'{s["applied_events"]}/{s["fault_events"]}', verdict])
    return """<!doctype html>
<html lang="zh-CN"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Andormu Edge · Mock 计时报告</title>
<style>
*{box-sizing:border-box}body{margin:auto;padding:3vw;max-width:1450px;background:#f4f6f9;color:#142c3c;
font:15px/1.6 system-ui,sans-serif;font-variant-numeric:tabular-nums}
h1{font-size:clamp(22px,3vw,34px);margin:6px 0}h3{font-size:15px;margin:22px 0 6px}
header{color:#17675f;font-weight:700;letter-spacing:2px}p{color:#48616f;margin:6px 0 16px}
section,details{background:white;border-radius:12px;padding:16px;margin:16px 0}
summary{cursor:pointer;font-size:17px;font-weight:600}
.scroll{overflow-x:auto}table{width:100%;border-collapse:collapse;white-space:nowrap;font-size:14px}
td,th{text-align:right;padding:7px 9px;border-bottom:1px solid #e6edf2}
th{background:#edf4f6}td:first-child,th:first-child{text-align:left;font-weight:600}
tr:hover{background:#f5f9fc}strong{color:#ab3823}.ok{color:#126451}
.bars{display:flex;align-items:end;height:70px;background:#f6f8fa;border-bottom:1px solid #b0bec7;gap:1px}
.bars span{height:100%;flex:1;display:flex;align-items:end}.bars i{width:100%;background:#cc6330}
.bars span:hover{background:#e3eaee}
.bars.pressure{height:36px}.bars.pressure i{background:#17675f}
</style>
<header>ANDORMU EDGE / MOCK</header><h1>主机计时报告</h1>
<p>单调时钟 · 严格检查要求全部实例完成且未超预算。故障注入可能有意造成拒绝。结果只代表本次主机测量。</p>
<section>""" + table("测量 秒 任务 完成 完成率 错槽 超预算 超期 缺输入 取消 已注入/配置 计时检查", overview) + """
</section><p>点击测量名称展开详情。超期与超预算可能重叠。交接、启动及执行时延仅统计实际启动的回调，错槽单列。P99 采用升序第 ⌈0.99 × 样本数⌉ 项。</p>""" + "".join(
        details(run, i) for i, run in enumerate(runs)) + "</html>"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("traces", type=Path, nargs="+")
    parser.add_argument("--html", type=Path)
    parser.add_argument("--json", type=Path)
    parser.add_argument("--event-log", type=Path, help="cross-check a single supervised --events log")
    parser.add_argument("--require-pass", action="store_true", help="return 3 if any timing check failed")
    args = parser.parse_args()
    if args.event_log and len(args.traces) != 1:
        parser.error("--event-log requires exactly one trace")
    outputs = [p.resolve() for p in (args.html, args.json) if p]
    inputs = [*args.traces, args.event_log] if args.event_log else args.traces
    if len(outputs) != len(set(outputs)) or set(outputs).intersection(p.resolve() for p in inputs):
        parser.error("output paths must be distinct from each other and all inputs")
    try:
        runs = [measure(path, args.event_log) for path in args.traces]
        for run in runs:
            s = run["summary"]
            print(f'{run["name"]}: completed={s["completed"]}/{s["tasks"]} '
                  f'missed={s["missed_slots"]} overrun={s["overruns"]} timing_pass={s["timing_pass"]}')
            if args.event_log:
                print(f'verified_events={run["counts"]["verified_events"]}')
        if args.html:
            args.html.write_text(render(runs), encoding="utf-8")
        if args.json:
            args.json.write_text(json.dumps(runs, indent=2), encoding="utf-8")
        if args.require_pass and any(not run["summary"]["timing_pass"] for run in runs):
            return 3
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as exc:
        print(f"Invalid measurement or output: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
