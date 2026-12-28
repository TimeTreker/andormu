"""Locate the first observed boundary overrun in stream_takeover JSON Lines."""
import argparse
from bisect import bisect_left
from collections import Counter, defaultdict
import json
from pathlib import Path
from statistics import median

if __package__:
    from .stream_takeover import WINDOWS, block_size, check_events, check_exit_usage, check_footprint, check_master_wait, check_promotion, check_storage, check_worker_exits, trial
else:
    from stream_takeover import WINDOWS, block_size, check_events, check_exit_usage, check_footprint, check_master_wait, check_promotion, check_storage, check_worker_exits, trial


def boundary(row, limit):
    """Return an observation, never infer the duration of an unfinished stage."""
    if row["result"] == "no_cut":
        return "no_cut_" + str(row.get("failed_version", "unknown"))
    before = [row[s + "_us"] for s in ("collect", "save", "observer", "master_exit", "worker_reap")]
    after = [row[s + "_us"] for s in ("verify", "restore", "intent")]
    if (min(before) < 0 or min(after) < -1 or
            min(row["file_sync_us"], row["directory_sync_us"]) < 0 or
            row["file_sync_us"] + row["directory_sync_us"] > row["save_us"] or
            any(a == -1 and b != -1 for a, b in zip(after, after[1:])) or
            (row["result"] == "resumed" and row["first_start_us"] < 0)):
        raise ValueError("invalid stage sequence")
    remaining = row["collecting_slack_us"]
    if remaining <= 0:
        return "collecting"
    for stage in ("collect", "save", "observer", "master_exit", "worker_reap",
                  "verify", "restore", "intent"):
        cost = row[stage + "_us"]
        if stage == "verify" and "promotion" in row:
            # No overlap with reaping. The lock through load stages are
            # contained in verify, even when it never reported completion.
            p = row["promotion"]
            remaining -= p["release_gap_us"]
            if remaining <= 0:
                return "release_gap"
            elapsed = 0
            for phase in ("lock", "identity", "sync", "load"):
                duration = p[phase + "_us"]
                if duration == -1:
                    return "incomplete_" + phase
                elapsed += duration
                if remaining <= elapsed:
                    return "promotion_" + phase
        if cost == -1:
            return "incomplete_" + stage
        remaining -= cost
        if remaining <= 0:
            return stage
    if row["result"] == "rejected":
        return "after_intent"
    return "resumed" if row["first_start_us"] <= limit else "start_late"


def primary_boundary(row, mode):
    """Locate the original activation time in the failed primary window's trace."""
    version = row.get("failed_version")
    limit = WINDOWS[mode]
    history = row.get("handoffs")
    if ((version is not None and not 1 <= version <= limit) or
            (history is not None and [h["version"] for h in history] != list(range(2, (version or 1)+1)))):
        raise ValueError("wrong failed window or predecessor sequence")
    # Older captures have neither the failed-window diagnostic nor grant timings.
    if version is None or "grant_slack_us" not in row:
        if history:
            raise ValueError("missing primary grant")
        return "unobserved"
    grant = row["grant_slack_us"]
    if version == 1:
        return "initial_early" if grant > 0 else "initial_late"
    if not history:
        return "unobserved"
    h = history[-1]
    slack = h["prior_durable_slack_us"]
    start, duration, ready, guard = (h[k + "_us"] for k in ("intent_begin", "intent", "ready", "guard"))
    end = start + duration
    if (min(start, duration, ready) < 0 or guard < max(end, ready) or
            slack - guard != grant or grant != h["grant_slack_us"] or
            slack != row["prior_durable_slack_us"] or guard != row["durable_to_guard_us"] or
            row["prior_version"] != version - 1 or h["intent_after_ready_us"] != max(0, end - ready)):
        raise ValueError("inconsistent primary grant")
    keys = ("prior_collecting_slack_us", "prior_collect_us", "prior_save_us",
            "prior_file_sync_us", "prior_directory_sync_us")
    available, collect, save, file, directory = (row[k] for k in keys)
    if (min(collect, save, file, directory) < 0 or file + directory > save or
            available - collect - save != slack or
            (any(k in h for k in keys) and any(h.get(k) != row[k] for k in keys))):
        raise ValueError("inconsistent preceding primary checkpoint")
    if grant > 0:
        return "grant_early"
    if available <= 0:
        return "collecting"
    if available <= collect:
        return "collect"
    if slack <= 0:
        return "save"
    if slack <= start:
        return "before_intent"
    # Ready and the new intent overlap. Never add their wall times.
    if slack <= min(end, ready):
        return "intent_and_ready"
    if slack <= end:
        return "intent"
    if slack <= ready:
        return "ready"
    return "guard"


def crossed_barrier(row, stage):
    """Refine the first exhausted save or marker, not every slow sync."""
    if stage == "intent" and "standby_intent" in row:
        remaining = (row["release_slack_us"] - row["promotion"]["release_gap_us"]
                     - row["verify_us"] - row["restore_us"])
        for stamp, phase in (("file_begin", "before_file"), ("file_end", "file_sync"),
                             ("closing", "before_close"), ("renaming", "close"),
                             ("renamed", "rename"), ("directory_begin", "before_directory"),
                             ("directory_end", "directory_sync")):
            if stamp == "renaming" and row["standby_intent"].get("mode") == "rewrite_4k":
                return "standby_intent_after_rewrite"
            if remaining <= row["standby_intent"][stamp + "_us"]:
                return "standby_intent_" + phase
        return "standby_intent_after_directory"
    if "barriers" not in row or stage not in ("save", "intent", "intent_and_ready"):
        return None
    if row["result"] != "no_cut" and stage != "save":
        return None  # Earlier probes omitted the standby marker.
    if stage == "save":
        prefix = "prior_" if row["result"] == "no_cut" else ""
        remaining = row[prefix + "collecting_slack_us"] - row[prefix + "collect_us"]
        span = row["barriers"]["save"][-1]
    else:
        h = row["handoffs"][-1]
        remaining = h["prior_durable_slack_us"] - h["intent_begin_us"]
        span = row["barriers"]["marker"][-1]
    for key, name in (("file_begin", "before_file"), ("file_end", "file_sync")):
        if remaining <= span[key + "_us"]:
            return stage + "_" + name
    if span.get("rewrite"):
        return stage + "_after_file"
    phase = "seal" if "seal" in span else "directory"
    start = span["seal"]["begin_us"] if "seal" in span else span["directory_begin_us"]
    end = span["seal"]["end_us"] if "seal" in span else span["directory_end_us"]
    if remaining <= start:
        return stage + "_before_" + phase
    return stage + "_" + phase + "_sync" if remaining <= end else stage + "_after_" + phase


def checkpoint_sync(row, mode):
    """Emit every observed save once, including predecessors of a failed window."""
    last = WINDOWS[mode]
    committed = row["result"] != "no_cut"
    version = last if committed else row.get("failed_version")
    history = row.get("handoffs", [])
    if (type(version) is not int or not 1 <= version <= last or
            not isinstance(history, list) or len(history) != version - 1):
        raise ValueError("incomplete checkpoint history")
    for i, h in enumerate(history, 1):
        fields = ("version", "prior_collecting_slack_us", "prior_collect_us", "prior_save_us",
                  "prior_file_sync_us", "prior_directory_sync_us", "prior_durable_slack_us",
                  "guard_us", "grant_slack_us")
        if not isinstance(h, dict) or any(type(h.get(k)) is not int for k in fields):
            raise ValueError("missing checkpoint timing")
        grant_version, available, collect, save, file, directory, slack, guard, grant = (
            h[k] for k in fields)
        if (grant_version != i + 1 or min(collect, save, file, directory, guard) < 0 or
                file + directory > save or available - collect - save != slack or slack - guard != grant):
            raise ValueError("inconsistent checkpoint timing")
        yield i, False, file, directory
    if committed:
        # boundary() has already checked the target against its save time.
        if any(type(row[k]) is not int for k in ("file_sync_us", "directory_sync_us")):
            raise ValueError("invalid target sync timing")
        yield version, True, row["file_sync_us"], row["directory_sync_us"]


def latency_stats(samples, threshold):
    """Nearest-rank percentiles over individual saves, including pre-failure windows."""
    values = sorted(samples)
    return dict(observed=len(values), p50_us=values[(len(values)-1)//2],
                p95_us=values[(95*len(values)-1)//100], p99_us=values[(99*len(values)-1)//100],
                max_us=values[-1], at_least=sum(v >= threshold for v in values))


def pair_outcome(a, b):
    return ("both" if b else "a_only") if a else ("b_only" if b else "neither")


def primary_rewrite(row, version):
    markers = row.get("barriers", {}).get("marker", [])
    return version <= len(markers) and markers[version-1].get("rewrite", False)


def compare_handoffs(pairs, depth, a, b, threshold):
    """Compare the same two primary saves, never a target cut or a standby."""
    for version in range(1, depth):
        group = pairs[depth, version]
        samples = []
        for row in (a, b):
            history = row.get("handoffs", [])
            if version > len(history):
                samples.append(None)
                continue
            h = history[version-1]
            sample = dict(file=h["prior_file_sync_us"] >= threshold,
                          durable_overdue=h["prior_durable_slack_us"] <= 0,
                          grant_overdue=h["grant_slack_us"] <= 0)
            if "intent_directory_sync_us" in h:
                if primary_rewrite(row, version):
                    sample["rewrite"] = h["intent_file_sync_us"] >= threshold
                else:
                    sample["directory"] = h["intent_directory_sync_us"] >= threshold
            if "storage" in row:
                phase = row["storage"][version-1]
                if phase.get("intent_stage") != "reuse_4k":
                    sample["prewrite"] = phase["intent_sync_us"] >= threshold
                sample["wait"] = phase["wait_to_collect_us"] >= threshold
            samples.append(sample)
        left, right = samples
        group["reached"][pair_outcome(left is not None, right is not None)] += 1
        if left is not None and right is not None:
            # Older captures may omit a phase. Never infer a fast zero.
            for key in sorted(left.keys() & right.keys()):
                group[key][pair_outcome(left[key], right[key])] += 1


def activity_stats(samples, threshold):
    # Wall time is truncated to microseconds. The difference includes
    # descheduling and instrumentation as well as time sleeping in the kernel.
    stats = {}
    for index, name in enumerate(("file", "directory")):
        for slow in (False, True):
            rows = [(elapsed[index], a[name]) for elapsed, a in samples
                    if (elapsed[index] >= threshold) == slow and a and a[name] is not None]
            if not rows:
                continue
            stats.setdefault(name, {})["at_least" if slow else "below"] = dict(
                count=len(rows),
                median_cpu_ns=median(s["cpu_ns"] for _, s in rows),
                median_wall_minus_cpu_ns=median(max(0, t*1000-s["cpu_ns"]) for t, s in rows),
                voluntary=sum(s["voluntary"] > 0 for _, s in rows),
                involuntary=sum(s["involuntary"] > 0 for _, s in rows))
    return stats


def intent_queue(h):
    """Check that planner queuing covers the suffix before marker work starts."""
    phases = ("prior_observer_us", "observer_to_prepare_us", "prepare_us",
              "sent_to_queue_us", "queue_to_intent_us")
    start, ready = h.get("intent_begin_us"), h.get("ready_us")
    if (any(type(h.get(key)) is not int or h[key] < 0 for key in phases) or
            type(start) is not int or type(ready) is not int or
            start != sum(h[key] for key in phases) or start - h["queue_to_intent_us"] > ready or
            type(h.get("observer_to_intent_us")) is not int or
            h["observer_to_intent_us"] != start - h["prior_observer_us"]):
        raise ValueError("inconsistent planner intent queue")
    return h["queue_to_intent_us"]


def intent_slack(h, marker):
    """Remaining primary activation budget. Ready and marker work can overlap."""
    wait = intent_queue(h)
    keys = ("version", "prior_durable_slack_us", "intent_us", "guard_us", "grant_slack_us")
    if (any(type(h.get(k)) is not int for k in keys) or
            any(type(marker.get(k)) is not int for k in ("version", "directory_begin_us", "directory_end_us"))):
        raise ValueError("missing primary marker timing")
    start, ready = h["intent_begin_us"], h["ready_us"]
    begin, end = marker["directory_begin_us"], marker["directory_end_us"]
    barrier = "directory"
    if marker.get("rewrite"):
        if (begin, end) != (-1, -1) or any(type(marker.get(k)) is not int for k in ("file_begin_us", "file_end_us")):
            raise ValueError("invalid primary rewrite timing")
        begin, end = marker["file_begin_us"], marker["file_end_us"]
        barrier = "rewrite"
    slack, guard = h["prior_durable_slack_us"], h["guard_us"]
    done = start + h["intent_us"]
    if (marker["version"] != h["version"] or not 0 <= begin <= end <= h["intent_us"] or
            guard < max(ready, done) or slack - guard != h["grant_slack_us"]):
        raise ValueError("inconsistent primary marker timing")
    observed = h["prior_observer_us"]
    preparing = observed + h["observer_to_prepare_us"]
    points = dict(durable=0, observed=observed, preparing=preparing,
                  prepare_sent=preparing+h["prepare_us"], queued=start-wait, intent_begin=start,
                  intent_end=done, ready=ready, both=max(done, ready), guard=guard)
    points[barrier + "_begin"] = start + begin
    points[barrier + "_end"] = start + end
    return {name: slack - elapsed for name, elapsed in points.items()}


def primary_margins(rows):
    """Follow the intent branch first. Ready can expire in parallel with it."""
    crossings, branches = Counter(), Counter()
    barrier = "rewrite" if "rewrite_begin" in rows[0] else "directory"
    path = ("durable", "observed", "preparing", "prepare_sent", "queued", "intent_begin",
            barrier + "_begin", barrier + "_end", "intent_end", "both", "guard")
    for row in rows:
        crossings[next((k for k in path if row[k] <= 0), "positive")] += 1
        late = [k for k in ("intent_end", "ready") if row[k] <= 0]
        branches["both" if len(late) == 2 else late[0] if late else "neither"] += 1
    return dict(stages=slack_stats(rows), first_nonpositive=dict(crossings), late_branches=dict(branches))


def prewrite_sample(row, version, target):
    """Join a completed prewrite to its own save, using checked version order."""
    if "storage" not in row:
        return None
    phase = row["storage"][version-1]
    lead = phase["staged_lead_us"]
    # Requested after drain. The interval can also contain other planner work.
    # Reconstruct the margin to the next activation, including signed
    # overruns. The handoff records the successor's version.
    available = (row["collecting_slack_us"] if target else
                 row["handoffs"][version-1]["prior_collecting_slack_us"])
    sample = dict(stage_us=phase["stage_us"], staged_lead_us=lead,
                  stage_begin_slack_us=available + lead + phase["stage_us"],
                  stage_end_slack_us=available + lead,
                  request_slack_us=available + phase["wait_to_collect_us"],
                  pending_us=max(0, phase["wait_to_collect_us"]-lead),
                  window_sync_us=phase["window_sync_us"])
    if phase.get("intent_stage") != "reuse_4k":
        sample["intent_sync_us"] = phase["intent_sync_us"]
    if "reserve_offset_us" in phase:
        sample["reserve_offset_us"] = phase["reserve_offset_us"]
        sample["reservation_us"] = phase["stage_us"] - phase["reserve_offset_us"]
    if "barriers" in row:
        collect = row["collect_us"] if target else row["handoffs"][version-1]["prior_collect_us"]
        start = row["barriers"]["save"][version-1]["file_begin_us"]
        sample["stage_end_to_file_us"] = lead + collect + start
    return sample


def prewrite_stats(samples):
    stats = dict(saves=len(samples), traced=sum(s is not None for s in samples))
    for name in ("stage_us", "staged_lead_us", "pending_us", "intent_sync_us", "window_sync_us",
                 "stage_begin_slack_us", "stage_end_slack_us", "request_slack_us",
                 "reserve_offset_us", "reservation_us", "stage_end_to_file_us"):
        values = [s[name] for s in samples if s is not None and name in s]
        if values:
            stats[name] = dict(count=len(values), minimum=min(values), median=median(values),
                               maximum=max(values))
            if name == "pending_us":
                stats["pending"] = sum(v > 0 for v in values)
    return stats


def check_coverage(row, mode):
    """New extended captures always include the full coverage of a committed target."""
    expected = WINDOWS[mode]
    if row["result"] == "no_cut":
        if ("ready_to_collect_us" in row or "overlap_us" in row or
                not 1 <= row.get("failed_version", 1) <= expected):
            raise ValueError("unexpected coverage on a failed cut")
        return
    leads, overlaps = row.get("ready_to_collect_us"), row.get("overlap_us")
    if (not isinstance(leads, list) or not isinstance(overlaps, list) or
            len(leads) != expected or len(overlaps) != expected-1 or
            any(type(t) is not int or t < 0 for t in leads + overlaps) or
            leads[-1] != row["ready_slack_us"] - row["collecting_slack_us"]):
        raise ValueError("incomplete or inconsistent extended coverage")


def slack_path(row):
    """Measured signed slack. Stop at the first unobserved completion."""
    if row["result"] == "no_cut":
        return {}
    fields = ("collecting_slack", "collect", "save", "observer", "master_exit", "worker_reap",
              "reap", "release_slack", "verify", "restore", "intent")
    if any(type(row[field + "_us"]) is not int for field in fields):
        raise ValueError("invalid handoff sample")
    remaining = row["collecting_slack_us"]
    path = dict(collecting=remaining)
    for stage in ("collect", "save", "observer", "master_exit", "worker_reap"):
        remaining -= row[stage + "_us"]
        path[stage] = remaining
    if "promotion" not in row:
        return path  # Older traces do not give the gap before verification.
    p = row["promotion"]
    remaining -= p["release_gap_us"]
    path["release_gap"] = remaining
    # Loss notification is inside master_exit. Lock through load are inside
    # verification. Do not subtract any nested interval twice.
    inside = remaining
    for stage in ("lock", "identity", "sync", "load"):
        cost = p[stage + "_us"]
        if cost == -1:
            return path
        inside -= cost
        path["promotion_" + stage] = inside
    for stage in ("verify", "restore", "intent"):
        cost = row[stage + "_us"]
        if cost == -1:
            return path
        remaining -= cost
        path[stage] = remaining
    return path


def slack_stats(paths):
    values = defaultdict(list)
    for path in paths:
        for stage, sample in path.items():
            values[stage].append(sample)
    return {k: dict(observed=len(v), positive=sum(n > 0 for n in v),
                    min_us=min(v), median_us=median(v), max_us=max(v))
            for k, v in values.items()}


def elapsed_stats(paths):
    """Charge each measured microsecond once, up to the last observed stage."""
    values = defaultdict(list)
    for path in paths:
        previous = path["collecting"]
        for stage, remaining in path.items():
            if stage == "collecting":
                continue
            if remaining > previous:
                raise ValueError("increasing takeover margin")
            # Verification includes lock, identity, directory sync and load.
            # Differencing leaves only the time outside those four intervals.
            name = "verify_remainder" if stage == "verify" else stage
            values[name].append(previous - remaining)
            previous = remaining
    return duration_stats(values)


def duration_stats(values):
    return {k: dict(observed=len(v), min_us=min(v), median_us=median(v),
                    p95_us=sorted(v)[(95 * len(v) - 1) // 100], max_us=max(v))
            for k, v in values.items()}


def restore_parts(row):
    """Supervisor observations in receive order, nested inside restore."""
    stamps = row["standby_restore"]
    sent, acked = stamps["sent_us"], stamps["acked_us"]
    return {"send": sent[-1], "first_ack": acked[0] - sent[-1],
            "remaining_acks": acked[-1] - acked[0], "return": row["restore_us"] - acked[-1]}


def compare_restores(pairs, depth, a, b):
    # Keep single-sided and missing observations out of paired durations.
    group = pairs[depth]
    left, right = "standby_restore" in a, "standby_restore" in b
    group["traced"][pair_outcome(left, right)] += 1
    if left and right:
        x, y = restore_parts(a), restore_parts(b)
        x["total"], y["total"] = a["restore_us"], b["restore_us"]
        for key in x:
            group[key]["a_faster" if x[key] < y[key] else "b_faster" if x[key] > y[key] else "tie"] += 1


def commit_margins(rows, exits=None):
    """Group by signed headroom before observing the old master's exit.

    The marker cohort is a subset. Keep earlier rejections in the total
    and never infer a directory duration from a missing observation.
    """
    groups = defaultdict(list)
    if exits is not None and len(exits) != len(rows):
        raise ValueError("unmatched exit and commit attempts")
    for index, (path, passed, marker) in enumerate(rows):
        exit_row = exits[index] if exits is not None else None
        if exit_row is not None and (exit_row[0] == "no_cut") != (not path):
            raise ValueError("unmatched commit status")
        if not path:
            continue  # no_cut has no measured target commit
        band = bisect_left((0, 2000, 2500, 2750, 3000), path["save"])
        groups[band].append((path, passed, marker, exit_row))
    labels = ("expired", "1_2000", "2001_2500", "2501_2750", "2751_3000", "over_3000")
    result = {}
    for band, samples in sorted(groups.items()):
        times, margins = defaultdict(list), []
        outcomes = Counter()
        observed_exits = defaultdict(list)
        for path, passed, marker, exit_row in samples:
            start = path["save"]
            master = path["observer"]
            exited = path["master_exit"]
            reaped = path["worker_reap"]
            if not start >= master >= exited >= reaped:
                raise ValueError("increasing exit margin")
            times["observer"].append(start-master)
            times["master_exit"].append(master-exited)
            times["worker_reap"].append(exited-reaped)
            times["commit_to_reap"].append(start-reaped)
            if exit_row is not None:
                sample = exit_row[1]
                if (sample["observer_us"], sample["master_exit_us"], sample["worker_reap_us"],
                    sample["release_slack_us"]) != (start-master, master-exited, exited-reaped, reaped):
                    raise ValueError("unmatched commit and exit timing")
                if "directory_begin_slack_us" in sample and (marker is None or
                        sample["directory_begin_slack_us"] != marker["directory_begin"] or
                        sample.get("directory_end_slack_us") != marker["directory_end"]):
                    raise ValueError("unmatched directory and exit timing")
            if marker is None:
                outcomes["untraced"] += 1
                if exit_row is not None:
                    observed_exits["untraced"].append(exit_row)
                continue
            begin, end = marker["directory_begin"], marker["directory_end"]
            if not reaped >= path["restore"] >= begin >= end or (passed and end <= 0):
                raise ValueError("inconsistent directory margin")
            times["reap_to_directory"].append(reaped-begin)
            times["directory"].append(begin-end)
            margins.append(dict(commit=start, reaped=reaped, begin=begin, end=end))
            # Zero remaining is late. Record the shortfall for this
            # barrier alone. Later checks and grants also need headroom.
            if end <= 0:
                times["shortfall"].append(1-end)
            outcome = ("expired_before" if begin <= 0 else "crossed" if end <= 0 else
                       "passed" if passed else "rejected_after")
            outcomes[outcome] += 1
            if exit_row is not None:
                observed_exits[outcome].append(exit_row)
        result[labels[band]] = dict(observed=len(samples), passed=sum(ok for _, ok, _, _ in samples),
                                    outcomes=dict(outcomes), elapsed=duration_stats(times),
                                    directory_margins=slack_stats(margins))
        if observed_exits:
            result[labels[band]]["exits_by_outcome"] = {
                k: exit_stats(items) for k, items in sorted(observed_exits.items())}
    return result


def restore_margins(rows, exits=None):
    """Compare complete restore observations, including rejected and untraced intents."""
    groups = defaultdict(list)
    observations = defaultdict(list)
    if exits is not None and len(exits) != len(rows):
        raise ValueError("unmatched exit and restore attempts")
    for index, (path, passed, marker) in enumerate(rows):
        if "restore" not in path:
            continue
        remaining = path["restore"]
        band = bisect_left((0, 250, 500, 1000), remaining)
        groups[band].append((path, passed, marker))
        if exits is not None:
            observations[band].append(exits[index])
    labels = ("expired", "1_250", "251_500", "501_1000", "over_1000")
    result = {}
    for band, samples in sorted(groups.items()):
        paths = [path for path, _, _ in samples]
        markers = [m for _, _, m in samples if m]
        stats = dict(observed=len(paths), passed=sum(ok for _, ok, _ in samples),
                     elapsed=elapsed_stats(paths), traced=len(markers))
        if markers:
            # Signed margins decrease along the path. Exactly zero is late.
            # These phases are inside elapsed.intent, never additional costs.
            stats.update(
                entered_positive=sum(m["directory_begin"] > 0 for m in markers),
                crossed_directory=sum(m["directory_begin"] > 0 >= m["directory_end"] for m in markers),
                finished_positive=sum(m["directory_end"] > 0 for m in markers),
                phases=duration_stats({
                    "rename": [m["renaming"] - m["renamed"] for m in markers],
                    "directory": [m["directory_begin"] - m["directory_end"] for m in markers],
                }))
        if exits is not None:
            stats["exit_metrics"] = exit_stats(observations[band])["metrics"]
        result[labels[band]] = stats
    return result


def presync_metrics(row):
    """Project the standby barrier onto the observed exit interval, once per cut."""
    if "presync" not in row:
        return {}
    # Presync timestamps are relative to durable commit. The exit clock
    # starts after the observer. A concurrent job may outlast the whole group.
    start, end = (row["presync"][field] for field in ("begin_us", "end_us"))
    exit_start = row["observer_us"]

    master = exit_start + row["master_exit_us"]

    def overlap(a, b):
        return max(0, min(b, master) - max(a, exit_start))

    metrics = dict(standby_presync_us=end - start, exit_presync_overlap_us=overlap(start, end))
    if job := row.get("presync_job"):
        group = row["reap_us"]
        metrics.update(presync_dispatch_us=start - job["queued_us"],
                       worker_presync_overlap_us=max(0, min(end, group) - max(start, master)),
                       presync_after_group_us=max(0, end - max(start, group)),
                       group_to_barriers_us=max(0, end - group),
                       presync_join_delay_us=job["joined_us"] - max(group, end))
    if pair := row.get("presync_pair"):
        a, b = pair["image_begin_us"], pair["image_end_us"]
        c, d = pair["directory_begin_us"], pair["directory_end_us"]
    elif split := row.get("presync_split"):
        a, b = start, split["image_end_us"]
        c, d = split["directory_begin_us"], end
    else:
        return metrics  # Combined timestamps only on historical probes.
    metrics.update(presync_directory_us=d - c, exit_directory_overlap_us=overlap(c, d))
    if b >= 0:
        # The common interval is counted by each barrier. Report the
        # intersection and any idle gap separately, including at exit.
        left, right = max(a, c), min(b, d)
        metrics.update(presync_image_us=b - a, exit_image_overlap_us=overlap(a, b),
                       presync_concurrent_us=max(0, right - left),
                       exit_concurrent_us=overlap(left, right),
                       presync_gap_us=max(0, left - right),
                       exit_gap_overlap_us=overlap(right, left))
    return metrics


def exit_intervals(row):
    """Keep observed waits, nested I/O and leased load on their own clocks."""
    metrics = presync_metrics(row)
    if image := row.get("load_image"):
        metrics["load_image_us"] = image["end_us"] - image["begin_us"]
    if wait := row.get("master_wait"):
        # Clip a waiter already blocked before exit. A concurrent sync
        # can span both wait entry and observation. Never add it twice.
        entry = max(0, row.get("parent_wait", {}).get("entered_us", wait["begin_us"]))
        metrics.update(exit_to_wait_us=entry, exit_wait_us=wait["observed_us"] - entry,
                       wait_to_reap_us=row["master_exit_us"] - wait["observed_us"])
        # Separate the parent's instrumentation from the gap after the
        # final barrier, clipping all three intervals at exit start.
        sampled = max(0, wait["begin_us"])
        if "parent_wait" in row:
            metrics["exit_wait_setup_us"] = entry - sampled
        if "presync_job" in row:
            begin = row["presync"]["begin_us"] - row["observer_us"]
            end = row["presync"]["end_us"] - row["observer_us"]
            metrics["wait_presync_overlap_us"] = max(0, min(end, wait["observed_us"]) - max(entry, begin))
        elif "exit_presync_overlap_us" in metrics:
            start, end = row["presync"]["begin_us"], row["presync"]["end_us"]
            metrics["exit_before_presync_us"] = max(0, start - row["observer_us"])
            metrics["exit_presync_to_wait_us"] = sampled - max(0, end - row["observer_us"])
            metrics["exit_before_wait_other_us"] = entry - metrics["exit_presync_overlap_us"]
    return metrics


def exit_sample(row):
    """Attribute the first exhausted margin to observed waits, never to death order."""
    if row["result"] == "no_cut":
        return "no_cut", {}
    sample = {k: row[k] for k in ("observer_us", "master_exit_us", "worker_reap_us",
                                  "reap_us", "release_slack_us")}
    sample.update(exit_intervals(row))
    if wait := row.get("master_wait"):
        # Reconstruct signed margins backwards from the same wait4 return.
        # For an early waiter, entry is the start of the exit interval.
        reaped = row["release_slack_us"] + row["worker_reap_us"]
        sample["observed_slack_us"] = reaped + sample["wait_to_reap_us"]
        sample["wait_entry_slack_us"] = sample["observed_slack_us"] + sample["exit_wait_us"]
        if parent := row.get("parent_wait"):
            # Counter deltas include pre-exit waiting and sampling. Do not
            # subtract them from the post-exit path or impute missing data.
            sample["parent_before_us"] = parent["entered_us"] - wait["begin_us"]
            sample["parent_waitid_us"] = wait["observed_us"] - parent["entered_us"]
            sample["parent_after_us"] = parent["sampled_us"] - wait["observed_us"]
            sample["parent_pre_exit_us"] = max(0, -wait["begin_us"])
            if parent["queue_ns"] is not None:
                sample["parent_queue_ns"] = parent["queue_ns"]
            for name, value in (parent["activity"] or {}).items():
                sample["parent_" + name] = value
    if hint := row.get("retiring_hint"):
        sample["commit_to_sample_us"] = row["observer_us"] - hint["to_exit_us"]
        sample["sample_to_exit_us"] = hint["to_exit_us"]
        if hint["age_us"] >= 0:
            sample["retiring_hint_age_us"] = hint["age_us"]
    for field, value in row.get("master_footprint", {}).items():
        sample["master_" + field] = value
    # Loss notification is nested inside wait4. Neither it nor the
    # process-wide rusage delta is an additional wall-clock interval.
    notice = row.get("promotion", {}).get("loss_notice_us", -1)
    if notice >= 0:
        # Alternative endpoints relative to durable commit. These values
        # overlap observer and exit, and never extend the serial path.
        sample["commit_to_notice_us"] = row["observer_us"] + notice
        sample["notice_slack_us"] = row["release_slack_us"] + row["reap_us"] - sample["commit_to_notice_us"]
        sample["master_to_notice_us"] = notice
        sample["notice_to_reap_us"] = row["master_exit_us"] - notice
    if pair := row.get("exit_usage"):
        for key in ("cpu_us", "voluntary", "involuntary", "minor_faults", "major_faults",
                    "input_blocks", "output_blocks"):
            sample["master_" + key] = pair["after"][key] - pair["before"][key]
    # Join only observations of this attempt. Loss notification, waitpid
    # returns and directory sync are endpoints on the original clock.
    # Missing promotion or worker samples must not imply zero latency.
    released = row["release_slack_us"]
    if (marker := row.get("standby_intent")) and "directory_begin_us" in marker:
        restored = released - row["promotion"]["release_gap_us"] - row["verify_us"] - row["restore_us"]
        begin = restored - marker["directory_begin_us"]
        end = restored - marker["directory_end_us"]
        sample.update(directory_begin_slack_us=begin, directory_end_slack_us=end,
                      reap_to_directory_us=released-begin, standby_directory_us=begin-end)
        if notice >= 0:
            sample["notice_to_directory_us"] = sample["notice_slack_us"] - begin
    if workers := row.get("worker_exits"):
        first, last = workers[0]["after_master_us"], workers[-1]["after_master_us"]
        sample.update(first_worker_us=first, remaining_workers_us=last-first,
                      group_empty_us=row["worker_reap_us"]-last)
        # waitpid returns an observation order, not the time of death.
        # Include both the serial wait and the cumulative observation.
        previous = 0
        for worker in workers:
            prefix = f"worker_{worker['domain']}"
            current = worker["after_master_us"]
            sample[prefix + "_wait_us"] = current - previous
            sample[prefix + "_after_master_us"] = current
            slack = released + row["worker_reap_us"] - current
            sample[prefix + "_slack_us"] = slack
            if "directory_begin_slack_us" in sample:
                sample[prefix + "_to_directory_us"] = slack - sample["directory_begin_slack_us"]
            if stops := row.get("worker_stops"):
                # The inventory is indexed by domain, independent of the
                # order in which the parent reaped these worker processes.
                stop = stops[worker["domain"]-1]
                closed = stop["duplicate_closed"]
                sample[prefix + "_stop_delivery_us"] = stop["stop_send"] - stop["stop_receive"]
                sample[prefix + "_stopped_return_after_accept_us"] = stop["stopped_accept"] - stop["stopped_return"]
                sample[prefix + "_close_us"] = stop["stopped_return"] - closed
                sample[prefix + "_close_to_checkpoint_us"] = closed - stop["checkpoint_request"]
                sample[prefix + "_close_to_commit_us"] = closed
                sample[prefix + "_close_to_reap_us"] = closed + row["observer_us"] + row["master_exit_us"] + current
            previous = current

    # Walk backwards from ECHILD. Expiry at an exact boundary belongs
    # to the ending interval. Do not subtract observer overhead.
    after = row["release_slack_us"]
    before_workers = after + row["worker_reap_us"]
    if after > 0:
        stage = "remaining"
    elif after + row["reap_us"] <= 0:
        stage = "already_expired"
    elif before_workers + row["master_exit_us"] <= 0:
        stage = "observer"
    elif before_workers <= 0:
        stage = "master"
    elif not workers:
        stage = "untraced_workers"
    elif before_workers <= workers[0]["after_master_us"]:
        stage = "first_worker"
    elif before_workers <= workers[-1]["after_master_us"]:
        stage = "remaining_workers"
    else:
        stage = "group_empty"
    return stage, sample


def exit_stats(observations):
    samples = defaultdict(list)
    crossings = Counter()
    master = Counter()
    wait_overrun = Counter()
    for stage, sample in observations:
        crossings[stage] += 1
        if stage == "master":
            if "wait_entry_slack_us" not in sample:
                master["untraced"] += 1
            elif sample["wait_entry_slack_us"] <= 0:
                master["before_wait"] += 1
            elif sample["observed_slack_us"] <= 0:
                master["waiting"] += 1
                # The parent's counter spans more than waitid. Compare the
                # recorded magnitudes only, never subtract it from elapsed time.
                overrun_ns = -sample["observed_slack_us"] * 1000
                queue_ns = sample.get("parent_queue_ns")
                if not overrun_ns:
                    wait_overrun["at_limit"] += 1
                elif queue_ns is None:
                    wait_overrun["queue_unknown"] += 1
                elif queue_ns < overrun_ns:
                    wait_overrun["queue_below"] += 1
                else:
                    wait_overrun["queue_at_least"] += 1
            else:
                master["after_observation"] += 1
        for field, value in sample.items():
            samples[field].append(value)
    attempts = sum(crossings.values())
    result = dict(attempts=attempts, committed=attempts-crossings["no_cut"], margin=dict(crossings),
                  metrics={key: dict(observed=len(v), minimum=min(v), median=median(v), maximum=max(v))
                           for key, v in samples.items()})
    if master:
        result["master_crossing"] = dict(master)
    if wait_overrun:
        result["wait_overrun"] = dict(wait_overrun)
    return result


def summarize(lines, *, timing=False, sync_threshold_us=None, trace_slack=False, exits=False):
    """Read an unmodified capture or concatenated batches with series names."""
    if sync_threshold_us is not None and sync_threshold_us <= 0:
        raise ValueError("expected positive sync threshold")
    records = map(json.loads, lines)
    for header in records:
        if "fixed_load" in header:
            load = header["fixed_load"]
            if not isinstance(load, dict) or set(load) != {"cpus", "busy"}:
                raise ValueError("invalid fixed load")
            cpus, busy = load["cpus"], load["busy"]
            if (not isinstance(cpus, list) or not cpus or not isinstance(busy, list) or
                    any(type(cpu) is not int or cpu < 0 for cpu in cpus + busy) or
                    cpus != sorted(set(cpus)) or busy != cpus[:len(busy)]):
                raise ValueError("invalid fixed CPU set or competitors")
        count, limit = header["rounds"], header["max_first_start_us"]
        compare = "binary_b" in header["sha256"]
        alternate = "alternate_processes" in header["sha256"]
        mode = header["mode"]
        if mode not in (*WINDOWS, "paired-mixed", "paired-depth", "paired-layout"):
            raise ValueError("invalid probe mode")
        if count < 1 or limit < 0 or count % block_size(compare, alternate, mode):
            raise ValueError("invalid batch size or limit")
        groups, primary, results = {}, {}, Counter()
        rejections, grants = [], []
        observed, events = 0, Counter()
        syncs = defaultdict(list)
        prewrites = defaultdict(lambda: defaultdict(list))
        intent_stages = defaultdict(lambda: defaultdict(list))
        activities = defaultdict(list)
        seals = defaultdict(list)
        latencies = defaultdict(lambda: defaultdict(list))
        standby_latencies = defaultdict(lambda: defaultdict(list))
        handoff_sync = defaultdict(lambda: defaultdict(list))
        paths = defaultdict(list)
        primary_intents = defaultdict(list)
        presyncs = defaultdict(list)
        restores = defaultdict(lambda: defaultdict(list))
        exit_rows = defaultdict(list)
        by_hint = defaultdict(list)
        parent = header.get("audit_parent", False)
        if type(parent) is not bool or (parent and not header.get("audit_wait")):
            raise ValueError("invalid parent wait sampling mode")
        if type(header.get("audit_wait", False)) is not bool:
            raise ValueError("invalid Master wait sampling mode")
        if type(header.get("audit_stops", False)) is not bool:
            raise ValueError("invalid worker Stop sampling mode")
        if type(header.get("audit_master", False)) is not bool:
            raise ValueError("invalid Master sampling mode")
        crossings = defaultdict(Counter)
        pair = {}
        paired_windows = defaultdict(lambda: defaultdict(Counter))
        paired_restores = defaultdict(lambda: defaultdict(Counter))
        comparisons = defaultdict(lambda: {"committed": Counter(), "passed": Counter()})
        passed = 0
        for i in range(count):
            row = next(records, {})
            _, _, tags = trial(i, compare, alternate, mode)
            keys = ("side", "layout", "group", "cut_mode")
            if row.get("index") != i or any(row.get(k) != tags.get(k) for k in keys):
                raise ValueError("missing attempt or changed trial order")
            result = row["result"]
            if mode in ("paired-depth", "paired-layout", "paired-five", "paired-six"):
                check_coverage(row, tags.get("cut_mode", mode))
            check_events(row)
            check_exit_usage(row)
            check_worker_exits(row, header.get("audit_stops", False))
            if header.get("audit_master") is False and "master_footprint" in row:
                raise ValueError("unexpected Master footprint")
            check_footprint(row, header.get("audit_master", False))
            check_storage(row, tags.get("cut_mode", mode))
            check_promotion(row, tags.get("cut_mode", mode))
            check_master_wait(row, header.get("audit_wait", False), parent)
            if (result not in ("no_cut", "rejected", "resumed") or
                    row["exit"] != (0 if result == "resumed" else 3)):
                raise ValueError("inconsistent outcome")
            if result != "no_cut":
                reap = sum(row[s + "_us"] for s in ("observer", "master_exit", "worker_reap"))
                slack = row["collecting_slack_us"] - row["collect_us"] - row["save_us"] - reap
                if reap != row["reap_us"] or slack != row["release_slack_us"]:
                    raise ValueError("inconsistent boundary")
            stage = boundary(row, limit)
            if trace_slack or exits:
                group = (row.get("side", "single"), row.get("layout", "a"),
                         WINDOWS[tags.get("cut_mode", mode)])
                if trace_slack:
                    for h, marker in zip(row.get("handoffs", []), row.get("barriers", {}).get("marker", [])):
                        if "queue_to_intent_us" in h:
                            margins = intent_slack(h, marker)
                            primary_intents[group[:2] + (h["version"], marker.get("rewrite", False))].append(margins)
                    path = slack_path(row)
                    points = None
                    if "directory_begin_us" in row.get("standby_intent", {}):
                        # These points are inside the intent already charged
                        # in elapsed_stats. Keep them out of the main path.
                        marker = row["standby_intent"]
                        points = {
                            key: path["restore"] - marker[key + "_us"]
                            for key in ("closing", "renaming", "renamed", "directory_begin", "directory_end")
                        }
                    paths[group].append((path, stage == "resumed", points))
                    if "standby_restore" in row:
                        for phase, cost in restore_parts(row).items():
                            restores[group][phase].append(cost)
                    if "presync" in row:
                        presyncs[group].append(row["presync"])
                if exits:
                    observation = exit_sample(row)
                    exit_rows[group].append(observation)
                    if hint := row.get("retiring_hint"):
                        state = ("off" if not hint["budget_us"] else "unseen" if hint["entered_us"] < 0
                                 else "parked" if hint["parked_us"] >= 0 else "entered")
                        by_hint[(*group, state)].append(observation)
            if sync_threshold_us is not None:
                if "standby_intent" in row:
                    marker = row["standby_intent"]
                    costs = standby_latencies[(row.get("side", "single"), row.get("layout", "a"))]
                    costs["total"].append(row["intent_us"])
                    # The optional file sync is included in before_close.
                    costs["before_close"].append(marker["closing_us"])
                    if marker["file_begin_us"] >= 0:
                        costs["file"].append(marker["file_end_us"] - marker["file_begin_us"])
                    rewrite = marker.get("mode") == "rewrite_4k"
                    if rewrite:
                        costs["rewrite_to_sync"].append(marker["file_begin_us"])
                        costs["after_rewrite_sync"].append(row["intent_us"] - marker["file_end_us"])
                    else:
                        costs["close"].append(marker["renaming_us"] - marker["closing_us"])
                        costs["rename"].append(marker["renamed_us"] - marker["renaming_us"])
                        costs["directory"].append(marker["directory_end_us"] - marker["directory_begin_us"])
                    if "standby_grant" in row:
                        grant = row["standby_grant"]
                        costs["after_intent"].append(grant["after_intent_us"])
                        costs["guard_to_check"].append(grant["guard_to_check_us"])
                        barrier = "file_end" if rewrite else "directory_end"
                        costs[barrier + "_to_check"].append(
                            row["intent_us"] - marker[barrier + "_us"] +
                            grant["after_intent_us"] + grant["guard_to_check_us"])
                for version, target, file, directory in checkpoint_sync(row, tags.get("cut_mode", mode)):
                    group = (row.get("side", "single"), row.get("layout", "a"), version, target)
                    syncs[group].append((file, directory))
                    # Use the measured wall interval. It includes preparation
                    # and publication work outside the two sync calls.
                    costs = latencies[group[:2]]
                    elapsed = row["save_us"] if target else row["handoffs"][version-1]["prior_save_us"]
                    costs["save"].append(elapsed)
                    costs["file"].append(file)
                    # The next in-flight marker belongs to the rolling
                    # handoff only. Neither the target save nor standby
                    # promotion measures this directory barrier.
                    h = None if target else row["handoffs"][version-1]
                    if h is not None:
                        if any(k in h for k in ("intent_directory_sync_us", "intent_file_sync_us",
                                                "queue_to_intent_us", "sent_to_queue_us", "prepare_us",
                                                "observer_to_prepare_us")):
                            marker = [h.get(k) for k in ("intent_file_sync_us",
                                                        "intent_directory_sync_us", "intent_us")]
                            if (any(type(t) is not int or t < 0 for t in marker)
                                    or sum(marker[:2]) > marker[2]):
                                raise ValueError("inconsistent marker sync costs")
                            rewrite = primary_rewrite(row, version)
                            barrier = "intent_rewrite" if rewrite else "intent_directory"
                            costs[barrier].append(marker[0 if rewrite else 1])
                            costs["intent_queue"].append(intent_queue(h))
                            if "intent_wake" in h:
                                costs["intent_queue_" + h["intent_wake"]].append(h["queue_to_intent_us"])
                            if hint := h.get("intent_hint"):
                                if not hint["budget_us"]:
                                    reason = "unarmed"
                                elif hint["entered_us"] < 0:
                                    reason = "unseen"
                                else:
                                    costs["hint_to_entry_us"].append(hint["entered_us"])
                                    reason = "parked" if hint["parked_us"] >= 0 else "active"
                                costs["intent_queue_hint_" + reason].append(h["queue_to_intent_us"])
                            costs["intent_non_sync"].append(marker[2] - sum(marker[:2]))
                            if "barriers" in row:
                                # The marker and Ready race from the prior
                                # durable cut. Directory offsets alone are
                                # relative to marker start. Cap the overlap
                                # at the separately truncated sync duration.
                                start, ready = h.get("intent_begin_us"), h.get("ready_us")
                                after = h.get("intent_after_ready_us")
                                if (type(start) is not int or type(ready) is not int or
                                        min(start, ready) < 0 or max(start + marker[2], ready) > h["guard_us"] or
                                        type(after) is not int or after != max(0, start + marker[2] - ready)):
                                    raise ValueError("inconsistent marker and Ready interval")
                                # Cross the save boundary once. This includes
                                # the seal or directory barrier, not queue wait.
                                file_end = row["barriers"]["save"][version-1]["file_end_us"]
                                if file_end >= 0:
                                    queued = start - h["queue_to_intent_us"]
                                    gap = elapsed - file_end + queued
                                    costs["file_end_to_queue"].append(gap)
                                    # Use same-page timestamps only. A missing
                                    # hint or a post-commit hint is not a zero.
                                    save = row["barriers"]["save"][version-1]
                                    if hint and hint["budget_us"] and "seal" in save:
                                        offset = elapsed + queued - hint["to_queue_us"]
                                        seal = save["seal"]["begin_us"]
                                        if file_end <= offset <= seal:
                                            costs["file_end_to_hint"].append(offset - file_end)
                                            costs["hint_to_seal_sync"].append(seal - offset)
                                span = row["barriers"]["marker"][version-1]
                                end = span["file_end_us" if rewrite else "directory_end_us"]
                                left = max(0, start + end - ready)
                                costs[barrier + "_after_ready"].append(min(left, marker[0 if rewrite else 1]))
                    if "barriers" in row and "seal" in row["barriers"]["save"][version-1]:
                        span = row["barriers"]["save"][version-1]
                        if "body" in span:
                            body = span["body"]
                            costs["before_body"].append(body["begin_us"])
                            costs["body_write"].append(body["end_us"] - body["begin_us"])
                            costs["write_to_sync"].append(span["file_begin_us"] - body["end_us"])
                        seal = span["seal"]["elapsed_us"]
                        seals[group].append(seal)
                        costs["seal"].append(seal)
                    else:
                        costs["directory"].append(directory)
                    work = row.get("sync_activity")
                    if work:
                        activities[group].append(((file, directory), work["save"][version-1]))
                    bucket = "at_least" if file >= sync_threshold_us else "below"
                    prep = prewrite_sample(row, version, target)
                    prewrites[group][bucket].append(prep)
                    if prep is not None:
                        phase = row["storage"][version-1]
                        if "intent_stage" in phase:
                            kind = phase["intent_stage"]
                            entry = intent_stages[(*group, kind)]
                            if kind != "reuse_4k":
                                entry["staging_sync"].append(phase["intent_sync_us"])
                            if kind == "paired":
                                entry["following_sync"].append(phase["following_sync_us"])
                            entry["file"].append(file)
                            if "stage_end_to_file_us" in prep:
                                entry["stage_end_to_file"].append(prep["stage_end_to_file_us"])
                            if h is not None and "intent_directory_sync_us" in h:
                                if primary_rewrite(row, version):
                                    entry["rewrite"].append(h["intent_file_sync_us"])
                                else:
                                    entry["directory"].append(h["intent_directory_sync_us"])
                        # Include the wait for the planner *on this window*.
                        # A later prewrite may shorten save by blocking collection.
                        wait = row["storage"][version-1]["wait_to_collect_us"]
                        collect = row["collect_us"] if target else row["handoffs"][version-1]["prior_collect_us"]
                        costs["wait_to_collect"].append(wait)
                        # Only when the drain requested readiness before
                        # storage began does this entire suffix block it.
                        lead = prep["staged_lead_us"]
                        if wait >= prep["stage_us"] + lead:
                            costs["after_forced_prewrite"].append(lead)
                        costs["request_to_durable"].append(wait + collect + elapsed)
                        if h is not None:
                            if "intent_directory_sync_us" in h:
                                # Join the work paid in this window to the next publication.
                                # A reused page has no new anonymous sync here.
                                bucket = "reuse_4k"
                                if "intent_sync_us" in prep:
                                    bucket = "at_least" if prep["intent_sync_us"] >= sync_threshold_us else "below"
                                joined = handoff_sync[group[:3] + (bucket,)]
                                if "intent_sync_us" in prep:
                                    joined["prewrite"].append(prep["intent_sync_us"])
                                joined["file"].append(file)
                                if primary_rewrite(row, version):
                                    joined["rewrite"].append(h["intent_file_sync_us"])
                                else:
                                    joined["directory"].append(h["intent_directory_sync_us"])
                            guard = h["guard_us"]
                            costs["request_to_guard"].append(wait + collect + elapsed + guard)
            if (row["passed"] != (stage == "resumed") or
                    (result == "resumed" and stage not in ("resumed", "start_late"))):
                raise ValueError("inconsistent start or limit")
            key = row.get("side", "single")
            if mode == "paired-layout":
                key = "layout-" + tags["layout"]
                pair[tags["layout"]] = (result != "no_cut", stage == "resumed", row)
                if i % 2:
                    depth = WINDOWS[tags["cut_mode"]]
                    counts = comparisons[depth]
                    if sync_threshold_us is not None:
                        compare_handoffs(paired_windows, depth, pair["a"][2], pair["b"][2], sync_threshold_us)
                    if trace_slack:
                        compare_restores(paired_restores, depth, pair["a"][2], pair["b"][2])
                    for j, field in enumerate(("committed", "passed")):
                        a, b = pair["a"][j], pair["b"][j]
                        counts[field][pair_outcome(a, b)] += 1
                    pair.clear()
            if "cut_mode" in tags:
                key += "/" + tags["cut_mode"]
            groups.setdefault(key, Counter())[stage] += 1
            if timing and "standby_grant" in row:
                grants.append(dict(index=i, group=key, stage=stage, **row["standby_grant"]))
                if "standby_checks" in row:
                    grants[-1]["domain_checks"] = row["standby_checks"]
            if timing and "standby_reject" in row:
                rejections.append(dict(index=i, group=key, stage=stage,
                                       intent_slack_us=slack_path(row)["intent"], **row["standby_reject"]))
            at = stage
            if result == "no_cut":
                at = primary_boundary(row, tags.get("cut_mode", mode))
                primary.setdefault(key, Counter())[at] += 1
                if timing and "timing_details" in row:
                    observed += 1
                    for event in row["timing_details"]:
                        offset = event["planned_us"] - row["failed_begin_us"]
                        events[(row["failed_version"], offset, event["constraint"], event["task"])] += 1
            if timing and (phase := crossed_barrier(row, at)):
                source = "primary" if result == "no_cut" else "target"
                crossings[key + "/" + source][phase] += 1
            results[result] += 1
            passed += int(row["passed"])
        if next(records, None) != dict(counts=dict(results), passed=passed, checks_pass=passed == count):
            raise ValueError("missing or inconsistent totals")
        report = dict(series=header.get("series"), mode=header["mode"], rounds=count,
                      passed=passed, stages=groups, failed_primary=primary)
        if comparisons:
            report["layout_pairs"] = [dict(target=k, **counts) for k, counts in sorted(comparisons.items())]
        if restores and paired_restores:
            report["paired_restores"] = [dict(target=depth, **counts)
                                         for depth, counts in sorted(paired_restores.items())]
        if paired_windows:
            report["paired_handoffs"] = [
                dict(target=depth, version=version, **counts)
                for (depth, version), counts in sorted(paired_windows.items())]
        if timing:
            if grants:
                report["standby_grants"] = grants
            if rejections:
                report["standby_rejections"] = rejections
            if crossings:
                report["crossed_barriers"] = dict(crossings)
            report["no_cut"] = results["no_cut"]
            report["traced_windows"] = observed
            report["timing"] = [
                dict(version=v, offset_us=offset, constraint=limit_name, task=task, count=count)
                for (v, offset, limit_name, task), count in sorted(events.items())]
        if sync_threshold_us is not None:
            report["sync_threshold_us"] = sync_threshold_us
            report["save_latency"] = [
                dict(side=side, layout=layout,
                     **{phase: latency_stats(values, sync_threshold_us) for phase, values in costs.items()})
                for (side, layout), costs in sorted(latencies.items())]
            if handoff_sync:
                report["handoff_sync"] = [
                    dict(side=side, layout=layout, version=version, prewrite_bucket=bucket,
                         **{phase: latency_stats(values, sync_threshold_us) for phase, values in costs.items()})
                    for (side, layout, version, bucket), costs in sorted(handoff_sync.items())]
            if standby_latencies:
                report["standby_intent_latency"] = [
                    dict(side=side, layout=layout,
                         **{phase: latency_stats(values, sync_threshold_us) for phase, values in costs.items()})
                    for (side, layout), costs in sorted(standby_latencies.items())]
            if intent_stages:
                report["intent_stages"] = [
                    dict(side=side, layout=layout, version=version, target=target, stage=kind,
                         **{name: latency_stats(values, sync_threshold_us) for name, values in costs.items()})
                    for (side, layout, version, target, kind), costs in sorted(intent_stages.items())]
            report["checkpoint_sync"] = []
            for (side, layout, version, target), samples in sorted(syncs.items()):
                stats = dict(side=side, layout=layout, version=version, target=target, saves=len(samples))
                for name, values in zip(("file", "directory"), zip(*samples)):
                    stats[name] = dict(median_us=median(values), max_us=max(values),
                                       at_least=sum(v >= sync_threshold_us for v in values))
                if costs := seals.get((side, layout, version, target)):
                    stats["seal"] = dict(observed=len(costs), median_us=median(costs), max_us=max(costs),
                                         at_least=sum(t >= sync_threshold_us for t in costs))
                buckets = prewrites[side, layout, version, target]
                stats["prewrite"] = {key: prewrite_stats(parts) for key, parts in buckets.items()}
                if detail := activity_stats(activities[side, layout, version, target], sync_threshold_us):
                    stats["activity"] = detail
                report["checkpoint_sync"].append(stats)
        if trace_slack:
            if primary_intents:
                report["primary_intent_slack"] = [
                    dict(side=side, layout=layout, version=version, **primary_margins(rows))
                    for (side, layout, version, _), rows in sorted(primary_intents.items())]
            report["slack"] = []
            for (side, layout, version), rows in sorted(paths.items()):
                reached = [path for path, _, _ in rows if path]
                report["slack"].append(dict(side=side, layout=layout, version=version, attempts=len(rows),
                                            committed=len(reached), passed=sum(ok for _, ok, _ in rows),
                                            stages=slack_stats(reached), elapsed=elapsed_stats(reached)))
                if details := restores.get((side, layout, version)):
                    report["slack"][-1]["standby_restore"] = duration_stats(details)
                if commits := commit_margins(rows, exit_rows.get((side, layout, version))):
                    report["slack"][-1]["commit_margin_us"] = commits
                if margins := restore_margins(rows, exit_rows.get((side, layout, version))):
                    report["slack"][-1]["restore_margin_us"] = margins
                if markers := [m for _, _, m in rows if m]:
                    report["slack"][-1]["standby_intent"] = slack_stats(markers)
                # Nested inside observer + exit. Never add it to elapsed.
                if early := presyncs.get((side, layout, version)):
                    costs = [e["end_us"] - e["begin_us"] for e in early]
                    report["slack"][-1]["presync"] = dict(observed=len(early), reused=sum(
                        e["reused"] for e in early), median_us=median(costs), max_us=max(costs))
        if exits:
            report["exits"] = [dict(side=side, layout=layout, version=version, **exit_stats(rows))
                               for (side, layout, version), rows in sorted(exit_rows.items())]
            if by_hint:
                report["retiring_hints"] = [
                    dict(side=side, layout=layout, version=version, state=state, **exit_stats(rows))
                    for (side, layout, version, state), rows in sorted(by_hint.items())]
        if "fixed_load" in header:
            report["fixed_load"] = header["fixed_load"]
        yield report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("capture", type=Path)
    parser.add_argument("--timing", action="store_true",
                        help="count traced primary events by failed version, release offset, limit and task")
    parser.add_argument("--sync-threshold-us", type=int,
                        help="report pooled saves, sync tails and same-target handoff pairs in paired-layout mode")
    parser.add_argument("--slack", action="store_true",
                        help="report remaining time and non-overlapping elapsed intervals by layout and target")
    parser.add_argument("--exits", action="store_true",
                        help="separate Master, first worker, remaining workers and group-empty observations")
    args = parser.parse_args()
    with args.capture.open() as stream:
        batches = list(summarize(stream, timing=args.timing, trace_slack=args.slack, exits=args.exits,
                                 sync_threshold_us=args.sync_threshold_us))
    if not batches:
        raise ValueError("empty capture")
    for batch in batches:
        print(json.dumps(batch))
    return 0 if all(b["rounds"] == b["passed"] for b in batches) else 3


if __name__ == "__main__":
    raise SystemExit(main())
