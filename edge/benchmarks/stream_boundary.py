"""Locate the first observed boundary overrun in stream_takeover JSON Lines."""
import argparse
from collections import Counter
import json
from pathlib import Path

if __package__:
    from .stream_takeover import block_size, check_events, check_promotion, check_storage, trial
else:
    from stream_takeover import block_size, check_events, check_promotion, check_storage, trial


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
    limit = {"hot": 1, "follow": 3, "paired": 3, "paired-even": 4}[mode]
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


def summarize(lines, *, timing=False):
    """Read an unmodified capture or concatenated batches with series names."""
    records = map(json.loads, lines)
    for header in records:
        count, limit = header["rounds"], header["max_first_start_us"]
        compare = "binary_b" in header["sha256"]
        alternate = "alternate_processes" in header["sha256"]
        mode = header["mode"]
        if count < 1 or limit < 0 or (alternate and not compare) or count % block_size(compare, alternate, mode):
            raise ValueError("invalid batch size or limit")
        groups, primary, results = {}, {}, Counter()
        observed, events = 0, Counter()
        passed = 0
        for i in range(count):
            row = next(records, {})
            _, _, tags = trial(i, compare, alternate, mode)
            keys = ("side", "layout", "group", "cut_mode")
            if row.get("index") != i or any(row.get(k) != tags.get(k) for k in keys):
                raise ValueError("missing attempt or changed trial order")
            result = row["result"]
            check_events(row)
            check_storage(row, tags.get("cut_mode", mode))
            check_promotion(row, tags.get("cut_mode", mode))
            if (result not in ("no_cut", "rejected", "resumed") or
                    row["exit"] != (0 if result == "resumed" else 3)):
                raise ValueError("inconsistent outcome")
            if result != "no_cut":
                reap = sum(row[s + "_us"] for s in ("observer", "master_exit", "worker_reap"))
                slack = row["collecting_slack_us"] - row["collect_us"] - row["save_us"] - reap
                if reap != row["reap_us"] or slack != row["release_slack_us"]:
                    raise ValueError("inconsistent boundary")
            stage = boundary(row, limit)
            if (row["passed"] != (stage == "resumed") or
                    (result == "resumed" and stage not in ("resumed", "start_late"))):
                raise ValueError("inconsistent start or limit")
            key = row.get("side", "single")
            if "cut_mode" in tags:
                key += "/" + tags["cut_mode"]
            groups.setdefault(key, Counter())[stage] += 1
            if result == "no_cut":
                at = primary_boundary(row, tags.get("cut_mode", mode))
                primary.setdefault(key, Counter())[at] += 1
                if timing and "timing_details" in row:
                    observed += 1
                    for event in row["timing_details"]:
                        offset = event["planned_us"] - row["failed_begin_us"]
                        events[(row["failed_version"], offset, event["constraint"], event["task"])] += 1
            results[result] += 1
            passed += int(row["passed"])
        if next(records, None) != dict(counts=dict(results), passed=passed, checks_pass=passed == count):
            raise ValueError("missing or inconsistent totals")
        report = dict(series=header.get("series"), mode=header["mode"], rounds=count,
                      passed=passed, stages=groups, failed_primary=primary)
        if timing:
            report["no_cut"] = results["no_cut"]
            report["traced_windows"] = observed
            report["timing"] = [
                dict(version=v, offset_us=offset, constraint=limit_name, task=task, count=count)
                for (v, offset, limit_name, task), count in sorted(events.items())]
        yield report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("capture", type=Path)
    parser.add_argument("--timing", action="store_true",
                        help="count traced primary events by failed version, release offset, limit and task")
    args = parser.parse_args()
    with args.capture.open() as stream:
        batches = list(summarize(stream, timing=args.timing))
    if not batches:
        raise ValueError("empty capture")
    for batch in batches:
        print(json.dumps(batch))
    return 0 if all(b["rounds"] == b["passed"] for b in batches) else 3


if __name__ == "__main__":
    raise SystemExit(main())
