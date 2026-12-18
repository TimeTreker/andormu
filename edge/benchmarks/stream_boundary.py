"""Locate the first observed boundary overrun in stream_takeover JSON Lines."""
import argparse
from collections import Counter
import json
from pathlib import Path

if __package__:
    from .stream_takeover import block_size, trial
else:
    from stream_takeover import block_size, trial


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
        if cost == -1:
            return "incomplete_" + stage
        remaining -= cost
        if remaining <= 0:
            return stage
    if row["result"] == "rejected":
        return "after_intent"
    return "resumed" if row["first_start_us"] <= limit else "start_late"


def summarize(lines):
    """Read an unmodified capture or concatenated batches with series names."""
    records = map(json.loads, lines)
    for header in records:
        count, limit = header["rounds"], header["max_first_start_us"]
        compare = "binary_b" in header["sha256"]
        alternate = "alternate_processes" in header["sha256"]
        mode = header["mode"]
        if count < 1 or limit < 0 or (alternate and not compare) or count % block_size(compare, alternate, mode):
            raise ValueError("invalid batch size or limit")
        groups, results = {}, Counter()
        passed = 0
        for i in range(count):
            row = next(records, {})
            _, _, tags = trial(i, compare, alternate, mode)
            keys = ("side", "layout", "group", "cut_mode")
            if row.get("index") != i or any(row.get(k) != tags.get(k) for k in keys):
                raise ValueError("missing attempt or changed trial order")
            result = row["result"]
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
            results[result] += 1
            passed += int(row["passed"])
        if next(records, None) != dict(counts=dict(results), passed=passed, checks_pass=passed == count):
            raise ValueError("missing or inconsistent totals")
        yield dict(series=header.get("series"), mode=header["mode"], rounds=count,
                   passed=passed, stages=groups)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("capture", type=Path)
    args = parser.parse_args()
    with args.capture.open() as stream:
        batches = list(summarize(stream))
    if not batches:
        raise ValueError("empty capture")
    for batch in batches:
        print(json.dumps(batch))
    return 0 if all(b["rounds"] == b["passed"] for b in batches) else 3


if __name__ == "__main__":
    raise SystemExit(main())
