"""Recompute the finite launch comparison from saved CPU Mock observations."""
import argparse
from collections import defaultdict
import json
from pathlib import Path
from statistics import median

from deployment_launch import LEGACY_MILESTONES, MILESTONES, SIDES, WINDOWS, require, sha, validate


def log_hash(rows):
    # Preserve the ordering and serialization used by deployment_launch.py.
    return sha("".join(json.dumps(row) + "\n" for row in rows).encode())


def summarize(proof):
    archives = {"a": proof["previous"], "b": proof["candidate"]}
    for value in [*archives.values(), proof["binary"]]:
        require(len(value) == 64 and all(c in "0123456789abcdef" for c in value), "invalid digest")
    sessions, groups = set(), defaultdict(list)
    legacy = "version" not in proof
    require(legacy or (type(proof["version"]) is int and proof["version"] == 2), "invalid launch version")
    finished = 0
    for name, digest, schedule in (("trials", "log_sha256", WINDOWS),
                                   ("comparison", "comparison_sha256", SIDES)):
        rows = proof[name]
        require(len(rows) == len(schedule) and log_hash(rows) == proof[digest], "incomplete or changed log")
        traced = name == "trials"
        for row, key in zip(rows, schedule):
            require(finished <= row["before_us"], "overlapping or reordered deployments")
            finished = row["finished_us"]
            if not traced:
                require(row["side"] == key and row["archive"] == archives[key], "wrong candidate order")
            validate(row, key if traced else 30, traced, sessions, legacy=legacy)
            groups[str(key)].append(row)
    result = {}
    for key, rows in groups.items():
        delays = [r["spawn_to_activation_us"] for r in rows]
        item = result[key] = dict(attempts=len(rows), passed=sum(r["code"] == 0 for r in rows),
                                  min_us=min(delays), median_us=median(delays), max_us=max(delays))
        if key in archives:
            continue
        phases = defaultdict(list)
        handshakes = defaultdict(list)
        for row in rows:
            at = row["before_us"]
            for mark in (LEGACY_MILESTONES if legacy else MILESTONES):
                next_at = row["summary"]["launch_us"][mark]
                phases[mark].append(next_at - at)
                at = next_at
            phases["activation"].append(row["workers"][0]["activation_us"] - at)
            if not legacy:
                trace = row["summary"]["launch_us"]
                # Registration overlaps process creation and Master inspection.
                # Measure the last arrival at each barrier, never sum per-worker durations.
                registered = max(w["registered_us"] for w in row["workers"])
                sent = max(w["ready_sent_us"] for w in row["workers"])
                handshakes["last_register_from_spawn"].append(registered - trace["spawning"])
                handshakes["register_after_inspection"].append(max(0, registered - trace["inspected"]))
                handshakes["until_last_ready"].append(sent - max(registered, trace["inspected"]))
                handshakes["until_decision"].append(trace["ready"] - sent)
        item["interval_medians_us"] = {k: median(v) for k, v in phases.items()}
        if handshakes:
            item["handshake_medians_us"] = {k: median(v) for k, v in handshakes.items()}
    return result


def assemble(startup, comparison, current, previous, binary):
    return dict(version=2, candidate=current, previous=previous, binary=binary,
                trials=list(map(json.loads, startup.splitlines())), log_sha256=sha(startup),
                comparison=list(map(json.loads, comparison.splitlines())), comparison_sha256=sha(comparison))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("proof", type=Path)
    parser.add_argument("--create", nargs=5, metavar=("STARTUP", "PAIR", "CURRENT", "PREVIOUS", "BINARY"),
                        help="create a new proof from two JSONL logs and three expected SHA-256 values")
    args = parser.parse_args()
    if args.create:
        first, pair, *digests = args.create
        proof = assemble(Path(first).read_bytes(), Path(pair).read_bytes(), *digests)
        results = summarize(proof)
        with args.proof.open("x") as output:
            print(json.dumps(proof, indent=2), file=output)
    else:
        results = summarize(json.loads(args.proof.read_bytes()))
    print(json.dumps(results, indent=2))
    return 0 if all(g["passed"] == g["attempts"] for g in results.values()) else 3


if __name__ == "__main__":
    raise SystemExit(main())
