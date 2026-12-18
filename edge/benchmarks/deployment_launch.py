"""Measure fresh Linux CPU Mock deployments from verified local candidates."""
import argparse
import json
from pathlib import Path
import subprocess
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from tools.release import CONFIG, FILES, pack, sha

MILESTONES = ("entered", "expanding", "expanded", "planned", "partitioned", "spawning", "spawned", "inspected", "ready")
LEGACY_MILESTONES = tuple(k for k in MILESTONES if k != "inspected")
WINDOWS = (1, 5, 30, 15, 5, 15, 1, 30, 15, 30, 5, 1, 30, 1, 15, 5)
SIDES = "abbabaab"


def require(ok, message):
    if not ok:
        raise ValueError(message)


def check(root, expected):
    files = {k: (root / k).read_bytes() for k in FILES}
    require(sha(pack(files)) == expected, "installed candidate digest mismatch")
    return [files[k] for k in CONFIG]


def validate(row, windows, traced, sessions, *, legacy=False):
    workers, summary = row["workers"], row["summary"]
    session = row["attempt"]["session"]
    require(all(type(row[k]) is int and row[k] >= 0 for k in
                ("before_us", "spawn_to_activation_us", "finished_us", "windows", "code")),
            "invalid launch timing")
    require(row["attempt"]["kind"] == "attempt" and isinstance(session, str) and session.isdecimal()
            and str(int(session)) == session and int(session) > 0 and session not in sessions,
            "missing or reused session")
    require(all(type(w[k]) is int and w[k] > 0 for w in workers
                for k in ("domain", "pid", "tasks", "activation_us")), "invalid worker counters")
    require(len(workers) == 3 and {w["name"] for w in workers} == {"capture", "driving", "perception"}
            and len({w["pid"] for w in workers}) == len({w["domain"] for w in workers}) == 3,
            "wrong process group")
    at = row["before_us"] + row["spawn_to_activation_us"]
    require(row["before_us"] < at < row["finished_us"] and
            all(w["kind"] == "process" and w["session"] == session and w["stopped"] is True and
                w["activation_us"] == at for w in workers), "inconsistent activation")
    require(all(type(summary[k]) is int for k in ("tasks", "completed", "timing_events")),
            "invalid counter type")
    require(row["windows"] == windows and summary["kind"] == "deployment" and summary["mock"] is True and
            sum(w["tasks"] for w in workers) == summary["tasks"] == 80 * windows - 8,
            "unexpected autodrive task count")
    require(0 <= summary["completed"] <= summary["tasks"] and summary["timing_events"] >= 0,
            "invalid task totals")
    passed = summary["completed"] == summary["tasks"] and summary["timing_events"] == 0
    require(summary["timing_pass"] is passed and row["code"] == (0 if passed else 3),
            "inconsistent timing result")
    require(("launch_us" in summary) == traced, "unexpected startup format")
    if traced:
        marks = LEGACY_MILESTONES if legacy else MILESTONES
        require(set(summary["launch_us"]) == set(marks), "wrong launch milestones")
        times = [summary["launch_us"][key] for key in marks]
        require(all(type(t) is int for t in times) and times == sorted(times) and
                row["before_us"] <= times[0] and times[-1] + 50000 == at, "invalid launch timeline")
    for worker in workers:
        fields = ("registered_us", "ready_sent_us")
        if traced and not legacy:
            timeline = summary["launch_us"]
            require(all(type(worker.get(k)) is int for k in fields) and
                    timeline["spawning"] <= worker["registered_us"] <= worker["ready_sent_us"] and
                    timeline["inspected"] <= worker["ready_sent_us"] <= timeline["ready"],
                    "invalid worker handshake")
        else:
            require(not any(k in worker for k in fields), "unexpected worker handshake")
    sessions.add(session)


def run(root, windows, traced):
    cmd = [root / "bin/edge_dag", "deploy", *[root / k for k in CONFIG], "--windows", str(windows),
           "--startup" if traced else "--service-events"]
    before = time.monotonic_ns() // 1000
    p = subprocess.run(cmd, capture_output=True, timeout=30)
    end = time.monotonic_ns() // 1000
    require(p.returncode in (0, 3), (p.returncode, p.stderr[:512]))
    attempt, = map(json.loads, p.stderr.splitlines())
    *workers, total = map(json.loads, p.stdout.splitlines())
    return dict(windows=windows, before_us=before, finished_us=end,
                spawn_to_activation_us=workers[0]["activation_us"] - before,
                code=p.returncode, attempt=attempt, workers=workers, summary=total)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("current", type=Path)
    parser.add_argument("sha256")
    parser.add_argument("--previous", nargs=2, metavar=("PATH", "SHA256"),
                        help="compare 30-window deployments with the previous candidate")
    args = parser.parse_args()
    builds = {"b": (args.current.resolve(strict=True), args.sha256)}
    config = check(*builds["b"])
    traced = args.previous is None
    if not traced:
        builds["a"] = (Path(args.previous[0]).resolve(strict=True), args.previous[1])
        require(check(*builds["a"]) == config, "candidate YAML differs")
    sessions = set()
    passed = True
    schedule = [("b", n) for n in WINDOWS] if traced else [(s, 30) for s in SIDES]
    for side, windows in schedule:
        root, digest = builds[side]
        row = run(root, windows, traced)
        validate(row, windows, traced, sessions)
        if not traced:
            row.update(side=side, archive=digest)
        print(json.dumps(row), flush=True)
        passed &= row["code"] == 0
    for pair in builds.values():
        check(*pair)
    return 0 if passed else 3


if __name__ == "__main__":
    sys.exit(main())
