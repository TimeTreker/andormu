"""Test ordering, integrity and timing checks with synthetic launch logs."""
from pathlib import Path
import copy
import json
import sys

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "benchmarks"))
from deployment_launch import MILESTONES, SIDES, WINDOWS
from deployment_launch_report import assemble, log_hash, summarize


def example(index, windows, side=None):
    start = 100000 * index
    session = str(index + 1)
    tasks = 80 * windows - 8
    workers = [dict(kind="process", name=name, pid=i + 100, domain=i, stopped=True, session=session,
                    activation_us=start + 50080, tasks=count)
               for i, (name, count) in enumerate([("capture", tasks - 2), ("driving", 1), ("perception", 1)], 1)]
    summary = dict(kind="deployment", tasks=tasks, completed=tasks, timing_events=int(index == 0),
                   mock=True, timing_pass=index != 0)
    result = dict(attempt=dict(session=session, kind="attempt"), before_us=start, finished_us=start + 90000,
                  workers=workers, windows=windows, spawn_to_activation_us=50080, code=3 if not index else 0,
                  summary=summary)
    if side:
        result.update(side=side, archive=side * 64)
    else:
        summary["launch_us"] = {key: start + i * 10 for i, key in enumerate(MILESTONES, 1)}
    return result


def encode(rows):
    return "".join(json.dumps(row) + "\n" for row in rows).encode()


proof = assemble(encode(example(i, n) for i, n in enumerate(WINDOWS)),
                 encode(example(i, 30, s) for i, s in enumerate(SIDES, len(WINDOWS))),
                 "b" * 64, "a" * 64, "c" * 64)
report = summarize(proof)
assert report["1"]["passed"] == 3 and report["b"]["passed"] == 4
assert report["1"]["interval_medians_us"]["planned"] == 10
assert report["30"]["interval_medians_us"]["activation"] == 50000
for error in ("hash", "truncated", "order", "archive", "session", "overlap", "phase"):
    bad = copy.deepcopy(proof)
    first = bad["comparison"][0]
    if error == "hash":
        bad["trials"][0]["finished_us"] += 1
    elif error == "truncated":
        bad["comparison"].pop()
    elif error == "order":
        first["side"] = "b"
        first["archive"] = bad["candidate"]
    elif error == "archive":
        first["archive"] = bad["candidate"]
    elif error == "session":
        first["attempt"]["session"] = "1"
        for w in first["workers"]:
            w["session"] = "1"
    elif error == "overlap":
        bad["trials"][-1]["finished_us"] = first["before_us"] + 1
    else:
        bad["trials"][0]["summary"]["launch_us"]["planned"] = 1
    if error != "hash":
        bad["log_sha256"] = log_hash(bad["trials"])
        bad["comparison_sha256"] = log_hash(bad["comparison"])
    try:
        summarize(bad)
    except ValueError:
        continue
    raise AssertionError(f"accepted invalid comparison: {error}")
