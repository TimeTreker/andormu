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
                    activation_us=start + 50090, tasks=count)
               for i, (name, count) in enumerate([("capture", tasks - 2), ("driving", 1), ("perception", 1)], 1)]
    summary = dict(kind="deployment", tasks=tasks, completed=tasks, timing_events=int(index == 0),
                   mock=True, timing_pass=index != 0)
    result = dict(attempt=dict(session=session, kind="attempt"), before_us=start, finished_us=start + 90000,
                  workers=workers, windows=windows, spawn_to_activation_us=50090, code=3 if not index else 0,
                  summary=summary)
    if side:
        result.update(side=side, archive=side * 64)
    else:
        for worker in workers:
            worker.update(registered_us=start + 65, ready_sent_us=start + 89)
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
assert report["1"]["handshake_medians_us"] == dict(
    last_register_from_spawn=5, register_after_inspection=0, until_last_ready=9, until_decision=1)
delayed = copy.deepcopy(proof)
for row in delayed["trials"]:
    row["workers"][0].update(registered_us=row["before_us"] + 85, ready_sent_us=row["before_us"] + 86)
delayed["log_sha256"] = log_hash(delayed["trials"])
assert summarize(delayed)["30"]["handshake_medians_us"] == dict(
    last_register_from_spawn=25, register_after_inspection=5, until_last_ready=4, until_decision=1)
legacy = copy.deepcopy(proof)
del legacy["version"]
for row in legacy["trials"]:
    del row["summary"]["launch_us"]["inspected"]
    for worker in row["workers"]:
        del worker["registered_us"], worker["ready_sent_us"]
legacy["log_sha256"] = log_hash(legacy["trials"])
assert "handshake_medians_us" not in summarize(legacy)["5"]
for error in ("hash", "truncated", "order", "archive", "session", "overlap", "phase", "early", "late", "missing", "reverse", "version"):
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
    elif error == "early":
        bad["trials"][0]["workers"][0]["ready_sent_us"] = 79
    elif error == "late":
        bad["trials"][0]["workers"][0]["ready_sent_us"] = 91
    elif error == "missing":
        del bad["trials"][0]["workers"][1]["registered_us"]
    elif error == "reverse":
        bad["trials"][0]["workers"][2]["registered_us"] = 90
    elif error == "version":
        del bad["version"]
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
