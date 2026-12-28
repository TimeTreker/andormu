"""Compare complete FAST CPU Mock captures, retaining failed timing runs."""
import argparse
from collections import defaultdict
import json
from pathlib import Path

from recovery_acceptance import fresh
from service_restarts import require
from stream_profiles import distribution


FAST_US = 100000


def counts(report):
    timing = report["start_delay"]
    started, missed, first, opening = (timing[k] for k in
                                       ("started", "missed_slots", "first_window_missed", "opening_missed"))
    tasks, completed, events = (report[k] for k in ("tasks", "completed", "timing_events"))
    require(all(type(n) is int for n in (tasks, completed, events, started, missed, first, opening))
            and tasks > 0 and 0 <= completed <= started <= tasks
            and 0 <= opening <= first <= missed <= min(events, tasks-started)
            and report["timing_pass"] == (completed == tasks and events == 0),
            "inconsistent start coverage")
    metrics = ("p95_us", "p99_us", "max_us")
    if started:
        p95, p99, maximum = (timing[k] for k in metrics)
        require(all(type(n) is int for n in (p95, p99, maximum)) and 0 <= p95 <= p99 <= maximum,
                "invalid start delays")
    else:
        require(not set(metrics).intersection(timing), "delay without starts")
    return dict(tasks=tasks, completed=completed, started=started, missed_slots=missed,
                first_window_missed=first, opening_missed=opening)


def compare(lines):
    records = iter(map(json.loads, lines))
    reference = tasks = None
    totals = defaultdict(lambda: defaultdict(int))
    profiles = defaultdict(list)
    seen = set()
    for plan in records:
        rounds, digests = plan["rounds"], plan["sha256"]
        require(plan["kind"] == "recovery_plan" and plan["recovery"] == "fast"
                and type(rounds) is int and rounds > 0, "expected a FAST capture")
        key = (digests["deployment"], digests["processes"])
        common = {k: v for k, v in plan.items() if k not in ("sha256", "rounds")}
        common["sha256"] = {k: v for k, v in digests.items() if k not in ("deployment", "processes")}
        require(reference is None or reference == common, "incompatible restart batches")
        reference = common
        rows = []
        for i in range(rounds*2):
            row = next(records, None)
            require(row and row["kind"] == "restart" and row["index"] == i//2 and row["restarts"] == 1
                    and row["binary_sha256"] == digests["binary"] and row["supervisor_sha256"] == digests["runner"]
                    and len(row["sessions"]) == 2 and len(set(row["sessions"])) == 2
                    and not seen.intersection(row["sessions"])
                    and row["terminal"]["session"] == row["sessions"][1]
                    and row["last_signal_to_activation_us"] == row["first_signal_to_activation_us"]
                    and ("prepared_master" in row["losses"][0]) == plan["prepare_retry"],
                    "invalid or repeated trial")
            seen.update(row["sessions"])
            coverage = counts(row["summary"])
            require(tasks is None or coverage["tasks"] == tasks, "task count changed")
            tasks = coverage["tasks"]
            for field, value in coverage.items():
                totals[key][field] += value
            rows.append(row)
        score = fresh(dict(restart_limit_us=FAST_US), rows, rounds)
        require(next(records, None) == dict(kind="recovery_summary", recovery="fast", **score),
                "inconsistent FAST totals")
        profiles[key].extend(rows)
    require(profiles, "no restart trials")
    output = []
    for (deployment, processes), rows in profiles.items():
        delays = [r["summary"]["start_delay"] for r in rows if r["summary"]["start_delay"]["started"]]
        output.append(dict(deployment=deployment, processes=processes, totals=dict(totals[deployment, processes]),
                           score=fresh(dict(restart_limit_us=FAST_US), rows, len(rows)//2),
                           activation_us=distribution([r["last_signal_to_activation_us"] for r in rows]),
                           per_run={k: distribution([d[k] for d in delays])
                                    for k in ("p95_us", "p99_us", "max_us")} if delays else {}))
    return output


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("capture", type=Path)
    try:
        with parser.parse_args().capture.open() as lines:
            print(json.dumps(compare(lines), indent=2))
    except (OSError, KeyError, ValueError, TypeError, IndexError) as error:
        parser.error(str(error))
