"""Recheck dispatcher intervals and switches around a window-relative threshold."""
import argparse
from collections import defaultdict
import json
from pathlib import Path
from statistics import median

from stream_pressure import summarize


def stats(samples):
    measured = [(wall, reading) for wall, reading in samples if reading is not None]
    return dict(intervals=len(samples), measured=len(measured),
                median_us=median(w for w, _ in samples) if samples else None,
                max_us=max((w for w, _ in samples), default=None),
                median_cpu_ns=median(a["cpu_ns"] for _, a in measured) if measured else None,
                voluntary=sum(a["voluntary"] > 0 for _, a in measured),
                involuntary=sum(a["involuntary"] > 0 for _, a in measured),
                either=sum(bool(a["voluntary"] or a["involuntary"]) for _, a in measured))


def intervals(runs, threshold_us):
    if type(threshold_us) is not int or threshold_us <= 0:
        raise ValueError("expected a positive threshold")
    all_samples = defaultdict(list)
    crossing = defaultdict(list)
    # Count the operation itself once, even if several later commands
    # in this domain missed their slots. Never charge an earlier gap to it.
    for run in runs:
        for row in run["handoffs"].values():
            for phase, start, end in (("supervision", "checking_us", "checked_us"),
                                      ("notification", "notifying_us", "notified_us")):
                begin, finish = row[start], row[end]
                if begin < 0:
                    continue
                key = run["load"], run["deployment"], row["domain"], phase
                sample = finish - begin, row[phase]
                all_samples[key].append(sample)
                if begin < threshold_us <= finish:
                    crossing[key].append(sample)
    return [dict(load=k[0], deployment=k[1], domain=k[2], phase=k[3],
                 total=stats(all_samples[k]), crossing=stats(crossing[k]))
            for k in sorted(all_samples)]


def before_checks(runs, threshold_us):
    """Wall time before each measured check, outside the operation itself."""
    if type(threshold_us) is not int or threshold_us <= 0:
        raise ValueError("expected a positive threshold")
    samples = defaultdict(list)
    for run in runs:
        cursors = {(o["window"], o["domain"]): o["opened_us"] for o in run["openings"]}
        # Receipts are canonical by task, not execution order. Claims belong
        # to the parallel worker and must never advance this cursor.
        for row in sorted(run["handoffs"].values(), key=lambda r: r["rank"]):
            burst = row["window"], row["domain"]
            begin = cursors[burst]
            end = row["checking_us"]
            signal = -1 if "deferred_past" in row else row["notified_us"]
            cursors[burst] = max(row["decision_us"], signal, row["dispatched_us"], row.get("flushed_us", -1))
            if end == -1:
                continue
            if end < begin:
                raise ValueError("overlapping dispatcher checks")
            key = run["load"], run["deployment"], row["domain"], row["rank"] == 0
            samples[key].append((begin, end))

    def wall(spans):
        durations = [end - begin for begin, end in spans]
        return dict(intervals=len(spans), median_us=median(durations) if spans else None,
                    max_us=max(durations, default=None))

    return [dict(load=k[0], deployment=k[1], domain=k[2], first=k[3],
                 total=wall(spans),
                 crossing=wall([(a, b) for a, b in spans if a < threshold_us <= b]))
            for k, spans in sorted(samples.items())]


def verify(directory, data, threshold_us):
    if not data.get("audit_activity"):
        raise ValueError("missing dispatcher activity")
    if summarize(directory, data) != data["groups"]:
        raise ValueError("changed aggregate")
    return dict(threshold_us=threshold_us, inputs=data["inputs"],
                groups=intervals(data["runs"], threshold_us),
                before_checks=before_checks(data["runs"], threshold_us))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("threshold_us", type=int, help="offset from window start, in microseconds")
    args = parser.parse_args()
    batch = json.loads((args.directory / "results.json").read_bytes())
    print(json.dumps(verify(args.directory, batch, args.threshold_us), indent=2))
