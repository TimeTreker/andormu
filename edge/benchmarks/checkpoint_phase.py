"""Recheck paired independent checkpoint saves including late preparation."""
import argparse
from collections import defaultdict
import json
from pathlib import Path
from statistics import median

FIELDS = ("run first_ms version reserved marker_file_us marker_dir_us stage_begin_us stage_end_us "
          "stage_intent_us stage_window_us save_begin_us save_end_us file_us dir_us file_cpu_ns "
          "file_voluntary file_involuntary dir_cpu_ns dir_voluntary dir_involuntary stage_us").split()


def compare(lines, runs, alternate, threshold=10000):
    if (not 12 <= runs <= 120 or runs % 12 or not 2500 < alternate < 100000 or threshold < 1):
        raise ValueError("invalid comparison settings")
    rows = iter(lines)
    if next(rows, "").split() != FIELDS:
        raise ValueError("expected paired checkpoint columns")
    groups = defaultdict(list)
    for run in range(runs):
        first = (90, 140, 190, 190, 140, 90)[run // 4 % 6]
        stage = (2500, alternate, alternate, 2500)[run % 4]
        previous = 0
        for version in range(1, 7):
            values = list(map(int, next(rows, "").split()))
            if len(values) != len(FIELDS) or values[:4] != [run, first, version, 1] or values[-1] != stage:
                raise ValueError("expected reserved ABBA saves in version order")
            x = dict(zip(FIELDS, values))
            due = first * 1000 + (version - 1) * 100000
            begin, ready = x["stage_begin_us"], x["stage_end_us"]
            start, end = x["save_begin_us"], x["save_end_us"]
            if (min(values[:14]) < 0 or begin < previous + x["marker_file_us"] + x["marker_dir_us"] or
                    (version > 1 and (begin < due - 100000 + stage or x["marker_file_us"])) or
                    ready < begin + x["stage_intent_us"] + x["stage_window_us"] or
                    start < max(ready, due) or end < start + x["file_us"] + x["dir_us"]):
                raise ValueError("inconsistent storage timing")
            for name in ("file", "dir"):
                activity = [x[name + k] for k in ("_cpu_ns", "_voluntary", "_involuntary")]
                if activity != [-1] * 3 and (min(activity) < 0 or activity[0] >= (x[name + "_us"] + 1) * 1000):
                    raise ValueError("inconsistent thread sample")
            previous = end
            # Both arms stage immediately at startup, before a window origin exists.
            groups[stage if version > 1 else 0, version].append(
                (ready - begin, ready - due, x["file_us"], x["dir_us"], end - due))
    result = []
    for (stage, version), samples in sorted(groups.items()):
        prep, pending, file, directory, finish = zip(*samples)
        result.append(dict(stage_us=stage, version=version, saves=len(samples),
                           slow_preparations=sum(x >= threshold for x in prep),
                           late_preparations=sum(x > 0 for x in pending),
                           slow_files=sum(x >= threshold for x in file),
                           slow_directories=sum(x >= threshold for x in directory),
                           median_finish_us=median(finish), max_finish_us=max(finish),
                           slow_finishes=sum(x >= threshold for x in finish)))
    if next(rows, None) is not None:
        raise ValueError("unexpected extra records")
    return dict(runs=runs, alternate_us=alternate, threshold_us=threshold, groups=result)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("record", type=Path)
    parser.add_argument("runs", type=int)
    parser.add_argument("alternate_us", type=int)
    parser.add_argument("--threshold-us", type=int, default=10000)
    args = parser.parse_args()
    with args.record.open() as data:
        print(json.dumps(compare(data, args.runs, args.alternate_us, args.threshold_us)))
