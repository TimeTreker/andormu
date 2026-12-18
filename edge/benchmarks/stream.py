"""Sample a Linux multi-process stream without accumulating its receipts."""
import argparse
import json
from pathlib import Path
import subprocess
import sys


def sample(pid):
    path = Path("/proc") / str(pid)
    values = {}
    for line in (path / "status").read_text().splitlines():
        key, _, rest = line.partition(":")
        if key in ("VmRSS", "Threads"):
            values[key] = int(rest.split()[0])
    values["fd"] = len(list((path / "fd").iterdir()))
    return values


parser = argparse.ArgumentParser(description=__doc__)
for key in ("binary", "dag", "deployment", "mock", "processes"):
    parser.add_argument(key)
parser.add_argument("--windows", type=int, default=1300)
parser.add_argument("--audit", action="store_true", help="audit remote bindings and end-to-end timing")
parser.add_argument("--max-rss-kib", type=int)
parser.add_argument("--max-threads", type=int)
parser.add_argument("--max-fds", type=int)
parser.add_argument("--max-start-delay-us", type=int, help="require every task to start within this limit")
parser.add_argument("--max-end-to-end-us", type=int, help="require complete end-to-end samples within this limit")
args = parser.parse_args()
limits = {k: v for k, v in (("VmRSS", args.max_rss_kib), ("Threads", args.max_threads),
                            ("fd", args.max_fds)) if v is not None}
latency = {k: v for k, v in (("start_delay_us", args.max_start_delay_us),
                             ("end_to_end_us", args.max_end_to_end_us)) if v is not None}
if (args.windows < 1 or (limits and args.windows < 2) or
        any(v < 1 for v in [*limits.values(), *latency.values()])):
    parser.error("positive windows and limits required, with at least two windows for resource checks")
if latency:
    args.audit = True
command = [args.binary, "stream", args.dag, args.deployment, args.mock, args.processes,
           "--windows", str(args.windows)]
if args.audit:
    command.append("--audit")
with subprocess.Popen(command, stdout=subprocess.PIPE, text=True) as p:
    summary = identity = None
    windows = tasks = completed = events = samples = end = 0
    peak = dict(VmRSS=0, Threads=0, fd=0)
    totals = dict(missing_inputs=0)
    if args.audit:
        totals.update(remote_required=0, remote_absent=0, remote_late=0, missed_slots=0,
                      over_budget=0, end_to_end_tasks=0, end_to_end_started=0)
    maxima = dict(start_delay_us=None, end_to_end_us=None) if args.audit else {}
    try:
        for line in p.stdout:
            data = json.loads(line)
            if summary is not None:
                raise ValueError("data after summary")
            if data["kind"] == "stream_summary":
                summary = data
                exceeded = [k for k, v in limits.items() if peak[k] > v]
                exceeded.extend(k for k, v in latency.items() if maxima[k] is not None and maxima[k] > v)
                incomplete = []
                if "start_delay_us" in latency and (not tasks or totals["started"] != tasks):
                    incomplete.append("start_delay_us")
                if "end_to_end_us" in latency and (not totals["end_to_end_tasks"] or
                        totals["end_to_end_started"] != totals["end_to_end_tasks"]):
                    incomplete.append("end_to_end_us")
                clean = not totals["missing_inputs"] and not any(totals.get(k) for k in
                            ("remote_absent", "remote_late", "missed_slots", "over_budget"))
                summary.update(totals, **maxima, samples=samples, peak=peak if samples else None,
                               limits=limits, latency_limits=latency, exceeded=exceeded, incomplete=incomplete,
                               checks_pass=summary["timing_pass"] and clean and not exceeded and not incomplete)
            else:
                if data["kind"] != "stream_window" or data["index"] != windows:
                    raise ValueError("window gap")
                if end is not None and data["begin_us"] != end:
                    raise ValueError("gap or overlap in logical time")
                end = data.get("end_us")  # Earlier binaries only report begin_us.
                if end is not None and end <= data["begin_us"]:
                    raise ValueError("invalid window duration")
                if not data["workers"] or len(set(data["workers"].values())) != len(data["workers"]):
                    raise ValueError("missing or duplicate workers")
                key = (data["session"], data["workers"], data["activation_us"] - data["begin_us"])
                if identity is None:
                    identity = key
                if identity != key:
                    raise ValueError("session, workers or clock changed")
                windows += 1
                tasks += data["tasks"]
                completed += data["completed"]
                events += data["timing_events"]
                # Older binaries lack start counts. They can still be sampled
                # without a start limit, but cannot prove start coverage.
                if args.audit and windows == 1 and "started" in data:
                    totals["started"] = 0
                if args.audit and (("started" in totals) != ("started" in data) or
                                   ("start_delay_us" in latency and "started" not in data)):
                    raise ValueError("missing or inconsistent start coverage")
                for k in totals:
                    if type(data[k]) is not int or data[k] < 0:
                        raise ValueError(f"invalid count {k}")
                    totals[k] += data[k]
                if args.audit and (data["remote_absent"] + data["remote_late"] > data["remote_required"] or
                                   data["end_to_end_tasks"] > data["tasks"] or
                                   data["end_to_end_started"] > data["end_to_end_tasks"] or
                                   bool(data["end_to_end_started"]) != (data["end_to_end_us"] is not None)):
                    raise ValueError("inconsistent audit counts")
                if "started" in totals and (not data["completed"] <= data["started"] <= data["tasks"] or
                        data["end_to_end_started"] > data["started"] or
                        bool(data["started"]) != (data["start_delay_us"] is not None)):
                    raise ValueError("inconsistent start counts")
                for k, prior in maxima.items():
                    value = data[k]
                    if value is not None:
                        if type(value) is not int or value < 0:
                            raise ValueError(f"invalid time {k}")
                        maxima[k] = value if prior is None else max(prior, value)
                if windows < args.windows:
                    data["master_resources"] = sample(p.pid)
                    data["worker_resources"] = {k: sample(pid) for k, pid in data["workers"].items()}
                    members = [data["master_resources"], *data["worker_resources"].values()]
                    for k in peak:
                        peak[k] = max(peak[k], sum(member[k] for member in members))
                    samples += 1
                print(json.dumps(data), flush=True)
    finally:
        if sys.exc_info()[0] is not None and p.poll() is None:
            p.stdout.close()
            p.terminate()
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                p.kill()
    code = p.wait()
    passed = completed == tasks and tasks > 0 and not events
    if (not summary or windows != args.windows or summary["windows"] != windows or
            summary["tasks"] != tasks or summary["completed"] != completed or
            summary["timing_events"] != events or summary["timing_pass"] != passed or
            code != (0 if passed else 3)):
        sys.exit("incomplete or inconsistent stream")
    print(json.dumps(summary), flush=True)
    sys.exit(0 if summary["checks_pass"] else 3)
