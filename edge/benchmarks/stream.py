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
args = parser.parse_args()
command = [args.binary, "stream", args.dag, args.deployment, args.mock, args.processes,
           "--windows", str(args.windows)]
with subprocess.Popen(command, stdout=subprocess.PIPE, text=True) as p:
    summary = identity = None
    windows = tasks = completed = events = 0
    try:
        for line in p.stdout:
            data = json.loads(line)
            if summary is not None:
                raise ValueError("data after summary")
            if data["kind"] == "stream_summary":
                summary = data
            else:
                if data["kind"] != "stream_window" or data["index"] != windows:
                    raise ValueError("window gap")
                key = (data["session"], data["workers"], data["activation_us"] - data["begin_us"])
                if identity is None:
                    identity = key
                if identity != key:
                    raise ValueError("session, workers or clock changed")
                windows += 1
                tasks += data["tasks"]
                completed += data["completed"]
                events += data["timing_events"]
                if windows < args.windows:
                    data["master_resources"] = sample(p.pid)
                    data["worker_resources"] = {k: sample(pid) for k, pid in data["workers"].items()}
            print(json.dumps(data), flush=True)
    finally:
        if sys.exc_info()[0] is not None and p.poll() is None:
            p.terminate()
    code = p.wait()
    passed = completed == tasks and tasks > 0 and not events
    if (not summary or windows != args.windows or summary["windows"] != windows or
            summary["tasks"] != tasks or summary["completed"] != completed or
            summary["timing_events"] != events or summary["timing_pass"] != passed or
            code != (0 if passed else 3)):
        sys.exit("incomplete or inconsistent stream")
    sys.exit(code)
