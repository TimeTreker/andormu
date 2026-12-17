"""Linux rolling-run sampler. Stream JSONL and preserve the timing exit code."""
import argparse
import json
from pathlib import Path
import subprocess
import sys

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("binary")
parser.add_argument("dag")
parser.add_argument("deployment")
parser.add_argument("mock")
parser.add_argument("--windows", type=int, default=1300)
args = parser.parse_args()
cmd = [args.binary, "run", args.dag, args.deployment, args.mock, "--windows", str(args.windows)]
with subprocess.Popen(cmd, stdout=subprocess.PIPE, text=True) as child:
    proc = Path("/proc") / str(child.pid)
    windows = tasks = boundary = 0
    summary = None
    try:
        for line in child.stdout:
            row = json.loads(line)
            if summary or row["kind"] not in ("rolling_summary", "window"):
                raise ValueError("unexpected record")
            if row["kind"] == "rolling_summary":
                summary = row
            else:
                if row["begin_us"] != boundary or row["end_us"] <= boundary:
                    raise ValueError("non-contiguous boundary")
                tasks += row["tasks"]
                windows += 1
                boundary = row["end_us"]
                try:
                    for field in (proc / "status").read_text().splitlines():
                        key, _, val = field.partition(":")
                        if key in ("VmRSS", "Threads"):
                            row[key] = int(val.split()[0])
                    row["fd"] = sum(1 for _ in (proc / "fd").iterdir())
                except FileNotFoundError:
                    if windows != args.windows:
                        raise
            print(json.dumps(row), flush=True)
    finally:
        if child.poll() is None and sys.exc_info()[0] is not None:
            child.terminate()
    status = child.wait()
    if (not summary or windows != args.windows or summary["windows"] != windows or
            summary["tasks"] != tasks or status != (0 if summary["timing_pass"] else 3)):
        sys.exit("incomplete or inconsistent rolling run")
    sys.exit(status)
