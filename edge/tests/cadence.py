import argparse
import json
from pathlib import Path
import runpy
import subprocess
import sys
from tempfile import TemporaryDirectory

root = Path(__file__).resolve().parents[1] / "benchmarks" / "cadence"
measure = runpy.run_path(str(root / "compare.py"))["measure"]
cfg = argparse.Namespace(period_ms=10, samples=4, iterations=100, warmup=1)
sample = "cadence-v1 edge 10 5 100 99 0\n1\n10000001\n20002001\n40000001\n50000001\n"
m = measure(sample, "edge", cfg)
assert m["p99_us"] == 9998 and m["p50_us"] == 2 and m["gaps"] == 1
for bad in (sample.replace("edge", "ros2"), sample.replace("10 5", "10 6"),
            sample+"60000001\n", sample.replace("40000001", "20002001")):
    try:
        measure(bad, "edge", cfg)
    except ValueError:
        continue
    raise AssertionError(bad)

with TemporaryDirectory() as tmp:
    absent = str(Path(tmp) / "unavailable")
    args = [sys.executable, root / "compare.py", "--edge", sys.argv[1], "--ros2", absent,
            "--cyberrt", absent, "--samples", "12", "--rounds", "1", "--warmup", "2",
            "--require-all", "--raw", tmp]
    p = subprocess.run(args, text=True, capture_output=True, timeout=10)
    assert p.returncode == 3, p.stderr
    runs = json.loads(p.stdout)["results"]
    assert runs["edge"]["runs"][0]["intervals"] > 0
    assert runs["ros2"] == runs["cyberrt"] == {"status": "unavailable"}
    assert (Path(tmp) / "edge-1.txt").exists()
    assert subprocess.run(args + ["--period-ms", "20"], capture_output=True).returncode == 1
    warm = subprocess.run(args + ["--edge-wake-ahead-us", "500"], capture_output=True, text=True)
    assert warm.returncode == 3 and json.loads(warm.stdout)["edge_wake_ahead_us"] == 500
    assert subprocess.run(args + ["--edge-wake-ahead-us", "1001"], capture_output=True).returncode == 2
    if sys.platform == "linux":
        jitter = [sys.executable, root / "jitter.py", sys.argv[1], sys.argv[1],
                  "--samples", "8", "--warmup", "2", "--workers", "1"]
        measured = subprocess.run(jitter, capture_output=True, text=True, timeout=15)
        assert measured.returncode == 0, measured.stderr
        data = json.loads(measured.stdout)
        assert data["workers"] == 1 and data["cpus"]
        assert [r["wake_ahead_us"] for r in data["runs"]] == [0]*6 + [500]*6
        for row in data["runs"]:
            assert row["callbacks"] + row["missed"] == 10 and row["cpu_ms"] >= 0
        assert subprocess.run(jitter + ["--workers", "9"], capture_output=True).returncode == 2
        assert subprocess.run(jitter + ["--lead", "0"], capture_output=True).returncode == 2
