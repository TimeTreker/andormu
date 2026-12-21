"""Native stream levels keep the strict verdict visible and reject invalid manifests."""
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

binary, app = sys.argv[1], Path(sys.argv[2])
cmd = [binary, "stream", *[app / f"{name}.yaml" for name in ("dag", "deployment", "mock", "processes")]]
with TemporaryDirectory() as tmp:
    file = Path(tmp) / "acceptance.yaml"
    original = (app / "acceptance.yaml").read_text()
    for level, divisor in (("strict", None), ("standard", 1000), ("high", 10000), ("functional", None)):
        file.write_text(original.replace("timing: standard", f"timing: {level}"))
        result = subprocess.run([*cmd, "--windows", "2", "--acceptance", file, "--audit"],
                                capture_output=True, timeout=5)
        assert result.returncode in (0, 3), result.stderr
        a, b, s = map(json.loads, result.stdout.splitlines())
        assert s["windows"] == 2 and s["tasks"] == a["tasks"] + b["tasks"] == 152
        verdict = s["acceptance"]
        assert verdict["timing"] == level and verdict["misses"] == s["tasks"] - s["completed"]
        assert sum(verdict["actions"].values()) == s["timing_events"]
        assert verdict["allowed_misses"] == (s["tasks"] // divisor if divisor else 0)
        assert (result.returncode == 0) == verdict["passed"]
        assert s["timing_pass"] == (not verdict["misses"] and not s["timing_events"])
        if level == "strict":
            assert verdict["passed"] == s["timing_pass"]
    for level, limit in (("standard", 1000000), ("fast", 100000), ("seamless", None)):
        file.write_text(original.replace("recovery: standard", f"recovery: {level}"))
        inspect = [binary, "acceptance", *cmd[2:], "--windows", "2", "--acceptance", file]
        manifest = json.loads(subprocess.check_output(inspect, timeout=3))
        assert manifest == dict(kind="acceptance", timing="standard", recovery=level,
                                restart_limit_us=limit, workers=3, tasks=152, windows=2, window_us=100000)
    inspect[7] = str(2**63 - 1)
    assert subprocess.run(inspect, timeout=3).returncode == 2
    for bad in ("name: another", "revision: 2", "kind: Deployment"):
        file.write_text(original.replace(next(line for line in original.splitlines()
                                              if line.startswith(bad.split(":")[0] + ":")), bad))
        result = subprocess.run([*cmd, "--windows", "2", "--acceptance", file], capture_output=True, timeout=3)
        assert result.returncode == 2 and not result.stdout
    file.write_text(original)
    for args in (["--acceptance", file], ["--windows", "2", "--acceptance"],
                 ["--windows", "2", "--unknown", file]):
        result = subprocess.run([*cmd, *args], capture_output=True, timeout=3)
        assert result.returncode == 2 and not result.stdout
