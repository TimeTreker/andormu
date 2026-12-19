"""Canonical package, negative gate and atomic staging tests. No payload runs."""
import json
from pathlib import Path
import runpy
import subprocess
import sys
from tempfile import TemporaryDirectory
from unittest.mock import patch

tool = sys.argv[1]
module = runpy.run_path(tool)
pack, verify, sha, switch = (module[k] for k in ("pack", "verify", "sha", "switch"))
files = {k: k.encode() for k in module["FILES"]}
archive = pack(files)
expected = sha(archive)
assert archive == pack(dict(reversed(list(files.items()))))
assert verify(archive, expected) == files
changed = archive.replace(b"linux-cpu-mock", b"fictional-mode")
assert changed != archive
for data, digest in ((archive, "f" * 64), (changed, sha(changed)), (archive + archive, sha(archive + archive))):
    try:
        verify(data, digest)
    except ValueError:
        pass
    else:
        raise AssertionError("accepted invalid candidate")

with TemporaryDirectory() as tmp:
    root = Path(tmp)
    path = root / "mock.tar"
    path.write_bytes(archive)
    for name, code in (("verify", 0), ("production-check", 3)):
        p = subprocess.run([sys.executable, tool, name, path, expected], capture_output=True, timeout=5)
        assert p.returncode == code, p
        if code:
            assert json.loads(p.stdout)["production"] is False
    first = switch(files, root, expected, lambda path: None)
    current = root / "current"
    assert current.resolve().name == first["active"]

    contents = set(root.iterdir())
    for code, response in ((127, b""), (0, b"andormu-edge-service-v2\n"),
                           (1, b"andormu-edge-service-v1\n")):
        failed = subprocess.CompletedProcess([], code, response, b"")
        for operation in (module["probe_mock"], switch):
            with patch("subprocess.run", return_value=failed) as run:
                try:
                    operation(files, root, expected)
                except ValueError as error:
                    assert "candidate probe failed" in str(error)
                else:
                    raise AssertionError("incorrect service probe accepted")
                assert run.call_count == 1 and run.call_args.args[0][1] == "--service-probe"
            assert current.resolve().name == first["active"] and set(root.iterdir()) == contents
    good = subprocess.CompletedProcess([], 0, b"andormu-edge-service-v1\n", b"")
    with patch("subprocess.run", return_value=good) as run:
        result = module["probe_mock"](files, root, expected)
        assert result["sha256"] == expected and result["dag_checked"] and not result["activated"]
        assert [call.args[0][1] for call in run.call_args_list] == ["--service-probe", "check"]
    assert current.resolve().name == first["active"] and set(root.iterdir()) == contents

    def tamper(candidate):
        (candidate / "bin/edge_dag").write_bytes(b"changed")

    try:
        switch(files, root, expected, tamper)
    except ValueError:
        pass
    else:
        raise AssertionError("activated a modified candidate")
    assert current.resolve().name == first["active"]
    new = dict(files, **{"bin/edge_dag": b"v2"})
    second = switch(new, root, sha(pack(new)), lambda path: None)
    assert second["previous"] == first["active"]
    previous = switch(files, root, expected, lambda path: None)
    assert previous["previous"] == second["active"]
    assert (current / "bin/edge_dag").read_bytes() == files["bin/edge_dag"]


def restart_campaign():
    # Synthetic shell-free evidence, including a late running timestamp.
    rows = []
    for index, roles in enumerate(("mw", "wm", "ww", "mm", "mw")):
        budget = 2 if index < 4 else 1
        sessions = [str(index*3+i+1) for i in range(budget+1)]
        losses = []
        for i, role in enumerate(roles):
            loss = dict(role="master" if role == "m" else "worker", code=-9 if role == "m" else 1,
                        signal_to_observation_us=1, signal_to_record_us=3, record_to_lost_us=1)
            if i < budget:
                loss.update(lost_to_intent_us=1, intent_to_running_us=5)
            losses.append(loss)
        end = dict(state="blocked", attempt=budget, at_us=150)
        row = dict(restarts=budget, losses=losses, sessions=sessions, terminal=end,
                   journal_sha256=sha(str(index).encode()), binary_sha256=sha(files["bin/edge_dag"]),
                   supervisor_sha256=sha(files["tools/service.py"]))
        if budget == 2:
            end.update(state="completed", code=0, activation_us=100, session=sessions[-1], recovery_us=39)
            row.update(first_signal_to_activation_us=40, last_signal_to_activation_us=9,
                       running_to_activation_us=-1, summary=dict(kind="deployment", mock=True,
                       tasks=2392, completed=2392, timing_pass=True, timing_events=0))
        rows.append(row)
    return dict(candidate=dict(profile="linux-cpu-mock", sha256=expected,
                               binary=sha(files["bin/edge_dag"])), faults=rows)


check = runpy.run_path(str(Path(tool).resolve().parents[1] / "benchmarks/service_recovery.py"))["check"]
campaign = restart_campaign()
result = check(campaign, archive, expected)
assert result["sessions"] == 14 and result["timing_passed"] == 4 and not result["production"]
assert check(campaign["faults"], archive, expected) == result
failed = campaign["faults"][0]
sample = dict(task="imu/0", constraint="budget", limit_us=500, observed_us=501)
failed["terminal"].update(state="timing_failed", code=3, timing_sample=sample)
failed["summary"].update(timing_pass=False, timing_events=1, timing_sample=sample)
assert check(campaign, archive, expected)["timing_passed"] == 3
for corrupt in (lambda r: r.pop(), lambda r: r[0].update(binary_sha256=expected),
                lambda r: r[0].update(supervisor_sha256=expected),
                lambda r: r[0].update(journal_sha256=r[1]["journal_sha256"]),
                lambda r: r[1]["sessions"].__setitem__(0, "1"),
                lambda r: r[2]["terminal"].update(recovery_us=0),
                lambda r: r[3]["losses"][0].update(code=1),
                lambda r: r[2]["losses"][0].update(signal_to_observation_us=4),
                lambda r: r[1].update(running_to_activation_us=True),
                lambda r: r[1].update(last_signal_to_activation_us=8),
                lambda r: r[0]["summary"].update(timing_events=1),
                lambda r: r[4].update(summary={}),
                lambda r: r[4]["losses"][1].update(lost_to_intent_us=0)):
    changed = restart_campaign()
    corrupt(changed["faults"])
    try:
        check(changed, archive, expected)
    except ValueError:
        pass
    else:
        raise AssertionError("accepted inconsistent restart evidence")
