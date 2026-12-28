"""Interrupt only descendants of this test and reconcile two real launch generations."""
import ctypes
import json
import os
from pathlib import Path
import runpy
import shlex
import shutil
import signal
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
from unittest.mock import patch

binary, tool = sys.argv[1:]


def read(path):
    return json.loads(path.read_text())


def exercise(root, mode):
    state = root / mode
    cmd = [sys.executable, tool, binary, *files, "--state", state, "--windows", "6",
           "--restarts", "0" if mode == "exhausted" else "1"]
    if mode == "resume_probe":
        wrapper = root / "loader"
        wrapper.write_text("#!/bin/sh\nif [ \"$1\" = --service-probe ] && [ \"$ANDORMU_TEST_BAD_LOADER\" = 1 ]; then\n"
                           "  exit 127\nfi\nexec " + shlex.quote(binary) + " \"$@\"\n")
        wrapper.chmod(0o700)
        cmd[2] = wrapper
    with subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as p:
        deadline = time.monotonic() + 6
        while time.monotonic() < deadline:
            assert p.poll() is None, p.communicate()
            records = list(state.glob("*-running.json"))
            if records:
                master = read(records[0])["master"]
                children = Path(f"/proc/{master}/task/{master}/children")
                if children.exists():
                    workers = list(map(int, children.read_text().split()))
                    if len(workers) == 2:
                        break
            time.sleep(.005)
        else:
            raise AssertionError("workers did not start")
        time.sleep(.18)
        if mode == "journal":
            record = next(state.glob("*-intent.json"))
            record.write_text("{}")
        if mode == "changed":
            files[-1].write_text(original + "\n")
        victim = workers[0] if mode == "worker" else master
        assert os.getpgid(victim) == master and os.getpgid(master) == master
        assert int(Path(f"/proc/{master}/stat").read_text().rsplit(")", 1)[1].split()[1]) == p.pid
        if mode.startswith("resume"):
            assert subprocess.run([*cmd, "--resume"], capture_output=True, timeout=5).returncode == 1
            sent = time.monotonic_ns() // 1000
            p.kill()
            assert p.wait(timeout=5) == -signal.SIGKILL
            for pid in [master, *workers]:
                assert os.waitpid(pid, 0)[0] == pid
            if mode == "resume_tail":
                # A durable record without its replacement inventory is
                # evidence of an interrupted commit, never a launch grant.
                (state / "003-reaped.json").write_text("{}")
            elif mode == "resume_journal":
                next(state.glob("*-intent.json")).write_text("{}")
            elif mode == "resume_output":
                (state / "master-0.jsonl").write_text("{}")
            elif mode == "resume_pending":
                (state / ".pending").write_text("{}")
            elif mode == "resume_exhausted":
                cmd[-1] = "2"
            elif mode == "resume_config":
                files[-1].write_text(original + "\n")
            before = {f: f.read_bytes() for f in state.iterdir()}
            env = dict(os.environ, ANDORMU_TEST_BAD_LOADER="1") if mode == "resume_probe" else None
            result = subprocess.run([*cmd, "--resume"], text=True, capture_output=True, timeout=6, env=env)
            if mode == "resume_probe":
                assert "probe failed" in result.stderr and before == {f: f.read_bytes() for f in state.iterdir()}
            if mode == "resume_config":
                files[-1].write_text(original)
            if mode != "resume":
                assert result.returncode == 1 and len(list(state.glob("*-running.json"))) == 1
                return
            assert result.returncode == 0, result
            end = json.loads(result.stdout)
            assert end["state"] == "completed" and end["attempt"] == 1
            assert end["session"] != json.loads((state / "master-0.stderr").read_text())["session"]
            assert read(sorted(state.glob("*-reaped.json"))[0])["proof"] == "lease_released"
            print("supervisor", "signal_to_activation_us", end["activation_us"] - sent)
            assert subprocess.run([*cmd, "--resume"], capture_output=True, timeout=6).returncode == 1
            return
        sent = time.monotonic_ns() // 1000
        os.kill(victim, signal.SIGKILL)
        out, err = p.communicate(timeout=10)
        for pid in [master, *workers]:
            assert not Path(f"/proc/{pid}").exists()
    if mode == "changed":
        files[-1].write_text(original)
    records = sorted(state.glob("*-running.json"))
    if mode in ("journal", "changed", "exhausted"):
        assert p.returncode == 1 and len(records) == 1, (out, err)
        if mode == "exhausted":
            assert json.loads(out)["state"] == "blocked"
        else:
            assert "changed" in err
        return
    assert p.returncode == 0 and len(records) == 2, (out, err, list(state.iterdir()))
    end = json.loads(out)
    assert end["attempt"] == 1 and end["state"] == "completed"
    assert end["session"] != json.loads((state / "master-0.stderr").read_text().splitlines()[0])["session"]
    elapsed = end["activation_us"] - sent
    assert 0 < end["recovery_us"] <= elapsed
    print(mode, "signal_to_activation_us", elapsed, "detected_to_activation_us", end["recovery_us"])
    assert len(list(state.glob("*-reaped.json"))) == 2
    assert subprocess.run(cmd, capture_output=True, timeout=5).returncode == 1


service = runpy.run_path(tool)
for fallback in (False, True):
    with subprocess.Popen([sys.executable, "-c", "import sys; sys.stdin.read()"],
                          stdin=subprocess.PIPE) as child:
        with patch.object(os, "pidfd_open", create=True,
                          side_effect=PermissionError if fallback else getattr(os, "pidfd_open", OSError)):
            deadline = service["now"]() + 3000
            assert service["wait_for_exit"](child.pid, deadline) >= deadline
            assert child.poll() is None
            child.stdin.close()
            deadline = service["now"]() + 3000000
            assert service["wait_for_exit"](child.pid, deadline) < deadline
            # pidfd readiness is a hint only. Neither wait may consume status.
            status = os.waitid(os.P_PID, child.pid, os.WEXITED | os.WNOHANG | os.WNOWAIT)
            assert status.si_pid == child.pid and status.si_status == 0
            assert child.wait() == 0


assert ctypes.CDLL(None).prctl(36, 1, 0, 0, 0) == 0  # Reap this test's orphaned descendants.
with TemporaryDirectory() as tmp:
    root = Path(tmp)
    files = []
    for kind, spec in [
        ("DAG", """  nodes:
    a: {operator: read, source: true, period: 120000, budget: 40000, deadline: 60000, output: Reading}
    b: {operator: use, period: 120000, phase: 60000, budget: 40000, deadline: 55000, output: Copy,
        inputs: {x: {from: a, type: Reading, max_age: 100000}}}
"""),
        ("Deployment", """  lanes: {a: in, b: out}
  window_us: 120000
  clock_epoch: 1
  calibration: 1
"""),
        ("Mock", "  operators: {read: {n: tick}, use: {copy: x.n}}"),
        ("Processes", "  processes: {first: [in], second: [out]}\n  pool: {slots: 8, slot_bytes: 64}")
    ]:
        path = root / (kind + ".yaml")
        path.write_text(f"apiVersion: andormu.edge/v1\nkind: {kind}\nname: test\nrevision: 1\nspec:\n{spec}")
        files.append(path)
    original = files[-1].read_text()
    staged = root / "staged"
    journal = service["Journal"](staged, [Path(binary)], False)
    try:
        journal.record("running", 0)
        old = (staged / "head").read_bytes()
        barriers = []
        def observe_barrier(path):
            barriers.append(((path / "head").read_bytes(), len(list(path.glob("*.json")))))
            service["Journal"].sync(path)
        with patch.object(journal, "sync", side_effect=observe_barrier):
            journal.stage("reaped", 0)
            journal.stage("lost", 0)
            journal.check()
            assert not barriers and (staged / "head").read_bytes() == old
            journal.record("intent", 1, mode="fresh_mock")
        assert barriers == [(old, 4), (journal.head(), 4)]
        assert sorted(read(staged / "head")) == [
            "000-running.json", "001-reaped.json", "002-lost.json", "003-intent.json"]
        journal.check()
        with (staged / "002-lost.json").open("ab") as f:
            f.write(b" ")
        try:
            journal.check()
        except ValueError as exc:
            assert str(exc) == "journal changed"
        else:
            raise AssertionError("changed batch accepted")
    finally:
        os.close(journal.lease)

    # Fail either side of publishing the prepared attempt. Even a visible
    # replacement head cannot authorize a grant after a failed barrier.
    for fail_at in (1, 2):
        state = root / f"failed-sync-{fail_at}"
        journal = service["Journal"](state, [Path(binary), *files], False)
        command = [binary, "deploy", *files, "--windows", "6", "--service-events"]
        spare = service["PreparedRetry"](journal, command)
        try:
            journal.record("running", 0)
            old = journal.committed
            spare.prepare(service["now"]() + 5000000)
            child = spare.child
            for name in ("reaped", "lost", "intent"):
                journal.stage(name, int(name == "intent"))
            calls = []
            def fail_barrier(path):
                calls.append(path)
                if len(calls) == fail_at:
                    raise OSError("injected barrier failure")
                service["Journal"].sync(path)
            with patch.object(journal, "sync", side_effect=fail_barrier), \
                    patch.object(spare, "control", wraps=spare.control) as control:
                try:
                    service["attempt_run"](journal, 1, command, 5, set(), spare, False)
                except OSError as exc:
                    assert str(exc) == "injected barrier failure"
                else:
                    raise AssertionError("grant after failed journal sync")
                control.sendall.assert_not_called()
            assert journal.committed == old and child.returncode is not None
            assert (state / "head").read_bytes() == (old if fail_at == 1 else journal.head())
            assert not (state / "master-1.jsonl").read_bytes()
        finally:
            spare.close()
            os.close(journal.lease)

    assert subprocess.check_output([binary, "--service-probe"], timeout=5) == b"andormu-edge-service-v1\n"
    fake = root / "bad-loader"
    fake.write_text("#!/bin/sh\necho 'library unavailable' >&2\nexit 127\n")
    fake.chmod(0o700)
    state = root / "no-generation"
    for bad, message in ((fake, "library unavailable"), ("/bin/true", "unexpected protocol")):
        p = subprocess.run([sys.executable, tool, bad, *files, "--state", state, "--windows", "1"],
                           text=True, capture_output=True, timeout=6)
        assert p.returncode == 1 and "probe failed" in p.stderr and message in p.stderr
        assert not p.stdout and not state.exists()
    for case in ("worker", "master", "exhausted", "changed", "journal", "resume",
                 "resume_journal", "resume_tail", "resume_config", "resume_probe", "resume_output", "resume_pending", "resume_exhausted"):
        exercise(root, case)
    # A one-microsecond execution budget forces a miss on these Mock sources.
    files[0].write_text(files[0].read_text().replace("budget: 40000", "budget: 1"))
    state = root / "timing"
    command = [sys.executable, tool, binary, *files, "--windows", "3"]
    run = subprocess.run([*command, "--state", state], capture_output=True, text=True, timeout=6)
    assert run.returncode == 3, run
    event = json.loads(run.stdout)
    summary = json.loads((state / "master-0.jsonl").read_text().splitlines()[-1])
    assert event["state"] == "timing_failed" and summary["timing_events"] > 0
    delay = summary["start_delay"]
    assert 0 <= delay["opening_missed"] <= delay["first_window_missed"] <= delay["missed_slots"]
    assert delay["started"] + delay["missed_slots"] == summary["tasks"]
    assert delay["missed_slots"] <= summary["timing_events"]
    if delay["started"]:
        assert 0 <= delay["p95_us"] <= delay["p99_us"] <= delay["max_us"]
    else:
        assert not {"p95_us", "p99_us", "max_us"}.intersection(delay)
    sample = event["timing_sample"]
    assert sample == summary["timing_sample"] and sample["observed_us"] >= sample["limit_us"]
    assert sample["task"].startswith(("a/", "b/")) and sample["constraint"] in ("budget", "missed_slot")
    assert len(list(state.glob("*-running.json"))) == 1

    # A recorded timing failure is final, even with a spare restart.
    # Use independent copies so a failed check cannot affect the next case.
    for target in (None, "master-0.jsonl", "003-reaped.json"):
        copy = shutil.copytree(state, root / f"timing-{target}")
        if target:
            with (copy / target).open("ab") as stream:
                stream.write(b" ")  # still valid JSON, but a different digest
        before = {p.name: p.read_bytes() for p in copy.iterdir()}
        blocked = subprocess.run([*command, "--state", copy, "--resume"], text=True,
                                 capture_output=True, timeout=6)
        reason = "journal changed" if target else "no interrupted running attempt"
        assert blocked.returncode == 1 and not blocked.stdout and reason in blocked.stderr, blocked
        assert {p.name: p.read_bytes() for p in copy.iterdir()} == before
