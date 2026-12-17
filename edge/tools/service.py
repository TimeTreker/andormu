"""Linux supervisor for one finite, stateless Edge Mock deployment."""
import argparse
import ctypes
import hashlib
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time


def now():
    return time.monotonic_ns() // 1000


def digest(path):
    h = hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda: f.read(262144), b""):
            h.update(block)
    return h.hexdigest()


class Journal:
    """A new directory is the exclusive lease. Never adopt an uncertain run."""
    def __init__(self, path, inputs):
        path.mkdir(mode=0o700)
        self.path = path
        self.inputs = {p: digest(p) for p in inputs}
        self.records = {}
        self.sync(path.parent)

    @staticmethod
    def sync(path):
        fd = os.open(path, os.O_DIRECTORY | os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    def check(self):
        if any(digest(path) != h for path, h in self.records.items()):
            raise ValueError("journal changed")
        if any(digest(path) != h for path, h in self.inputs.items()):
            raise ValueError("deployment input changed")

    def record(self, state, attempt, **fields):
        event = dict(state=state, attempt=attempt, at_us=now(), **fields)
        data = (json.dumps(event, sort_keys=True) + "\n").encode()
        path = self.path / f"{len(self.records):03d}-{state}.json"
        pending = self.path / ".pending"
        with pending.open("xb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.link(pending, path)
        pending.unlink()
        self.sync(self.path)
        self.records[path] = hashlib.sha256(data).hexdigest()
        return event


def attempt_run(journal, attempt, command, timeout, sessions):
    # Keep the direct child waitable until its own isolated process group
    # has been fenced. The group ID cannot be recycled while it is waitable.
    log = journal.path / f"master-{attempt}.jsonl"
    errors = journal.path / f"master-{attempt}.stderr"
    parent = os.getpid()
    prctl = ctypes.CDLL(None).prctl

    def guard():
        # PR_SET_PDEATHSIG. This supervisor is strictly single-threaded.
        if prctl(1, signal.SIGKILL, 0, 0, 0) != 0 or os.getppid() != parent:
            os._exit(2)

    with log.open("xb") as out, errors.open("xb") as err:
        start = now()
        child = subprocess.Popen(command, start_new_session=True, preexec_fn=guard,
                                 stdout=out, stderr=err)
        try:
            journal.record("running", attempt, master=child.pid)
            deadline = start + timeout * 1000000
            while not os.waitid(os.P_PID, child.pid, os.WEXITED | os.WNOHANG | os.WNOWAIT):
                if now() >= deadline:
                    break
                time.sleep(0.005)
            observed = now()
        finally:
            try:
                os.killpg(child.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            code = child.wait(timeout=5)
            # As a subreaper this process also owns orphaned workers.
            until = now() + 5000000
            while True:
                try:
                    pid, _ = os.waitpid(-child.pid, os.WNOHANG)
                except ChildProcessError:
                    break
                if not pid:
                    if now() >= until:
                        raise ValueError("worker reclamation not confirmed")
                    time.sleep(0.005)
        for stream in (out, err):
            os.fsync(stream.fileno())
    journal.records.update({log: digest(log), errors: digest(errors)})
    journal.record("reaped", attempt, code=code, observed_us=observed,
                   stdout=journal.records[log], stderr=journal.records[errors])
    journal.check()
    events = [json.loads(line) for line in errors.read_bytes().splitlines()]
    if not events and code >= 0:
        raise ValueError("missing attempt identity")
    if events:
        session = events[0]["session"]
        if (events[0]["kind"] != "attempt" or session in sessions or
                not int(session) or not int(events[0]["master_boot"])):
            raise ValueError("invalid attempt identity")
        sessions.add(session)
    if observed >= deadline:
        return None, observed
    if code not in (0, 3):
        if code < 0 or (code == 1 and len(events) == 2 and events[1]["kind"] == "fault" and
                        events[1]["retryable"] is True):
            return None, observed
        raise ValueError("deployment rejected")
    rows = [json.loads(line) for line in log.read_bytes().splitlines()]
    end = rows.pop()
    if not rows or end["kind"] != "deployment" or not end["mock"]:
        raise ValueError("missing deployment summary")
    activation = rows[0]["activation_us"]
    if (len(events) != 1 or not start <= activation <= observed or
            not 0 <= end["completed"] <= end["tasks"] or end["timing_events"] < 0 or
            any(r["kind"] != "process" or not r["stopped"] or r["activation_us"] != activation or
                r["session"] != session or r["tasks"] <= 0 for r in rows) or
            any(len({r[k] for r in rows}) != len(rows) for k in ("domain", "name", "pid")) or
            sum(r["tasks"] for r in rows) != end["tasks"] or
            (code == 0) != end["timing_pass"] or
            end["timing_pass"] != (end["completed"] == end["tasks"] and end["timing_events"] == 0)):
        raise ValueError("inconsistent worker reports")
    return dict(code=code, activation_us=activation, session=session), observed


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    for name in ("dag", "deployment", "mock", "processes"):
        parser.add_argument(name, type=Path)
    parser.add_argument("--state", type=Path, required=True)
    parser.add_argument("--windows", type=int, required=True)
    parser.add_argument("--restarts", type=int, default=1)
    parser.add_argument("--timeout", type=int, default=30, help="seconds per attempt")
    args = parser.parse_args()
    if not 0 <= args.restarts <= 8 or args.windows < 1 or not 1 <= args.timeout <= 86400:
        parser.error("invalid retry, horizon or timeout")
    # PR_SET_CHILD_SUBREAPER on this process only.
    if ctypes.CDLL(None).prctl(36, 1, 0, 0, 0) != 0:
        raise OSError("cannot supervise orphaned workers")
    args.binary = args.binary.resolve(strict=True)
    configs = [args.dag, args.deployment, args.mock, args.processes]
    journal = Journal(args.state, [args.binary, *configs])
    journal.record("configured", 0, inputs={str(k): v for k, v in journal.inputs.items()},
                   windows=args.windows, restarts=args.restarts, timeout_s=args.timeout)
    command = [args.binary, "deploy", *configs, "--windows", str(args.windows), "--service-events"]
    failed_at = None
    sessions = set()
    for attempt in range(args.restarts + 1):
        journal.record("intent", attempt, mode="fresh_mock")
        journal.check()
        result, observed = attempt_run(journal, attempt, command, args.timeout, sessions)
        if result is not None:
            interruption = None if failed_at is None else result["activation_us"] - failed_at
            end = journal.record("completed" if not result["code"] else "timing_failed",
                                 attempt, **result, recovery_us=interruption)
            print(json.dumps(end))
            return result["code"]
        if failed_at is None:
            failed_at = observed
        journal.record("lost", attempt)
    print(json.dumps(journal.record("blocked", args.restarts)))
    return 1


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, ValueError, IndexError, KeyError, TypeError, subprocess.SubprocessError) as e:
        sys.exit(f"Service blocked: {e}")
