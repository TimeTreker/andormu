"""Linux supervisor for one finite, stateless Edge Mock deployment."""
import argparse
import ctypes
import fcntl
import hashlib
import json
import os
from pathlib import Path
import select
import signal
import socket
from contextlib import ExitStack
import stat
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


def probe(binary):
    """Check the loader and service protocol without starting a generation."""
    result = subprocess.run([binary, "--service-probe"], capture_output=True, timeout=5)
    if result.returncode or result.stdout != b"andormu-edge-service-v1\n":
        reason = result.stderr[:512].decode(errors="replace").strip() or "unexpected protocol"
        raise ValueError(f"service probe failed (exit {result.returncode}): {reason}")


class Journal:
    """An inherited open file description fences every live generation."""
    def __init__(self, path, inputs, resume):
        self.binary = inputs[0]
        self.inputs = {p: digest(p) for p in inputs}
        if not resume:
            probe(self.binary)
            if digest(self.binary) != self.inputs[self.binary]:
                raise ValueError("binary changed during probe")
            path.mkdir(mode=0o700)
        self.lease = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        fcntl.flock(self.lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
        st = os.fstat(self.lease)
        if st.st_uid != os.geteuid() or st.st_mode & 0o077:
            raise ValueError("expected a private state directory")
        self.path = path
        self.records = {}
        self.committed = None
        self.boot = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
        if not resume:
            self.sync(path.parent)

    @staticmethod
    def sync(path):
        fd = os.open(path, os.O_DIRECTORY | os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    def check(self):
        if self.committed is not None and self.committed != (self.path / "head").read_bytes():
            raise ValueError("journal head changed")
        if any(not self.regular(path) or digest(path) != h for path, h in self.records.items()):
            raise ValueError("journal changed")
        if any(digest(path) != h for path, h in self.inputs.items()):
            raise ValueError("deployment input changed")

    @staticmethod
    def regular(path):
        st = path.lstat()
        return stat.S_ISREG(st.st_mode) and st.st_nlink == 1

    def head(self):
        # Hash all committed evidence. A torn tail or stale head blocks adoption.
        contents = {p.name: sha for p, sha in self.records.items()}
        return (json.dumps(contents, sort_keys=True) + "\n").encode()

    def resume(self, config, sessions):
        # Only adopt an interrupted running attempt. Never signal saved PIDs.
        head = self.path / "head"
        if not self.regular(head):
            raise ValueError("invalid head")
        inventory = json.loads(head.read_bytes())
        if not isinstance(inventory, dict) or not 3 <= len(inventory) <= 64:
            raise ValueError("invalid inventory")
        for name, sha in inventory.items():
            if Path(name).name != name or name in ("", ".", "..", "head", ".pending"):
                raise ValueError("invalid journal path")
            self.records[self.path / name] = sha
        self.check()
        if self.head() != head.read_bytes():
            raise ValueError("invalid journal head")
        self.committed = self.head()
        events = []
        for path in sorted(self.records):
            if path.suffix != ".json":
                continue
            event = json.loads(path.read_bytes())
            if path.name != f"{len(events):03d}-{event['state']}.json":
                raise ValueError("journal gap")
            events.append(event)
        initial = events[0].copy()
        del initial["at_us"]
        if initial != dict(state="configured", attempt=0, **config):
            raise ValueError("deployment or boot changed")
        if events[-1]["state"] != "running":
            raise ValueError("no interrupted running attempt")
        attempt = events[-1]["attempt"]
        if type(attempt) is not int or not 0 <= attempt < config["restarts"]:
            raise ValueError("restart budget exhausted")
        states = [("configured", 0)]
        logs = set()
        for i in range(attempt+1):
            states += [("intent", i), ("running", i)]
            if i < attempt:
                states += [("reaped", i), ("lost", i)]
            out, err = (self.path / f"master-{i}.{ext}" for ext in ("jsonl", "stderr"))
            logs.update((out, err))
            if i == attempt:
                if (not self.regular(out) or not self.regular(err) or
                        out.stat().st_size or err.stat().st_size > 1024):
                    raise ValueError("ambiguous attempt output")
            elif out not in self.records or err not in self.records:
                raise ValueError("missing logs")
            lines = err.read_bytes().splitlines()
            if i == attempt and not lines:
                raise ValueError("missing interrupted attempt identity")
            if lines:
                identity = json.loads(lines[0])
                session = identity["session"]
                if (identity["kind"] != "attempt" or not int(session) or
                        not int(identity["master_boot"]) or session in sessions or
                        (i == attempt and len(lines) != 1)):
                    raise ValueError("invalid interrupted attempt")
                sessions.add(session)
        prior_logs = logs - {out, err}
        if ([(e["state"], e["attempt"]) for e in events] != states or
                set(self.path.iterdir()) != set(self.records) | {out, err, head} or
                {p for p in self.records if p.suffix != ".json"} != prior_logs):
            raise ValueError("incomplete or conflicting history")
        observed = now()
        # Charge the probe to recovery time. Never launch a different binary
        # or advance the interrupted journal on a loader failure.
        self.records.update({path: digest(path) for path in (out, err)})
        probe(self.binary)
        self.check()
        for path in (out, err):
            with path.open("rb") as f:
                os.fsync(f.fileno())
        self.record("reaped", attempt, code=None, observed_us=observed, proof="lease_released",
                    stdout=self.records[out], stderr=self.records[err])
        self.record("lost", attempt, cause="supervisor_lost")
        return attempt+1, next((e["observed_us"] for e in events if e["state"] == "reaped"), observed)

    def stage(self, state, attempt, **fields):
        # Sync each event's contents before exposing its final name. Names
        # are staged until record() fences the batch. No stage grants work.
        if self.committed is not None and self.committed != (self.path / "head").read_bytes():
            raise ValueError("journal head changed")
        event = dict(state=state, attempt=attempt, at_us=now(), **fields)
        data = (json.dumps(event, sort_keys=True) + "\n").encode()
        seq = sum(p.suffix == ".json" for p in self.records)
        path = self.path / f"{seq:03d}-{state}.json"
        pending = self.path / ".pending"
        with pending.open("xb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.link(pending, path)
        pending.unlink()
        self.records[path] = hashlib.sha256(data).hexdigest()
        return event

    def record(self, state, attempt, **fields):
        event = self.stage(state, attempt, **fields)
        # Persist all staged names (including adopted logs) before publishing
        # a head that refers to them. Keep both directory barriers, even if
        # the batch contains a single event. A surviving tail blocks resume.
        self.sync(self.path)
        pending = self.path / ".pending"
        inventory = self.head()
        with pending.open("xb") as f:
            f.write(inventory)
            f.flush()
            os.fsync(f.fileno())
        os.replace(pending, self.path / "head")
        self.sync(self.path)
        self.committed = inventory
        return event


def open_pidfd(pid):
    if hasattr(os, "pidfd_open"):
        return os.pidfd_open(pid)
    # Python may have been built with older headers than the host libc.
    # Require the same kernel primitive. Never signal an unpinned PID.
    try:
        op = ctypes.CDLL(None, use_errno=True).pidfd_open
    except AttributeError as e:
        raise OSError("pidfd_open unavailable") from e
    op.argtypes = (ctypes.c_int, ctypes.c_uint)
    op.restype = ctypes.c_int
    fd = op(pid, 0)
    if fd < 0:
        err = ctypes.get_errno()
        raise OSError(err, os.strerror(err))
    return fd


def wait_for_exit(pid, deadline):
    """Wait for a direct child without releasing its process group ID."""
    try:
        fd = open_pidfd(pid)
    except (AttributeError, OSError):
        # Older Python/kernel or restricted pidfd access. waitid remains
        # authoritative on both paths. The direct child is still waitable.
        fd = None
    try:
        if fd is not None:
            ready = select.poll()
            ready.register(fd, select.POLLIN)
        while not os.waitid(os.P_PID, pid, os.WEXITED | os.WNOHANG | os.WNOWAIT):
            remaining = deadline - now()
            if remaining <= 0:
                break
            if fd is None:
                time.sleep(min(remaining, 5000) / 1000000)
            else:
                ready.poll((remaining + 999) // 1000)
        return now()
    finally:
        if fd is not None:
            os.close(fd)


def spawn(journal, command, out, err, stdin=None):
    parent = os.getpid()
    prctl = ctypes.CDLL(None).prctl

    def guard():
        # PR_SET_PDEATHSIG. This supervisor is strictly single-threaded.
        if prctl(1, signal.SIGKILL, 0, 0, 0) != 0 or os.getppid() != parent:
            os._exit(2)

    return subprocess.Popen(command, start_new_session=True, preexec_fn=guard, stdin=stdin,
                            pass_fds=(journal.lease,), stdout=out, stderr=err)


class PreparedRetry:
    """At most one inert next Master. No named output or worker until adoption."""
    def __init__(self, journal, command):
        self.journal, self.command = journal, command
        self.child = None

    def prepare(self, deadline):
        if self.child is not None:
            raise ValueError("unconsumed prepared launch")
        self.journal.check()
        with ExitStack() as stack:
            control, peer = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
            self.control = stack.enter_context(control)
            # Only a granted attempt can acquire names inside the journal.
            streams = []
            with peer:
                for _ in range(2):
                    fd = os.open(".", os.O_TMPFILE | os.O_RDWR, 0o600, dir_fd=self.journal.lease)
                    streams.append(stack.enter_context(os.fdopen(fd, "w+b")))
                child = spawn(self.journal, [*self.command[:-1], "--service-prepared"], *streams, stdin=peer)
            self.child, self.streams, self.handles = child, streams, stack.pop_all()
        # Preparing a retry cannot extend the active Master's watchdog.
        remaining = deadline - now()
        if remaining <= 0:
            raise TimeoutError("preparation exceeded service deadline")
        control.settimeout(remaining / 1000000)
        if control.recv(2) != b"R":
            raise ValueError("Master did not prepare")
        self.journal.check()

    def adopt(self, paths, stack):
        for stream, path in zip(self.streams, paths):
            os.link(f"/proc/self/fd/{stream.fileno()}", path.name, dst_dir_fd=self.journal.lease,
                    follow_symlinks=True)
            if not self.journal.regular(path) or not os.path.samestat(path.stat(), os.fstat(stream.fileno())):
                raise ValueError("prepared log identity changed")
        child, self.child = self.child, None
        stack.enter_context(self.handles)
        return child, self.streams

    def close(self):
        if self.child is not None:
            self.handles.close()  # EOF denies launch, even while the planner is preparing.
            try:
                self.child.wait(timeout=2)
            except subprocess.TimeoutExpired:
                self.child.kill()
                self.child.wait(timeout=5)
            self.child = None


def attempt_run(journal, attempt, command, timeout, sessions, spare, refill):
    # Keep the direct child waitable until its own isolated process group
    # has been fenced. The group ID cannot be recycled while it is waitable.
    log = journal.path / f"master-{attempt}.jsonl"
    errors = journal.path / f"master-{attempt}.stderr"
    with ExitStack() as stack:
        start = now()
        deadline = start + timeout * 1000000
        prepared = spare.child is not None
        if prepared:
            child, (out, err) = spare.adopt((log, errors), stack)
        else:
            out, err = (stack.enter_context(p.open("xb")) for p in (log, errors))
            child = spawn(journal, command, out, err)
        try:
            if prepared:
                # The new PID is already known. Persist its identity and
                # intent together, then recheck the inventory before grant.
                journal.record("running", attempt, master=child.pid, prepared=True)
                journal.check()
                if now() >= deadline:
                    raise TimeoutError("prepared launch deadline elapsed")
                spare.control.sendall(b"G")
            else:
                journal.record("running", attempt, master=child.pid)
            if refill:
                spare.prepare(deadline)
            observed = wait_for_exit(child.pid, deadline)
        finally:
            try:
                os.killpg(child.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            code = child.wait(timeout=5)
            # As a subreaper this process also owns orphaned workers.
            until = now() + 5000000
            pause_us = 100
            while True:
                try:
                    pid, _ = os.waitpid(-child.pid, os.WNOHANG)
                except ChildProcessError:
                    break
                if not pid:
                    remaining = until - now()
                    if remaining <= 0:
                        raise ValueError("worker reclamation not confirmed")
                    time.sleep(min(remaining, pause_us) / 1000000)
                    pause_us = min(5000, 2 * pause_us)
        for stream in (out, err):
            os.fsync(stream.fileno())
    journal.records.update({log: digest(log), errors: digest(errors)})
    journal.stage("reaped", attempt, code=code, observed_us=observed,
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
    result = dict(code=code, activation_us=activation, session=session)
    if end["timing_events"]:
        sample = end["timing_sample"]
        constraint = sample["constraint"]
        limit, observed_us = sample["limit_us"], sample["observed_us"]
        if (not isinstance(sample["task"], str) or not sample["task"] or
                constraint not in ("missed_slot", "budget", "deadline", "cutoff",
                                   "visibility", "age", "skew", "end_to_end") or
                type(limit) is not int or type(observed_us) is not int or
                not 0 <= limit <= observed_us or
                (limit == observed_us and constraint not in ("missed_slot", "cutoff"))):
            raise ValueError("invalid timing sample")
        result["timing_sample"] = sample
    elif "timing_sample" in end:
        raise ValueError("unexpected timing sample")
    return result, observed


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    for name in ("dag", "deployment", "mock", "processes"):
        parser.add_argument(name, type=Path)
    parser.add_argument("--state", type=Path, required=True)
    parser.add_argument("--resume", action="store_true", help="reconcile an interrupted Mock supervisor")
    parser.add_argument("--prepare-retry", action="store_true", help="partition one inert Mock retry ahead of loss")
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
    configs = [p.resolve(strict=True) for p in (args.dag, args.deployment, args.mock, args.processes)]
    inputs = [args.binary, *configs]
    journal = Journal(args.state, inputs, args.resume)
    config = dict(inputs=[[str(p), journal.inputs[p]] for p in inputs], boot=journal.boot,
                  windows=args.windows, restarts=args.restarts, timeout_s=args.timeout)
    if args.prepare_retry:
        config["prepare_retry"] = True
    command = [args.binary, "deploy", *configs, "--windows", str(args.windows), "--service-events"]
    sessions = set()
    first, failed_at = 0, None
    if args.resume:
        first, failed_at = journal.resume(config, sessions)
    else:
        journal.record("configured", 0, **config)
    spare = PreparedRetry(journal, command)
    try:
        for attempt in range(first, args.restarts + 1):
            if spare.child is not None:
                journal.stage("intent", attempt, mode="fresh_mock")
            else:
                journal.record("intent", attempt, mode="fresh_mock")
                journal.check()
            result, observed = attempt_run(journal, attempt, command, args.timeout, sessions,
                                           spare, args.prepare_retry and attempt < args.restarts)
            if result is not None:
                interruption = None if failed_at is None else result["activation_us"] - failed_at
                end = journal.record("completed" if not result["code"] else "timing_failed",
                                     attempt, **result, recovery_us=interruption)
                print(json.dumps(end))
                return result["code"]
            if failed_at is None:
                failed_at = observed
            journal.stage("lost", attempt)
        print(json.dumps(journal.record("blocked", args.restarts)))
    finally:
        spare.close()
    return 1


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, ValueError, IndexError, KeyError, TypeError, subprocess.SubprocessError) as e:
        sys.exit(f"Service blocked: {e}")
