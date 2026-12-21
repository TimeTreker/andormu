"""Inject consecutive losses into a new local CPU Mock test service (Linux pidfd)."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from tools.service import open_pidfd


def require(condition, message):
    if not condition:
        raise ValueError(message)


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def children(pid):
    path = Path(f"/proc/{pid}/task/{pid}/children")
    return list(map(int, path.read_text().split()))


def interrupt(process, binary, state, attempt, role, worker_count, delay, prepared):
    # Never signal a PID from a journal. Discover only descendants of
    # this live supervisor. Pin the chosen process before checking again.
    deadline = time.monotonic() + 8
    while time.monotonic() < deadline and process.poll() is None:
        if (state / f"master-{attempt}.stderr").exists():
            try:
                masters = children(process.pid)
                if len(masters) == 1 + prepared:
                    active = [(pid, children(pid)) for pid in masters]
                    active = [(pid, group) for pid, group in active if group]
                    if len(active) == 1 and len(active[0][1]) == worker_count:
                        master, workers = active[0]
                        break
            except FileNotFoundError:
                pass
        time.sleep(.005)
    else:
        raise RuntimeError("test group did not start")
    spare = next((pid for pid in masters if pid != master), None)
    target = master if role == "master" else workers[0]
    fd = open_pidfd(target)
    try:
        time.sleep(delay)
        require(process.poll() is None and children(process.pid) == masters and
                (spare is None or (not children(spare) and os.getpgid(spare) == spare)) and
                children(master) == workers and os.getpgid(master) == os.getpgid(target) == master and
                all(Path(f"/proc/{pid}/exe").samefile(binary) for pid in [*masters, *workers]),
                "test process identity changed")
        sent = time.monotonic_ns() // 1000
        signal.pidfd_send_signal(fd, signal.SIGKILL)
        return sent, [master, *workers], spare
    finally:
        os.close(fd)


def trial(root, directory, roles, restarts):
    binary = root / "bin/edge_dag"
    configs = [root / "applications/autodrive" / (s + ".yaml")
               for s in ("dag", "deployment", "mock", "processes")]
    return exercise(binary, root / "tools/service.py", configs, directory, roles, restarts,
                    windows=30, worker_count=3, task_count=2392, delay=.35)


def exercise(binary, supervisor, configs, directory, roles, restarts, *,
             windows, worker_count, task_count, delay, prepare_retry=False):
    require(roles and all(r in ("master", "worker") for r in roles) and
            restarts <= len(roles) <= restarts + 1, "invalid injection sequence")
    cmd = [sys.executable, supervisor, binary, *configs, "--windows", str(windows),
           "--restarts", str(restarts), "--state", directory]
    if prepare_retry:
        cmd.append("--prepare-retry")
    with subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as process:
        losses = [interrupt(process, binary, directory, i, role, worker_count, delay,
                            prepare_retry and i < restarts)
                  for i, role in enumerate(roles)]
        out, err = process.communicate(timeout=40)
    require(process.returncode in (0, 1, 3) and out and not err, (out, err))
    event = json.loads(out)
    exhausted = len(roles) > restarts
    attempts = restarts + 1
    require(event["attempt"] == restarts and
            event["state"] == {0: "completed", 1: "blocked", 3: "timing_failed"}[process.returncode]
            and (process.returncode == 1) == exhausted, "incorrect retry verdict")
    head = directory / "head"
    inventory = json.loads(head.read_bytes())
    require(inventory == {p.name: sha(p) for p in directory.iterdir() if p != head},
            "changed journal inventory")
    records = [json.loads(p.read_bytes()) for p in sorted(directory.glob("*.json"))]
    sequence = [("configured", 0)]
    sessions, reaped = [], []
    for i in range(attempts):
        sequence.extend((stage, i) for stage in ("intent", "running", "reaped"))
        if i < len(roles):
            sequence.append(("lost", i))
        report = records[3+4*i]
        require(report["stdout"] == inventory[f"master-{i}.jsonl"] and
                report["stderr"] == inventory[f"master-{i}.stderr"], "changed Master logs")
        events = [json.loads(line) for line in (directory / f"master-{i}.stderr").read_bytes().splitlines()]
        require(events and events[0]["kind"] == "attempt" and int(events[0]["session"]) > 0,
                "missing test session")
        sessions.append(events[0]["session"])
        if i < len(roles):
            sent, victims, spare = losses[i]
            if roles[i] == "master":
                require(report["code"] == -signal.SIGKILL, "unexpected Master loss")
            else:
                require(report["code"] == 1 and len(events) == 2 and events[1]["kind"] == "fault"
                        and events[1]["retryable"] is True, "unconfirmed worker loss")
            require(records[2+4*i]["master"] == victims[0] and
                    all(not Path(f"/proc/{pid}").exists() for pid in victims) and
                    sent <= report["observed_us"] <= report["at_us"] <= records[5+4*i]["at_us"],
                    "unverified retirement")
            # Journal timestamps precede publication. Each interval includes
            # persistence of its starting record, not of its ending record.
            lost = records[4+4*i]["at_us"]
            loss = dict(role=roles[i], code=report["code"],
                        signal_to_observation_us=report["observed_us"]-sent,
                        signal_to_record_us=report["at_us"]-sent,
                        record_to_lost_us=lost-report["at_us"])
            if i < restarts:
                successor = records[6+4*i]
                require(successor.get("prepared", False) is prepare_retry and
                        (not prepare_retry or successor["master"] == spare), "unexpected retry Master")
                if prepare_retry:
                    loss["prepared_master"] = spare
                intent, running = records[5+4*i]["at_us"], records[6+4*i]["at_us"]
                require(lost <= intent <= running, "reversed restart events")
                loss.update(lost_to_intent_us=intent-lost, intent_to_running_us=running-intent)
            reaped.append(loss)
    sequence.append((event["state"], restarts))
    require([(r["state"], r["attempt"]) for r in records] == sequence and records[-1] == event and
            len(set(sessions)) == attempts, "inconsistent retry history")
    result = dict(restarts=restarts, losses=reaped, sessions=sessions, terminal=event,
                  journal_sha256=sha(head), binary_sha256=sha(binary),
                  supervisor_sha256=sha(supervisor))
    if not exhausted:
        rows = (directory / f"master-{restarts}.jsonl").read_bytes().splitlines()
        *workers, summary = map(json.loads, rows)
        elapsed = event["activation_us"]-losses[0][0]
        last = event["activation_us"]-losses[-1][0]
        require(0 < last and (last == elapsed if len(roles) == 1 else last < elapsed)
                and event["session"] == sessions[-1]
                and event["recovery_us"] == elapsed-reaped[0]["signal_to_observation_us"] and
                len(workers) == worker_count and all(
                    w["stopped"] and w["session"] == sessions[-1]
                    and w["activation_us"] == event["activation_us"] for w in workers)
                and sum(w["tasks"] for w in workers) == summary["tasks"] == task_count and
                summary["timing_pass"] == (process.returncode == 0), "invalid fresh activation")
        # Signed residual. A suspended supervisor can stamp 'running'
        # after its independent child has already begun execution.
        activation = event["activation_us"] - records[2+4*restarts]["at_us"]
        require(last == sum(reaped[-1][k] for k in ("signal_to_record_us", "record_to_lost_us",
                                                      "lost_to_intent_us", "intent_to_running_us")) + activation,
                "inconsistent final restart intervals")
        result.update(running_to_activation_us=activation,
                      first_signal_to_activation_us=elapsed, last_signal_to_activation_us=last,
                      summary=summary)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("candidate", type=Path, help="verified private Linux CPU Mock staging directory")
    parser.add_argument("output", type=Path, help="new test directory")
    args = parser.parse_args()
    root = args.candidate.resolve(strict=True)
    if not hasattr(signal, "pidfd_send_signal"):
        parser.error("Linux pidfd support required")
    args.output.mkdir(mode=0o700)
    passed = True
    for i, roles in enumerate((("master", "worker"), ("worker", "master"),
                               ("worker", "worker"), ("master", "master"), ("master", "worker"))):
        row = trial(root, args.output / str(i), roles, 2 if i < 4 else 1)
        print(json.dumps(row), flush=True)
        if row["terminal"]["state"] == "timing_failed":
            passed = False
    return 0 if passed else 3


if __name__ == "__main__":
    sys.exit(main())
