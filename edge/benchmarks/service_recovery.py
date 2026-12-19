"""Reconcile the five Linux CPU Mock restart trials with a verified candidate."""
import argparse
import json
from pathlib import Path
import re
import runpy
from statistics import median
import sys
import tarfile


RELEASE = runpy.run_path(str(Path(__file__).resolve().parents[1] / "tools/release.py"))
ROLES = (("master", "worker"), ("worker", "master"), ("worker", "worker"),
         ("master", "master"), ("master", "worker"))


def require(valid, detail):
    if not valid:
        raise ValueError(detail)


def integer(value, low=0):
    require(type(value) is int and value >= low, "invalid counter or timestamp")
    return value


def restart_cost(loss, role, restart):
    require(loss["role"] == role and type(loss["code"]) is int and
            loss["code"] == (-9 if role == "master" else 1), "wrong loss or exit status")
    record = integer(loss["signal_to_record_us"])
    require(integer(loss["signal_to_observation_us"]) <= record, "observation after retirement")
    duration = record + integer(loss["record_to_lost_us"])
    for key in ("lost_to_intent_us", "intent_to_running_us"):
        require((key in loss) == restart, "inconsistent restart budget")
        if restart:
            duration += integer(loss[key])
    return duration


def check(evidence, archive, digest):
    files = RELEASE["verify"](archive, digest)
    binary = RELEASE["sha"](files["bin/edge_dag"])
    supervisor = RELEASE["sha"](files["tools/service.py"])
    if isinstance(evidence, list):
        rows = evidence
    else:
        candidate = evidence["candidate"]
        require(candidate["profile"] == "linux-cpu-mock" and candidate["sha256"] == digest and
                candidate["binary"] == binary, "candidate mismatch")
        rows = evidence["faults"]
    require(isinstance(rows, list) and len(rows) == len(ROLES), "incomplete restart campaign")
    sessions, journals, durations = set(), set(), []
    passed = 0
    for index, (row, roles) in enumerate(zip(rows, ROLES)):
        require(row["binary_sha256"] == binary and row["supervisor_sha256"] == supervisor,
                "mixed restart artifacts")
        journal = row["journal_sha256"]
        require(re.fullmatch("[0-9a-f]{64}", journal) and journal not in journals, "invalid journal")
        journals.add(journal)
        budget = 1 if index == len(ROLES)-1 else 2
        terminal = row["terminal"]
        integer(terminal["at_us"], 1)
        require(integer(row["restarts"]) == integer(terminal["attempt"]) == budget and
                isinstance(row["sessions"], list) and len(row["sessions"]) == budget+1 and
                isinstance(row["losses"], list) and len(row["losses"]) == 2, "wrong attempt count")
        for session in row["sessions"]:
            require(isinstance(session, str) and re.fullmatch("[1-9][0-9]{0,19}", session)
                    and int(session) < 2**64 and session not in sessions, "invalid or reused session")
            sessions.add(session)
        first, last = row["losses"]
        first_cost = restart_cost(first, roles[0], True)
        last_cost = restart_cost(last, roles[1], budget == 2)
        if budget == 1:
            require(terminal["state"] == "blocked" and set(terminal) == {"attempt", "state", "at_us"}
                    and not any(k in row for k in ("summary", "first_signal_to_activation_us",
                                                  "last_signal_to_activation_us", "running_to_activation_us")),
                    "activation after exhausted budget")
            continue

        elapsed = integer(row["first_signal_to_activation_us"], 1)
        recent = integer(row["last_signal_to_activation_us"], 1)
        # The supervisor may publish running after the child has activated.
        residual = row["running_to_activation_us"]
        activation = integer(terminal["activation_us"], 1)
        require(type(residual) is int and recent == last_cost + residual and
                first_cost - first["intent_to_running_us"] <= elapsed - recent and
                first_cost <= elapsed - recent + last["signal_to_record_us"] and
                recent < elapsed <= activation <= terminal["at_us"] and
                activation - residual <= terminal["at_us"] and
                integer(terminal["recovery_us"]) == elapsed - first["signal_to_observation_us"] and
                terminal["session"] == row["sessions"][-1], "inconsistent restart timeline")
        summary = row["summary"]
        require(summary["kind"] == "deployment" and summary["mock"] is True and
                integer(summary["tasks"]) == 2392 and integer(summary["completed"]) <= 2392,
                "wrong 30-window Mock deployment")
        events = integer(summary["timing_events"])
        ok = events == 0 and summary["completed"] == summary["tasks"]
        require(summary["timing_pass"] is ok and terminal["state"] == ("completed" if ok else "timing_failed")
                and integer(terminal["code"]) == (0 if ok else 3) and
                ("timing_sample" in summary) == ("timing_sample" in terminal) == bool(events)
                and summary.get("timing_sample") == terminal.get("timing_sample"), "wrong timing verdict")
        if events:
            sample = summary["timing_sample"]
            constraint = sample["constraint"]
            limit = integer(sample["limit_us"])
            observed = integer(sample["observed_us"])
            require(isinstance(sample["task"], str) and sample["task"] and
                    constraint in ("missed_slot", "budget", "deadline", "cutoff",
                                   "visibility", "age", "skew", "end_to_end") and
                    (observed > limit or (observed == limit and constraint in ("missed_slot", "cutoff"))),
                    "invalid timing sample")
        passed += ok
        durations.append(recent)
    return dict(profile="linux-cpu-mock", sha256=digest, sessions=len(sessions), exhausted_blocked=True,
                reactivated=len(durations), timing_passed=passed, last_signal_median_us=median(durations),
                last_signal_max_us=max(durations), production=False)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("evidence", type=Path)
    parser.add_argument("archive", type=Path)
    parser.add_argument("sha256", help="digest from the trusted build result")
    args = parser.parse_args()
    try:
        raw = args.evidence.read_bytes()
        try:
            evidence = json.loads(raw)
        except json.JSONDecodeError:
            evidence = [json.loads(line) for line in raw.splitlines()]
        with args.archive.open("rb") as f:
            result = check(evidence, f.read(RELEASE["LIMIT"]+1), args.sha256)
    except (OSError, ValueError, KeyError, TypeError, tarfile.TarError) as error:
        parser.error(str(error))
    print(json.dumps(result))
    return 0 if result["timing_passed"] == result["reactivated"] else 3


if __name__ == "__main__":
    sys.exit(main())
