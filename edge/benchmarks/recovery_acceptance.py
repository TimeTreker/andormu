"""Score CPU Mock recovery independently of normal stream timing (Linux)."""
import argparse
import json
import os
from pathlib import Path
import signal
import subprocess
import sys

from service_restarts import exercise, require, sha
from stream_boundary import summarize
from stream_takeover import fixed_load


HERE = Path(__file__).resolve().parent
SUPERVISOR = HERE.parent / "tools/service.py"
TAKEOVER = HERE / "stream_takeover.py"
FIRST_START_US = 1000


def verdict(requested, injected, reactivated, within):
    require(requested > 0 and 0 <= within <= reactivated <= injected <= requested,
            "inconsistent recovery coverage")
    return dict(requested=requested, not_injected=requested-injected, injected=injected,
                reactivated=reactivated, within_budget=within,
                all_injected_passed=within == injected if injected else None,
                recovery_pass=within == requested)


def fresh(plan, trials, rounds):
    limit = plan["restart_limit_us"]
    require(len(trials) == 2 * rounds and limit > 0, "incomplete service trials")
    passed = timing = 0
    for i, row in enumerate(trials):
        role = ("master", "worker")[i % 2]
        loss, = row["losses"]
        elapsed = row["last_signal_to_activation_us"]
        strict = row["summary"]["timing_pass"]
        require(loss["role"] == role and type(elapsed) is int and elapsed > 0 and
                type(strict) is bool and
                row["terminal"]["state"] == ("completed" if strict else "timing_failed"),
                "inconsistent restart evidence")
        passed += elapsed <= limit
        timing += strict
    return dict(verdict(len(trials), len(trials), len(trials), passed),
                mode="fresh_mock", strict_timing_passed=timing, restart_limit_us=limit)


def seamless(capture, rounds, code, expected_load=None, expected_inputs=None):
    # Reuse the offline validator, including ordered attempts, stage clocks,
    # worker exits, trace coverage, first-start delays and recomputed totals.
    with capture.open() as lines:
        batch, = summarize(lines, timing=True, trace_slack=True, exits=True, sync_threshold_us=2000)
    with capture.open() as lines:
        header = json.loads(next(lines))
        for _ in range(batch["rounds"]):
            next(lines)
        totals = json.loads(next(lines))
    require(header.get("fixed_load") == expected_load, "wrong takeover CPU load")
    if expected_inputs is not None:
        require(header["sha256"] == expected_inputs and header["device"] == capture.stat().st_dev,
                "wrong takeover inputs or device")
    require(batch["mode"] == "hot" and batch["rounds"] == rounds and
            header["max_first_start_us"] == FIRST_START_US and
            code == (0 if batch["passed"] == rounds else 3), "wrong takeover campaign")
    return dict(verdict(rounds, rounds-batch["no_cut"], totals["counts"].get("resumed", 0),
                        batch["passed"]), mode="hot", max_first_start_us=FIRST_START_US,
                capture_sha256=sha(capture))


def emit(row):
    print(json.dumps(row), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    inputs = ("binary", "dag", "deployment", "mock", "processes", "acceptance")
    for name in inputs:
        parser.add_argument(name, type=Path)
    parser.add_argument("--directory", required=True, type=Path, help="new private directory")
    parser.add_argument("--windows", type=int, help="windows per fresh service attempt (default 10)")
    parser.add_argument("--rounds", type=int, default=1, help="one trial per role in each round")
    parser.add_argument("--prepare-retry", action="store_true", help="pre-partition one fresh retry")
    parser.add_argument("--takeover-probe", type=Path, help="seamless only, defaults to sibling test_stream_takeover")
    parser.add_argument("--competitors", type=int, help="pin one bounded competitor to each of the first N CPUs")
    args = parser.parse_args()
    load = {}
    if args.competitors is not None:
        cpus = sorted(os.sched_getaffinity(0))
        if not 0 <= args.competitors <= len(cpus):
            parser.error("competitors must fit the caller's CPU set")
        load["fixed_load"] = dict(cpus=cpus, busy=cpus[:args.competitors])
    if args.rounds < 1 or (args.windows is not None and args.windows < 1):
        parser.error("expected positive rounds and windows")
    paths = {name: getattr(args, name).resolve(strict=True) for name in inputs}
    binary, *configs, policy = paths.values()
    original = {name: sha(p) for name, p in paths.items()}

    def inspect(windows):
        spec = subprocess.run([binary, "acceptance", *configs, "--windows", str(windows),
                               "--acceptance", policy], stdout=subprocess.PIPE, timeout=10, check=True)
        plan = json.loads(spec.stdout)
        require(plan["kind"] == "acceptance" and plan["windows"] == windows and
                min(plan["tasks"], plan["workers"], plan["window_us"]) > 0, "invalid manifest")
        return plan

    plan = inspect(args.windows or 1)
    hot = plan["recovery"] == "seamless"
    if hot:
        if args.prepare_retry or args.windows is not None or plan["restart_limit_us"] is not None:
            parser.error("seamless uses a fixed first-window cut without service retry options")
        paths["probe"] = (args.takeover_probe or binary.with_name("test_stream_takeover")).resolve(strict=True)
        paths["runner"] = TAKEOVER
    else:
        if args.takeover_probe or not hasattr(signal, "pidfd_send_signal"):
            parser.error("fresh service trials require Linux pidfd and no takeover probe")
        if args.windows is None:
            plan = inspect(10)
        paths["runner"] = SUPERVISOR
    if load:
        paths["load_runner"] = TAKEOVER
        paths["load_source"] = HERE / "stream_pressure.py"
    original.update({name: sha(p) for name, p in paths.items() if name not in original})
    windows = plan["windows"]
    dest = args.directory.absolute()
    dest.mkdir(mode=0o700)
    emit(dict(kind="recovery_plan", rounds=args.rounds, sha256=original, recovery=plan["recovery"],
              window_us=plan["window_us"], workers=plan["workers"], windows=windows,
              prepare_retry=args.prepare_retry, **load))
    if hot:
        # The probe owns the competitors and records the exact load in its
        # evidence. Do not launch a second set in the acceptance wrapper.
        options = ["--competitors", str(args.competitors)] if load else []
        capture = dest / "takeover.jsonl"
        with capture.open("x") as out, (dest / "takeover.stderr").open("x") as err:
            result = subprocess.run([sys.executable, "-B", TAKEOVER, paths["probe"], *configs,
                                     "--mode", "hot", "--directory", dest, "--rounds", str(args.rounds),
                                     "--max-first-start-us", str(FIRST_START_US), *options], stdout=out, stderr=err)
        expected = {key: original[key] for key in ("dag", "deployment", "mock", "processes")}
        expected["binary"] = original["probe"]
        summary = seamless(capture, args.rounds, result.returncode, load.get("fixed_load"), expected)
    else:
        trials = []
        with fixed_load(args.competitors) as (observed, verify):
            require(observed == load, "restart CPU load changed before launch")
            for i in range(args.rounds):
                for role in ("master", "worker"):
                    verify()
                    row = exercise(binary, SUPERVISOR, configs, dest / f"{i}-{role}", [role], 1,
                                   windows=windows, worker_count=plan["workers"], task_count=plan["tasks"],
                                   delay=min(.35, windows * plan["window_us"] / 4000000),
                                   prepare_retry=args.prepare_retry)
                    verify()
                    trials.append(row)
                    emit(dict(kind="restart", index=i, **row))
        summary = fresh(plan, trials, args.rounds)
    require(original == {name: sha(p) for name, p in paths.items()}, "recovery inputs changed")
    emit(dict(kind="recovery_summary", recovery=plan["recovery"], **summary))
    return 0 if summary["recovery_pass"] else 3


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, ValueError, RuntimeError, KeyError, IndexError, TypeError, StopIteration, subprocess.SubprocessError) as e:
        sys.exit(f"Recovery evidence rejected: {e}")
