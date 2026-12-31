"""Linux SDK-only stability gate. Run under taskset with eight allowed CPUs."""
import argparse
from collections import Counter
from contextlib import ExitStack
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time

# Totals for the supervisor, Master and both domains. Shared pages count
# once per mapping process. File space includes the test's commit trace.
LIMITS = dict(processes=4, threads=24, descriptors=128, rss_kib=131072,
              virtual_kib=3*1048576+65536, files=8, disk_bytes=1048576)

# Stop on pipe closure even if the driver disappears.
BURN = """
import os, select, sys
os.sched_setaffinity(0, {int(sys.argv[1])})
print("ready", flush=True)
while not select.select([sys.stdin], [], [], 0)[0]:
    sum(range(20000))
"""


def descriptor_count(proc):
    try:
        return len(os.listdir(proc / "fd"))
    except PermissionError:
        # Linux may revoke fd access between reading status and reaping.
        # Only a vanished address space makes this an incomplete sample.
        if any(line.startswith("VmSize:") for line in (proc / "status").read_text().splitlines()):
            raise
        return None


def snapshot(pid, root, rr=False):
    stats = Counter()
    pending = [pid]
    seen = set()
    while pending:
        current = pending.pop()
        if current in seen:
            continue
        seen.add(current)
        proc = Path("/proc") / str(current)
        for item in (proc / "task").iterdir():
            pending.extend(map(int, (item / "children").read_text().split()))
            if rr:
                tid = int(item.name)
                policy = os.sched_getscheduler(tid)
                if policy == (os.SCHED_RR | os.SCHED_RESET_ON_FORK) and os.sched_getparam(tid).sched_priority == 1:
                    stats["rr_threads"] += 1
                elif (policy & ~os.SCHED_RESET_ON_FORK) != os.SCHED_OTHER:
                    raise RuntimeError(f"unexpected scheduler on service thread {tid}")
        status = dict(line.split(":", 1) for line in (proc / "status").read_text().splitlines())
        if "VmSize" not in status:
            return None  # exiting
        descriptors = descriptor_count(proc)
        if descriptors is None:
            return None
        locked = int(status["VmLck"].split()[0])
        stats["max_locked_kib"] = max(stats["max_locked_kib"], locked)
        stats.update(locked_processes=int(locked > 0), processes=1, threads=int(status["Threads"]),
                     descriptors=descriptors,
                     rss_kib=int(status["VmRSS"].split()[0]),
                     virtual_kib=int(status["VmSize"].split()[0]))
    for path in root.glob("*/*"):
        stats.update(files=1, disk_bytes=path.stat().st_blocks*512)
    return stats


def measure(service, load, root, windows, guarded, steady, lock_kib=None, rr=False):
    limits = dict(LIMITS)
    if guarded:
        limits["processes"] += 1
        limits["virtual_kib"] += 65536
    duration = windows//10
    start = time.monotonic()
    peak = Counter()
    samples = full = races = locked_full = 0
    if lock_kib:
        limits.update(locked_processes=3, max_locked_kib=lock_kib)
    rr_full = 0
    if rr:
        limits["rr_threads"] = 4
    edges = [Counter(), Counter()]
    while service.poll() is None:
        if any(p.poll() is not None for p in load):
            raise RuntimeError("lost competing process")
        if time.monotonic()-start > duration+30:
            raise TimeoutError("service did not exit")
        time.sleep(0.2)
        try:
            sample = snapshot(service.pid, root, rr)
        except (FileNotFoundError, ProcessLookupError):
            sample = None
        if sample is None:
            races += 1
            continue
        samples += 1
        if sample["processes"] == limits["processes"]:
            full += 1
            if lock_kib and sample["locked_processes"] == 3:
                locked_full += 1
            elapsed = time.monotonic()-start
            if rr:
                if sample["rr_threads"] == 4:
                    rr_full += 1
                elif 1 <= elapsed < duration-1:
                    raise RuntimeError(f"expected four priority-1 RR threads, found {sample['rr_threads']}")
            if steady and (elapsed < duration/10 or elapsed > 0.9*duration):
                edge = edges[int(elapsed > 0.9*duration)]
                edge.update(sample)
                edge["count"] += 1
        peak |= sample
        for name, limit in limits.items():
            if peak[name] > limit:
                raise RuntimeError(f"{name} over budget: {peak[name]} > {limit}")
    if service.returncode or full < 4*duration or not duration-1 <= time.monotonic()-start <= duration+30:
        raise RuntimeError(f"service exit={service.returncode} full={full} peak={peak}")
    result = dict(samples=samples, full=full, races=races, peak=peak, limits=limits,
                  elapsed_s=round(time.monotonic()-start, 3))
    if lock_kib:
        if locked_full < 4*duration:
            raise RuntimeError(f"insufficient locked samples: {locked_full}")
        result.update(locked_full=locked_full)
    if rr:
        if rr_full < 4*duration:
            raise RuntimeError(f"insufficient realtime samples: {rr_full}")
        result.update(rr_full=rr_full, rttime_limit_us=20000)
    if steady:
        if min(edge["count"] for edge in edges) < duration//3:
            raise RuntimeError("insufficient samples at run boundaries")
        growth = {}
        for metric, allowed in dict(rss_kib=8192, descriptors=1, threads=1).items():
            begin, end = (edge[metric]/edge["count"] for edge in edges)
            growth[metric] = round(end-begin, 3)
            if end-begin > allowed:
                raise RuntimeError(f"{metric} growth over budget: {end-begin} > {allowed}")
        result.update(mean_growth=growth, edge_samples=[edge["count"] for edge in edges])
    return result


def read_latency(trace, windows, audit=False):
    fields = ("count", "p50_us", "p95_us", "p99_us", "p999_us", "max_us", "ge_1ms")
    if trace.readline().strip() != "phase," + ",".join(fields):
        raise RuntimeError("missing steady latency header")
    phases = {}
    for phase, expected in (("opening", 2*windows-1), ("interior", 2*windows)):
        row = trace.readline().strip().split(",")
        if len(row) != 1+len(fields) or row[0] != phase:
            raise RuntimeError("missing steady latency phase")
        count, *quantiles, slow = map(int, row[1:])
        if (count != expected or not 0 <= slow <= count or quantiles != sorted(quantiles)
                or quantiles[0] < 0 or quantiles[-1] >= 18000):
            raise RuntimeError("invalid steady latency statistics")
        for rank, value in zip((500, 950, 990, 999, 1000), quantiles):
            if (value >= 1000) != (rank*count > (count-slow)*1000):
                raise RuntimeError("inconsistent steady latency tail")
        phases[phase] = dict(zip(fields, (count, *quantiles, slow)))
    row = trace.readline().strip().split(",")
    if len(row) != 2 or row[0] != "min_activate_lead_us":
        raise RuntimeError("invalid steady latency footer")
    result = dict(start_latency=phases, min_activate_lead_us=int(row[1]))
    if audit:
        fields = ("count", "ge_10ms", "max_cut_us", "max_collect_us", "max_save_us",
                  "max_file_sync_us", "max_directory_sync_us", "max_seal_sync_us")
        row = trace.readline().strip().split(",")
        if len(row) != 1+len(fields) or row[0] != "checkpoint":
            raise RuntimeError("missing checkpoint statistics")
        values = list(map(int, row[1:]))
        count, slow, cut, collect, save, *syncs = values
        if (count != windows or min(values) < 0 or slow > count or bool(slow) != (cut >= 10000)
                or not max(collect, save) <= cut <= collect+save or max(syncs) > save):
            raise RuntimeError("invalid checkpoint statistics")
        result["checkpoint"] = dict(zip(fields, values))
    if trace.read():
        raise RuntimeError("unexpected steady output")
    return result


def stop(process):
    if process.poll() is None:
        process.kill()
    process.wait()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("executable", type=Path)
    parser.add_argument("directory", type=Path)
    profiles = parser.add_mutually_exclusive_group()
    profiles.add_argument("--guard", action="store_true", help="alternate supervisor and Master loss")
    profiles.add_argument("--steady-minutes", type=int, help="keep the same Master for 1 to 1440 minutes")
    parser.add_argument("--fair-slice-us", type=int, help="steady SCHED_OTHER slice for dispatcher and workers")
    parser.add_argument("--timer-slack-ns", type=int, help="steady dispatcher timer slack")
    parser.add_argument("--audit-dispatch", action="store_true", help="trace steady control checks and dispatch waits")
    parser.add_argument("--interior-poll-us", type=int, help="steady dispatcher polling before interior releases")
    parser.add_argument("--control-cpus", type=int, help="share the last N CPUs between Master and dispatchers")
    parser.add_argument("--lock-image-kib", type=int, help="require startup image locks within this per-process cap")
    parser.add_argument("--rtkit-nice", type=int, help="request negative nice on steady dispatchers and workers")
    parser.add_argument("--workers-on-control", action="store_true",
                        help="restrict both workers to the selected control CPU set")
    parser.add_argument("--rtkit-rr", action="store_true",
                        help="request priority-1 RR for four steady threads with a 20 ms realtime CPU cap")
    parser.add_argument("--sealed-checkpoint", action="store_true",
                        help="use the verified 4 KiB sealed checkpoint and primary intent rewrite")
    args = parser.parse_args()
    if args.sealed_checkpoint and not args.audit_dispatch:
        parser.error("--sealed-checkpoint requires --audit-dispatch")
    if args.rtkit_rr and (not args.steady_minutes or args.fair_slice_us is not None or args.rtkit_nice is not None):
        parser.error("--rtkit-rr requires steady mode without fair slice or nice")
    if args.workers_on_control and args.control_cpus is None:
        parser.error("--workers-on-control requires --control-cpus")
    steady = args.steady_minutes
    if steady is not None and not 1 <= steady <= 1440:
        parser.error("steady duration must be between 1 and 1440 minutes")
    if (args.fair_slice_us is not None or args.timer_slack_ns is not None or
            args.audit_dispatch or args.interior_poll_us is not None or args.control_cpus is not None or
            args.lock_image_kib is not None or args.rtkit_nice is not None) and not steady:
        parser.error("scheduler settings require --steady-minutes")
    if args.fair_slice_us is not None and not 100 <= args.fair_slice_us <= 100000:
        parser.error("fair slice must be between 100 and 100000 microseconds")
    if args.timer_slack_ns is not None and not 1 <= args.timer_slack_ns <= 1000000:
        parser.error("timer slack must be between 1 and 1000000 nanoseconds")
    if args.interior_poll_us is not None and not 1 <= args.interior_poll_us <= 1000:
        parser.error("interior poll must be between 1 and 1000 microseconds")
    if args.control_cpus is not None and not 1 <= args.control_cpus <= 4:
        parser.error("control CPU count must be between 1 and 4")
    if args.lock_image_kib is not None and not 1 <= args.lock_image_kib <= 2147483647:
        parser.error("image lock budget must be a positive 32-bit integer")
    if args.rtkit_nice is not None and not -20 <= args.rtkit_nice < 0:
        parser.error("RealtimeKit nice must be between -20 and -1")
    windows = 600*steady if steady else 1800 if args.guard else 6000
    mode = "--steady" if steady else "--guard-soak" if args.guard else "--soak"
    cpus = sorted(os.sched_getaffinity(0))
    if len(cpus) != 8:
        parser.error("use taskset to select eight CPUs")
    with ExitStack() as stack:
        root = Path(stack.enter_context(tempfile.TemporaryDirectory(dir=args.directory)))
        load = []
        for cpu in cpus[:4]:
            p = stack.enter_context(subprocess.Popen([sys.executable, "-c", BURN, str(cpu)],
                                                     stdin=subprocess.PIPE, stdout=subprocess.PIPE))
            stack.callback(stop, p)
            if p.stdout.readline() != b"ready\n":
                raise RuntimeError("load startup failed")
            load.append(p)
        with tempfile.TemporaryFile(mode="w+") as trace:
            command = [args.executable.resolve(), mode, root]
            if steady:
                command.extend(map(str, (steady, args.fair_slice_us or 0, args.timer_slack_ns or 0)))
                extras = [int(args.audit_dispatch), args.interior_poll_us or 0, args.control_cpus or 0,
                          args.lock_image_kib or 0, args.rtkit_nice or 0, int(args.workers_on_control),
                          int(args.rtkit_rr), int(args.sealed_checkpoint)]
                # Preserve the shorter command line for older binaries when possible.
                while len(extras) > 2 and not extras[-1]:
                    extras.pop()
                if any(extras):
                    command.extend(map(str, extras))
            service = stack.enter_context(subprocess.Popen(command, stdout=trace))
            stack.callback(stop, service)
            result = measure(service, load, root, windows, bool(args.guard or steady), steady,
                             args.lock_image_kib, args.rtkit_rr)
            trace.seek(0)
            rows = []
            if steady:
                result.update(read_latency(trace, windows, args.audit_dispatch), fair_slice_us=args.fair_slice_us,
                              timer_slack_ns=args.timer_slack_ns, audit_dispatch=args.audit_dispatch,
                              interior_poll_us=args.interior_poll_us,
                              control_cpus=cpus[-args.control_cpus:] if args.control_cpus else None,
                              worker_cpus=cpus[-args.control_cpus:] if args.workers_on_control else cpus,
                              lock_image_kib=args.lock_image_kib, rtkit_nice=args.rtkit_nice,
                              rtkit_rr=args.rtkit_rr, sealed_checkpoint=args.sealed_checkpoint)
            else:
                if trace.readline().strip() != "window,commit_to_last_grant_us,grant_slack_us":
                    raise RuntimeError("missing service result")
                rows = [list(map(int, line.split(","))) for line in trace]
                if [row[0] for row in rows] != list(range(50, windows, 50)) or any(
                        grant <= 0 or slack <= 0 for _, grant, slack in rows):
                    raise RuntimeError("incomplete takeover sequence")
            result.update(cpus=cpus, load_cpus=cpus[:4], windows=windows, tasks=4*windows-1,
                          supervisor_losses=(len(rows)+1)//2 if args.guard else 0,
                          restarts=len(rows), max_commit_to_grant_us=max((r[1] for r in rows), default=None),
                          min_grant_slack_us=min((r[2] for r in rows), default=None))
    print(json.dumps(result, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
