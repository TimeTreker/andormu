"""Compare two rolling CPU deployments on the same Linux CPU set, in ABBA order."""
import argparse
from collections import Counter, defaultdict, namedtuple
import hashlib
import json
import math
import os
from pathlib import Path
import subprocess
import sys
import time


def sha(data):
    return hashlib.sha256(data).hexdigest()


Outcome = namedtuple("Outcome", "window at_handoff completed missed missing absent")
Timeline = namedtuple("Timeline", "start finish publications late")
LIMITS = {"missed_slot", "budget", "deadline", "cutoff", "visibility", "age", "skew", "end_to_end"}
DISPATCHER_ACTIVITY = ("handoff", "timer", "drain", "poll", "control", "observer")


def absent_fanout(ids, outcomes):
    """Match each consumer's absent count to its exact unfinished producers.

    A completed remote producer must have published, even if too late. Count
    the producer once, but every affected consumer port (including repeats).
    """
    counts = defaultdict(Counter)
    seen = set()
    for consumer, (planned, ports) in ids.items():
        absent = 0
        for producer, _ in ports.values():
            if producer not in ids or ids[producer][0] >= planned:
                raise ValueError(f"unknown or nonpreceding producer for {consumer}")
            source = outcomes[producer]
            if source.completed:
                continue
            absent += 1
            stats = counts[producer.rsplit("/", 1)[0]]
            stats["instances"] += producer not in seen
            seen.add(producer)
            stats["ports"] += 1
            stats["prior_window"] += source.window < outcomes[consumer].window
            stats["at_handoff"] += source.at_handoff
            stats["missed_slot"] += source.missed
            stats["missing_input"] += source.missing
        if absent != outcomes[consumer].absent:
            raise ValueError(f"unmatched absent ports for {consumer}")
    return {k: dict(v) for k, v in sorted(counts.items())}


def producer_timing(ids, outcomes, times):
    """Attribute each absent or late port after resolving all producer instances."""
    counts = defaultdict(Counter)
    seen = {}
    for consumer, (_, ports) in ids.items():
        late = 0
        for port, (producer, latest) in ports.items():
            publication = times[consumer].publications[port]
            source = outcomes[producer]
            t = times[producer]
            if (publication != seen.setdefault(producer, publication) or
                    source.completed != (publication >= 0) or
                    (source.completed and publication < t.finish)):
                raise ValueError(f"inconsistent publication for {producer}")
            if not source.completed:
                if source.missed:
                    # A failed worker claim is recorded in finished. A dispatcher
                    # miss has no worker receipt at all.
                    reason = "dispatcher_miss" if t.finish < 0 else "worker_miss"
                elif source.missing:
                    reason = "missing_input"
                else:
                    reason = "other_absent"
            elif publication > latest:
                late += 1
                if t.start > latest:
                    reason = "late_start"
                elif t.finish > latest:
                    reason = "late_finish"
                else:
                    reason = "late_publish"
            else:
                continue
            counts[producer.rsplit("/", 1)[0]][reason] += 1
        if late != times[consumer].late:
            raise ValueError(f"unmatched late ports for {consumer}")
    return {k: dict(v) for k, v in sorted(counts.items())}


def publication_stages(ids, times, traces):
    """Attribute the first late stage per consumer port using logical producer times."""
    seen = {}
    counts = defaultdict(Counter)
    for consumer, (_, ports) in ids.items():
        for port, (producer, latest) in ports.items():
            trace = traces[consumer, port]
            if trace != seen.setdefault(producer, trace):
                raise ValueError(f"conflicting publication stages for {producer}")
            published = times[consumer].publications[port]
            if published < 0:
                if trace != (-1, -1, -1, -1):
                    raise ValueError(f"stages on absent publication for {producer}")
                continue
            checking, checked, retired, encoding = trace
            finish = times[producer].finish
            # A worker may finish during, or even just after, the control
            # check. Charge only the portion overlapping receipt wait.
            if not (0 <= checking <= checked <= retired <= encoding <= published and finish <= retired):
                raise ValueError(f"invalid publication stages for {producer}")
            stats = counts[producer.rsplit("/", 1)[0]]
            stats["published"] += 1
            if published <= latest:
                continue
            stats["late"] += 1
            if finish > latest:
                stats["before_receipt"] += 1
                continue
            if checking > latest:
                stats["before_check"] += 1
            elif checked > latest:
                stats["control_check"] += 1
            elif retired > latest:
                stats["retirement"] += 1
            elif encoding > latest:
                stats["notification"] += 1
            else:
                stats["encoding"] += 1
            stats["receipt_us"] += retired - finish
            stats["control_overlap_us"] += max(0, checked - max(finish, checking))
            stats["notification_us"] += encoding - retired
            stats["encoding_us"] += published - encoding
    return {k: dict(v) for k, v in sorted(counts.items())}


def lock_interval(row, queue, stages, timeline, published):
    posting, relocking, *reading = row
    if published < 0:
        if row != (-1,)*5:
            raise ValueError("lock trace on absent publication")
        return None
    if not 0 <= timeline.start <= posting <= timeline.finish:
        raise ValueError("invalid worker post")
    if queue[3] == DISPATCHER_ACTIVITY.index("observer") and relocking != -1:
        # The worker can enter after callbacks returned, while the
        # dispatcher is still reacquiring the mutex. Older probes omit it.
        if not 0 <= relocking <= queue[2] or reading != [-1, -1, -1]:
            raise ValueError("invalid observer return")
        return dict(posting=posting, observer_return=relocking)
    if queue[3] != DISPATCHER_ACTIVITY.index("control"):
        if row[1:] != (-1,)*4:
            raise ValueError("relock outside control")
        return dict(posting=posting)
    if not stages[1] <= relocking <= queue[2] or max(reading[1:]) >= 2**31:
        raise ValueError("invalid dispatcher relock")
    return dict(posting=posting, relocking=relocking,
                activity=thread_activity(reading, relocking, queue[2]))


def worker_execution(fields, start, finish, begin):
    """Validate window-relative readings against the actual worker lifetime."""
    if len(fields) != 6 or start < 0:
        raise ValueError("unexpected execution trace")
    left, right, posting, *counters = map(int, fields)
    if not start <= begin + left <= begin + right <= begin + posting <= finish:
        raise ValueError("invalid execution interval")
    return dict(begin_us=begin + left, end_us=begin + right, posting_us=begin + posting,
                activity=thread_activity(counters, left, right))


def receipt_poll(fields, sent, claim):
    """Last bounded poll, relative to the command's original dispatch window."""
    if len(fields) != 12:
        raise ValueError("short receipt poll")
    dispatch_cpu, claim_cpu, budget, gated, skipped, count, begin, until, end, reason, first, last = map(int, fields)
    if (not 0 <= sent <= claim or not 0 <= budget <= 1000 or gated not in (0, 1) or
            min(skipped, count) < 0 or max(skipped, count) >= 2**64 or
            (skipped and not gated) or ((count or gated) and not budget) or
            min(dispatch_cpu, claim_cpu, first, last) < -1 or max(dispatch_cpu, claim_cpu, first, last) >= 2**31):
        raise ValueError("invalid receipt poll configuration")
    sample = dict(dispatch_cpu=dispatch_cpu, claim_cpu=claim_cpu, budget_us=budget,
                  after_claim=bool(gated), skipped=skipped, count=count)
    if not count:
        if (begin, until, end, reason, first, last) != (-1, -1, -1, 0, -1, -1):
            raise ValueError("interval on absent receipt poll")
        return sample
    if (not (claim if gated else sent) <= begin <= until <= sent + budget or
            not begin <= end < 2**63 or not 1 <= reason <= 4 or
            (reason != 1 and end < until) or (reason == 2 and until != sent + budget)):
        raise ValueError("invalid receipt poll interval")
    return dict(sample, begin_us=begin, until_us=until, end_us=end, begin_cpu=first, end_cpu=last,
                exit=("interrupt", "budget", "check", "release")[reason-1])


def different_cpu_poll(sample, skips):
    if (not sample["after_claim"] or not 0 <= skips < 2**64 or
            (sample["count"] and (min(sample["claim_cpu"], sample["begin_cpu"]) < 0 or
                                  sample["claim_cpu"] == sample["begin_cpu"]))):
        raise ValueError("invalid different CPU poll")
    sample.update(other_cpu=True, cpu_skips=skips)


def receipt_timer(fields, offset, limit, sent, claim, signal, lead=0):
    """Check the worker's timer against the grant and exclusive start limit."""
    budget, armed, expired, until, relocking, relocked = map(int, fields)
    wake = max(0, offset - lead)
    # An arm before the epoch is represented as 0 even for a clamped wake.
    before = 0 <= armed < wake or (armed == wake == 0 and offset > 0)
    if (budget < 0 or lead < 0 or lead + budget > 1000 or (lead and not budget) or
            limit is None or not 0 <= offset <= sent <= claim or
            (signal != -3 and signal < 0) or (armed != -1 and not before) or
            (armed == -1 and (signal == -3 or expired != -1)) or
            (expired != -1 and not wake <= expired <= sent)):
        raise ValueError("invalid receipt timer")
    if until == -1:
        if (relocking, relocked) != (-1, -1) or (expired != -1 and signal == -3):
            raise ValueError("invalid receipt timer fallback")
    elif (not wake <= expired < until == min(offset + budget, limit) or
          not expired <= relocking <= relocked <= claim or
          (signal == -3 and relocked < sent) or
          (signal != -3 and (relocking < until or relocked > sent))):
        raise ValueError("invalid receipt timer spin")
    timer = dict(budget_us=budget, armed_us=armed, expired_us=expired, until_us=until,
                 relocking_us=relocking, relocked_us=relocked)
    if lead:
        timer["lead_us"] = lead
    return timer


def receipt_post(fields, start, finish):
    if len(fields) != 4:
        raise ValueError("short receipt post")
    path, budget, begin, until = map(int, fields)
    # The slot can already be late at posting. The blocking fallback
    # remains mandatory even after the bounded retry interval has ended.
    if (not 0 <= start <= begin <= finish or not 0 < budget <= 1000 or
            not 0 <= until <= begin + budget or path not in (1, 2, 3) or
            (path == 2 and until <= begin) or (path == 3 and finish < until)):
        raise ValueError("invalid receipt post")
    return dict(path=("immediate", "retry", "blocking")[path-1], budget_us=budget,
                begin_us=begin, until_us=until)


def control_unlock(fields, sent, origin):
    if len(fields) != 7:
        raise ValueError("short control unlock")
    begin, releasing, released, end, *activity = map(int, fields)
    if not 0 <= sent <= begin <= releasing <= released <= end < 2**63 - origin:
        raise ValueError("invalid control unlock")
    return dict(begin_us=begin+origin, releasing_us=releasing+origin,
                released_us=released+origin, end_us=end+origin,
                activity=thread_activity(activity, begin, end))


def dispatcher_interval(fields, sent, origin):
    if len(fields) != 5:
        raise ValueError("short dispatcher interval")
    begin, end, *activity = map(int, fields)
    if not 0 <= sent <= begin <= end < 2**63 - origin:
        raise ValueError("invalid dispatcher interval")
    return dict(begin_us=origin+begin, end_us=origin+end,
                activity=thread_activity(activity, begin, end))


def receipt_park(fields, interval, origin):
    """A dispatcher timer can be interrupted before it calls the private CV."""
    if len(fields) != 6:
        raise ValueError("short receipt park")
    budget, until, parking, relocking, relocked, timeout = map(int, fields)
    begin, end = interval["begin_us"] - origin, interval["end_us"] - origin
    if (not 0 < budget <= 1000 or not 0 <= until <= begin + budget or
            not begin <= relocking <= relocked <= end or timeout not in (0, 1) or
            (parking == -1 and timeout) or
            (parking != -1 and not max(begin, until) <= parking <= relocking)):
        raise ValueError("invalid receipt park")
    return dict(budget_us=budget, until_us=origin+until, timeout=bool(timeout),
                parking_us=None if parking == -1 else origin+parking,
                relocking_us=origin+relocking, relocked_us=origin+relocked)


def worker_signal(row, queue):
    """Check the producer's post-drain signal against its immutable live receipt."""
    queued, observed, _, _, first = queue
    if not first:
        if row != (-1, -1):
            raise ValueError("signal on coalesced receipt")
    elif row[0] < queued or observed not in (-1, row[0]):
        raise ValueError("inconsistent worker notification")
    return row


def receipt_queue(ids, times, traces, queues, samples=None, locks=None, signals=None, unlocks=None, intervals=None):
    """Classify late ports by dispatcher activity at the producer's enqueue."""
    lock_rows = {}
    activity = DISPATCHER_ACTIVITY
    seen = {}
    counts = defaultdict(Counter)
    for consumer, (_, ports) in ids.items():
        for port, (producer, latest) in ports.items():
            row = queues[consumer, port]
            if row != seen.setdefault(producer, row):
                raise ValueError(f"conflicting receipt queue for {producer}")
            published = times[consumer].publications[port]
            if locks is not None:
                raw = locks[consumer, port]
                if raw != lock_rows.setdefault(producer, raw):
                    raise ValueError("conflicting lock trace")
                detail = lock_interval(raw, row, traces[consumer, port], times[producer], published)
                if published >= 0 and unlocks and producer in unlocks:
                    entry = unlocks[producer]
                    if ("relocking" not in detail or entry["releasing_us"] > row[0] or
                            entry["end_us"] > traces[consumer, port][0]):
                        raise ValueError("control unlock and queue disagree")
                    detail["unlock"] = entry
                if published >= 0 and intervals and producer in intervals:
                    entry = intervals[producer]
                    if (row[3] not in (activity.index("timer"), activity.index("observer")) or
                            not entry["begin_us"] <= row[0] <= entry["end_us"] <= row[2]):
                        raise ValueError("dispatcher interval and queue disagree")
                    if "park" in entry and (row[3] != activity.index("timer") or
                                            row[0] > entry["park"]["relocked_us"]):
                        raise ValueError("receipt outside dispatcher park")
                    detail["interval"] = entry
            if samples is not None:
                # Keep one immutable timing sample per bound producer. Its
                # consumers may impose different publication limits.
                if producer not in samples:
                    samples[producer] = dict(deadline=latest, published=published,
                                             planned=ids[producer][0], start=times[producer].start,
                                             finish=times[producer].finish, stages=traces[consumer, port],
                                             queue=row)
                    if locks is not None:
                        samples[producer]["locks"] = detail
                else:
                    samples[producer]["deadline"] = min(samples[producer]["deadline"], latest)
            if published < 0:
                if row != (-1,)*5:
                    raise ValueError(f"queue on absent publication for {producer}")
                continue
            checking, checked, retired, encoding = traces[consumer, port]
            queued, notifying, acquired, state, first = row
            finish = times[producer].finish
            if not (finish <= queued <= acquired <= retired and
                    0 <= state < len(activity) and first in (0, 1) and
                    (acquired >= checked if activity[state] == "control" else acquired <= checking) and
                    (notifying == -1 or (first and queued <= notifying <= encoding))):
                raise ValueError(f"invalid receipt queue for {producer}")
            if signals:
                signal = worker_signal(signals[producer], row)
                if samples is not None:
                    samples[producer]["worker_signal"] = signal
            stats = counts[producer.rsplit("/", 1)[0]]
            stats["published"] += 1
            if published <= latest:
                continue
            stats["late"] += 1
            if queued > latest:
                stats["late_before_queue"] += 1
                continue
            stats["queued_us"] += queued - finish
            stats["dispatch_us"] += acquired - queued
            if acquired <= latest:
                stats["late_after_dispatch"] += 1
                continue
            stats["late_" + activity[state]] += 1
            if not first:
                stats["late_coalesced"] += 1
            elif notifying < 0:
                stats["late_unobserved"] += 1
            elif notifying > latest:
                stats["late_before_signal"] += 1
            else:
                stats["late_after_signal"] += 1
    return {k: dict(v) for k, v in sorted(counts.items())}


def missing_bindings(ids, local, missing, outcomes, times):
    """Follow only the first absent port recorded during each freeze."""
    chains = {}
    for task, (planned, remote) in sorted(ids.items(), key=lambda item: item[1][0]):
        for port, producer in local[task].items():
            if port in remote or producer not in ids or ids[producer][0] >= planned:
                raise ValueError(f"invalid local binding for {task}")
        if task not in missing:
            continue
        port = missing[task]
        if port in local[task]:
            producer = local[task][port]
            scope = "local"
        elif port in remote:
            producer = remote[port][0]
            scope = "remote"
        else:
            raise ValueError(f"unbound missing port for {task}")
        source = outcomes[producer]
        if source.missing:
            parent = chains[producer]
            root, outcome = parent["root"], parent["outcome"]
            hops = parent["hops"] + 1
        else:
            root, hops = producer, 1
            if source.completed:
                # A completion at drain need not have been available at freeze.
                outcome = "completed"
            elif source.missed:
                outcome = "dispatcher_miss" if times[producer].finish < 0 else "worker_miss"
            else:
                outcome = "other_absent"
        chains[task] = dict(port=port, producer=producer, scope=scope, root=root, outcome=outcome,
                            hops=hops, prior_window=source.window < outcomes[task].window)
    return chains


def metrics(rows):
    jitter = sorted(d for _, _, d, _ in rows if d >= 0)
    events = Counter(e for _, _, _, ev in rows for e in ev)
    return dict(tasks=len(rows), completed=sum(c for c, *_ in rows),
                missing=sum(m for _, m, *_ in rows), started=len(jitter), events=dict(events),
                p99_us=jitter[math.ceil(len(jitter)*.99)-1] if jitter else None,
                p999_us=jitter[math.ceil(len(jitter)*.999)-1] if jitter else None,
                max_us=jitter[-1] if jitter else None)


def validate_move(move):
    if (not isinstance(move, dict) or set(move) != {"node", "a", "b"} or
            not isinstance(move["node"], str) or not move["node"] or
            any(type(move[s]) is not int or not 1 <= move[s] <= 16 for s in ("a", "b")) or
            move["a"] == move["b"]):
        raise ValueError("expected a node and two distinct domain IDs in 1..16")


def owner_contract(owners, move, side):
    """Keep the exact per-side domain pair in the common replay contract."""
    validate_move(move)
    if side not in ("a", "b"):
        raise ValueError("missing deployment side for owner change")
    moved = {}
    for task, owner in owners.items():
        if task.rsplit("/", 1)[0] == move["node"]:
            if owner != move[side]:
                raise ValueError("unexpected process for moved node")
            moved[task] = (move["a"], move["b"])
    if not moved:
        raise ValueError("missing moved node")
    return {**owners, **moved}


def worker_preparation(fields, window, previous):
    """Worker-side return need not precede receipt by the other process."""
    if len(fields) != len(window["domains"])*10:
        raise ValueError("incomplete worker preparation")
    for i, domain in enumerate(window["domains"]):
        key, prior, *rest = fields[i*10:i*10+10]
        served = None if prior == "-" else int(prior)
        waiting, sending, planned, sent, loading, *usage = map(int, rest)
        if (int(key) != domain["domain"] or not -2**63 <= waiting <= domain["prepare_received_us"] or
                not window["preparing_us"] <= sending <= min(window["prepare_sent_us"], domain["prepare_received_us"]) or
                not domain["prepare_received_us"] <= planned <= domain["registered_us"] or
                not domain["registered_us"] <= sent <= loading <= domain["load_received_us"]):
            raise ValueError("invalid worker preparation")
        if previous is None:
            if served is not None or usage != [-1, -1, -1]:
                raise ValueError("unexpected cold retirement")
            activity = None
        else:
            if served is None or not previous["domains"][i]["drained_received_us"] <= served <= waiting:
                raise ValueError("invalid previous worker retirement")
            activity = thread_activity(usage, served, waiting)
        domain["preparation"] = dict(previous_served_us=served, waiting_us=waiting, sending_us=sending,
                                     planned_us=planned, register_sent_us=sent, load_waiting_us=loading,
                                     activity=activity)
    order = window.get("prepare_order", range(1, len(window["domains"])+1))
    times = [window["domains"][i-1]["preparation"]["sending_us"] for i in order]
    if times != sorted(times):
        raise ValueError("Prepare timestamps disagree with send order")


def operation(values, low, high):
    start, end, first, last, *usage = values
    if (not low <= start <= end <= high or not -1 <= first < 2**31 or not -1 <= last < 2**31):
        raise ValueError("invalid operation interval or CPU")
    # Cold registration can precede the logical origin.
    return dict(begin_us=start, end_us=end, begin_cpu=first, end_cpu=last,
                activity=thread_activity(usage, 0, end-start))


def reception_trace(fields, window):
    """Each successful poll covers a batch of peers in descriptor order."""
    width = 35
    if len(fields) != width * len(window["domains"]):
        raise ValueError("incomplete Master reception trace")
    batches = defaultdict(list)
    for i, domain in enumerate(window["domains"]):
        key, *fields_for_peer = map(int, fields[i*width:(i+1)*width])
        if key != domain["domain"]:
            raise ValueError("unexpected Master reception domain")
        domain["receptions"] = {}
        for kind, values in (("register", fields_for_peer[:17]), ("ready", fields_for_peer[17:])):
            batch, polling, receiving = values[:3]
            sent = domain["registered_us" if kind == "register" else "ready_sent_us"]
            accepted = domain[kind+"_received_us"]
            floor = window["supervising_us"] if kind == "register" else domain["load_sending_us"]
            wait = operation(values[3:10], floor, receiving)
            work = operation(values[10:], wait["end_us"], accepted)
            if (not 1 <= batch < 2**64 or polling not in (0, 1) or
                    not sent <= wait["end_us"] or not work["begin_us"] <= receiving <= work["end_us"]):
                raise ValueError("invalid Master reception")
            current = dict(batch=batch, nonblocking=bool(polling), receiving_us=receiving, wait=wait, work=work)
            domain["receptions"][kind] = current
            last = domain["load_sending_us"] if kind == "register" else accepted
            batches[batch].append((current, last))
        if domain["receptions"]["register"]["batch"] >= domain["receptions"]["ready"]["batch"]:
            raise ValueError("Ready must follow Register in a later poll")

    end = window["supervising_us"]
    for _, peers in sorted(batches.items()):
        first = peers[0][0]
        if first["wait"]["begin_us"] < end:
            raise ValueError("overlapping Master polls")
        for point, last in peers:
            if (point["wait"] != first["wait"] or point["nonblocking"] != first["nonblocking"] or
                    point["work"]["begin_us"] != first["work"]["begin_us"] or
                    point["work"]["begin_cpu"] != first["work"]["begin_cpu"] or
                    point["receiving_us"] < end):
                raise ValueError("inconsistent Master poll batch")
            end = last


def master_queue_trace(fields, window):
    # One schedstat delta per successful blocking poll. A shared batch
    # has one sample, even when it carries both Register and Ready.
    if len(fields) != 3*len(window["domains"]):
        raise ValueError("incomplete Master queue trace")
    seen = {}
    for i, d in enumerate(window["domains"]):
        domain, registration, ready = map(int, fields[3*i:3*i+3])
        if d["domain"] != domain:
            raise ValueError("unexpected Master queue domain")
        for kind, delta in (("register", registration), ("ready", ready)):
            rx = d["receptions"][kind]
            if (not -1 <= delta < 2**63 or (rx["nonblocking"] and delta != -1) or
                    seen.setdefault(rx["batch"], delta) != delta):
                raise ValueError("invalid Master queue delta")
            rx["wait"]["queue_ns"] = None if delta == -1 else delta


def register_poll_trace(fields, window, previous, final_batch):
    # Ready from a fast peer may share a poll with another peer's Register.
    # Attribute the whole batch to its mode at entry, not the last message.
    events = defaultdict(list)
    for d in window["domains"]:
        for kind, point in d["receptions"].items():
            if point["batch"] <= final_batch:
                last = d["load_sending_us" if kind == "register" else "ready_received_us"]
                events[point["batch"]].append((kind, point, last))
    polled = [peers for peers in events.values() if peers[0][1]["nonblocking"]]
    if fields is None:
        if polled or (previous and "register_poll" in previous):
            raise ValueError("missing Register poll")
        return
    after_first = len(fields) == 5 and fields[-1] == "first"
    if not previous or (len(fields) != 4 and not after_first):
        raise ValueError("unexpected Register poll")
    start, until, attempts, received = map(int, fields[:4])
    budget = until-start
    hits = sum(kind == "register" for peers in polled for kind, _, _ in peers)
    if (not window["supervising_us"] <= start < until < 2**63 or budget > 1000 or
            not len(polled) <= attempts < 2**64 or received != hits or
            (previous["window"] and
             (previous.get("register_poll", {}).get("budget_us") != budget or
              previous["register_poll"].get("after_first", False) != after_first))):
        raise ValueError("invalid Register poll budget or counts")
    last = start
    if after_first:
        # The first successful batch was selected before the first Register
        # was authenticated. Its peers share that blocking decision.
        first = events.pop(min(events))
        if (first[0][1]["nonblocking"] or (not events and attempts) or
                start != min(d["register_received_us"] for d in window["domains"])):
            raise ValueError("invalid first Register trigger")
        last = first[-1][2]
    for _, peers in sorted(events.items()):
        point = peers[0][1]
        begin = point["wait"]["begin_us"]
        if (begin < start or (last >= until if point["nonblocking"] else begin < until)):
            raise ValueError("inconsistent Register poll mode")
        last = peers[-1][2]
    window["register_poll"] = dict(start_us=start, budget_us=budget, attempts=attempts, received=received)
    if after_first:
        window["register_poll"]["after_first"] = True


def ready_poll_trace(fields, window, previous, final_batch):
    observed = [d["receptions"] for d in window["domains"]]
    hits = [r["ready"] for r in observed if r["ready"]["batch"] > final_batch and r["ready"]["nonblocking"]]
    if fields is None:
        if hits or (previous and "ready_poll" in previous):
            raise ValueError("missing Ready poll")
        return
    if not previous or len(fields) not in (3, 5):
        raise ValueError("unexpected Ready poll")
    until, attempts, received = map(int, fields[:3])
    gated = len(fields) == 5
    started = None
    if gated:
        if fields[3] != "loaded":
            raise ValueError("unknown Ready poll condition")
        started = None if fields[4] == "-" else int(fields[4])
        loaded = max(d["load_received_us"] for d in window["domains"])
        last_ready = max(d["ready_received_us"] for d in window["domains"])
        if ((started is not None) != bool(attempts) or
                (started is not None and not (loaded <= started < until and started <= last_ready))):
            raise ValueError("invalid Load observation boundary")
    if previous["window"] and gated != ("first_attempt_us" in previous.get("ready_poll", {})):
        raise ValueError("changed Ready poll condition")
    budget = until-max(d["register_received_us"] for d in window["domains"])
    if (not 1 <= budget <= 1000 or until >= 2**63 or not 0 <= attempts < 2**64 or
            received != len(hits) or len({r["batch"] for r in hits}) > attempts or
            (previous["window"] and previous.get("ready_poll", {}).get("budget_us") != budget)):
        raise ValueError("invalid Ready poll budget or counts")
    # A zero-timeout syscall can itself be preempted. Validate its mode
    # against the preceding batch, never a deadline on its return time.
    events = defaultdict(list)
    for d in window["domains"]:
        ready = d["receptions"]["ready"]
        if ready["batch"] > final_batch:
            events[ready["batch"]].append((ready, d["ready_received_us"]))
    last = max(d["load_sending_us"] for d in window["domains"])
    for d in window["domains"]:
        if d["receptions"]["ready"]["batch"] == final_batch:
            last = max(last, d["ready_received_us"])
    for batch, peers in sorted(events.items()):
        first = peers[0][0]
        polling, begin = first["nonblocking"], first["wait"]["begin_us"]
        # A gated blocking call can start before the last Load is seen
        # and return afterwards. Equal microsecond stamps do not prove order.
        enabled = not gated or (started is not None and started < begin)
        if ((polling and (last >= until or
                          (gated and (started is None or begin < started)))) or
                (not polling and enabled and begin < until)):
            raise ValueError("inconsistent Ready poll mode")
        last = max(last, peers[-1][1])
    window["ready_poll"] = dict(budget_us=budget, attempts=attempts, received=received)
    if gated:
        window["ready_poll"]["first_attempt_us"] = started


def send_trace(fields, window, previous):
    """Join the previous Stopped and descriptor close only on the next drain."""
    width = 25 if previous else 11
    if len(fields) != width*len(window["domains"]):
        raise ValueError("incomplete send trace")

    for i, domain in enumerate(window["domains"]):
        key, register_cpu, stopped_cpu, stopped_sent, *values = map(int, fields[i*width:(i+1)*width])
        if (key != domain["domain"] or not -1 <= register_cpu < 2**31 or not -1 <= stopped_cpu < 2**31 or
                not domain["drained_received_us"] <= stopped_sent <= domain["stopped_received_us"]):
            raise ValueError("invalid Master send observation")
        p = domain["preparation"]
        reg = operation(values[:7], p["planned_us"], p["load_waiting_us"])
        if not reg["begin_us"] <= domain["registered_us"] <= p["register_sent_us"] <= reg["end_us"]:
            raise ValueError("unmatched Register")
        sends = dict(register_cpu=register_cpu, stopped_cpu=stopped_cpu, stopped_sent_us=stopped_sent,
                     registration=reg)
        if previous:
            prior = previous["domains"][i]
            served = p["previous_served_us"]
            stop = operation(values[7:14], prior["drained_received_us"], served)
            if not stop["begin_us"] <= prior["sends"]["stopped_sent_us"] <= stop["end_us"]:
                raise ValueError("unmatched Stopped")
            sends.update(previous_stop=stop, previous_close=operation(values[14:], stop["end_us"], served))
        domain["sends"] = sends


def worker_queue_trace(fields, window):
    width = 10
    if len(fields) != width * len(window["domains"]):
        raise ValueError("incomplete worker queue trace")
    for i, d in enumerate(window["domains"]):
        domain, register_queue, load_queue, *span = map(int, fields[i*width:(i+1)*width])
        if domain != d["domain"] or not all(-1 <= q < 2**63 for q in (register_queue, load_queue)):
            raise ValueError("invalid dispatcher queue observation")
        reg = d["sends"]["registration"]
        load = operation(span, reg["end_us"], d["ready_sent_us"])
        if not load["begin_us"] <= d["preparation"]["load_waiting_us"] <= d["load_received_us"] <= load["end_us"]:
            raise ValueError("unmatched Load observation")
        reg["queue_ns"] = None if register_queue == -1 else register_queue
        load["queue_ns"] = None if load_queue == -1 else load_queue
        d["sends"]["load"] = load


def load_poll_trace(fields, window, previous):
    """One non-renewable interval from the worker's Register send sample."""
    if len(fields) != 4 * len(window["domains"]):
        raise ValueError("incomplete Load poll trace")
    for i, d in enumerate(window["domains"]):
        domain, budget, poll, fallback = fields[i*4:i*4+4]
        budget = int(budget)
        first = None if poll == "-" else int(poll)
        blocked = None if fallback == "-" else int(fallback)
        until = d["registered_us"] + budget
        start, end = d["preparation"]["load_waiting_us"], d["load_received_us"]
        if (int(domain) != d["domain"] or not 0 <= budget <= 1000 or until >= 2**63 or
                (not previous and budget) or bool(budget) != (first is not None or blocked is not None) or
                (first is not None and not (start <= first < until and first <= end)) or
                (blocked is not None and not max(start, until) <= blocked <= end)):
            raise ValueError("invalid Load polling interval")
        if previous and previous["window"] and previous["domains"][i]["load_poll"]["budget_us"] != budget:
            raise ValueError("changed successor Load budget")
        d["load_poll"] = dict(budget_us=budget, first_us=first, fallback_us=blocked)


def ready_work_trace(fields, window):
    """Bound the return by the worker's Activate wait, never by Master receipt."""
    width = 23
    if len(fields) != width * len(window["domains"]):
        raise ValueError("incomplete Ready work trace")
    for i, d in enumerate(window["domains"]):
        domain, setup_queue, send_queue, *values = map(int, fields[i*width:(i+1)*width])
        if domain != d["domain"] or not all(-1 <= q < 2**63 for q in (setup_queue, send_queue)):
            raise ValueError("invalid Ready queue observation")
        importing, imported, submitting, submitted, returned, waiting = values[:6]
        setup = operation(values[6:13], d["sends"]["load"]["end_us"], d["ready_sent_us"])
        ready = operation(values[13:], setup["end_us"], d["activate_received_us"])
        if not (setup["begin_us"] <= importing <= imported <= submitting <= submitted <= setup["end_us"]
                and ready["begin_us"] <= d["ready_sent_us"] <= returned <= ready["end_us"]
                and ready["end_us"] <= waiting <= d["activate_received_us"]):
            raise ValueError("inconsistent Ready work sequence")
        setup["queue_ns"] = None if setup_queue == -1 else setup_queue
        ready["queue_ns"] = None if send_queue == -1 else send_queue
        d["sends"].update(setup=setup, ready=ready)
        d["preparation"].update(importing_us=importing, imported_us=imported, submitting_us=submitting,
                                submitted_us=submitted, ready_returned_us=returned, activate_waiting_us=waiting)


def activate_wait_trace(fields, window):
    """Check both sides of the Activate delivery and the disposition of staged jobs."""
    width = 20
    if len(fields) != width * len(window["domains"]):
        raise ValueError("incomplete Activate wait trace")
    for i, d in enumerate(window["domains"]):
        domain, staged, unused, returned, notify_q, wait_q, *ops = map(int, fields[i*width:(i+1)*width])
        if (domain != d["domain"] or not 0 <= unused <= staged <= 16 or
                (not window["window"] and staged) or not all(-1 <= q < 2**63 for q in (notify_q, wait_q))):
            raise ValueError("invalid Activate counters")
        waiting = d["preparation"]["activate_waiting_us"]
        notice = operation(ops[:7], d["sends"]["ready"]["end_us"], waiting)
        wait = operation(ops[7:], notice["end_us"], d["activate_received_us"])
        if not wait["begin_us"] <= waiting <= returned <= wait["end_us"] or returned < d["activate_sending_us"]:
            raise ValueError("invalid Activate reception")
        notice["queue_ns"] = None if notify_q == -1 else notify_q
        wait["queue_ns"] = None if wait_q == -1 else wait_q
        d["activation"] = dict(staged=staged, unused=unused, returned_us=returned,
                               notification=notice, wait=wait)


def activation_row(line, previous):
    """Parse one drained window. Worker branches can overlap each other and planning."""
    fields = line.split()
    if len(fields) < 11:
        raise ValueError("short activation row")
    receptions = None
    if "receptions" in fields:
        mark = fields.index("receptions")
        fields, receptions = fields[:mark], fields[mark+1:]
        if "sends" not in fields:
            raise ValueError("missing Master reception context")
    if previous and ("receptions" in previous["domains"][0]) != (receptions is not None):
        raise ValueError("inconsistent Master reception trace")
    load_poll = None
    if "load_poll" in fields:
        mark = fields.index("load_poll")
        fields, load_poll = fields[:mark], fields[mark+1:]
        if "activate_wait" not in fields:
            raise ValueError("missing Load poll context")
    if previous and ("load_poll" in previous["domains"][0]) != (load_poll is not None):
        raise ValueError("changed Load poll sampling")
    activate_wait = None
    if "activate_wait" in fields:
        mark = fields.index("activate_wait")
        fields, activate_wait = fields[:mark], fields[mark+1:]
        if "ready_work" not in fields:
            raise ValueError("missing Activate wait context")
    if previous and ("activation" in previous["domains"][0]) != (activate_wait is not None):
        raise ValueError("changed Activate wait sampling")
    ready_work = None
    if "ready_work" in fields:
        mark = fields.index("ready_work")
        fields, ready_work = fields[:mark], fields[mark+1:]
        if "worker_queue" not in fields:
            raise ValueError("missing Ready work context")
    worker_queue = None
    if "worker_queue" in fields:
        mark = fields.index("worker_queue")
        fields, worker_queue = fields[:mark], fields[mark+1:]
        if receptions is None:
            raise ValueError("missing worker queue context")
    queue_fields = None
    if "master_queue" in fields:
        mark = fields.index("master_queue")
        fields, queue_fields = fields[:mark], fields[mark+1:]
        if receptions is None:
            raise ValueError("missing Master queue context")
    ready_fields = None
    if "ready_poll" in fields:
        mark = fields.index("ready_poll")
        fields, ready_fields = fields[:mark], fields[mark+1:]
        if receptions is None:
            raise ValueError("missing Ready poll context")
    register_fields = None
    if "register_poll" in fields:
        mark = fields.index("register_poll")
        fields, register_fields = fields[:mark], fields[mark+1:]
        if receptions is None:
            raise ValueError("missing Register poll context")
    sends = None
    if "sends" in fields:
        mark = fields.index("sends")
        fields, sends = fields[:mark], fields[mark+1:]
        if "workers" not in fields:
            raise ValueError("missing send context")
    if previous and ("sends" in previous["domains"][0]) != (sends is not None):
        raise ValueError("inconsistent send trace")
    stop_fields = None
    if "stop_poll" in fields:
        mark = fields.index("stop_poll")
        fields, stop_fields = fields[:mark], fields[mark+1:]
        if len(stop_fields) != 4 or "workers" not in fields:
            raise ValueError("incomplete stop poll")
    order = None
    if "prepare_order" in fields:
        mark = fields.index("prepare_order")
        fields, order = fields[:mark], list(map(int, fields[mark+1:]))
        if not previous or "workers" not in fields:
            raise ValueError("unexpected successor Prepare order")
    if previous and previous["window"] and previous.get("prepare_order") != order:
        raise ValueError("changed successor Prepare order")
    worker_fields = None
    if "workers" in fields:
        mark = fields.index("workers")
        fields, worker_fields = fields[:mark], fields[mark+1:]
    if previous and ("preparation" in previous["domains"][0]) != (worker_fields is not None):
        raise ValueError("inconsistent worker observation")
    _, index, begin, returned, *rest = fields
    index, begin = int(index), int(begin)
    phases = ("preparing", "prepare_sent", "plan_taken", "supervising", "supervised", "retiring")
    domain_phases = ("prepare_received", "registered", "register_received", "load_sending", "load_received",
                     "ready_sent", "ready_received", "activate_sending", "activate_received", "accepted",
                     "drained_received", "stopped_received")
    stamps = list(map(int, rest))
    values, n, domains = stamps[:6], stamps[6], stamps[7:]
    if (not 1 <= n <= 16 or len(domains) != n * 13 or not 0 <= begin < 2**63 or
            any(not -2**63 <= v < 2**63 for v in stamps) or values != sorted(values)):
        raise ValueError("invalid activation phases")
    last = None if returned == "-" else int(returned)
    if previous is None:
        if index or begin or last is not None:
            raise ValueError("invalid first activation")
    elif (index != previous["window"]+1 or begin <= previous["begin_us"] or
          last is None or not previous["retiring_us"] <= last <= values[0] or
          n != len(previous["domains"])):
        raise ValueError("broken activation sequence")
    result = dict(window=index, begin_us=begin, previous_retired_us=last, domains=[])
    result.update({k+"_us": v for k, v in zip(phases, values)})
    for i in range(n):
        domain, *points = domains[13*i:13*i+13]
        if (domain != i+1 or points != sorted(points) or points[0] < values[0] or
                points[2] < values[3] or points[-1] > values[4]):
            raise ValueError("invalid domain handoff")
        result["domains"].append(dict(domain=domain, **{k+"_us": v for k, v in zip(domain_phases, points)}))
    barrier = max(d["ready_received_us"] for d in result["domains"])
    for d in result["domains"]:
        if d["activate_sending_us"] < barrier:
            raise ValueError("out-of-order activation or incomplete Ready barrier")
        barrier = d["activate_sending_us"]
    if order is not None:
        if sorted(order) != list(range(1, n+1)):
            raise ValueError("incomplete successor Prepare order")
        result["prepare_order"] = order
    if worker_fields is not None:
        worker_preparation(worker_fields, result, previous)
    if sends is not None:
        send_trace(sends, result, previous)
        if previous and ("load" in previous["domains"][0]["sends"]) != (worker_queue is not None):
            raise ValueError("changed worker queue sampling")
        if worker_queue is not None:
            worker_queue_trace(worker_queue, result)
            if previous and ("setup" in previous["domains"][0]["sends"]) != (ready_work is not None):
                raise ValueError("changed Ready work sampling")
            if ready_work is not None:
                ready_work_trace(ready_work, result)
                if activate_wait is not None:
                    activate_wait_trace(activate_wait, result)
                    if load_poll is not None:
                        load_poll_trace(load_poll, result, previous)
    if receptions is not None:
        reception_trace(receptions, result)
        if previous:
            prior = previous["domains"][0]["receptions"]["register"]["wait"]
            if ("queue_ns" in prior) != (queue_fields is not None):
                raise ValueError("changed Master queue sampling")
        if queue_fields is not None:
            master_queue_trace(queue_fields, result)
        final = max(d["receptions"]["register"]["batch"] for d in result["domains"])
        register_poll_trace(register_fields, result, previous, final)
        ready_poll_trace(ready_fields, result, previous, final)
    if stop_fields is not None:
        domain, until, attempts, received = map(int, stop_fields)
        if (not 1 <= domain <= n or not 0 <= attempts < 2**64 or received not in (0, 1) or
                (received and not attempts)):
            raise ValueError("invalid stop poll")
        drain = result["domains"][domain-1]["drained_received_us"]
        if (not 1 <= until-drain <= 1000 or until >= 2**63 or
                any(d["stopped_received_us"] > drain for d in result["domains"] if d["domain"] != domain)):
            raise ValueError("invalid stop poll boundary")
        result["stop_poll"] = dict(domain=domain, budget_us=until-drain, attempts=attempts, received=bool(received))
    return result


def validate_activations(transitions, snapshots, starts, count):
    if not transitions or len(transitions) != count or any(r["begin_us"] != starts[r["window"]] for r in transitions):
        raise ValueError("missing or shifted activation row")
    if "stop_poll" in transitions[-1] or len({r["stop_poll"]["budget_us"] for r in transitions
                                              if "stop_poll" in r}) > 1:
        raise ValueError("unexpected final poll or changing stop poll budget")
    for (index, domain), row in snapshots.items():
        window = transitions[index]
        if not 1 <= domain <= len(window["domains"]):
            raise ValueError("missing activation domain")
        trace = window["domains"][domain-1]
        if (row["accepted_us"] + row["begin_us"] != trace["accepted_us"] or
                row["checked_us"] + row["begin_us"] > trace["drained_received_us"]):
            raise ValueError("activation and opening disagree")


def measure(args, binary, deployment, processes, count, output, expected, side):
    mode = "--stream-inputs" if args.audit_inputs else "--stream"
    if args.audit_schedule:
        mode = "--stream-timeline" if args.audit_timeline else "--stream-schedule"
    if args.audit_publication:
        mode = "--stream-receipts" if args.audit_receipts else "--stream-publication"
    if args.audit_bindings:
        mode = "--stream-openings" if args.audit_openings else "--stream-bindings"
    if args.audit_handoffs:
        mode = "--stream-activity" if args.audit_activity else "--stream-handoffs"
    if args.audit_dispatch:
        mode = "--stream-waits" if args.audit_waits else "--stream-dispatch"
    if args.audit_locks:
        mode = "--stream-locks"
    cmd = ["taskset", "-c", args.cpus, binary, args.dag, deployment, args.mock,
           processes, str(count), mode]
    if args.audit_activation:
        cmd.append("--activation")
        if args.audit_master_queue:
            cmd.append("--master-queue")
        if args.audit_worker_queue:
            cmd.append("--worker-queue")
    start = time.monotonic()
    with output.open("xb") as f:
        p = subprocess.run(cmd, stdout=f, timeout=60)
    raw = output.read_bytes()
    if p.returncode not in (0, 3):
        raise RuntimeError(f"supervision failed (exit {p.returncode}), see {output}")
    return parse(raw, args.audit_inputs, count, expected, p.returncode, round(time.monotonic()-start, 3),
                 schedule=args.audit_schedule, timeline=args.audit_timeline,
                 stages=args.audit_publication, receipts=args.audit_receipts,
                 bindings=args.audit_bindings, openings=args.audit_openings, handoffs=args.audit_handoffs,
                 activity=args.audit_activity, dispatch=args.audit_dispatch, waits=args.audit_waits,
                 locks=args.audit_locks, move=args.move_owner, side=side, activation=args.audit_activation)


def thread_activity(values, begin, end):
    if values == [-1, -1, -1]:
        return None
    cpu, voluntary, involuntary = values
    # The two endpoints are independently truncated to microseconds.
    if (not 0 <= begin <= end or min(values) < 0 or max(values) >= 2**63 or
            cpu >= (end - begin + 1) * 1000):
        raise ValueError("invalid thread activity")
    return dict(cpu_ns=cpu, voluntary=voluntary, involuntary=involuntary)


def parse(raw, audit, count, expected, code, elapsed, pooled=None, schedule=False, timeline=False,
          stages=False, receipts=False, bindings=False, openings=False, handoffs=False, activity=False, dispatch=False,
          waits=False, command_log=None, publications=None, locks=False, move=None, side=None, root_log=None,
          activation=False):
    dispatch = dispatch or waits
    activity = activity or dispatch
    handoffs = handoffs or activity
    openings = openings or handoffs or activation
    transitions = []
    commands, bursts = {}, defaultdict(list)
    bindings = bindings or openings
    snapshots, owners = {}, {}
    misses = defaultdict(dict)
    receipts = receipts or bindings or locks
    stages = stages or receipts
    timeline = timeline or stages
    schedule = schedule or timeline
    traces = {}
    queues = {}
    lock_rows = {} if locks else None
    signals = {}
    unlocks = {}
    dispatch_intervals = {}
    executions = {}
    local, missing_ports = {}, {}
    if root_log is not None and not bindings:
        raise ValueError("root timing requires binding audit")
    limits = {} if root_log is not None else None
    times = {}
    by_node = defaultdict(list)
    ids = {}
    outcomes = {}
    windows = set()
    starts = {}
    last = {}
    remote = Counter(required=0, absent=0, late=0)
    for line in raw.decode().splitlines():
        if line.startswith("@activation "):
            if not activation:
                raise ValueError("unexpected activation row")
            transitions.append(activation_row(line, transitions[-1] if transitions else None))
            continue
        index, key, done, missing, delay, *events = line.split()
        required = None
        if audit or schedule:
            required, absent, late = map(int, events[:3])
            events = events[3:]
            if min(absent, late) < 0 or absent + late > required or (int(delay) >= 0 and absent + late):
                raise ValueError(f"inconsistent remote inputs {line}")
            remote.update(required=required, absent=absent, late=late)
        if (key in ids or done not in ("0", "1") or missing not in ("0", "1") or int(delay) < -1 or
                (done == "1" and (missing == "1" or int(delay) < 0))):
            raise ValueError(f"invalid receipt {line}")
        index = int(index)
        if schedule:
            begin, planned = map(int, events[:2])
            events = events[2:]
            width = 18 if locks else 13 if receipts else 8 if stages else 4 if timeline else 3
            if (begin < 0 or not begin <= planned < 2**63 or starts.setdefault(index, begin) != begin or
                    len(events) < width*required + int(timeline)):
                raise ValueError(f"invalid reservation {line}")
            if timeline:
                finish = int(events.pop(0))
                start = planned + int(delay) if int(delay) >= 0 else -1
                if (not -1 <= finish < 2**63 or (finish >= 0 and finish < planned) or
                        (start >= 0 and finish < start)):
                    raise ValueError(f"invalid finish {line}")
                times[key] = Timeline(start, finish, {}, late)
            if openings:
                if len(events) < 6:
                    raise ValueError(f"short opening trace {line}")
                domain, accepted = map(int, events[:2])
                timer, returned = (None if v == "-" else int(v) for v in events[2:4])
                opened, checked = map(int, events[4:6])
                events = events[6:]
                sample = dict(window=index, domain=domain, begin_us=begin, accepted_us=accepted,
                              timer_us=timer, returned_us=returned, opened_us=opened, checked_us=checked)
                if (domain <= 0 or not -2**63 <= accepted <= opened <= checked < 2**63 or opened < 0 or
                        (timer is None) != (returned is None) or
                        (timer is not None and not (accepted <= timer <= 0 and timer <= returned <= opened)) or
                        (start >= 0 and start-begin < checked) or (finish >= 0 and finish-begin < checked) or
                        snapshots.setdefault((index, domain), sample) != sample):
                    raise ValueError(f"invalid opening trace {line}")
                owners[key] = domain
                if handoffs and (dispatch or planned == begin):
                    if len(events) < 6:
                        raise ValueError(f"short handoff trace {line}")
                    rank, control, decision, sent, signal, returned = map(int, events[:6])
                    events = events[6:]
                    claim = (start if start >= 0 else finish) - begin if finish >= 0 else -1
                    # A worker can claim between inbox unlock and notify_one.
                    # Never require it to wait for the signal or its return.
                    if (rank < 0 or not checked <= decision < 2**63 or
                            (control != -1 and (decision < planned-begin or not checked <= control <= decision)) or
                            (claim < 0 and (sent, signal, returned) != (-1, -1, -1)) or
                            (claim >= 0 and (control < 0 or not decision <= sent <= claim or
                                             not ((signal, returned) == (-2, -2) or
                                                  (planned > begin and (signal, returned) == (-3, -3)) or
                                                  sent <= signal <= returned < 2**63)))):
                        raise ValueError(f"invalid handoff trace {line}")
                    checking = control
                    commands[key] = dict(window=index, domain=domain, rank=rank, checked_us=control, decision_us=decision,
                                         dispatched_us=sent, notifying_us=signal, notified_us=returned,
                                         claimed_us=claim)
                    if events[:1] == ["deferred"]:
                        events.pop(0)
                        commands[key]["deferred_wake"] = True
                    if events[:1] == ["receipt"]:
                        if not (locks and dispatch) or len(events) < 4:
                            raise ValueError("unexpected worker signal")
                        sending, sent_at, floor = map(int, events[1:4])
                        events = events[4:]
                        if not 0 <= floor <= 1000 or (floor and planned == begin):
                            raise ValueError("invalid interior lead")
                        if (sending, sent_at) == (-1, -1):
                            signals[key] = (-1, -1)
                        elif not 0 <= finish <= begin + sending <= begin + sent_at < 2**63:
                            raise ValueError("invalid worker signal")
                        else:
                            signals[key] = (begin + sending, begin + sent_at)
                        commands[key].update(receipt_notifying_us=sending, receipt_notified_us=sent_at,
                                             interior_floor_us=floor)
                        if events[:1] == ["limit"]:
                            if len(events) < 2:
                                raise ValueError("missing start limit")
                            limit = int(events[1])
                            if (not planned-begin < limit < 2**63-begin or
                                    (claim >= 0 and (claim < limit) != (start >= 0))):
                                raise ValueError("invalid exclusive start limit")
                            commands[key]["start_limit_us"] = limit
                            events = events[2:]
                        if events[:1] == ["execution"]:
                            executions[key] = worker_execution(events[1:7], start, finish, begin)
                            commands[key]["execution"] = executions[key]
                            events = events[7:]
                        if events[:1] == ["peer_release"]:
                            if len(events) < 2 or events[2:3] == ["poll"]:
                                raise ValueError("invalid peer grant")
                            release = int(events[1])
                            if not 0 <= sent <= release <= min(signal, claim):
                                raise ValueError("invalid peer mailbox release")
                            commands[key]["peer_releasing_us"] = release
                            events = events[2:]
                        if events[:1] == ["poll"]:
                            commands[key]["receipt_poll"] = receipt_poll(events[1:13], sent, claim)
                            events = events[13:]
                            if events[:1] == ["different_cpu"]:
                                if len(events) < 2:
                                    raise ValueError("missing CPU skip count")
                                different_cpu_poll(commands[key]["receipt_poll"], int(events[1]))
                                events = events[2:]
                            if events[:1] == ["mailbox"]:
                                if len(events) < 2:
                                    raise ValueError("short mailbox release")
                                release = int(events[1])
                                if (not 0 <= sent <= release <= claim or
                                        (signal != -3 and release > signal)):
                                    raise ValueError("invalid mailbox release")
                                commands[key]["mailbox_releasing_us"] = release
                                events = events[2:]
                            lead = 0
                            if events[:1] == ["timer_lead"]:
                                if events[2:3] != ["timer_wait"] or int(events[1]) <= 0:
                                    raise ValueError("invalid receipt timer lead")
                                lead = int(events[1])
                                events = events[2:]
                            if events[:1] == ["timer_wait"]:
                                commands[key]["receipt_timer"] = receipt_timer(
                                    events[1:7], planned-begin, commands[key].get("start_limit_us"),
                                    sent, claim, signal, lead)
                                events = events[7:]
                            if events[:1] == ["post"]:
                                commands[key]["receipt_post"] = receipt_post(
                                    events[1:5], start-begin, finish-begin)
                                events = events[5:]
                        if events[:1] == ["interval"]:
                            dispatch_intervals[key] = dispatcher_interval(events[1:6], sent, begin)
                            commands[key]["dispatch_interval"] = dispatch_intervals[key]
                            events = events[6:]
                            if events[:1] == ["park"]:
                                interval = dispatch_intervals[key]
                                interval["park"] = receipt_park(events[1:7], interval, begin)
                                events = events[7:]
                            if events[:1] == ["unlock"]:
                                raise ValueError("overlapping dispatcher intervals")
                        if events[:1] == ["unlock"]:
                            unlocks[key] = control_unlock(events[1:8], sent, begin)
                            commands[key]["control_unlock"] = unlocks[key]
                            events = events[8:]
                    if signal == -3:
                        commands[key]["timer_wake"] = True
                    if activity:
                        if len(events) < 7:
                            raise ValueError("short dispatcher activity")
                        reading = list(map(int, events[:7]))
                        events = events[7:]
                        checking = reading[0]
                        if (control == -1 and checking != -1) or (control >= 0 and not opened <= checking <= control):
                            raise ValueError("invalid supervision interval")
                        commands[key].update(checking_us=checking,
                                             supervision=thread_activity(reading[1:4], checking, control),
                                             notification=thread_activity(reading[4:7], signal, returned))
                    if waits:
                        if len(events) < 4:
                            raise ValueError("short wait trace")
                        kind, entered, target, resumed = map(int, events[:4])
                        events = events[4:]
                        if kind == 0:
                            if (entered, target, resumed) != (-1, -1, -1):
                                raise ValueError("unexpected wait times")
                            wait = None
                        else:
                            if (kind not in (1, 2, 3) or planned == begin or
                                    not checked <= entered <= target <= planned-begin or
                                    not entered <= resumed <= checking or (kind == 1 and resumed < target)):
                                raise ValueError("invalid wait trace")
                            wait = dict(kind=("timeout", "wake", "poll")[kind-1], begin_us=entered,
                                        until_us=target, returned_us=resumed)
                        if planned != begin:
                            commands[key]["wait"] = wait
                    bursts[index, domain].append((rank, planned-begin, checking, decision, returned, key))
            if bindings:
                if not events:
                    raise ValueError(f"missing local binding count {line}")
                size = int(events.pop(0))
                reported = int(missing)
                if size < 0 or len(events) < 2*size + reported + width*required:
                    raise ValueError(f"short binding audit {line}")
                local[key] = dict(zip(events[:2*size:2], events[1:2*size:2]))
                if len(local[key]) != size:
                    raise ValueError(f"duplicate local port {line}")
                events = events[2*size:]
                if reported:
                    missing_ports[key] = events.pop(0)
            last[index] = max(planned, last.get(index, 0))
            ports = {}
            for i in range(0, width*required, width):
                port, producer, latest = events[i:i+3]
                if port in ports or not 0 <= int(latest) <= planned:
                    raise ValueError(f"invalid binding {line}")
                ports[port] = (producer, int(latest))
                if timeline:
                    publication = int(events[i+3])
                    if not -1 <= publication < 2**63:
                        raise ValueError(f"invalid publication {line}")
                    times[key].publications[port] = publication
                    if stages:
                        traces[key, port] = tuple(map(int, events[i+4:i+8]))
                    if receipts:
                        queues[key, port] = tuple(map(int, events[i+8:i+13]))
                    if locks:
                        lock_rows[key, port] = tuple(map(int, events[i+13:i+18]))
            events = events[width*required:]
            if timeline:
                if (not LIMITS.issuperset(events) or len(events) != len(set(events)) or
                        (start >= 0 and missing == "1") or
                        ("missed_slot" in events and (start >= 0 or missing == "1" or len(events) != 1)) or
                        (start < 0 and finish >= 0 and "missed_slot" not in events)):
                    raise ValueError(f"invalid timing receipt {line}")
            if openings and planned == begin and "missed_slot" in events:
                misses[index, domain][key] = "worker_miss" if finish >= 0 else "dispatcher_miss"
            ids[key] = (planned, ports)
            outcomes[key] = Outcome(index, index > 0 and planned == begin, done == "1",
                                    "missed_slot" in events, missing == "1", absent)
        else:
            ids[key] = required
        windows.add(index)
        if limits is not None:
            limits[key] = tuple(events)
        by_node[key.rsplit("/", 1)[0]].append((int(done), int(missing), int(delay), events))
    if signals and signals.keys() != commands.keys():
        raise ValueError("incomplete worker signals")
    if executions:
        if executions.keys() != {k for k, t in times.items() if t.start >= 0}:
            raise ValueError("incomplete worker executions")
        for (consumer, port), row in lock_rows.items():
            if row[0] >= 0:
                producer = ids[consumer][1][port][0]
                if producer not in executions or executions[producer]["posting_us"] != row[0]:
                    raise ValueError("worker post and publication disagree")
    missed_dispatches = {}
    for burst in bursts.values():
        previous = previous_plan = 0
        ordered = sorted(burst)
        for i, (rank, offset, checking, decision, returned, key) in enumerate(ordered):
            if (rank != i or offset < previous_plan or decision < previous or
                    (checking != -1 and checking < previous)):
                raise ValueError("inconsistent handoff order")
            command = commands[key]
            sent = command["dispatched_us"]
            if command.get("interior_floor_us") and i and offset == previous_plan:
                raise ValueError("repeated interior lead")
            if command.get("deferred_wake"):
                # Two independent signals after two successful decisions.
                # Keep each real signal on its recipient, advancing the
                # serial cursor only once the second decision has occurred.
                if (sent < 0 or i+1 == len(ordered) or "flushed_us" in command or
                        (i and ordered[i-1][4] == -2)):
                    raise ValueError("missing deferred notification partner")
                _, other_offset, check, _, _, other = ordered[i+1]
                partner = commands[other]
                signal = command["notifying_us"]
                if (offset != other_offset or check < sent or partner.get("deferred_wake") or
                        not 0 <= partner["dispatched_us"] <= signal <= returned <= partner["notifying_us"]):
                    raise ValueError("invalid deferred notification order")
                command["deferred_past"] = other
                partner.update(flushing_us=signal, flushed_us=returned)
                returned = -1
            elif returned == -2:
                if (i + 1 == len(ordered) or ordered[i+1][1] != offset or ordered[i+1][4] < 0 or
                        ordered[i+1][2] < sent):
                    raise ValueError("missing shared notification partner")
                commands[key]["shared_with"] = ordered[i+1][-1]
            elif (returned >= 0 and i+1 < len(ordered) and "flushed_us" not in command and
                  (not i or ordered[i-1][4] != -2)):
                # If the second permit is denied the dispatcher flushes the
                # first wake *after* the second decision. Keep the actual
                # signal on its recipient but advance the cursor only then.
                _, other_offset, check, decide, result, other = ordered[i+1]
                signal = commands[key]["notifying_us"]
                if (offset == other_offset and result == -1 and signal >= decide and
                        sent <= check < returned):
                    commands[key]["deferred_past"] = other
                    commands[other].update(flushing_us=signal, flushed_us=returned)
                    returned = -1
            if command_log is not None:
                # A replay can inspect successful interior handoffs without
                # persisting every dispatch in the normal results file.
                command_log.append((key, offset, outcomes[key].missed, commands[key]))
            if offset:
                # Preserve the separate boundary-only series used by the
                # opening audits. Keep later details only for missed slots.
                sample = commands.pop(key)
                if sample.get("wait") and sample["wait"]["begin_us"] < previous:
                    raise ValueError("wait overlaps previous decision")
                if outcomes[key].missed:
                    missed_dispatches[key] = dict(sample, offset_us=offset, previous_us=previous,
                                                  simultaneous=i > 0 and previous_plan == offset)
            previous_plan = offset
            previous = max(decision, sent, returned, command.get("flushed_us", -1))
    contract = {k: (*v, local[k]) for k, v in ids.items()} if bindings else ids
    if move is not None:
        if not openings:
            raise ValueError("owner change requires opening audit")
        owners = owner_contract(owners, move, side)
    if openings:
        contract = {k: (*v, owners[k]) for k, v in contract.items()}
    if windows != set(range(count)) or (expected and contract != expected):
        raise ValueError("changed task set, schedule, bindings, owner or incomplete window sequence")
    if schedule and (starts[0] or any(last[i-1] >= starts[i] for i in range(1, count))):
        raise ValueError("overlapping or shifted window sequence")
    if activation:
        validate_activations(transitions, snapshots, starts, count)
    total = metrics([r for rows in by_node.values() for r in rows])
    if audit or schedule:
        total["remote"] = dict(remote)
    passed = total["tasks"] == total["completed"] and not total["events"]
    if code not in (0, 3) or (code == 0) != passed:
        raise ValueError("exit code does not match receipts")
    fanout = absent_fanout(ids, outcomes) if schedule else None
    timing = producer_timing(ids, outcomes, times) if timeline else None
    phases = publication_stages(ids, times, traces) if stages else None
    queue = receipt_queue(ids, times, traces, queues, publications, lock_rows, signals, unlocks,
                          dispatch_intervals) if receipts else None
    chains = missing_bindings(ids, local, missing_ports, outcomes, times) if bindings else None
    if root_log is not None:
        # Use the root instance, not the missing consumer or immediate
        # predecessor. Preserve all limits, including concurrent violations.
        for root in {link["root"] for link in chains.values()}:
            instant = times[root]
            root_log[root] = dict(planned_us=ids[root][0], start_us=instant.start,
                                  finish_us=instant.finish, limits=list(limits[root]))
            if root in executions:
                root_log[root]["execution"] = executions[root]
    expected.update(contract)
    if pooled is not None:
        for key, rows in by_node.items():
            pooled[key].extend(rows)
    result = dict(exit=code, elapsed_s=elapsed, sha256=sha(raw),
                  total=total, nodes={k: metrics(v) for k, v in sorted(by_node.items())})
    if schedule:
        result["absent_fanout"] = fanout
    if timeline:
        result["producer_timing"] = timing
    if stages:
        result["publication_stages"] = phases
    if receipts:
        result["receipt_queue"] = queue
    if bindings:
        result["missing_bindings"] = chains
    if activation:
        result["transitions"] = transitions
    if openings:
        result["openings"] = [dict(row, misses=misses[k]) for k, row in sorted(snapshots.items())]
    if handoffs:
        result["handoffs"] = commands
    if dispatch:
        result["missed_dispatches"] = missed_dispatches
    return result


def summarize(root, data, *, with_contract=False, on_dispatch=None, on_publication=None, on_roots=None):
    """Recheck the original receipts, merging samples rather than averaging percentiles."""
    expected = {}
    groups = []
    counts = dict(a=data["windows"], b=data.get("windows_b", data["windows"]))
    n = len(data["cpus"])
    order = [(load, label) for load in (0, n//2, n) for label in "abba"]
    if [(r["load"], r["deployment"]) for r in data["runs"]] != order:
        raise ValueError("incomplete ABBA series")
    audit = "remote" in data["runs"][0]["total"]
    schedule = data.get("audit_schedule", False)
    timeline = data.get("audit_timeline", False)
    stages = data.get("audit_publication", False)
    receipts = data.get("audit_receipts", False)
    if on_publication is not None and not receipts:
        raise ValueError("missing receipt queue audit")
    bindings = data.get("audit_bindings", False)
    openings = data.get("audit_openings", False)
    activation = data.get("audit_activation", False)
    if type(activation) is not bool or (activation and not openings):
        raise ValueError("activation audit requires openings")
    worker_queue = data.get("audit_worker_queue", False)
    if type(worker_queue) is not bool or (worker_queue and not activation):
        raise ValueError("worker queue audit requires activation")
    queue = data.get("audit_master_queue", False)
    if type(queue) is not bool or (queue and not activation):
        raise ValueError("Master queue audit requires activation")
    if "move_owner" in data:
        validate_move(data["move_owner"])
        if not openings:
            raise ValueError("owner change requires opening audit")
    handoffs = data.get("audit_handoffs", False)
    activity = data.get("audit_activity", False)
    dispatch = data.get("audit_dispatch", False)
    waits = data.get("audit_waits", False)
    locks = data.get("audit_locks", False)
    if type(locks) is not bool or (locks and not receipts):
        raise ValueError("lock audit requires receipt traces")
    if waits and not dispatch:
        raise ValueError("wait audit requires full dispatch")
    if dispatch and not activity:
        raise ValueError("full dispatch audit requires activity")
    if activity and not handoffs:
        raise ValueError("dispatcher activity requires handoffs")
    if handoffs and not openings:
        raise ValueError("handoff audit requires openings")
    if openings and not bindings:
        raise ValueError("opening audit requires bindings")
    if bindings and not receipts:
        raise ValueError("binding audit requires receipt queue")
    if receipts and not stages:
        raise ValueError("receipt queue requires publication stages")
    if stages and not timeline:
        raise ValueError("publication stages require a timeline")
    if timeline and not (schedule and audit):
        raise ValueError("timeline requires scheduled input audit")
    for load, label in dict.fromkeys(order):
        nodes = defaultdict(list)
        remote = Counter()
        fanout = defaultdict(Counter)
        timing = defaultdict(Counter)
        phases = defaultdict(Counter)
        queues = defaultdict(Counter)
        roots = defaultdict(Counter)
        for i, run in enumerate(data["runs"]):
            if order[i] != (load, label):
                continue
            raw = (root / f"{i:02d}-{load}-{label}.txt").read_bytes()
            if sha(raw) != run["sha256"]:
                raise ValueError("changed receipts")
            log = [] if on_dispatch is not None else None
            samples = {} if on_publication is not None else None
            root_log = {} if on_roots is not None else None
            checked = parse(raw, audit, counts[label], expected, run["exit"], run["elapsed_s"], nodes,
                            schedule=schedule, timeline=timeline, stages=stages, receipts=receipts,
                            bindings=bindings, openings=openings, handoffs=handoffs, activity=activity,
                            dispatch=dispatch, waits=waits, command_log=log, publications=samples, locks=locks,
                            move=data.get("move_owner"), side=label, root_log=root_log, activation=activation)
            if run.get("missed_dispatches") != checked.get("missed_dispatches"):
                raise ValueError("changed missed dispatch trace")
            if run.get("handoffs") != checked.get("handoffs"):
                raise ValueError("changed handoff trace")
            if activation:
                domain = checked["transitions"][0]["domains"][0]
                if worker_queue != ("load" in domain.get("sends", {})):
                    raise ValueError("changed worker queue audit")
                observed = domain.get("receptions", {})
                if queue != ("queue_ns" in observed.get("register", {}).get("wait", {})):
                    raise ValueError("changed Master queue audit")
            if run.get("transitions") != checked.get("transitions"):
                raise ValueError("changed activation trace")
            if run.get("openings") != checked.get("openings"):
                raise ValueError("changed opening trace")
            if bindings:
                if run.get("missing_bindings") != checked["missing_bindings"]:
                    raise ValueError("changed missing bindings")
                for task, link in checked["missing_bindings"].items():
                    node = task.rsplit("/", 1)[0]
                    roots[node][link["root"].rsplit("/", 1)[0]] += 1
            if receipts:
                if run.get("receipt_queue") != checked["receipt_queue"]:
                    raise ValueError("changed receipt queue")
                for key, stats in checked["receipt_queue"].items():
                    queues[key].update(stats)
            if stages:
                if run.get("publication_stages") != checked["publication_stages"]:
                    raise ValueError("changed publication stages")
                for key, stats in checked["publication_stages"].items():
                    phases[key].update(stats)
            if timeline:
                if run.get("producer_timing") != checked["producer_timing"]:
                    raise ValueError("changed producer timing")
                for key, stats in checked["producer_timing"].items():
                    timing[key].update(stats)
            if schedule:
                if "absent_fanout" in run and run["absent_fanout"] != checked["absent_fanout"]:
                    raise ValueError("changed absent fanout")
                for key, stats in checked["absent_fanout"].items():
                    fanout[key].update(stats)
            if audit:
                remote.update(checked["total"]["remote"])
            for key, value in run["total"].items():
                if value != checked["total"][key]:
                    raise ValueError("changed run totals")
            if on_dispatch is not None:
                on_dispatch(i, log)
            if on_publication is not None:
                on_publication(i, samples)
            if on_roots is not None:
                on_roots(i, root_log)
        total = metrics([r for rows in nodes.values() for r in rows])
        if audit:
            total["remote"] = dict(remote)
        group = dict(load=load, deployment=label, total=total,
                     nodes={k: metrics(v) for k, v in sorted(nodes.items())})
        if schedule:
            group["absent_fanout"] = {k: dict(v) for k, v in sorted(fanout.items())}
        if timeline:
            group["producer_timing"] = {k: dict(v) for k, v in sorted(timing.items())}
        if stages:
            group["publication_stages"] = {k: dict(v) for k, v in sorted(phases.items())}
        if receipts:
            group["receipt_queue"] = {k: dict(v) for k, v in sorted(queues.items())}
        if bindings:
            group["missing_roots"] = {k: dict(v) for k, v in sorted(roots.items())}
        groups.append(group)
    # The replay verified the same task reservations, bindings and owners in every run.
    return (groups, expected) if with_contract else groups


# Each optional competitor belongs to this benchmark and has a hard lifetime.
BUSY = """
import os, sys, time
os.sched_setaffinity(0, {int(sys.argv[1])})
end = time.monotonic() + 300
print("ready", flush=True)
while time.monotonic() < end and os.getppid() == int(sys.argv[2]):
    pass
"""


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for name in ("binary", "dag", "a", "b", "mock", "processes", "output"):
        p.add_argument(name, type=Path)
    p.add_argument("--windows", type=int, default=20)
    p.add_argument("--windows-b", type=int, help="compare another horizon over the same task instances")
    p.add_argument("--audit-inputs", action="store_true", help="audit exact cross-process bindings after drain")
    p.add_argument("--audit-schedule", action="store_true",
                   help="also require equal planned starts, remote versions and publication limits")
    p.add_argument("--audit-timeline", action="store_true",
                   help="include schedule checks and resolve absent and late ports by producer stage")
    p.add_argument("--audit-publication", action="store_true",
                   help="include timeline checks and split late publications at control and receipt stages")
    p.add_argument("--audit-receipts", action="store_true",
                   help="include publication stages and trace receipt enqueue, signal and collection")
    p.add_argument("--audit-bindings", action="store_true",
                   help="include receipt queue, local bindings and first missing port at freeze")
    p.add_argument("--audit-worker-queue", action="store_true",
                   help="include activation and dispatcher thread run queue counters around Register, Load, setup, Ready, notification and Activate")
    p.add_argument("--audit-master-queue", action="store_true",
                   help="include activation and Linux run queue deltas during blocking Master polls")
    p.add_argument("--audit-activation", action="store_true",
                   help="include openings and one Master and worker handshake trace per window")
    p.add_argument("--audit-openings", action="store_true",
                   help="include bindings and dispatcher opening times per process and window")
    p.add_argument("--audit-handoffs", action="store_true",
                   help="include opening times, dispatch order, mailbox handoff and signal return")
    p.add_argument("--audit-activity", action="store_true",
                   help="include handoffs with dispatcher thread CPU and context switch deltas")
    p.add_argument("--audit-locks", action="store_true",
                   help="include waits, worker post and dispatcher relock times and switch counters")
    p.add_argument("--audit-waits", action="store_true",
                   help="include the last dispatcher wait preceding each later decision")
    p.add_argument("--audit-dispatch", action="store_true",
                   help="include activity for all releases and retain later missed-slot traces")
    p.add_argument("--binary-b", type=Path, help="optional second build for B")
    p.add_argument("--processes-b", type=Path, help="optional second process layout for B")
    p.add_argument("--move-owner", nargs=3, metavar=("NODE", "DOMAIN_A", "DOMAIN_B"),
                   help="require one node to change domain, preserving every reservation and binding")
    p.add_argument("--cpus", required=True, help="comma-separated logical CPU numbers")
    args = p.parse_args()
    if args.move_owner:
        if not args.processes_b:
            p.error("--move-owner requires --processes-b")
        name, a, b = args.move_owner
        try:
            args.move_owner = dict(node=name, a=int(a), b=int(b))
            validate_move(args.move_owner)
        except ValueError as error:
            p.error(str(error))
        args.audit_openings = True
    args.audit_activation = args.audit_activation or args.audit_master_queue or args.audit_worker_queue
    args.audit_waits = args.audit_waits or args.audit_locks
    args.audit_dispatch = args.audit_dispatch or args.audit_waits
    args.audit_activity = args.audit_activity or args.audit_dispatch
    args.audit_handoffs = args.audit_handoffs or args.audit_activity
    args.audit_openings = args.audit_openings or args.audit_handoffs or args.audit_activation
    args.audit_bindings = args.audit_bindings or args.audit_openings
    args.audit_receipts = args.audit_receipts or args.audit_bindings
    args.audit_publication = args.audit_publication or args.audit_receipts
    args.audit_timeline = args.audit_timeline or args.audit_publication
    args.audit_schedule = args.audit_schedule or args.audit_timeline
    counts = dict(a=args.windows, b=args.windows if args.windows_b is None else args.windows_b)
    cpus = [int(i) for i in args.cpus.split(",")]
    if (not 2 <= len(cpus) <= 8 or len(set(cpus)) != len(cpus) or
            not set(cpus) <= os.sched_getaffinity(0) or
            any(not 1 <= count <= 200 for count in counts.values())):
        p.error("expected 2..8 distinct available CPUs and 1..200 windows")
    args.output.mkdir()
    paths = dict(a_binary=args.binary, b_binary=args.binary_b or args.binary,
                 dag=args.dag, a=args.a, b=args.b, mock=args.mock, a_processes=args.processes,
                 b_processes=args.processes_b or args.processes)
    hashes = {k: sha(path.read_bytes()) for k, path in paths.items()}
    runs = []
    expected = {}
    for load in (0, len(cpus)//2, len(cpus)):
        children = []
        try:
            for cpu in cpus[:load]:
                child = subprocess.Popen([sys.executable, "-c", BUSY, str(cpu), str(os.getpid())],
                                         stdout=subprocess.PIPE, text=True)
                children.append(child)
                if child.stdout.readline() != "ready\n":
                    raise RuntimeError("competitor did not start")
            for label in "abba":
                file = args.output / f"{len(runs):02d}-{load}-{label}.txt"
                run = measure(args, paths[label+"_binary"], paths[label],
                              paths[label+"_processes"], counts[label], file, expected, label)
                if any(child.poll() is not None for child in children):
                    raise RuntimeError("competitor exited early")
                runs.append(dict(load=load, deployment=label, **run))
                print(file.name, run["total"], flush=True)
        finally:
            for child in children:
                child.terminate()
                child.wait(timeout=5)
                child.stdout.close()
    if any(hashes[k] != sha(path.read_bytes()) for k, path in paths.items()):
        raise ValueError("benchmark input changed")
    data = dict(cpus=cpus, windows=args.windows, windows_b=counts["b"], inputs=hashes, runs=runs)
    data["audit_schedule"] = args.audit_schedule
    if args.move_owner:
        data["move_owner"] = args.move_owner
    if args.audit_timeline:
        data["audit_timeline"] = True
    if args.audit_publication:
        data["audit_publication"] = True
    if args.audit_receipts:
        data["audit_receipts"] = True
    if args.audit_bindings:
        data["audit_bindings"] = True
    if args.audit_activation:
        data["audit_activation"] = True
    if args.audit_master_queue:
        data["audit_master_queue"] = True
    if args.audit_worker_queue:
        data["audit_worker_queue"] = True
    if args.audit_openings:
        data["audit_openings"] = True
    if args.audit_handoffs:
        data["audit_handoffs"] = True
    if args.audit_activity:
        data["audit_activity"] = True
    if args.audit_dispatch:
        data["audit_dispatch"] = True
    if args.audit_waits:
        data["audit_waits"] = True
    if args.audit_locks:
        data["audit_locks"] = True
    data["groups"] = summarize(args.output, data)
    (args.output / "results.json").write_text(json.dumps(data, indent=2) + "\n")
    return 3 if any(run["exit"] for run in runs) else 0


if __name__ == "__main__":
    sys.exit(main())
