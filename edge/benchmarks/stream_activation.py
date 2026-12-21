"""Locate threshold crossings before activation of a rolling window's first node release."""
import argparse
from bisect import bisect_left
from collections import Counter, defaultdict
import json
from pathlib import Path

from stream_pressure import summarize


def send_path(prior, current):
    """Signed receiver-relative endpoints, plus independent worker activity."""
    def interval(sample, receiver=None, received=None):
        first, last = sample["begin_cpu"], sample["end_cpu"]
        value = dict(elapsed_us=sample["end_us"]-sample["begin_us"], activity=sample["activity"],
                     begin_cpu=first, end_cpu=last)
        if "queue_ns" in sample:
            value["queue_ns"] = sample["queue_ns"]
        if receiver is not None:
            value.update(master_cpu=receiver, end_after_receive_us=sample["end_us"]-received)
        return value

    sends = current["sends"]
    stop, close = sends["previous_stop"], sends["previous_close"]
    extra = {}
    if "load" in sends:
        reg = sends["registration"]
        cpus = reg["begin_cpu"], reg["end_cpu"], sends["register_cpu"]
        # These observations may be on different threads and can overlap.
        # Equal endpoint readings cannot exclude migration in the middle.
        extra = dict(load=interval(sends["load"]),
                     same_cpu=None if min(cpus)<0 else len(set(cpus))==1,
                     return_after_load_start_us=current["preparation"]["register_sent_us"]-current["load_sending_us"])
    if "setup" in sends:
        extra.update(setup=interval(sends["setup"]), ready=interval(sends["ready"]))
    return dict(register=interval(sends["registration"], sends["register_cpu"], current["register_received_us"]),
                stopped=interval(stop, prior["sends"]["stopped_cpu"], prior["stopped_received_us"]),
                before_close_us=close["begin_us"]-stop["end_us"], close=interval(close),
                after_close_us=current["preparation"]["previous_served_us"]-close["end_us"], **extra)


def master_path(window):
    """Keep one wait per successful poll and independent message intervals.

    Register's observed sender return and entry to supervision may overlap
    this poll. Clip the diagnostic split, not the measured thread activity.
    """
    batches = {}
    for domain in window["domains"]:
        for kind, point in domain["receptions"].items():
            wait = point["wait"]
            accepted = domain[kind+"_received_us"]
            start = domain["ready_sent_us"]
            if kind == "register":
                start = min(accepted, max(window["supervising_us"], domain["preparation"]["register_sent_us"]))
            polling = max(start, wait["begin_us"])
            returned = max(start, wait["end_us"])
            receiving = max(start, point["receiving_us"])
            spans = dict(before_poll=polling-start, poll=returned-polling,
                         dispatch=receiving-returned, receive=accepted-receiving)
            batch = batches.setdefault(point["batch"], dict(batch=point["batch"], wait=wait,
                                                            nonblocking=point["nonblocking"], messages=[]))
            batch["messages"].append(dict(domain=domain["domain"], kind=kind, start_us=start,
                                          accepted_us=accepted, intervals_us=spans, work=point["work"]))
    return [batches[key] for key in sorted(batches)]


def master_timeline(window, batches, limit):
    """Partition Master wall time once from supervision through the Ready barrier.

    Gaps include sending Load, unsuccessful polls and preemption. The
    queue counter and Register overlap describe portions of a poll and
    must never be added to the elapsed time.
    """
    previous = window["supervising_us"]
    total = dict(between=0, blocking=0, nonblocking=0, handling=0)
    crossing = None
    expected = {(d["domain"], kind) for d in window["domains"] for kind in ("register", "ready")}
    for batch in batches:
        for m in batch["messages"]:
            key = m["domain"], m["kind"]
            if key not in expected:
                raise ValueError("unexpected Master message")
            expected.remove(key)
        wait = batch["wait"]
        end = max(m["accepted_us"] for m in batch["messages"])
        mode = "nonblocking" if batch["nonblocking"] else "blocking"
        for key, at in (("between", wait["begin_us"]), (mode, wait["end_us"]), ("handling", end)):
            if at < previous:
                raise ValueError("overlapping Master intervals")
            total[key] += at-previous
            if previous < limit <= at:
                crossing = dict(batch=batch["batch"], stage=key)
            previous = at
    if expected or previous != max(d["ready_received_us"] for d in window["domains"]):
        raise ValueError("incomplete Master timeline")
    return dict(intervals_us=total, crossing=crossing)


def worker_path(window, domain):
    """Disjoint wall intervals through Ready. Clip overlaps, keep full send time separately."""
    if type(domain) is not int or not 1 <= domain <= len(window["domains"]):
        raise ValueError("unknown worker domain")
    d = window["domains"][domain-1]
    p = d.get("preparation")
    if not p or p["previous_served_us"] is None:
        raise ValueError("missing successor preparation")
    # Register may already be queued when the Master begins supervising.
    # A preempted sender can return long after the peer received the packet.
    master = max(d["registered_us"], window["supervising_us"])
    sent = max(master, min(p["register_sent_us"], d["register_received_us"]))
    phases = [
        ("preparing", window["preparing_us"]),
        ("order", p["sending_us"]),
        ("wait_entry", max(p["waiting_us"], p["sending_us"])),
        ("prepare", d["prepare_received_us"]),
        ("plan", p["planned_us"]),
        ("register_setup", d["registered_us"]),
        ("master_entry", master),
        ("register_send", sent),
        ("register_receive", d["register_received_us"]),
        ("load_setup", d["load_sending_us"]),
        ("load_entry", max(d["load_sending_us"], p["load_waiting_us"])),
        ("load_receive", d["load_received_us"]),
        ("ready_setup", d["ready_sent_us"]),
        ("ready_receive", d["ready_received_us"]),
    ]
    intervals = {key: at-start for (_, start), (key, at) in zip(phases, phases[1:])}
    return dict(domain=domain, intervals_us=intervals, activity=p["activity"],
                retirement_us=p["waiting_us"]-p["previous_served_us"],
                wait_lead_us=p["sending_us"]-p["waiting_us"],
                register_return_us=p["register_sent_us"]-d["registered_us"])


def ready_path(domain, limit):
    """Follow one dispatcher from Load to Activate, independent of Master receipt."""
    p, sends = domain["preparation"], domain["sends"]
    setup, ready = sends["setup"], sends["ready"]
    start = domain["load_received_us"]
    phases = (("load_sample", sends["load"]["end_us"]),
              ("before_setup", setup["begin_us"]),
              ("before_import", p["importing_us"]),
              ("import", p["imported_us"]),
              ("before_submit", p["submitting_us"]),
              ("submit", p["submitted_us"]),
              ("after_submit", setup["end_us"]),
              ("before_ready", ready["begin_us"]),
              ("send_sample", domain["ready_sent_us"]),
              ("send", p["ready_returned_us"]),
              ("after_send", ready["end_us"]),
              ("before_wait", p["activate_waiting_us"]),
              ("activate_wait", domain["activate_received_us"]))
    spans = {}
    crossing = "before_load_return" if start >= limit else None
    for name, end in phases:
        if end < start:
            raise ValueError("inverted Ready work interval")
        spans[name] = end-start
        if not crossing and end >= limit:
            crossing = name
        start = end
    return dict(intervals_us=spans, crossing=crossing,
                return_after_receive_us=p["ready_returned_us"]-domain["ready_received_us"])


def activation_wait_path(domain, limit):
    """Split the local wait at the Master send, retaining the original signed order."""
    a, p = domain["activation"], domain["preparation"]
    notice, wait = a["notification"], a["wait"]
    sending, waiting = domain["activate_sending_us"], p["activate_waiting_us"]
    start = domain["sends"]["ready"]["end_us"]
    phases = (("before_notify", notice["begin_us"]),
              ("notify", notice["end_us"]),
              ("before_wait", wait["begin_us"]),
              ("wait_sample", waiting),
              ("waiting_for_master", max(sending, waiting)),
              ("receiving", a["returned_us"]),
              ("after_receive", wait["end_us"]),
              ("before_check", domain["activate_received_us"]),
              ("check_and_relock", domain["accepted_us"]))
    crossing = "through_ready" if start >= limit else None
    spans = {}
    for name, end in phases:
        if end < start:
            raise ValueError("inverted Activate wait interval")
        spans[name] = end-start
        if crossing is None and end >= limit:
            crossing = name
        start = end
    return dict(intervals_us=spans, crossing=crossing, wait_after_send_us=waiting-sending,
                notification_queue_ns=notice["queue_ns"], wait_queue_ns=wait["queue_ns"],
                staged=a["staged"], unused=a["unused"])


def peer_progress(domain, limit):
    """Compare independent dispatcher and Master observations at the same limit.

    The Master can already be sending Load while the worker is still
    inside Register. Never clip the sender to the receiver here.
    """
    prep = domain["preparation"]
    local = (("prepare", domain["prepare_received_us"]),
             ("register_setup", domain["registered_us"]),
             ("register_send", prep["register_sent_us"]),
             ("load_setup", prep["load_waiting_us"]),
             ("load_wait", domain["load_received_us"]),
             ("ready_setup", domain["ready_sent_us"]),
             ("ready_delivery", domain["ready_received_us"]))
    master = (("registration", domain["register_received_us"]),
              ("load_setup", domain["load_sending_us"]),
              ("ready", domain["ready_received_us"]))

    def at_limit(points):
        if points[-1][1] < limit or any(b < a for (_, a), (_, b) in zip(points, points[1:])):
            raise ValueError("invalid peer timeline or completed Ready")
        return next(stage for stage, at in points if at >= limit)

    worker = at_limit(local)
    row = dict(worker=worker, master=at_limit(master),
               register_return_margin_us=limit-prep["register_sent_us"],
               load_start_margin_us=limit-domain["load_sending_us"],
               load_receive_margin_us=limit-domain["load_received_us"])
    if "setup" in domain["sends"]:
        row["ready_work"] = ready_path(domain, limit)
    if worker in ("register_send", "load_wait"):
        op = domain["sends"]["registration" if worker == "register_send" else "load"]
        if not op["begin_us"] <= limit <= op["end_us"]:
            raise ValueError("crossing outside dispatcher sample")
        row.update(queue_ns=op["queue_ns"], begin_cpu=op["begin_cpu"], end_cpu=op["end_cpu"])
    return row


def readiness_crossings(window, limit, batches):
    """Keep every domain still outstanding at the limit, including tied receivers."""
    def locate(start, intervals):
        for key, elapsed in intervals.items():
            start += elapsed
            if start >= limit:
                return key
        raise ValueError("missing Ready crossing")

    if window["supervising_us"] >= limit:
        raise ValueError("supervision began too late for a Ready crossing")
    result = []
    for d in window["domains"]:
        if d["ready_received_us"] < limit:
            continue
        domain = d["domain"]
        path = worker_path(window, domain)
        stage = locate(window["preparing_us"], path["intervals_us"])
        row = dict(domain=domain, stage=stage)
        if "load" in d.get("sends", {}):
            row["peer"] = peer_progress(d, limit)
        if stage in ("register_receive", "ready_receive"):
            kind = stage.split("_")[0]
            batch, msg = next((b, m) for b in batches for m in b["messages"]
                              if m["domain"] == domain and m["kind"] == kind)
            row.update(batch=batch["batch"], master_stage=locate(msg["start_us"], msg["intervals_us"]))
        result.append(row)
    if not result:
        raise ValueError("all domains ready before limit")
    return result


def trace(previous, current, domain, limit):
    """Master's serial observations and a separate, overlapping worker handshake."""
    target = current["domains"][domain-1]
    last = max(current["domains"], key=lambda d: d["ready_received_us"])
    phases = [
        ("drained", max(d["drained_received_us"] for d in previous["domains"])),
        ("stopped", max(d["stopped_received_us"] for d in previous["domains"])),
        ("supervised", previous["supervised_us"]),
        ("retiring", previous["retiring_us"]),
        ("retired", current["previous_retired_us"]),
        ("preparing", current["preparing_us"]),
        ("prepare_sent", current["prepare_sent_us"]),
        ("plan_taken", current["plan_taken_us"]),
        ("supervising", current["supervising_us"]),
        ("ready", last["ready_received_us"]),
        ("sending", target["activate_sending_us"]),
        ("received", target["activate_received_us"]),
        ("accepted", target["accepted_us"]),
    ]
    crossing = next((key for key, at in phases if at >= limit), None)
    intervals = {key: at-start for (_, start), (key, at) in zip(phases, phases[1:])}
    # Ready timestamps can tie at microsecond precision. Do not attribute
    # a unique blocking domain or interval to a tie.
    latest = [d for d in current["domains"] if d["ready_received_us"] == last["ready_received_us"]]
    handshake = None
    if len(latest) == 1:
        start = current["preparing_us"]
        handshake = {}
        for key in ("prepare_received", "registered", "register_received", "load_sending",
                    "load_received", "ready_sent", "ready_received"):
            handshake[key] = last[key+"_us"] - start
            start = last[key+"_us"]
    return dict(crossing=crossing, intervals_us=intervals, last_ready_us=handshake,
                ready_domains=[d["domain"] for d in latest], margin_us=limit-target["accepted_us"])


def samples(runs, contract, node, threshold, consumer=None, worker=None):
    if type(threshold) is not int or threshold <= 0:
        raise ValueError("expected positive threshold")
    tasks = sorted((plan[0], task, plan[-1]) for task, plan in contract.items()
                   if task.rsplit("/", 1)[0] == node)
    if not tasks:
        raise ValueError("unknown node")
    starts = [t[0] for t in tasks]
    result = []
    for i, run in enumerate(runs):
        windows = run["transitions"]
        affected = Counter(link["root"] for task, link in run["missing_bindings"].items()
                           if task.rsplit("/", 1)[0] == consumer)
        for j in range(1, len(windows)):
            slot = bisect_left(starts, windows[j]["begin_us"])
            if slot == len(tasks):
                break
            planned, task, owner = tasks[slot]
            if j+1 < len(windows) and planned >= windows[j+1]["begin_us"]:
                continue
            domain = owner[0 if run["deployment"] == "a" else 1] if isinstance(owner, tuple) else owner
            row = trace(windows[j-1], windows[j], domain, planned+threshold)
            target = windows[j]["domains"][domain-1]
            if "activation" in target:
                row["activate_wait"] = activation_wait_path(target, planned+threshold)
            if "receptions" in windows[j]["domains"][0]:
                row["master"] = master_path(windows[j])
                row["supervision"] = master_timeline(windows[j], row["master"], planned+threshold)
                if row["crossing"] == "ready":
                    row["outstanding"] = readiness_crossings(windows[j], planned+threshold, row["master"])
                if "register_poll" in windows[j]:
                    row["register_poll"] = windows[j]["register_poll"]
                if "ready_poll" in windows[j]:
                    row["ready_poll"] = windows[j]["ready_poll"]
            if worker is not None:
                path = worker_path(windows[j], worker)
                prior = windows[j-1]
                stopped = prior["domains"][worker-1]["stopped_received_us"]
                served = windows[j]["domains"][worker-1]["preparation"]["previous_served_us"]
                row["worker"] = dict(path, served_after_stopped_us=served-stopped,
                                     previous_stop_poll=prior.get("stop_poll"))
                current = windows[j]["domains"][worker-1]
                if "sends" in current:
                    row["worker"]["operations"] = send_path(prior["domains"][worker-1], current)
                    if "setup" in current["sends"]:
                        row["worker"]["ready_work"] = ready_path(current, planned+threshold)
                    if "activation" in current:
                        row["worker"]["activate_wait"] = activation_wait_path(current, planned+threshold)
            if consumer is not None:
                row["consumers"] = affected[task]
            result.append(dict(run=i, window=j, task=task, domain=domain, **row))
    return result


def dispatch_path(opening, offset, missed, command, threshold):
    """Locate the first crossing from acceptance to claim on the window clock."""
    if (opening["window"], opening["domain"]) != (command["window"], command["domain"]):
        raise ValueError("unrelated activation and dispatch")
    # Only the last wait before this command is sampled. A condition
    # variable return already includes taking the scheduler lock again.
    points = [("activation", opening["accepted_us"]), ("opened", opening["opened_us"])]
    wait = command.get("wait")
    if wait:
        points.extend([("wait_entry", wait["begin_us"]), ("wait_return", wait["returned_us"])])
    for key in ("checking", "checked", "decision", "dispatched", "claimed"):
        at = command[key+"_us"]
        if at >= 0:
            points.append((key, at))
    limit = offset + threshold
    margins = {key: limit-at for key, at in points}
    spans = {key: end-start for (_, start), (key, end) in zip(points, points[1:])}
    if min(spans.values()) < 0:
        raise ValueError("unordered activation and dispatch")
    crossing = next((key for key, slack in margins.items() if slack <= 0), None)
    return dict(rank=command["rank"], missed=missed, limit_us=limit,
                start_limit_us=command.get("start_limit_us"), margin_us=margins,
                intervals_us=spans, crossing=crossing, wait=wait)


def worker_stats(runs, rows, slow_us):
    """Count each dispatcher once per selected successor, regardless of fan-out."""
    if type(slow_us) is not int or slow_us <= 0:
        raise ValueError("expected a positive worker threshold")
    groups = defaultdict(list)
    seen = set()
    for row in rows:
        i, j = row["run"], row["window"]
        if (type(i) is not int or not 0 <= i < len(runs) or type(j) is not int or
                not 1 <= j < len(runs[i]["transitions"]) or (i, j) in seen):
            raise ValueError("unexpected or repeated successor")
        seen.add((i, j))
        run = runs[i]
        for d in run["transitions"][j]["domains"]:
            groups[run["deployment"], run["load"], d["domain"]].append(d)

    def stage(points, kind):
        waits = []
        slow = Counter(count=0)
        reg = kind == "registration"
        for d in points:
            p = d["preparation"]
            sends = d["sends"]
            op = d["activation"][kind] if kind in ("notification", "wait") else sends[kind]
            if reg:
                elapsed = p["register_sent_us"]-d["registered_us"]
            elif kind == "load":
                elapsed = d["load_received_us"]-p["load_waiting_us"]
            elif kind in ("setup", "notification"):
                elapsed = op["end_us"]-op["begin_us"]
            elif kind == "wait":
                elapsed = d["activation"]["returned_us"]-p["activate_waiting_us"]
            else:
                elapsed = p["ready_returned_us"]-d["ready_sent_us"]
            waits.append(elapsed)
            if elapsed < slow_us:
                continue
            slow["count"] += 1
            if op["queue_ns"] is None:
                slow["queue_unknown"] += 1
            elif op["queue_ns"] >= slow_us*1000:
                slow["queue_at_least_threshold"] += 1
            cpus = op["begin_cpu"], op["end_cpu"]
            if min(cpus) < 0:
                slow["cpu_unknown"] += 1
            elif cpus[0] != cpus[1]:
                slow["cpu_changed"] += 1
            if kind == "ready" and p["ready_returned_us"] > d["ready_received_us"]:
                slow["returned_after_receive"] += 1
            if reg:
                if min(*cpus, sends["register_cpu"]) < 0:
                    slow["placement_unknown"] += 1
                elif cpus[0] == cpus[1] == sends["register_cpu"]:
                    slow["same_cpu"] += 1
                if p["register_sent_us"] > d["load_sending_us"]:
                    slow["returned_after_load_start"] += 1
        waits.sort()
        return dict(p99_us=waits[(99*len(waits)-1)//100], max_us=waits[-1], slow=dict(slow))

    output = []
    for (side, load, domain), points in sorted(groups.items()):
        group = dict(deployment=side, load=load, domain=domain, windows=len(points),
                     register=stage(points, "registration"), load_wait=stage(points, "load"))
        measured = sum("setup" in d["sends"] for d in points)
        if measured:
            if measured != len(points):
                raise ValueError("mixed Ready work sampling")
            group.update(setup=stage(points, "setup"), ready=stage(points, "ready"))
        audited = sum("activation" in d for d in points)
        if audited:
            if audited != len(points):
                raise ValueError("mixed Activate wait sampling")
            group.update(notification=stage(points, "notification"), activate_wait=stage(points, "wait"),
                         staged=sum(d["activation"]["staged"] for d in points),
                         unused=sum(d["activation"]["unused"] for d in points),
                         wait_after_send=sum(d["preparation"]["activate_waiting_us"] > d["activate_sending_us"]
                                             for d in points))
        output.append(group)
    return output


def verify(directory, data, node, threshold, consumer=None, worker=None, slow_worker_us=None):
    if not data.get("audit_activation"):
        raise ValueError("missing activation audit")
    handoffs = {}

    def observe(index, log):
        handoffs[index] = {task: (offset, missed, command) for task, offset, missed, command in log
                           if task.rsplit("/", 1)[0] == node}

    groups, contract = summarize(directory, data, with_contract=True,
                                 on_dispatch=observe if data.get("audit_waits") else None)
    if groups != data["groups"]:
        raise ValueError("changed aggregate")
    if consumer is not None and not all(consumer in g["nodes"] for g in groups):
        raise ValueError("unknown consumer")
    if worker is not None:
        for run in data["runs"]:
            first = run["transitions"][0]["domains"]
            if type(worker) is not int or not 1 <= worker <= len(first) or "preparation" not in first[worker-1]:
                raise ValueError("missing worker domain or extended preparation audit")
    rows = samples(data["runs"], contract, node, threshold, consumer, worker)
    if data.get("audit_waits"):
        openings = {(i, x["window"], x["domain"]): x for i, run in enumerate(data["runs"])
                    for x in run["openings"]}
        for row in rows:
            i, j, task = row["run"], row["window"], row["task"]
            offset, missed, command = handoffs[i][task]
            opening = openings[i, j, row["domain"]]
            path = dispatch_path(opening, offset, missed, command, threshold)
            if path["margin_us"]["activation"] != row["margin_us"]:
                raise ValueError("activation and dispatch margins disagree")
            row["dispatch"] = path
    result = dict(node=node, threshold_us=threshold, consumer=consumer, inputs=data["inputs"], samples=rows)
    if slow_worker_us is not None:
        if not data.get("audit_worker_queue"):
            raise ValueError("worker statistics require dispatcher queue measurements")
        result.update(slow_worker_us=slow_worker_us, worker_groups=worker_stats(data["runs"], rows, slow_worker_us))
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("node")
    parser.add_argument("threshold_us", type=int)
    parser.add_argument("--consumer")
    parser.add_argument("--worker", type=int, help="also report this domain’s preparation path (1-based)")
    parser.add_argument("--slow-worker-us", type=int,
                        help="summarize dispatcher operations through Activate by deployment, load and domain")
    args = parser.parse_args()
    batch = json.loads((args.directory / "results.json").read_bytes())
    print(json.dumps(verify(args.directory, batch, args.node, args.threshold_us, args.consumer, args.worker,
                            args.slow_worker_us)))
