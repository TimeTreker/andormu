"""Exercise a pre-armed CPU stream on a specified filesystem. Host Mock only."""
import argparse
from contextlib import contextmanager
from collections import Counter
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys


DEPTHS = ("paired", "paired-even", "paired-five", "paired-six")
WINDOWS = {"hot": 1, "follow": 3, **dict(zip(DEPTHS, range(3, 7)))}


# Same order as timing_names in graph.hpp. Separate from terminal outcomes.
LIMITS = ("missed_slot", "budget", "deadline", "cutoff", "visibility", "age", "skew", "end_to_end")
PROMOTION = ("loss_notice_us", "release_gap_us", "lock_us", "identity_us", "sync_us", "load_us")


def parse(line, code, limit):
    """Check the old and new Master clocks against the same boundary."""
    row = line.split()
    if row == ["no_cut"] and code == 3:
        return dict(result="no_cut", passed=False)
    if (len(row) not in (15, 16) or row[0] != "cut" or row[7] != "hot" or
            (row[12], code, len(row)) not in (("rejected", 3, 16), ("resumed", 0, 15))):
        raise ValueError(f"unexpected takeover result ({code}) {line!r}")
    available, collect, save, file, directory, reap = map(int, row[1:7])
    ready, verify, restore, intent = map(int, row[8:12])
    slack = int(row[13])
    if (min(collect, save, file, directory, reap) < 0 or file + directory > save or
            available - collect - save - reap != slack or min(verify, restore, intent) < -1 or
            (verify < 0 and restore >= 0) or (restore < 0 and intent >= 0)):
        raise ValueError(f"inconsistent checkpoint or takeover stages {line!r}")
    result = dict(result=row[12], collecting_slack_us=available, collect_us=collect, save_us=save,
                  file_sync_us=file, directory_sync_us=directory, reap_us=reap, ready_slack_us=ready,
                  release_slack_us=slack, verify_us=verify, restore_us=restore, intent_us=intent)
    if code == 3:
        calls, remaining = map(int, row[14:])
        if calls not in (0, 1) or (verify >= 0 and not calls):
            raise ValueError(f"invalid reconciliation count {line!r}")
        return dict(result, passed=False, reconciliations=calls, remaining_us=remaining)
    delay = int(row[14])
    if (min(delay, verify, restore, intent) < 0 or ready < slack or
            slack <= verify + restore + intent):
        raise ValueError(f"invalid successful takeover {line!r}")
    return dict(result, passed=delay <= limit, first_start_us=delay)


def validate_events(result, headers, events):
    """Join failed-cut events to the final receipt on the same logical clock."""
    if not headers and not events:
        return  # Older probes only supplied aggregate counts.
    if len(headers) != 1 or result.get("cut_failure") != "timing" or "by_limit" not in result:
        raise ValueError("unexpected failed-window timing trace")
    version, begin = map(int, headers[0])
    if version != result["failed_version"]:
        raise ValueError("wrong failed-window origin")
    details = []
    for fields in events:
        task, constraint, *times = fields
        planned, started, finished, limit, observed = map(int, times)
        if min(started, finished) < -1:
            raise ValueError("invalid missing timestamp")
        details.append(dict(task=task, constraint=constraint, planned_us=planned,
                            started_us=None if started < 0 else started,
                            finished_us=None if finished < 0 else finished,
                            limit_us=limit, observed_us=observed))
    result.update(failed_begin_us=begin, timing_details=details)
    check_events(result)


def check_events(result):
    """Validate normalized receipts both at capture and on offline review."""
    if "timing_details" not in result and "failed_begin_us" not in result:
        return
    begin, details = result.get("failed_begin_us"), result.get("timing_details")
    totals = result.get("by_limit")
    if (result["result"] != "no_cut" or result.get("cut_failure") != "timing" or
            type(begin) is not int or begin < 0 or "failed_version" not in result or
            (result["failed_version"] == 1) != (begin == 0) or
            not isinstance(details, list) or len(details) != result.get("timing_events") or
            not isinstance(totals, dict) or set(totals) != set(LIMITS) or
            "first_missed_offset_us" not in result):
        raise ValueError("invalid failed-window trace")
    receipts, seen = {}, set()
    fields = {"task", "constraint", "planned_us", "started_us", "finished_us", "limit_us", "observed_us"}
    for event in details:
        if not isinstance(event, dict) or not fields.issubset(event):
            raise ValueError("incomplete timing receipt")
        task, constraint = event["task"], event["constraint"]
        planned, limit, observed = (event[k + "_us"] for k in ("planned", "limit", "observed"))
        started, finished = event["started_us"], event["finished_us"]
        receipt = planned, started, finished
        if (not isinstance(task, str) or not task or constraint not in LIMITS or
                any(type(v) is not int for v in (planned, limit, observed)) or
                any(v is not None and (type(v) is not int or v < 0) for v in (started, finished)) or
                (task, constraint) in seen or receipts.setdefault(task, receipt) != receipt or planned < begin or
                min(limit, observed) < 0 or observed < limit or
                (observed == limit and constraint not in ("missed_slot", "cutoff")) or
                (started is not None) != (constraint in ("budget", "deadline", "end_to_end")) or
                (started is not None and (finished is None or not planned <= started <= observed <= finished)) or
                (constraint == "missed_slot" and finished is not None and observed > finished)):
            raise ValueError("inconsistent failed-window receipt")
        seen.add((task, constraint))
    misses = [e["planned_us"] - begin for e in details if e["constraint"] == "missed_slot"]
    counts = Counter(e["constraint"] for e in details)
    if (counts["missed_slot"] != result.get("missed_slots") or
            any(type(totals[k]) is not int or counts[k] != totals[k] for k in LIMITS) or
            min(misses, default=None) != result["first_missed_offset_us"]):
        raise ValueError("failed-window event totals disagree")


def sync_activity(cpu_ns, voluntary, involuntary):
    if (cpu_ns, voluntary, involuntary) == (-1, -1, -1):
        return None
    return dict(cpu_ns=cpu_ns, voluntary=voluntary, involuntary=involuntary)


def check_activity(activity, elapsed_us):
    if activity is None:
        return
    if (not isinstance(activity, dict) or set(activity) != {"cpu_ns", "voluntary", "involuntary"} or
            any(type(v) is not int or v < 0 for v in activity.values()) or
            activity["cpu_ns"] >= (elapsed_us+1)*1000):
        raise ValueError("inconsistent sync thread activity")


INTENT_OFFSETS = ("file_begin_us", "file_end_us", "closing_us", "renaming_us", "renamed_us",
                  "directory_begin_us", "directory_end_us")


def check_standby_intent(result, gap):
    """The standby's new marker starts after restore, never at primary commit."""
    if "standby_intent" not in result:
        return
    marker = result["standby_intent"]
    rewrite = isinstance(marker, dict) and marker.get("mode") == "rewrite_4k"
    offsets = INTENT_OFFSETS[:3] if rewrite else INTENT_OFFSETS
    if (not isinstance(marker, dict) or set(marker) != {*offsets, "mode" if rewrite else "directory_activity"} or
            any(type(marker[k]) is not int for k in offsets) or
            any(type(result.get(k)) is not int for k in
                ("verify_us", "restore_us", "release_slack_us", "intent_us"))):
        raise ValueError("invalid standby intent offsets")
    a, b, close = (marker[k] for k in INTENT_OFFSETS[:3])
    if (not 0 <= close <= result["intent_us"] or
            min(result["verify_us"], result["restore_us"]) < 0 or
            gap + result["verify_us"] + result["restore_us"] >= result["release_slack_us"]):
        raise ValueError("inconsistent standby intent interval")
    if rewrite:
        if not 0 <= a <= b <= close:
            raise ValueError("inconsistent standby rewrite barrier")
        return
    rename, renamed, start, end = (marker[k] for k in INTENT_OFFSETS[3:])
    if (not ((a == b == -1) or 0 <= a <= b <= close) or
            not close <= rename <= renamed <= start <= end <= result["intent_us"]):
        raise ValueError("inconsistent standby intent interval")
    check_activity(marker["directory_activity"], end - start)


def check_standby_reject(result, gap):
    if "standby_reject" not in result:
        return
    detail = result["standby_reject"]
    if (result["result"] != "rejected" or "standby_intent" not in result or
            not isinstance(detail, dict) or result.get("reconciliations") != 1):
        raise ValueError("unexpected standby rejection")
    if detail.get("phase") == "activation":
        domain = detail.get("domain")
        if (set(detail) != {"phase", "domain"} or type(domain) is not int or
                not 1 <= domain <= 16 or ("worker_exits" in result and domain > len(result["worker_exits"]))):
            raise ValueError("invalid expired grant")
    else:
        fields = ("first_observed_us", "events", "incomplete")
        if (detail.get("phase") != "timing" or set(detail) != {"phase", *fields} or
                any(type(detail[k]) is not int for k in fields) or
                detail["first_observed_us"] < -1 or min(detail["events"], detail["incomplete"]) < 0 or
                not (detail["events"] or detail["incomplete"]) or
                result["release_slack_us"] <= gap + result["verify_us"] + result["restore_us"] + result["intent_us"]):
            raise ValueError("invalid rejected standby window")


GRANT_FIELDS = ("after_intent_us", "guard_to_check_us", "first_check_slack_us")
PROMOTION_DETAILS = ("promotion_activity", "presync", "presync_split", "presync_pair", "presync_job",
                     "load_image", "standby_intent", "standby_reject", "standby_grant", "standby_checks", "standby_restore")


def check_standby_grant(result, gap):
    if "standby_grant" not in result:
        if "standby_checks" in result:
            raise ValueError("domain checks without first grant")
        return
    grant = result["standby_grant"]
    if ("standby_intent" not in result or not isinstance(grant, dict) or set(grant) != set(GRANT_FIELDS)
            or any(type(grant[k]) is not int for k in GRANT_FIELDS)):
        raise ValueError("invalid standby grant")
    after, guard, slack = (grant[k] for k in GRANT_FIELDS)
    available = result["release_slack_us"] - gap - result["verify_us"] - result["restore_us"]
    if min(after, guard) < 0 or available - result["intent_us"] - after - guard != slack:
        raise ValueError("inconsistent standby grant slack")
    # Stream domains are numbered in send order. A grant at the boundary
    # already timed out. Later failures cannot retroactively expire domain 1.
    rejection = result.get("standby_reject", {})
    expired = rejection.get("phase") == "activation" and rejection["domain"] == 1
    if (slack <= 0) != expired:
        raise ValueError("first grant and standby outcome disagree")
    if "standby_checks" in result:
        checks = result["standby_checks"]
        if not isinstance(checks, dict) or set(checks) != {"domains", "slack_us"}:
            raise ValueError("invalid standby checks")
        count, values = checks["domains"], checks["slack_us"]
        failed = rejection.get("domain") if rejection.get("phase") == "activation" else None
        if (type(count) is not int or not 1 <= count <= 16 or
                ("worker_exits" in result and count != len(result["worker_exits"])) or
                not isinstance(values, list) or not 1 <= len(values) <= count or
                len(values) != (failed or count) or any(type(t) is not int for t in values) or
                values[0] != slack or any(a < b or a <= 0 for a, b in zip(values, values[1:])) or
                (values[-1] <= 0) != bool(failed)):
            raise ValueError("inconsistent domain activation checks")


def check_standby_restore(result):
    if "standby_restore" not in result:
        return
    stamps = result["standby_restore"]
    if (not isinstance(stamps, dict) or set(stamps) != {"sent_us", "acked_us"} or
            any(not isinstance(v, list) for v in stamps.values()) or
            any(type(result.get(k)) is not int for k in ("verify_us", "restore_us"))):
        raise ValueError("invalid standby restore fields")
    sends, acks = stamps["sent_us"], stamps["acked_us"]
    offsets = sends + acks
    if (not 1 <= len(sends) == len(acks) <= 16 or
            ("worker_exits" in result and len(sends) != len(result["worker_exits"])) or
            ("standby_checks" in result and len(sends) != result["standby_checks"]["domains"]) or
            any(type(x) is not int for x in offsets) or offsets != sorted(offsets) or
            offsets[0] < 0 or offsets[-1] > result["restore_us"] or result["verify_us"] < 0):
        raise ValueError("inconsistent standby restore offsets")


PAIR_FIELDS = ("image_begin_us", "image_end_us", "directory_begin_us", "directory_end_us")


def check_promotion(result, mode):
    """The loss notification is inside master exit, the release gap precedes verification."""
    if "promotion" not in result:
        if any(k in result for k in PROMOTION_DETAILS):
            raise ValueError("sync evidence without promotion")
        return  # Earlier probes and failures before the standby reached the guard.
    p = result["promotion"]
    if (result["result"] == "no_cut" or not isinstance(p, dict) or
            set(p) != set(PROMOTION) or any(type(v) is not int or v < -1 for v in p.values())):
        raise ValueError("invalid promotion trace")
    check_activity(result.get("promotion_activity"), p["sync_us"])
    notice, gap, *parts = (p[k] for k in PROMOTION)
    # Only a direct, explicitly traced job can finish after wait4. All
    # stamps are relative to durable commit, including the final join.
    end = result["observer_us"] + (result["master_exit_us"] if mode == "hot" else notice)
    if "presync_job" in result:
        job = result["presync_job"]
        if (mode != "hot" or "presync" not in result or "presync_split" not in result or
                not isinstance(job, dict) or set(job) != {"queued_us", "joined_us"} or
                any(type(v) is not int for v in job.values()) or not 0 <= job["queued_us"] <= end or
                not result["reap_us"] <= job["joined_us"] <= result["reap_us"] + gap):
            raise ValueError("invalid presync job")
        end = job["joined_us"]
    if "presync" in result:
        early = result["presync"]
        if ((mode != "hot" and not mode.startswith("paired")) or not isinstance(early, dict) or
                set(early) != {"begin_us", "end_us", "reused"} or
                type(early["begin_us"]) is not int or type(early["end_us"]) is not int or
                type(early["reused"]) is not bool or
                not 0 <= early["begin_us"] <= early["end_us"] <= end or
                ("presync_job" in result and early["begin_us"] < job["queued_us"]) or
                (early["reused"] and (p["sync_us"] != 0 or result.get("promotion_activity") is not None))):
            raise ValueError("invalid standby directory presync")
    if "presync_split" in result:
        split = result["presync_split"]
        if ("presync" not in result or not isinstance(split, dict) or
                set(split) != {"image_end_us", "directory_begin_us"} or
                any(type(t) is not int for t in split.values())):
            raise ValueError("invalid presync split")
        image, directory = split["image_end_us"], split["directory_begin_us"]
        if (not early["begin_us"] <= directory <= early["end_us"] or
                (directory != early["begin_us"] if image == -1 else
                 not early["begin_us"] <= image <= directory)):
            raise ValueError("inconsistent presync split")
    if "presync_pair" in result:
        pair = result["presync_pair"]
        if ("presync" not in result or "presync_split" in result or not isinstance(pair, dict) or
                set(pair) != set(PAIR_FIELDS) or any(type(t) is not int for t in pair.values())):
            raise ValueError("invalid paired presync")
        a, b, c, d = (pair[k] for k in PAIR_FIELDS)
        # Either barrier may start or finish first. Overlap is not guaranteed.
        if a > b or c > d or min(a, c) != early["begin_us"] or max(b, d) != early["end_us"]:
            raise ValueError("inconsistent paired presync")
    if "load_image" in result:
        image = result["load_image"]
        if (not isinstance(image, dict) or set(image) != {"begin_us", "end_us"} or
                any(type(t) is not int for t in image.values()) or
                not 0 <= image["begin_us"] <= image["end_us"] <= p["load_us"]):
            raise ValueError("inconsistent leased image sync")
    if ((mode == "hot") != (notice == -1) or notice > result["master_exit_us"] or gap < 0 or
            any(a == -1 and b != -1 for a, b in zip(parts, parts[1:])) or
            (parts[0] >= 0 and gap >= result["release_slack_us"])):
        raise ValueError("invalid promotion sequence")
    verify = result["verify_us"]
    if verify >= 0 and (min(parts) < 0 or sum(parts) > verify):
        raise ValueError("inconsistent promotion duration")
    check_standby_intent(result, gap)
    check_standby_reject(result, gap)
    check_standby_grant(result, gap)
    check_standby_restore(result)
    if result["result"] == "resumed" and (
            result["release_slack_us"] <= gap + verify + result["restore_us"] + result["intent_us"]):
        raise ValueError("activation expired during promotion")


EXIT_FIELDS = ("cpu_us", "voluntary", "involuntary", "minor_faults", "major_faults",
               "input_blocks", "output_blocks", "max_rss_kib")


FOOTPRINT = ("elapsed_us", "threads", "virtual_kib", "rss_kib", "pte_kib", "regions", "descriptors")


def check_footprint(result, required=False):
    expected = result["result"] != "no_cut"
    if "master_footprint" not in result:
        if required and expected:
            raise ValueError("missing Master footprint")
        return
    row = result["master_footprint"]
    if (not expected or not isinstance(row, dict) or set(row) != set(FOOTPRINT)
            or any(type(v) is not int or v < int(k != "elapsed_us") for k, v in row.items())
            or row["virtual_kib"] < row["rss_kib"] or type(result.get("observer_us")) is not int
            or row["elapsed_us"] > result["observer_us"]):
        raise ValueError("inconsistent Master footprint")


# Offsets count backwards from the same target checkpoint commit. Worker
# observations and the Master's acceptance of Stopped are independent.
STOP_FIELDS = ("domain", "stop_send", "stop_receive", "stopped_send", "stopped_return",
               "duplicate_closed", "stopped_accept", "checkpoint_request")


def check_worker_exits(result, audit_stops=None):
    present = "worker_stops" in result
    if audit_stops is not None and present != (audit_stops and result["result"] != "no_cut"):
        raise ValueError("worker Stop sampling mismatch")
    if present and "worker_exits" not in result:
        raise ValueError("worker Stop without exit inventory")
    if "worker_exits" not in result:
        return
    rows = result["worker_exits"]
    end = result.get("worker_reap_us")
    if (result["result"] == "no_cut" or type(end) is not int or not isinstance(rows, list)
            or not 1 <= len(rows) <= 16):
        raise ValueError("invalid worker exit inventory")
    seen = set()
    previous = 0
    for i, row in enumerate(rows, 1):
        if (not isinstance(row, dict) or set(row) != {"order", "count", "domain", "after_master_us", "code"}
                or any(type(n) is not int for n in row.values()) or row["count"] != len(rows)
                or row["order"] != i or not 1 <= row["domain"] <= len(rows) or row["domain"] in seen
                or not previous <= row["after_master_us"] <= end or not -64 <= row["code"] <= 255):
            raise ValueError("inconsistent worker exit trace")
        seen.add(row["domain"])
        previous = row["after_master_us"]
    if not present:
        return
    stops = result["worker_stops"]
    if (not isinstance(stops, list) or len(stops) != len(rows) or
            any(type(result.get(k)) is not int or result[k] < 0 for k in ("collect_us", "save_us"))):
        raise ValueError("invalid worker Stop inventory")
    collecting = result["collect_us"] + result["save_us"]
    for i, record in enumerate(stops, 1):
        if (not isinstance(record, dict) or set(record) != set(STOP_FIELDS) or
                any(type(v) is not int or not 0 <= v < 2**63 for v in record.values())):
            raise ValueError("invalid worker Stop fields")
        domain, sent, received, reply, returned, closed, accepted, request = (record[k] for k in STOP_FIELDS)
        if (domain != i or not sent >= received >= reply >= returned >= closed >= request or
                not reply >= accepted >= collecting >= request >= result["save_us"]):
            raise ValueError("inconsistent worker Stop trace")


def check_master_wait(result, required=None, parent_required=None):
    present = "master_wait" in result
    parent = "parent_wait" in result
    if (parent and not present) or (parent_required is not None and parent != (parent_required and present)):
        raise ValueError("parent wait sampling mismatch")
    if required is not None and present != (required and result["result"] != "no_cut"):
        raise ValueError("Master wait sampling mismatch")
    if not present:
        return
    wait = result["master_wait"]
    elapsed = result.get("master_exit_us")
    if (result["result"] == "no_cut" or type(elapsed) is not int or not isinstance(wait, dict)
            or set(wait) != {"begin_us", "observed_us"} or any(type(v) is not int for v in wait.values())):
        raise ValueError("invalid Master wait trace")
    begin, observed = wait["begin_us"], wait["observed_us"]
    # A hot standby can start waiting well before the final commit.
    notice = result.get("promotion", {}).get("loss_notice_us", -1)
    before_wait = (result["presync_job"]["queued_us"] if "presync_job" in result
                   else result.get("presync", {}).get("end_us"))
    if (not -(2**63) < begin <= observed or not 0 <= observed <= elapsed < 2**63
            or (notice >= 0 and begin < notice)
            or (before_wait is not None and before_wait > result["observer_us"] + begin)):
        raise ValueError("inconsistent Master wait ordering")
    if parent:
        sample = result["parent_wait"]
        if (not isinstance(sample, dict) or set(sample) != {"entered_us", "sampled_us", "queue_ns", "activity"}
                or type(sample["entered_us"]) is not int or type(sample["sampled_us"]) is not int
                or not begin <= sample["entered_us"] <= observed <= sample["sampled_us"] <= elapsed):
            raise ValueError("invalid parent wait interval")
        duration = sample["sampled_us"] - begin
        queue = sample["queue_ns"]
        if queue is not None and (type(queue) is not int or not 0 <= queue < (duration+1)*1000):
            raise ValueError("invalid parent run-queue counter")
        check_activity(sample["activity"], duration)


def check_exit_usage(result):
    if "exit_usage" not in result:
        return  # Older probes did not collect exit accounting.
    pair = result["exit_usage"]
    if (result["result"] == "no_cut" or not isinstance(pair, dict) or set(pair) != {"before", "after"} or
            any(not isinstance(s, dict) or set(s) != set(EXIT_FIELDS) or
                any(type(n) is not int or n < 0 for n in s.values()) for s in pair.values()) or
            any(pair["after"][k] < pair["before"][k] for k in EXIT_FIELDS)):
        raise ValueError("invalid Master exit accounting")


def validate_trace(result, stderr, mode):
    """Tie the primary's last collection and exit stages to the Ready trace."""
    exits = []
    windows = []
    failures = []
    predecessors = []
    promotions = []
    headers, events_by_task = [], []
    for line in stderr.splitlines():
        fields = line.split()
        if fields and fields[0] == "cut_timing":
            headers.append(fields[1:])
        if fields and fields[0] == "cut_event":
            events_by_task.append(fields[1:])
        if fields and fields[0] == "master_footprint":
            if "master_footprint" in result or len(fields) != 1 + len(FOOTPRINT):
                raise ValueError("invalid Master footprint")
            result["master_footprint"] = dict(zip(FOOTPRINT, map(int, fields[1:])))
        if fields and fields[0] == "exit_usage":
            n = len(EXIT_FIELDS)
            if "exit_usage" in result or len(fields) != 1 + 2*n:
                raise ValueError("invalid exit accounting fields")
            result["exit_usage"] = {key: dict(zip(EXIT_FIELDS, map(int, fields[pos:pos+n])))
                                    for key, pos in (("before", 1), ("after", n+1))}
            check_exit_usage(result)
        if fields and fields[0] == "master_wait_us":
            if "master_wait" in result or len(fields) != 3:
                raise ValueError("invalid Master wait fields")
            begin, observed = map(int, fields[1:])
            result["master_wait"] = dict(begin_us=begin, observed_us=observed)
        if fields and fields[0] == "parent_wait":
            if "parent_wait" in result or len(fields) != 7:
                raise ValueError("invalid parent wait fields")
            entered, sampled, queue, *activity = map(int, fields[1:])
            result["parent_wait"] = dict(entered_us=entered, sampled_us=sampled,
                                         queue_ns=None if queue == -1 else queue,
                                         activity=sync_activity(*activity))
        if fields and fields[0] == "worker_stop_us":
            if len(fields) != len(STOP_FIELDS)+1:
                raise ValueError("incomplete worker Stop trace")
            result.setdefault("worker_stops", []).append(dict(zip(STOP_FIELDS, map(int, fields[1:]))))
        if fields and fields[0] == "worker_exit":
            order, count, domain, at, code = map(int, fields[1:])
            result.setdefault("worker_exits", []).append(dict(order=order, count=count, domain=domain,
                                                             after_master_us=at, code=code))
        if fields and fields[0] == "reap_us":
            exits.append(tuple(map(int, fields[1:])))
        if fields and fields[0] == "presync_us":
            if "presync" in result or len(fields) != 4 or fields[3] not in ("0", "1"):
                raise ValueError("invalid presync fields")
            result["presync"] = dict(begin_us=int(fields[1]), end_us=int(fields[2]),
                                     reused=fields[3] == "1")
        if fields and fields[0] == "presync_job_us":
            if "presync_job" in result or len(fields) != 3:
                raise ValueError("invalid presync job fields")
            result["presync_job"] = dict(queued_us=int(fields[1]), joined_us=int(fields[2]))
        if fields and fields[0] == "presync_split_us":
            if "presync_split" in result or len(fields) != 3:
                raise ValueError("invalid presync split fields")
            result["presync_split"] = dict(image_end_us=int(fields[1]), directory_begin_us=int(fields[2]))
        if fields and fields[0] == "presync_pair_us":
            if "presync_pair" in result or len(fields) != len(PAIR_FIELDS)+1:
                raise ValueError("invalid paired presync fields")
            result["presync_pair"] = dict(zip(PAIR_FIELDS, map(int, fields[1:])))
        if fields and fields[0] == "load_image_us":
            if "load_image" in result or len(fields) != 3:
                raise ValueError("invalid leased image fields")
            result["load_image"] = dict(begin_us=int(fields[1]), end_us=int(fields[2]))
        if fields and fields[0] == "promotion_thread":
            if "promotion_activity" in result or len(fields) != 4:
                raise ValueError("invalid promotion activity fields")
            result["promotion_activity"] = sync_activity(*map(int, fields[1:]))
        if fields and fields[0] == "promotion_us":
            promotions.append(tuple(map(int, fields[1:])))
        if fields and fields[0] == "standby_restore_us":
            if "standby_restore" in result or len(fields) < 4:
                raise ValueError("invalid standby restore readings")
            count, *offsets = map(int, fields[1:])
            if not 1 <= count <= 16 or len(offsets) != 2 * count:
                raise ValueError("invalid standby restore count")
            result["standby_restore"] = dict(sent_us=offsets[:count], acked_us=offsets[count:])
        if fields and fields[0] == "standby_checks_us":
            if "standby_checks" in result or len(fields) < 3:
                raise ValueError("invalid standby domain readings")
            result["standby_checks"] = dict(domains=int(fields[1]), slack_us=list(map(int, fields[2:])))
        if fields and fields[0] == "standby_grant_us":
            if "standby_grant" in result or len(fields) != len(GRANT_FIELDS) + 1:
                raise ValueError("invalid standby grant fields")
            result["standby_grant"] = dict(zip(GRANT_FIELDS, map(int, fields[1:])))
        if fields and fields[0] == "standby_reject":
            if "standby_reject" in result:
                raise ValueError("duplicate standby rejection")
            if len(fields) == 3 and fields[1] == "activation":
                result["standby_reject"] = dict(phase="activation", domain=int(fields[2]))
            elif len(fields) == 5 and fields[1] == "timing":
                result["standby_reject"] = dict(phase="timing", first_observed_us=int(fields[2]),
                                                 events=int(fields[3]), incomplete=int(fields[4]))
            else:
                raise ValueError("invalid standby rejection")
        if fields and fields[0] == "standby_rewrite_us":
            if "standby_intent" in result or len(fields) != 4:
                raise ValueError("invalid standby rewrite fields")
            result["standby_intent"] = dict(zip(INTENT_OFFSETS[:3], map(int, fields[1:])), mode="rewrite_4k")
        if fields and fields[0] == "standby_intent_us":
            if "standby_intent" in result or len(fields) != len(INTENT_OFFSETS) + 4:
                raise ValueError("invalid standby intent fields")
            result["standby_intent"] = dict(zip(INTENT_OFFSETS, map(int, fields[1:-3])),
                                             directory_activity=sync_activity(*map(int, fields[-3:])))
        if fields and fields[0] == "coverage_us":
            windows.append(tuple(map(int, fields[1:])))
        if fields and fields[0] == "cut_failure":
            failures.append(fields[1:])
        if fields and fields[0] == "prior_cut_us":
            predecessors.append(tuple(map(int, fields[1:])))
    if any(k in result for k in PROMOTION_DETAILS) and not promotions:
        raise ValueError("sync evidence without promotion")
    if result["result"] == "no_cut":
        if ("worker_exits" in result or "worker_stops" in result or "master_wait" in result
                or "master_footprint" in result or "parent_wait" in result
                or exits or windows or promotions or len(failures) > 1
                or len(predecessors) > len(failures)):
            raise ValueError("uncommitted attempt has a final cut trace")
        if failures:
            version, reason, grant, incomplete, events, missed, first, *detail = failures[0]
            version, grant, incomplete, events, missed, first = map(
                int, (version, grant, incomplete, events, missed, first))
            last = WINDOWS[mode]
            if (not 1 <= version <= last or reason not in
                    ("timing", "coverage", "staging", "collection", "save") or
                    (reason == "coverage" and not mode.startswith("paired")) or
                    min(incomplete, events, missed) < 0 or missed > incomplete or
                    (first < 0 if missed else first != -1) or
                    (reason == "timing") != bool(incomplete or events)):
                raise ValueError("inconsistent cut failure")
            if version > 1 and not predecessors:
                raise ValueError("missing predecessor cut")
            # Original seven-field records have no breakdown. Never infer
            # zero counts from a historical record or accept a partial tail.
            if detail:
                missing, *counts = map(int, detail)
                if (len(counts) != len(LIMITS) or missing < 0 or missing + missed > incomplete
                        or min(counts) < 0 or sum(counts) != events or counts[0] != missed):
                    raise ValueError("inconsistent rejected-window counts")
                result.update(missing_inputs=missing, by_limit=dict(zip(LIMITS, counts)))
            result.update(failed_version=version, cut_failure=reason, grant_slack_us=grant,
                          incomplete=incomplete, timing_events=events, missed_slots=missed,
                          first_missed_offset_us=first if missed else None)
            if predecessors:
                prior, available, collect, save, file, directory, slack = predecessors[0]
                if (prior < 1 or prior != version - 1 or min(collect, save, file, directory) < 0 or
                        file + directory > save or available - collect - save != slack or slack < grant):
                    raise ValueError("inconsistent predecessor cut")
                result.update(prior_version=prior, prior_collecting_slack_us=available,
                              prior_collect_us=collect, prior_save_us=save, prior_file_sync_us=file,
                              prior_directory_sync_us=directory, prior_durable_slack_us=slack,
                              durable_to_guard_us=slack - grant)
        validate_events(result, headers, events_by_task)
        return
    if failures or predecessors or headers or events_by_task:
        raise ValueError("committed attempt has a failed cut")
    if (len(exits) != 1 or len(exits[0]) != 3 or min(exits[0]) < 0 or
            sum(exits[0]) != result["reap_us"]):
        raise ValueError("missing or inconsistent exit stages")
    result["observer_us"], result["master_exit_us"], result["worker_reap_us"] = exits[0]
    check_worker_exits(result)
    check_footprint(result)
    if promotions:
        if len(promotions) != 1 or len(promotions[0]) != len(PROMOTION):
            raise ValueError("invalid promotion fields")
        result["promotion"] = dict(zip(PROMOTION, promotions[0]))
        check_promotion(result, mode)
    check_master_wait(result)
    expected = WINDOWS[mode] if mode.startswith("paired") else 0
    if len(windows) != expected:
        raise ValueError("incomplete standby coverage")
    if expected:
        for i, (version, lead, overlap) in enumerate(windows, 1):
            if i != version or lead < 0 or overlap < 0 or (i == 1 and overlap != 0):
                raise ValueError("standby gap or changed version")
        if windows[-1][1] != result["ready_slack_us"] - result["collecting_slack_us"]:
            raise ValueError("last standby belongs to a different boundary")
        result["ready_to_collect_us"] = [r[1] for r in windows]
        result["overlap_us"] = [r[2] for r in windows[1:]]


INTENT_WAKES = ("locked", "unlocked", "polling")


HINT_FIELDS = ("budget_us", "to_queue_us", "entered_us", "parked_us")


def check_intent_hint(h, save=None):
    hint = h.get("intent_hint")
    if (not isinstance(hint, dict) or set(hint) != set(HINT_FIELDS) or
            any(type(v) is not int or v >= 2**63 for v in hint.values()) or
            h.get("intent_wake") not in INTENT_WAKES or
            any(type(h.get(k)) is not int for k in ("intent_begin_us", "queue_to_intent_us",
                "prior_observer_us", "prior_durable_slack_us", "prior_collect_us", "prior_save_us"))):
        raise ValueError("invalid planner hint")
    budget, queued, entered, parked = (hint[k] for k in HINT_FIELDS)
    polling = h["intent_wake"] == "polling"
    if budget == 0:
        if polling or (queued, entered, parked) != (-1, -1, -1):
            raise ValueError("unexpected planner hint")
        return
    # A hint inside the prior cut is legal only in the measured gap
    # between the body and seal barriers of that same validated page.
    issued = h["intent_begin_us"] - h["queue_to_intent_us"] - queued
    if -h["prior_collect_us"] - h["prior_save_us"] < issued < 0:
        offset = issued + h["prior_save_us"]
        if not save or "seal" not in save or not save["file_end_us"] <= offset <= save["seal"]["begin_us"]:
            raise ValueError("planner hint outside the seal interval")
    if (not 1 <= budget <= 1000 or queued < 0 or issued > h["prior_observer_us"] or
            issued + budget > h["prior_durable_slack_us"] or
            not -1 <= entered <= queued or
            (parked != -1 and (entered < 0 or not max(entered, budget) <= parked <= queued)) or
            polling != (entered >= 0 and parked == -1)):
        raise ValueError("inconsistent planner hint")


RETIRING_FIELDS = ("version", "to_exit_us", "budget_us", "age_us", "entered_us", "parked_us")


def check_retiring_hint(row, mode, saves):
    if "retiring_hint" not in row:
        return  # Older probes do not sample the final hint.
    hint = row["retiring_hint"]
    if (row.get("result") not in ("rejected", "resumed") or
            not isinstance(hint, dict) or set(hint) != set(RETIRING_FIELDS) or
            any(type(v) is not int or v >= 2**63 for v in hint.values()) or
            any(type(row.get(k)) is not int for k in
                ("observer_us", "collecting_slack_us", "collect_us", "save_us"))):
        raise ValueError("invalid retiring planner hint")
    version, gap, budget, age, entered, parked = (hint[k] for k in RETIRING_FIELDS)
    if version != WINDOWS[mode] or not 0 <= gap <= row["observer_us"]:
        raise ValueError("wrong planner sample boundary")
    if budget == 0:
        if (age, entered, parked) != (-1, -1, -1):
            raise ValueError("unexpected retiring planner activity")
        return
    # Relative to the final durable cut. A late return to the mutex is
    # possible after the poll deadline, even if parking is not yet recorded.
    issued = row["observer_us"] - gap - age
    cost = row["collect_us"] + row["save_us"]
    if (not 1 <= budget <= 1000 or age < 0 or issued + budget > row["collecting_slack_us"] - cost or
            not -1 <= entered <= age or
            (parked != -1 and (entered < 0 or not max(entered, budget) <= parked <= age))):
        raise ValueError("inconsistent retiring planner hint")
    if -cost < issued < 0:
        offset = issued + row["save_us"]
        if (not saves or "seal" not in saves[-1] or
                not saves[-1]["file_end_us"] <= offset <= saves[-1]["seal"]["begin_us"]):
            raise ValueError("retiring hint outside the seal interval")


def validate_handoffs(result, stderr, mode):
    """Check every rolling primary grant against its preceding durable cut."""
    rows = [line.split()[1:] for line in stderr.splitlines() if line.split()[:1] == ["handoff_us"]]
    cuts = [line.split()[1:] for line in stderr.splitlines() if line.split()[:1] == ["primary_cut_us"]]
    work = [line.split()[1:] for line in stderr.splitlines() if line.split()[:1] == ["intent_work_us"]]
    wakes = [line.split()[1:] for line in stderr.splitlines() if line.split()[:1] == ["intent_wake"]]
    hints = [line.split()[1:] for line in stderr.splitlines() if line.split()[:1] == ["intent_hint_us"]]
    if hints and len(hints) != len(wakes):
        raise ValueError("incomplete planner hints")
    if wakes and len(wakes) != len(work):
        raise ValueError("incomplete planner wake trace")
    last = WINDOWS[mode]
    if result["result"] == "no_cut":
        # A failure before drain might not have any completed observations.
        last = result.get("failed_version", 1)
    if len(rows) != last - 1:
        raise ValueError("incomplete primary handoff trace")
    if cuts and len(cuts) != len(rows):
        raise ValueError("incomplete primary checkpoint trace")
    if work and len(work) != len(cuts):
        raise ValueError("incomplete intent work trace")
    timings = []
    for i, row in enumerate(rows, 2):
        version, slack, start, durable, ready, guard, grant = map(int, row)
        if (version != i or min(start, ready) < 0 or durable < start or
                max(ready, durable) > guard or slack - guard != grant):
            raise ValueError("inconsistent primary handoff")
        if i == last and result["result"] == "no_cut" and (
                slack != result["prior_durable_slack_us"] or grant != result["grant_slack_us"]):
            raise ValueError("handoff and failure belong to different boundaries")
        timings.append(dict(version=version, prior_durable_slack_us=slack, intent_begin_us=start,
                            intent_us=durable-start, ready_us=ready, guard_us=guard,
                            grant_slack_us=grant, intent_after_ready_us=max(0, durable-ready)))
        if cuts:
            prior, available, collect, save, file, directory, observer = map(int, cuts[i-2])
            if (prior != i-1 or min(collect, save, file, directory, observer) < 0 or
                    file + directory > save or available - collect - save != slack or
                    observer > min(start, ready)):
                raise ValueError("inconsistent primary checkpoint")
            stages = dict(prior_collecting_slack_us=available, prior_collect_us=collect,
                          prior_save_us=save, prior_file_sync_us=file, prior_directory_sync_us=directory)
            if i == last and result["result"] == "no_cut" and any(
                    result[key] != value for key, value in stages.items()):
                raise ValueError("checkpoint and failure records disagree")
            timings[-1].update(stages, prior_observer_us=observer, observer_to_intent_us=start-observer)
            if work:
                if wakes:
                    position, path = map(int, wakes[i-2])
                    if position != i or not 0 <= path < len(INTENT_WAKES):
                        raise ValueError("invalid planner wake")
                    timings[-1]["intent_wake"] = INTENT_WAKES[path]
                current, preparing, sent, queued, marker_file, marker_dir = map(int, work[i-2])
                if (current != i or not observer <= preparing <= sent <= queued <= min(start, ready)
                        or min(marker_file, marker_dir) < 0 or marker_file + marker_dir > durable-start):
                    raise ValueError("inconsistent intent work")
                timings[-1].update(observer_to_prepare_us=preparing-observer, prepare_us=sent-preparing,
                                   sent_to_queue_us=queued-sent, queue_to_intent_us=start-queued,
                                   intent_file_sync_us=marker_file, intent_directory_sync_us=marker_dir)
                if hints:
                    position, *values = map(int, hints[i-2])
                    if position != i or len(values) != len(HINT_FIELDS):
                        raise ValueError("invalid planner hint version or size")
                    # check_storage joins hints to the validated barrier trace.
                    timings[-1]["intent_hint"] = dict(zip(HINT_FIELDS, values))
    result["handoffs"] = timings
    for line in stderr.splitlines():
        if line.split()[:1] == ["retiring_hint_us"]:
            values = line.split()[1:]
            if "retiring_hint" in result or len(values) != len(RETIRING_FIELDS):
                raise ValueError("invalid retiring hint record")
            result["retiring_hint"] = dict(zip(RETIRING_FIELDS, map(int, values)))
    storage = [line.split()[1:] for line in stderr.splitlines() if line.split()[:1] == ["storage_us"]]
    if storage:
        result["storage"] = []
        for fields in storage:
            # The three timestamps count backwards from checkpoint collection.
            version, start, end, requested, intent, window, *offset = map(int, fields)
            if len(offset) > 1:
                raise ValueError("unexpected storage fields")
            result["storage"].append(dict(version=version, stage_us=start-end, staged_lead_us=end,
                                          wait_to_collect_us=requested, intent_sync_us=intent,
                                          window_sync_us=window))
            if offset:
                result["storage"][-1]["reserve_offset_us"] = offset[0]
    stages = [line.split()[1:] for line in stderr.splitlines() if line.split()[:1] == ["intent_stage"]]
    if stages:
        if len(stages) != len(storage):
            raise ValueError("incomplete intent staging trace")
        for phase, (version, kind, extra) in zip(result["storage"], stages):
            if int(version) != phase["version"]:
                raise ValueError("out-of-order intent staging trace")
            phase.update(intent_stage=kind, following_sync_us=int(extra))
    images = [line.split()[1:] for line in stderr.splitlines() if line.split()[:1] == ["image_bytes"]]
    if images:
        result["images"] = []
        for values in images:
            v, payload, reserved, size, written, before, after = map(int, values)
            result["images"].append(dict(version=v, payload_bytes=payload, reserved_bytes=reserved,
                                         image_bytes=size, written_bytes=written,
                                         blocks_before=before, blocks_after=after))
    spans, activity = {}, {}
    for kind in ("save", "marker"):
        work = [line.split()[1:] for line in stderr.splitlines()
                if line.split()[:1] == [kind + "_sync_us_thread"]]
        if work:
            activity[kind] = []
            for fields in work:
                v, cpu, vs, ivs, dir_cpu, dir_vs, dir_ivs = map(int, fields)
                activity[kind].append(dict(version=v, file=sync_activity(cpu, vs, ivs),
                                           directory=sync_activity(dir_cpu, dir_vs, dir_ivs)))
        rows = [line.split()[1:] for line in stderr.splitlines()
                if line.split()[:1] == [kind + "_sync_us"]]
        if rows:
            spans[kind] = []
            for row in rows:
                version, a, b, c, d = map(int, row)
                spans[kind].append(dict(version=version, file_begin_us=a, file_end_us=b,
                                        directory_begin_us=c, directory_end_us=d))
    for line in stderr.splitlines():
        if line.split()[:1] == ["marker_rewrite_us"]:
            v, = map(int, line.split()[1:])
            if not 2 <= v <= len(spans.get("marker", [])) + 1 or "rewrite" in spans["marker"][v-2]:
                raise ValueError("invalid marker rewrite version")
            spans["marker"][v-2]["rewrite"] = True
        if line.split()[:1] == ["body_write_us"]:
            v, begin, end = map(int, line.split()[1:])
            if not 1 <= v <= len(spans.get("save", [])) or "body" in spans["save"][v-1]:
                raise ValueError("invalid sealed body version")
            spans["save"][v-1]["body"] = dict(begin_us=begin, end_us=end)
        if line.split()[:1] == ["seal_sync_us"]:
            v, begin, end, elapsed, cpu, vs, ivs = map(int, line.split()[1:])
            if not 1 <= v <= len(spans.get("save", [])) or "seal" in spans["save"][v-1]:
                raise ValueError("invalid seal version")
            spans["save"][v-1]["seal"] = dict(begin_us=begin, end_us=end, elapsed_us=elapsed,
                                              activity=sync_activity(cpu, vs, ivs))
    if activity:
        result["sync_activity"] = activity
    if spans:
        result["barriers"] = spans
    check_storage(result, mode)


def check_barriers(result, count):
    spans = result["barriers"]
    history = result["handoffs"]
    if (not isinstance(spans, dict) or set(spans) != ({"save", "marker"} if history else {"save"}) or
            not isinstance(spans["save"], list) or len(spans["save"]) != count or
            (history and (not isinstance(spans["marker"], list) or len(spans["marker"]) != len(history)))):
        raise ValueError("incomplete barrier trace")
    activity = result.get("sync_activity", {})
    if "sync_activity" in result and (not isinstance(activity, dict) or set(activity) != set(spans)):
        raise ValueError("incomplete sync thread trace")
    for kind, rows in spans.items():
        if activity and (not isinstance(activity[kind], list) or len(activity[kind]) != len(rows)):
            raise ValueError("incomplete sync thread samples")
        for i, span in enumerate(rows):
            marker = kind == "marker"
            fields = ("version", "file_begin_us", "file_end_us", "directory_begin_us", "directory_end_us")
            if not isinstance(span, dict) or any(type(span.get(k)) is not int for k in fields):
                raise ValueError("invalid barrier fields")
            version, a, b, c, d = (span[k] for k in fields)
            target = i == len(history)
            source = result if target else history[i]
            prefix = "intent_" if marker else "" if target else "prior_"
            keys = ("intent_us" if marker else prefix + "save_us", prefix + "file_sync_us",
                    prefix + "directory_sync_us")
            if not isinstance(source, dict) or any(type(source.get(k)) is not int for k in keys):
                raise ValueError("missing barrier durations")
            total, file, directory = (source[k] for k in keys)
            # Durations truncate the difference. Subtracting two timestamps
            # truncated independently can yield one additional microsecond.
            skipped = marker and a == b == -1 and file == 0
            rewrite = "rewrite" in span
            reuse = result["storage"][i].get("intent_stage") == "reuse_4k"
            if marker and reuse and not isinstance(spans["save"][i], dict):
                raise ValueError("invalid preceding checkpoint")
            if rewrite != (marker and reuse and "seal" in spans["save"][i]):
                raise ValueError("marker rewrite needs a matching sealed page")
            if rewrite:
                if (span["rewrite"] is not True or skipped or (c, d, directory) != (-1, -1, 0)
                        or "body" in span or "seal" in span):
                    raise ValueError("inconsistent marker rewrite")
            if "body" in span:
                body = span["body"]
                if ("seal" not in span or not isinstance(body, dict) or set(body) != {"begin_us", "end_us"}
                        or any(type(t) is not int for t in body.values())
                        or not 0 <= body["begin_us"] <= body["end_us"] <= a):
                    raise ValueError("invalid sealed body transfer")
            if "seal" in span:
                seal = span["seal"]
                if (marker or (c, d, directory) != (-1, -1, 0) or not isinstance(seal, dict)
                        or set(seal) != {"begin_us", "end_us", "elapsed_us", "activity"}
                        or any(type(seal[k]) is not int for k in ("begin_us", "end_us", "elapsed_us"))
                        or "images" not in result):
                    raise ValueError("invalid page seal")
                c, d, directory = seal["begin_us"], seal["end_us"], seal["elapsed_us"]
                check_activity(seal["activity"], directory)
            file_limit = total if rewrite else c
            if (version != i + 1 + marker or (not target and source.get("version") != i + 2) or
                    (not rewrite and (not 0 <= c <= d <= total or directory < 0 or
                                      d-c not in (directory, directory+1))) or
                    not (skipped or (0 <= a <= b <= file_limit and file >= 0 and b-a in (file, file+1)))):
                raise ValueError("inconsistent sync barrier")
            if activity:
                sample = activity[kind][i]
                if (not isinstance(sample, dict) or set(sample) != {"version", "file", "directory"} or
                        type(sample["version"]) is not int or sample["version"] != version):
                    raise ValueError("inconsistent sync thread version")
                check_activity(sample["file"], -1 if skipped else file)
                check_activity(sample["directory"], -1 if rewrite or "seal" in span else directory)


def check_images(images, count, sealed):
    # Payload excludes both the EDG envelope and any staged zero padding.
    # A sync can have no new allocations, even when data was overwritten.
    envelope = 58
    maximum = 8 * 1024 * 1024 + envelope
    keys = {"version", "payload_bytes", "reserved_bytes", "image_bytes", "written_bytes",
            "blocks_before", "blocks_after"}
    if not isinstance(images, list) or len(images) != count:
        raise ValueError("incomplete checkpoint image trace")
    for v, row in enumerate(images, 1):
        if not isinstance(row, dict) or set(row) != keys or any(type(n) is not int for n in row.values()):
            raise ValueError("invalid checkpoint image fields")
        payload, reserved = row["payload_bytes"], row["reserved_bytes"]
        size, written = row["image_bytes"], row["written_bytes"]
        if (row["version"] != v or payload <= 0 or (reserved and reserved <= envelope)
                or size != max(reserved, payload + envelope) or size > maximum
                or not envelope <= written <= size
                or any(not -1 <= row[k] < 2**63 for k in ("blocks_before", "blocks_after"))):
            raise ValueError("invalid checkpoint image")
        # A smaller allocation must be fully rewritten. Large implicit
        # padding is never submitted. Any extra skipped blocks were verified
        # all-zero in 256-byte units, including the explicit-padding case.
        if v in sealed:
            if (reserved, size, written) != (4096, 4096, 4046):
                raise ValueError("inconsistent sealed image")
            continue
        gap = reserved - payload - envelope
        omitted = (payload + envelope if gap >= 4096 else size) - written
        if (omitted < 0 or omitted % 256 or (gap < 0 and omitted) or
                (gap < 4096 and 0 < omitted < 4096)):
            raise ValueError("inconsistent checkpoint write length")


def check_storage(result, mode):
    history = result.get("handoffs", [])
    if not isinstance(history, list):
        raise ValueError("invalid handoff history")

    def check_hints(saves=None):
        check_retiring_hint(result, mode, saves)
        if any(isinstance(h, dict) and "intent_hint" in h for h in history):
            for i, h in enumerate(history):
                if not isinstance(h, dict):
                    raise ValueError("invalid planner handoff")
                check_intent_hint(h, saves[i] if saves is not None else None)

    if any(isinstance(h, dict) and "intent_wake" in h for h in history):
        if any(not isinstance(h, dict) or h.get("intent_wake") not in INTENT_WAKES or
               type(h.get("queue_to_intent_us")) is not int or h["queue_to_intent_us"] < 0 for h in history):
            raise ValueError("invalid planner wake trace")
    if "sync_activity" in result and "barriers" not in result:
        raise ValueError("thread activity without barriers")
    if "storage" not in result:
        if "barriers" in result or "images" in result:
            raise ValueError("checkpoint details without storage trace")
        check_hints()
        return  # No completed prewrites or an older probe.
    expected = (result.get("failed_version", 1) - 1 if result["result"] == "no_cut"
                else WINDOWS[mode])
    rows = result["storage"]
    if (not isinstance(rows, list) or not rows or len(rows) != expected or
            len(result.get("handoffs", [])) != expected - int(result["result"] != "no_cut")):
        raise ValueError("incomplete storage trace")
    fields = ("version", "stage_us", "staged_lead_us", "wait_to_collect_us",
              "intent_sync_us", "window_sync_us")
    pending = False
    for i, row in enumerate(rows, 1):
        if (not isinstance(row, dict) or any(type(row.get(k)) is not int or row[k] < 0 for k in fields)
                or row["version"] != i or row["intent_sync_us"] + row["window_sync_us"] > row["stage_us"]):
            raise ValueError("invalid storage phase")
        if ("intent_stage" in row) != ("intent_stage" in rows[0]) or (
                ("intent_stage" in row) != ("following_sync_us" in row)):
            raise ValueError("partial intent staging trace")
        if "intent_stage" in row:
            kind, extra = row["intent_stage"], row["following_sync_us"]
            if (kind not in ("single", "paired", "reused", "reuse_4k") or type(extra) is not int or
                    (kind == "reuse_4k") != (rows[0]["intent_stage"] == "reuse_4k") or
                    (kind == "reuse_4k" and row["intent_sync_us"]) or
                    (not 0 <= extra <= row["intent_sync_us"] if kind == "paired" else extra != -1) or
                    (kind == "reused") != pending or (pending and row["intent_sync_us"]) or
                    (kind != "single" and row["window_sync_us"])):
                raise ValueError("inconsistent intent staging trace")
            # A final pair may be discarded without a further successful save.
            pending = kind == "paired"
        if ("reserve_offset_us" in row) != ("reserve_offset_us" in rows[0]):
            raise ValueError("partial reservation trace")
        if "reserve_offset_us" in row:
            offset = row["reserve_offset_us"]
            if (type(offset) is not int or
                    not row["intent_sync_us"] <= offset <= row["stage_us"] - row["window_sync_us"]):
                raise ValueError("invalid reservation offset")
    if rows[0].get("intent_stage") == "reuse_4k" and ("barriers" not in result or "images" not in result):
        raise ValueError("missing incumbent page evidence")
    sealed = set()
    if "barriers" in result:
        check_barriers(result, expected)
        sealed = {s["version"] for s in result["barriers"]["save"] if "seal" in s}
    if "images" in result:
        check_images(result["images"], expected, sealed)
    check_hints(result.get("barriers", {}).get("save"))


def block_size(compare, alternate, mode):
    if mode == "paired-layout":
        if compare or not alternate:
            raise ValueError("paired-layout requires --alternate-processes and a single binary")
        return 4 * len(DEPTHS)
    if alternate and not compare:
        raise ValueError("--alternate-processes requires --binary-b outside paired-layout")
    size = 8 if alternate else 4 if compare else 1
    if mode == "paired-depth":
        return size * len(DEPTHS)
    return size * (2 if mode == "paired-mixed" else 1)


def trial(index, compare, alternate, mode=None):
    """Interleave whole blocks without changing the number of attempts."""
    if mode == "paired-layout":
        # Compare adjacent attempts at the same target. Give each target
        # both AB and BA order within a block. Rotate the first target.
        pair, member = divmod(index, 2)
        block, position = divmod(pair, 2 * len(DEPTHS))
        sweep, depth = divmod(position, len(DEPTHS))
        layout = "ab"[(member + sweep + depth) % 2]
        cut = DEPTHS[(depth + block) % len(DEPTHS)]
        return ("binary", "processes" if layout == "a" else "alternate_processes",
                dict(group=pair+1, layout=layout, cut_mode=cut))
    if mode == "paired-depth":
        # Match a fourth-window exit against the same save before two
        # later exits. Rotate the first target to balance order effects.
        block, offset = divmod(index, len(DEPTHS))
        binary, layout, tags = trial(block, compare, alternate)
        tags["cut_mode"] = DEPTHS[(offset + block) % len(DEPTHS)]
        return binary, layout, tags
    if mode == "paired-mixed":
        # Each binary/layout sees both cuts back-to-back. Reverse which
        # follower wins first on every pair, including within an ABBA block.
        pair, offset = divmod(index, 2)
        binary, layout, tags = trial(pair, compare, alternate)
        tags["cut_mode"] = "paired-even" if (pair + offset) % 2 else "paired"
        return binary, layout, tags
    if not compare:
        return "binary", "processes", {}
    group, offset = divmod(index, 8 if alternate else 4)
    side = "abba"[offset % 4]
    # Reverse the layout order every other group.
    layout = "b" if alternate and (offset // 4 + group) % 2 else "a"
    return ("binary" if side == "a" else "binary_b",
            "processes" if layout == "a" else "alternate_processes",
            dict(group=group+1, side=side, layout=layout))


@contextmanager
def fixed_load(count):
    """Run one bounded competitor on each selected CPU for the entire batch."""
    if count is None:
        yield {}, lambda: None
        return
    if __package__:
        from .stream_pressure import BUSY
    else:
        from stream_pressure import BUSY
    cpus = sorted(os.sched_getaffinity(0))
    if not 0 <= count <= len(cpus):
        raise ValueError("competitors must fit the caller's CPU set")
    children = []

    def verify():
        if sorted(os.sched_getaffinity(0)) != cpus:
            raise RuntimeError("takeover CPU set changed")
        for cpu, child in children:
            if child.poll() is not None or os.sched_getaffinity(child.pid) != {cpu}:
                raise RuntimeError("takeover competitor lost or moved")

    try:
        for cpu in cpus[:count]:
            child = subprocess.Popen([sys.executable, "-c", BUSY, str(cpu), str(os.getpid())],
                                     stdout=subprocess.PIPE, text=True)
            children.append((cpu, child))
            if child.stdout.readline() != "ready\n":
                raise RuntimeError("takeover competitor failed to start")
        verify()
        yield dict(fixed_load=dict(cpus=cpus, busy=cpus[:count])), verify
    finally:
        for _, child in children:
            child.terminate()
        for _, child in children:
            child.wait(timeout=5)
            child.stdout.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    inputs = ("binary", "dag", "deployment", "mock", "processes")
    for name in inputs:
        parser.add_argument(name, type=Path)
    parser.add_argument("--binary-b", type=Path, help="compare binaries in A B B A order")
    parser.add_argument("--alternate-processes", type=Path,
                        help="second layout for binary comparisons or adjacent paired-layout trials")
    parser.add_argument("--directory", required=True, type=Path, help="parent for private checkpoints")
    parser.add_argument("--mode", choices=(*WINDOWS, "paired-mixed", "paired-depth", "paired-layout"),
                        default="follow")
    parser.add_argument("--audit-wait", action="store_true",
                        help="observe direct Master exit with waitid before reaping with wait4")
    parser.add_argument("--audit-parent", action="store_true",
                        help="include waitid and sample the parent thread around the entire wait")
    parser.add_argument("--audit-stops", action="store_true",
                        help="trace final Stop and per-window duplicate close before checkpoint replies")
    parser.add_argument("--audit-master", action="store_true",
                        help="sample /proc before injected exit, charging this time to the observer")
    parser.add_argument("--competitors", type=int,
                        help="pin one busy process to each of the first N allowed CPUs (Linux)")
    parser.add_argument("--rounds", required=True, type=int)
    parser.add_argument("--max-first-start-us", required=True, type=int)
    args = parser.parse_args()
    if args.rounds < 1 or args.max_first_start_us < 0 or not args.directory.is_dir():
        parser.error("expected positive rounds, nonnegative first start limit and existing directory")
    try:
        size = block_size(args.binary_b, args.alternate_processes, args.mode)
    except ValueError as exc:
        parser.error(str(exc))
    if args.rounds % size:
        parser.error(f"--rounds must be a multiple of {size} for this comparison")
    paths = {key: getattr(args, key).resolve(strict=True)
             for key in (*inputs, "binary_b", "alternate_processes") if getattr(args, key)}

    if args.competitors is not None and not 0 <= args.competitors <= len(os.sched_getaffinity(0)):
        parser.error("competitors must fit the caller's CPU set")
    with fixed_load(args.competitors) as (load, verify):
        return measure(args, paths, load, verify)


def measure(args, paths, load, verify):
    def identity():
        return dict(sha256={key: hashlib.sha256(path.read_bytes()).hexdigest()
                            for key, path in paths.items()}, device=args.directory.stat().st_dev)

    original = identity()
    env = dict(os.environ, EDGE_TAKEOVER_TRACE="1", EDGE_TAKEOVER_TMPDIR=str(args.directory.resolve()))
    env.pop("EDGE_TAKEOVER_PARENT", None)
    if args.audit_parent:
        args.audit_wait = True
        env["EDGE_TAKEOVER_PARENT"] = "1"
    env.pop("EDGE_TAKEOVER_WAIT", None)
    if args.audit_wait:
        env["EDGE_TAKEOVER_WAIT"] = "1"
    env.pop("EDGE_TAKEOVER_STOPS", None)
    if args.audit_stops:
        env["EDGE_TAKEOVER_STOPS"] = "1"
    env.pop("EDGE_TAKEOVER_MASTER", None)
    if args.audit_master:
        env["EDGE_TAKEOVER_MASTER"] = "1"
    counts = Counter()
    passed = 0
    print(json.dumps(dict(original, **load, mode=args.mode, rounds=args.rounds, audit_master=args.audit_master,
                          audit_stops=args.audit_stops, audit_wait=args.audit_wait,
                          audit_parent=args.audit_parent,
                          max_first_start_us=args.max_first_start_us)), flush=True)
    for index in range(args.rounds):
        binary, processes, tags = trial(index, args.binary_b, args.alternate_processes, args.mode)
        mode = tags.get("cut_mode", args.mode)
        command = [paths[binary], paths["dag"], paths["deployment"], paths["mock"], paths[processes]]
        probe = subprocess.run([*command, "--" + mode], capture_output=True,
                               text=True, timeout=12, env=env)
        verify()
        if probe.stderr:
            print(probe.stderr, end="", file=sys.stderr)
        result = parse(probe.stdout, probe.returncode, args.max_first_start_us)
        validate_trace(result, probe.stderr, mode)
        check_worker_exits(result, args.audit_stops)
        check_master_wait(result, args.audit_wait, args.audit_parent)
        check_footprint(result, args.audit_master)
        validate_handoffs(result, probe.stderr, mode)
        counts[result["result"]] += 1
        passed += result["passed"]
        print(json.dumps(dict(result, index=index, exit=probe.returncode, **tags)), flush=True)
    if identity() != original:
        raise ValueError("takeover inputs or checkpoint device changed during measurement")
    print(json.dumps(dict(counts=counts, passed=passed, checks_pass=passed == args.rounds)))
    return 0 if passed == args.rounds else 3


if __name__ == "__main__":
    sys.exit(main())
