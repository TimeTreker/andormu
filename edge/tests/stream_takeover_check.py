"""Offline validation of the optional host takeover measurement."""
import contextlib
import io
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "benchmarks"))
from stream_takeover import check_storage, main, parse, validate_trace, validate_handoffs
from stream_boundary import restore_margins, latency_stats, elapsed_stats, check_coverage, boundary, crossed_barrier, primary_boundary, summarize


class Takeover(unittest.TestCase):
    sample = "cut 3000 300 200 120 60 1500 hot 80000 200 350 110 resumed 1000 80"

    def test_paired_checkpoint_phase(self):
        from checkpoint_phase import FIELDS, compare
        lines = [" ".join(FIELDS)]
        for run in range(12):
            first = (90, 140, 190)[run // 4]
            offset = (2500, 72500, 72500, 2500)[run % 4]
            for version in range(1, 7):
                due = first * 1000 + (version - 1) * 100000
                begin = 1 if version == 1 else due - 100000 + offset
                ready = due + 10001 if version == 4 and offset == 72500 else begin + 20
                start = max(ready, due)
                row = [run, first, version, 1, 0, 1, begin, ready, 10, 10, start, start+4, 2, 2,
                       2000, 1, 0, -1, -1, -1, offset]
                lines.append(" ".join(map(str, row)))
        groups = compare(lines, 12, 72500)["groups"]
        self.assertEqual(len(groups), 11)
        self.assertEqual(groups[0]["saves"], 12)
        late = next(g for g in groups if g["stage_us"] == 72500 and g["version"] == 4)
        self.assertEqual((late["late_preparations"], late["slow_files"], late["slow_finishes"]), (6, 0, 6))
        for bad in (lines[:-1], lines + lines[-1:], lines[::-1]):
            with self.assertRaises(ValueError):
                compare(bad, 12, 72500)
        for field, value in (("version", 1), ("reserved", 0), ("stage_us", 72500),
                             ("stage_begin_us", 92000), ("save_begin_us", 189999),
                             ("file_cpu_ns", 3000), ("dir_voluntary", 0), ("file_us", 3)):
            row = lines[2].split()
            row[FIELDS.index(field)] = str(value)
            with self.subTest(field=field), self.assertRaises(ValueError):
                compare(lines[:2] + [" ".join(row)] + lines[3:], 12, 72500)

    def test_fixed_load(self):
        from stream_takeover import fixed_load
        with patch("stream_takeover.os.sched_getaffinity", return_value={8, 10}):
            for count in (-1, 3):
                with self.assertRaises(ValueError), fixed_load(count):
                    self.fail("invalid load")
            with fixed_load(0) as (meta, check):
                self.assertEqual(meta["fixed_load"], dict(cpus=[8, 10], busy=[]))
                check()
            with patch("stream_takeover.subprocess.Popen") as popen:
                child = popen.return_value
                child.stdout.readline.return_value = "ready\n"
                child.poll.return_value = None
                with self.assertRaisesRegex(RuntimeError, "lost or moved"), fixed_load(1):
                    self.fail("wrong affinity accepted")
                child.terminate.assert_called_once()
                child.wait.assert_called_once()

    def test_comparison(self):
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory).resolve()
            for name in "ABdvmxy":
                (base / name).write_text(name)

            def run(rounds, *extra):
                argv = ["probe", *(str(base / name) for name in "Advmx"),
                        "--directory", directory, "--rounds", str(rounds),
                        "--mode", "hot", "--max-first-start-us", "80", *extra]
                with patch.object(sys, "argv", argv), contextlib.redirect_stderr(io.StringIO()), \
                        contextlib.redirect_stdout(io.StringIO()) as out:
                    code = main()
                return code, list(map(json.loads, out.getvalue().splitlines()))

            second = ("--binary-b", str(base / "B"))
            other = ("--alternate-processes", str(base / "y"))
            with patch("stream_takeover.subprocess.run") as child:
                for args in ((4, *other), (6, *second), (12, *second, *other)):
                    with self.assertRaises(SystemExit) as exc:
                        run(*args)
                    self.assertEqual(exc.exception.code, 2)
                child.assert_not_called()
                good = subprocess.CompletedProcess([], 0, self.sample, "reap_us 90 1100 310")
                fail = subprocess.CompletedProcess([], 3, "no_cut", "")
                child.side_effect = [good, fail] + [good]*14
                code, (header, *rows, summary) = run(16, *second, *other)
                self.assertEqual(code, 3)
                self.assertEqual(len(header["sha256"]), 7)
                self.assertEqual(summary, dict(counts=dict(resumed=15, no_cut=1),
                                               passed=15, checks_pass=False))
                self.assertEqual([r["index"] for r in rows], list(range(16)))
                report, = summarize(map(json.dumps, [header, *rows, summary]))
                self.assertEqual(report["stages"]["a"], {"resumed": 8})
                self.assertEqual(report["stages"]["b"], {"resumed": 7, "no_cut_unknown": 1})
                with self.assertRaises(ValueError):
                    list(summarize(map(json.dumps, [header, dict(rows[0], layout="b"), *rows[1:], summary])))
                for i, (call, row) in enumerate(zip(child.call_args_list, rows)):
                    binary, layout = "ABBA"[i % 4], "xyyx"[i // 4]
                    self.assertEqual(call.args[0], [base / name for name in binary+"dvm"+layout] + ["--hot"])
                    self.assertEqual(row["side"], binary.lower())
                    self.assertEqual(row["layout"], "a" if layout == "x" else "b")
                    self.assertEqual(row["group"], 1 + i // 8)
                child.side_effect = [good]*5
                code, (_, row, summary) = run(1)
                self.assertTrue(code == 0 and summary["checks_pass"] and "side" not in row)
                code, (_, *rows, summary) = run(4, *second)
                self.assertEqual([r["side"] for r in rows], list("abba"))
                self.assertEqual({r["layout"] for r in rows}, {"a"})

                parent = subprocess.CompletedProcess([], 0, self.sample, good.stderr+
                    "\nmaster_wait_us -100 1090\nparent_wait -80 1099 3000 9000 1 0")
                child.side_effect = [parent, good, good]
                code, (h, result, _) = run(1, "--audit-parent")
                self.assertTrue(code == 0 and h["audit_wait"] and h["audit_parent"])
                self.assertEqual(result["parent_wait"]["queue_ns"], 3000)
                for flag in ("EDGE_TAKEOVER_PARENT", "EDGE_TAKEOVER_WAIT"):
                    self.assertEqual(child.call_args.kwargs["env"][flag], "1")
                with self.assertRaises(ValueError):
                    run(1, "--audit-parent")
                with patch.dict("os.environ", EDGE_TAKEOVER_PARENT="1", EDGE_TAKEOVER_WAIT="1"):
                    run(1)
                    for flag in ("EDGE_TAKEOVER_PARENT", "EDGE_TAKEOVER_WAIT"):
                        self.assertNotIn(flag, child.call_args.kwargs["env"])

                mixed = ("--mode", "paired-mixed")
                for n, opts in ((1, ()), (4, second), (8, second + other)):
                    with self.assertRaises(SystemExit):
                        run(n, *mixed, *opts)
                child.reset_mock()
                child.side_effect = [fail]*32
                code, (h, *mixed_rows, totals) = run(32, *mixed, *second, *other)
                self.assertEqual(code, 3)
                for i, (call, item) in enumerate(zip(child.call_args_list, mixed_rows)):
                    cut = "paired-even" if i % 4 in (1, 2) else "paired"
                    self.assertEqual(call.args[0][-1], "--" + cut)
                    self.assertEqual(item["cut_mode"], cut)
                    self.assertEqual(item["side"], "abba"[i // 2 % 4])
                    self.assertEqual(item["layout"], "abba"[i // 8])
                report, = summarize(map(json.dumps, [h, *mixed_rows, totals]))
                self.assertEqual(report["stages"], {
                    side + "/" + mode: {"no_cut_unknown": 8}
                    for side in "ab" for mode in ("paired", "paired-even")})
                mixed_rows[0]["cut_mode"] = "paired-even"
                with self.assertRaises(ValueError):
                    list(summarize(map(json.dumps, [h, *mixed_rows, totals])))

                depth = ("--mode", "paired-depth", *second, *other)
                with self.assertRaises(SystemExit):
                    run(16, *depth)
                child.reset_mock()
                child.side_effect = [fail]*32
                code, (h, *rows, totals) = run(32, *depth)
                self.assertEqual(code, 3)
                modes = ["paired", "paired-even", "paired-five", "paired-six"]
                for i, (call, item) in enumerate(zip(child.call_args_list, rows)):
                    mode = modes[(i//4+i) % 4]
                    self.assertEqual(call.args[0][-1], "--" + mode)
                    self.assertEqual(item["cut_mode"], mode)
                    self.assertEqual(item["side"], "abba"[i//4 % 4])
                    self.assertEqual(item["layout"], "ab"[i//16])
                report, = summarize(map(json.dumps, [h, *rows, totals]))
                self.assertEqual(len(report["stages"]), 8)
                rows[4]["cut_mode"] = "paired"
                with self.assertRaises(ValueError):
                    list(summarize(map(json.dumps, [h, *rows, totals])))

                adjacent = ("--mode", "paired-layout")
                for opts in ((16,), (16, *second, *other), (8, *other)):
                    with self.assertRaises(SystemExit):
                        run(*opts, *adjacent)
                child.reset_mock()
                child.side_effect = [fail]*32
                code, (h, *rows, totals) = run(32, *adjacent, *other)
                self.assertEqual(code, 3)
                self.assertNotIn("binary_b", h["sha256"])
                for i, (call, item) in enumerate(zip(child.call_args_list, rows)):
                    mode = modes[(i//2 + i//16) % 4]
                    layout = "abbaabbabaabbaab"[i % 16]
                    self.assertEqual(item["layout"], layout)
                    self.assertEqual(item["group"], i//2 + 1)
                    self.assertNotIn("side", item)
                    self.assertEqual(call.args[0], [base / name for name in "Advm" +
                                                    ("x" if layout == "a" else "y")] + ["--" + mode])
                report, = summarize(map(json.dumps, [h, *rows, totals]))
                self.assertEqual(report["layout_pairs"], [
                    dict(target=t, committed={"neither": 4}, passed={"neither": 4}) for t in range(3, 7)])
                self.assertEqual(report["stages"]["layout-a/paired"], {"no_cut_unknown": 4})
                for change in (dict(group=2), dict(layout="b"), dict(cut_mode="paired-six")):
                    with self.assertRaises(ValueError):
                        list(summarize(map(json.dumps, [h, dict(rows[0], **change), *rows[1:], totals])))
                with self.assertRaises(ValueError):
                    list(summarize(map(json.dumps, [dict(h, sha256={}), *rows, totals])))

                def changed(*args, **kwargs):
                    (base / "y").write_text("changed")
                    return good
                child.side_effect = changed
                with self.assertRaisesRegex(ValueError, "changed"):
                    run(8, *second, *other)

    def test_adjacent_layout_outcomes(self):
        from stream_takeover import trial, WINDOWS
        header = dict(rounds=16, max_first_start_us=80, mode="paired-layout",
                      sha256={"alternate_processes": "other"})
        rows = []
        for i in range(16):
            _, _, tags = trial(i, False, True, "paired-layout")
            depth = WINDOWS[tags["cut_mode"]]
            # One successful A, one successful B, one late A and both on time.
            allowed = {3: "a", 4: "b", 5: "", 6: "ab"}[depth]
            layout = tags["layout"]
            if layout in allowed or (depth == 5 and layout == "a"):
                sample = self.sample if layout in allowed else self.sample.replace("1000 80", "1000 81")
                item = parse(sample, 0, 80)
                validate_trace(item, "reap_us 90 1100 310", "hot")
                item.update(exit=0, ready_to_collect_us=[77000]*depth, overlap_us=[1]*(depth-1))
            else:
                item = dict(result="no_cut", exit=3, passed=False, failed_version=1)
            rows.append(dict(item, index=i, **tags))
        total = dict(counts=dict(resumed=10, no_cut=6), passed=8, checks_pass=False)
        report, = summarize(map(json.dumps, [header, *rows, total]))
        self.assertEqual(report["layout_pairs"], [
            dict(target=3, committed={"a_only": 2}, passed={"a_only": 2}),
            dict(target=4, committed={"b_only": 2}, passed={"b_only": 2}),
            dict(target=5, committed={"a_only": 2}, passed={"neither": 2}),
            dict(target=6, committed={"both": 2}, passed={"both": 2})])
        def compare():
            report, = summarize(map(json.dumps, [header, *rows, total]), trace_slack=True)
            return report.get("paired_restores")
        self.assertIsNone(compare())  # Legacy observations are not zero duration.
        for row in rows:
            if row["result"] == "no_cut":
                continue
            row["promotion"] = dict(loss_notice_us=100, release_gap_us=5, lock_us=10,
                                    identity_us=20, sync_us=140, load_us=25)
            row["standby_restore"] = dict(sent_us=[10], acked_us=[20 if row["layout"] == "a" else 30])
        groups = {g["target"]: g for g in compare()}
        self.assertEqual(groups[3], dict(target=3, traced={"a_only": 2}))
        self.assertEqual(groups[4], dict(target=4, traced={"b_only": 2}))
        self.assertEqual(groups[6]["total"], {"tie": 2})
        self.assertEqual(groups[6]["first_ack"], {"a_faster": 2})
        self.assertEqual(groups[6]["return"], {"b_faster": 2})

    def test_paired_handoffs(self):
        from stream_takeover import trial
        header = dict(rounds=16, max_first_start_us=80, mode="paired-layout",
                      sha256={"alternate_processes": "other"})
        rows = []
        for i in range(16):
            _, _, tags = trial(i, False, True, "paired-layout")
            # In the first sweep both reach the same handoff. In the
            # reverse sweep only A reaches it unless the target is six.
            a = tags["layout"] == "a"
            item = dict(index=i, result="no_cut", passed=False, exit=3, failed_version=1, **tags)
            if i < 8 or a or tags["cut_mode"] == "paired-six":
                log = ("cut_failure 2 timing -70 1 1 1 0\n"
                       "prior_cut_us 1 430 100 200 70 80 130\n"
                       "primary_cut_us 1 430 100 200 70 80 5\n"
                       "handoff_us 2 130 40 170 120 200 -70\n"
                       "intent_work_us 2 10 20 30 0 80\n"
                       "storage_us 1 900 500 520 100 280\n")
                if not a:
                    log = log.replace("200 70 80", "200 69 80").replace("520 100", "520 0")
                validate_trace(item, log, tags["cut_mode"])
                validate_handoffs(item, log, tags["cut_mode"])
            rows.append(item)
        totals = dict(counts=dict(no_cut=16), passed=0, checks_pass=False)

        def read():
            report, = summarize(map(json.dumps, [header, *rows, totals]), sync_threshold_us=70)
            return {(g["target"], g["version"]): g for g in report["paired_handoffs"]}

        stats = read()
        self.assertEqual(len(stats), 14)
        self.assertEqual(stats[3, 1]["reached"], {"both": 1, "a_only": 1})
        self.assertEqual(stats[3, 1]["file"], {"a_only": 1})
        self.assertEqual(stats[6, 1]["file"], {"a_only": 2})
        self.assertEqual(stats[6, 1]["prewrite"], {"a_only": 2})
        self.assertEqual(stats[6, 1]["directory"], {"both": 2})
        self.assertEqual(stats[6, 1]["durable_overdue"], {"neither": 2})
        self.assertEqual(stats[6, 1]["grant_overdue"], {"both": 2})
        self.assertEqual(stats[6, 5], dict(target=6, version=5, reached={"neither": 2}))
        del rows[0]["storage"]  # Missing older phases are not fast samples.
        self.assertNotIn("prewrite", read()[3, 1])
        self.assertEqual(read()[3, 1]["file"], {"a_only": 1})

    def test_inclusive_limit(self):
        self.assertTrue(parse(self.sample, 0, 80)["passed"])
        self.assertFalse(parse(self.sample, 0, 79)["passed"])

    def test_boundary_summary(self):
        header = dict(rounds=2, max_first_start_us=80, mode="hot", sha256={})
        first = dict(parse(self.sample, 0, 80), index=0, exit=0)
        validate_trace(first, "reap_us 90 1100 310", "hot")
        last = dict(result="no_cut", index=1, exit=3, passed=False, failed_version=1)
        totals = dict(counts=dict(no_cut=1, resumed=1), passed=1, checks_pass=False)

        def read(*items):
            return list(summarize(map(json.dumps, items)))

        data = [header, first, last, totals]
        reports = read(*data, *data)
        self.assertEqual(len(reports), 2)
        self.assertEqual(reports[0]["stages"]["single"], {"resumed": 1, "no_cut_1": 1})
        self.assertEqual(reports[0]["failed_primary"], {"single": {"unobserved": 1}})
        self.assertEqual(boundary(first, 79), "start_late")
        # Equality exhausts the budget. An unfinished step has no duration.
        for slack, stage in [(0, "collecting"), (300, "collect"), (500, "save"),
                             (590, "observer"), (1690, "master_exit"), (2000, "worker_reap"),
                             (2200, "verify"), (2550, "restore"), (2660, "intent")]:
            self.assertEqual(boundary(dict(first, collecting_slack_us=slack), 80), stage)
        self.assertEqual(boundary(dict(first, result="rejected", restore_us=-1, intent_us=-1), 80),
                         "incomplete_restore")
        for bad in (data[:-1], [header, last, first, totals], [*data[:-1], dict(totals, passed=2)]):
            with self.assertRaises(ValueError):
                read(*bad)
        for bad in (dict(first, release_slack_us=999), dict(first, passed=False),
                    dict(first, verify_us=-1), dict(first, first_start_us=-1),
                    dict(first, file_sync_us=141)):
            with self.assertRaises(ValueError):
                read(header, bad, last, totals)

    def test_review_nested_traces(self):
        header = dict(rounds=2, max_first_start_us=80, mode="hot", sha256={})
        first = dict(parse(self.sample, 0, 80), index=0, exit=0)
        validate_trace(first, "reap_us 90 1100 310", "hot")
        validate_handoffs(first, "storage_us 1 500 300 5 20 160", "hot")
        last = dict(parse("no_cut", 3, 80), index=1, exit=3)
        validate_trace(last, "cut_failure 1 timing 50 1 1 1 0 0 1 0 0 0 0 0 0 0\n"
                       "cut_timing 1 0\ncut_event input/0 missed_slot 0 -1 -1 50 50", "hot")
        totals = dict(counts=dict(no_cut=1, resumed=1), passed=1, checks_pass=False)

        def read(a, b):
            return list(summarize(map(json.dumps, [header, a, b, totals])))

        self.assertEqual(read(first, last)[0]["passed"], 1)
        stage, = first["storage"]
        event, = last["timing_details"]
        for changed in ([], [stage, stage], [dict(stage, version=2)],
                        [dict(stage, intent_sync_us=41)], [dict(stage, wait_to_collect_us=-1)]):
            with self.assertRaises(ValueError):
                read(dict(first, storage=changed), last)
        for changed in (dict(last, failed_begin_us=1), dict(last, timing_events=0),
                        dict(last, missed_slots=0), dict(last, timing_details=[]),
                        dict(last, timing_details=[{}]), dict(last, by_limit=None),
                        dict(last, timing_details=[dict(event, observed_us=49)]),
                        dict(last, timing_details=[dict(event, started_us=-1)]),
                        dict(last, timing_details=[dict(event, planned_us=1)])):
            with self.assertRaises(ValueError):
                read(first, changed)

    def test_prewrite_overrun(self):
        from stream_boundary import prewrite_sample
        phase = dict(stage_us=100, staged_lead_us=50, wait_to_collect_us=30,
                     intent_sync_us=30, window_sync_us=40)
        row = dict(collecting_slack_us=1000, storage=[phase, phase],
                   handoffs=[dict(prior_collecting_slack_us=-150)])
        prior = prewrite_sample(row, 1, False)
        self.assertEqual(prior["stage_begin_slack_us"], 0)
        self.assertEqual(prior["stage_end_slack_us"], -100)
        self.assertEqual(prior["request_slack_us"], -120)
        self.assertEqual(prewrite_sample(row, 2, True)["request_slack_us"], 1030)
        self.assertIsNone(prewrite_sample({}, 1, False))

    def test_prepare_expiration(self):
        from stream_boundary import intent_slack, primary_margins
        marker = dict(version=2, directory_begin_us=30, directory_end_us=110)
        handoff = dict(version=2, prior_observer_us=5, observer_to_prepare_us=5, prepare_us=10,
                       sent_to_queue_us=10, queue_to_intent_us=10, observer_to_intent_us=35,
                       intent_begin_us=40, intent_us=130, ready_us=180, guard_us=200)

        def path(budget):
            item = dict(handoff, prior_durable_slack_us=budget, grant_slack_us=budget-200)
            return intent_slack(item, marker)

        expected = ("durable", "observed", "preparing", "prepare_sent", "queued", "intent_begin",
                    "directory_begin", "directory_end", "intent_end", "both", "guard", "positive")
        rows = [path(t) for t in (0, 5, 10, 20, 30, 40, 70, 150, 170, 180, 200, 201)]
        for row, stage in zip(rows, expected):
            self.assertEqual(primary_margins([row])["first_nonpositive"], {stage: 1})
        combined = primary_margins(rows)
        self.assertEqual(combined["late_branches"], {"both": 9, "ready": 1, "neither": 2})
        self.assertEqual(combined["stages"]["guard"]["positive"], 1)

    def test_sync_spans(self):
        header = dict(rounds=1, max_first_start_us=80, mode="follow", sha256={})
        trace = ("cut_failure 2 timing -70 1 1 1 0\n"
                 "prior_cut_us 1 430 100 200 70 80 130\n"
                 "primary_cut_us 1 430 100 200 70 80 5\n"
                 "handoff_us 2 130 40 170 120 200 -70\n"
                 "intent_work_us 2 10 20 30 0 80\n"
                 "storage_us 1 900 500 520 100 280\n")
        save = "save_sync_us 1 5 76 100 180\n"
        marker = "marker_sync_us 2 -1 -1 30 110\n"
        totals = dict(counts=dict(no_cut=1), passed=0, checks_pass=False)

        def attempt(spans):
            item = dict(parse("no_cut", 3, 80), index=0, exit=3)
            validate_trace(item, trace, "follow")
            validate_handoffs(item, trace + spans, "follow")
            return item

        def report(item):
            return next(summarize(map(json.dumps, (header, item, totals)), timing=True, sync_threshold_us=70))

        item = attempt(save + marker)
        from stream_boundary import intent_slack
        handoff, = item["handoffs"]
        span, = item["barriers"]["marker"]
        margins = intent_slack(handoff, span)
        self.assertEqual(margins, dict(durable=130, observed=125, preparing=120, prepare_sent=110,
                                      queued=100, intent_begin=90,
                                      directory_begin=60, directory_end=-20,
                                      intent_end=-40, ready=10, both=-40, guard=-70))
        self.assertEqual(intent_slack(dict(handoff, ready_us=180), span)["both"], -50)
        for bad in (dict(version=3), dict(directory_end_us=131), dict(directory_begin_us=True)):
            with self.assertRaises(ValueError):
                intent_slack(handoff, dict(span, **bad))
        for bad in (dict(guard_us=169, grant_slack_us=-39), dict(grant_slack_us=0)):
            with self.assertRaises(ValueError):
                intent_slack(dict(handoff, **bad), span)
        lines = map(json.dumps, (header, item, totals))
        primary, = next(summarize(lines, trace_slack=True))["primary_intent_slack"]
        self.assertEqual(primary["version"], 2)
        self.assertEqual(primary["stages"]["directory_end"]["positive"], 0)
        self.assertEqual(primary["stages"]["guard"]["median_us"], -70)
        self.assertEqual(primary["first_nonpositive"], {"directory_end": 1})
        self.assertEqual(primary["late_branches"], {"intent_end": 1})
        costs, = report(item)["save_latency"]
        self.assertEqual(costs["intent_directory"], latency_stats([80], 70))
        self.assertEqual(costs["intent_queue"], latency_stats([10], 70))
        self.assertEqual(costs["file_end_to_queue"], latency_stats([154], 70))
        self.assertNotIn("hint_to_entry_us", costs)
        for path, values, kind in ((0, "0 -1 -1 -1", "unarmed"), (1, "30 30 -1 -1", "unseen"),
                                   (1, "20 30 5 27", "parked"), (2, "100 30 7 -1", "active")):
            captured = attempt(save + marker + f"intent_wake 2 {path}\nintent_hint_us 2 {values}\n")
            phases, = report(captured)["save_latency"]
            self.assertEqual(phases["intent_queue_hint_" + kind], latency_stats([10], 70))
            if kind == "active":
                self.assertEqual(phases["hint_to_entry_us"], latency_stats([7], 70))
        # Prior save lasts 200 us. Queue is 30 us later. Only 76..84 us
        # after save start is a verified pre-seal hint interval.
        sealed = ("image_bytes 1 333 4096 4096 4046 8 8\n"
                  "save_sync_us 1 5 76 -1 -1\nseal_sync_us 1 84 164 80 5000 1 0\n")
        base = trace.replace("200 70 80", "200 70 0")
        reused = (base.replace("30 0 80", "30 80 0").replace("520 100 280", "520 0 0")
                  + "intent_stage 1 reuse_4k -1\n" + sealed
                  + "marker_sync_us 2 30 110 -1 -1\nmarker_rewrite_us 2\n")
        captured = dict(parse("no_cut", 3, 80), index=0, exit=3)
        validate_trace(captured, reused, "follow")
        validate_handoffs(captured, reused, "follow")
        phases, = report(captured)["save_latency"]
        self.assertNotIn("intent_directory", phases)
        self.assertEqual(phases["intent_rewrite"], latency_stats([80], 70))
        margins = intent_slack(captured["handoffs"][0], captured["barriers"]["marker"][0])
        self.assertEqual(margins["rewrite_end"], -20)
        for bad in (reused.replace("reuse_4k", "single"), reused.replace("520 0", "520 1"),
                    reused.replace("marker_rewrite_us 2", ""), reused + "marker_rewrite_us 2\n",
                    reused.replace("30 110 -1 -1", "30 110 0 0"), reused.replace("30 110", "-1 -1")):
            probe = dict(parse("no_cut", 3, 80), index=0, exit=3)
            validate_trace(probe, bad, "follow")
            with self.assertRaises(ValueError):
                validate_handoffs(probe, bad, "follow")
        for delay in (146, 150, 154):
            captured = dict(parse("no_cut", 3, 80), index=0, exit=3)
            validate_trace(captured, base, "follow")
            event = f"intent_wake 2 2\nintent_hint_us 2 100 {delay} 12 -1\n"
            validate_handoffs(captured, base + sealed + marker + event, "follow")
            phases, = report(captured)["save_latency"]
            self.assertEqual(phases["file_end_to_hint"], latency_stats([154-delay], 70))
            self.assertEqual(phases["hint_to_seal_sync"], latency_stats([delay-146], 70))
            for bad in (145, 155):
                captured["handoffs"][0]["intent_hint"]["to_queue_us"] = bad
                with self.assertRaisesRegex(ValueError, "seal interval"):
                    report(captured)
            with self.assertRaisesRegex(ValueError, "seal interval"):
                attempt(save + marker + event)
        self.assertEqual(costs["intent_non_sync"], latency_stats([50], 70))
        joined, = report(item)["handoff_sync"]
        self.assertEqual(joined, dict(side="single", layout="a", version=1,
                                     prewrite_bucket="at_least", prewrite=latency_stats([100], 70),
                                     file=latency_stats([70], 70), directory=latency_stats([80], 70)))
        for value, bucket in ((69, "below"), (70, "at_least")):
            phase = dict(item["storage"][0], intent_sync_us=value)
            sample, = report(dict(item, storage=[phase]))["handoff_sync"]
            self.assertEqual(sample["prewrite_bucket"], bucket)
        for update in (dict(queue_to_intent_us=11), dict(prepare_us=True),
                       dict(prior_observer_us=-1), dict(observer_to_intent_us=0),
                       dict(observer_to_intent_us=35.0), dict(sent_to_queue_us=None),
                       dict(ready_us=29, intent_after_ready_us=141)):
            with self.assertRaises(ValueError):
                report(dict(item, handoffs=[dict(item["handoffs"][0], **update)]))
        incomplete = item["handoffs"][0].copy()
        del incomplete["intent_file_sync_us"], incomplete["intent_directory_sync_us"]
        with self.assertRaises(ValueError):
            probe = dict(item, handoffs=[incomplete])
            del probe["barriers"]
            report(probe)
        # Directory sync spans 70..150 after the prior durable cut.
        # Use measured duration even if truncated endpoints differ by 81.
        for ready, remaining in ((40, 80), (70, 80), (120, 30), (150, 0), (180, 0)):
            shifted = dict(item["handoffs"][0], ready_us=ready, intent_after_ready_us=max(0, 170-ready))
            shifted_costs, = report(dict(item, handoffs=[shifted]))["save_latency"]
            self.assertEqual(shifted_costs["intent_directory_after_ready"], latency_stats([remaining], 70))
        rounded = attempt(save + marker.replace("30 110", "29 110"))
        earlier = dict(rounded["handoffs"][0], ready_us=40, intent_after_ready_us=130)
        duration, = report(dict(rounded, handoffs=[earlier]))["save_latency"]
        self.assertEqual(duration["intent_directory_after_ready"], latency_stats([80], 70))
        for wrong in (True, -1, 201):
            with self.assertRaises(ValueError):
                report(dict(item, handoffs=[dict(item["handoffs"][0], ready_us=wrong)]))
        for wrong in (True, 49, 51, None):
            with self.assertRaises(ValueError):
                report(dict(item, handoffs=[dict(item["handoffs"][0], intent_after_ready_us=wrong)]))
        self.assertEqual(costs["request_to_guard"], latency_stats([520 + 100 + 200 + 200], 70))
        self.assertNotIn("after_forced_prewrite", costs)
        for at in (899, 900, 901):
            probe = dict(item, storage=[dict(item["storage"][0], wait_to_collect_us=at)])
            costs, = report(probe)["save_latency"]
            if at < 900:
                self.assertNotIn("after_forced_prewrite", costs)
            else:
                self.assertEqual(costs["after_forced_prewrite"], latency_stats([500], 70))
        for bad in (True, -1, 131, None):
            corrupted = dict(item, handoffs=[dict(item["handoffs"][0], intent_directory_sync_us=bad)])
            with self.assertRaises(ValueError):
                report(corrupted)
        samples = ("save_sync_us_thread 1 70123 1 0 0 2 1\n"
                   "marker_sync_us_thread 2 -1 -1 -1 22100 3 0\n")
        traced = attempt(save + marker + samples)
        stats = report(traced)["checkpoint_sync"][0]["activity"]
        self.assertEqual(stats["file"]["at_least"], dict(count=1, median_cpu_ns=70123,
                         median_wall_minus_cpu_ns=0, voluntary=1, involuntary=0))
        self.assertEqual(stats["directory"]["at_least"]["involuntary"], 1)
        self.assertIsNone(traced["sync_activity"]["marker"][0]["file"])
        for bad in (samples + samples, samples.splitlines()[0], samples.replace("70123", "71000"),
                    samples.replace("70123", "-1"), samples.replace("thread 1", "thread 2"),
                    samples.replace("-1 -1 -1", "0 0 0")):
            with self.assertRaises(ValueError):
                attempt(save + marker + bad)
        with self.assertRaises(ValueError):
            attempt(samples)
        traced["sync_activity"]["save"][0]["file"]["voluntary"] = True
        with self.assertRaises(ValueError):
            report(traced)
        prior = report(item)["checkpoint_sync"][0]["prewrite"]["at_least"]
        self.assertEqual(prior["stage_end_to_file_us"]["median"], 605)
        self.assertEqual(prior["stage_begin_slack_us"]["median"], 430 + 900)
        self.assertEqual(prior["stage_end_slack_us"]["median"], 430 + 500)
        self.assertEqual(prior["request_slack_us"]["median"], 430 + 520)
        self.assertEqual(report(item)["crossed_barriers"],
                         {"single/primary": {"intent_directory_sync": 1}})
        self.assertNotIn("crossed_barriers", report(attempt("")))
        for slack, phase in ((5, "before_file"), (6, "file_sync"), (76, "file_sync"),
                             (77, "before_directory"), (180, "directory_sync"), (181, "after_directory")):
            row = dict(item, prior_collecting_slack_us=100+slack)
            self.assertEqual(crossed_barrier(row, "save"), "save_" + phase)
        for bad in (save, marker, save + save + marker, save + marker.replace("2 ", "3 "),
                    save.replace("5 76", "-1 -1") + marker, save.replace("76", "77") + marker,
                    save.replace("100 180", "70 150") + marker, save + marker.replace("30 110", "60 140"),
                    save + marker.replace("-1 -1", "10 -1")):
            with self.assertRaises(ValueError):
                attempt(bad)
        item["barriers"]["save"][0]["file_end_us"] = 74
        with self.assertRaises(ValueError):
            report(item)

        hot = dict(parse(self.sample, 0, 80), index=0, exit=0)
        validate_trace(hot, "reap_us 90 1100 310", "hot")
        validate_handoffs(hot, "storage_us 1 900 500 520 100 280 110\n"
                          "save_sync_us 1 10 130 140 200", "hot")
        self.assertIsNone(crossed_barrier(hot, "intent"))
        batch = (dict(rounds=1, max_first_start_us=80, mode="hot", sha256={}), hot,
                 dict(counts=dict(resumed=1), passed=1, checks_pass=True))
        report = next(summarize(map(json.dumps, batch), sync_threshold_us=120))
        prewrite = report["checkpoint_sync"][0]["prewrite"]["at_least"]
        self.assertEqual(prewrite["stage_end_to_file_us"], dict(count=1, minimum=810, median=810, maximum=810))
        self.assertEqual(prewrite["pending_us"]["median"], 20)
        self.assertEqual(prewrite["stage_begin_slack_us"]["minimum"], hot["collecting_slack_us"] + 900)
        self.assertEqual(prewrite["stage_end_slack_us"]["maximum"], hot["collecting_slack_us"] + 500)
        self.assertEqual(prewrite["request_slack_us"]["median"], hot["collecting_slack_us"] + 520)
        costs, = report["save_latency"]
        self.assertEqual(costs["wait_to_collect"]["max_us"], 520)
        self.assertEqual(costs["request_to_durable"]["max_us"], 520 + 300 + 200)
        self.assertEqual(prewrite["reserve_offset_us"]["median"], 110)
        self.assertEqual(prewrite["reservation_us"]["median"], 290)
        hot["storage"][0]["reserve_offset_us"] = True
        with self.assertRaises(ValueError):
            next(summarize(map(json.dumps, batch), sync_threshold_us=120))
        hot["storage"][0]["reserve_offset_us"] = 110
        hot["collecting_slack_us"] = 430
        self.assertEqual(crossed_barrier(hot, "save"), "save_file_sync")

    def test_save_percentiles(self):
        self.assertEqual(latency_stats(range(100, 0, -1), 99),
                         dict(observed=100, p50_us=50, p95_us=95, p99_us=99, max_us=100, at_least=2))

    def test_checkpoint_sync(self):
        header = dict(rounds=2, max_first_start_us=80, mode="follow", sha256={})
        first = dict(parse(self.sample, 0, 80), index=0, exit=0)
        validate_trace(first, "reap_us 90 1100 310", "follow")
        evidence = ("primary_cut_us 1 2200 100 1200 220 900 30\n"
                    "handoff_us 2 900 30 380 400 430 470\n")
        validate_handoffs(first, evidence + "primary_cut_us 2 950 20 80 30 40 78\n"
                          "handoff_us 3 850 80 710 560 810 40", "follow")
        last = dict(parse("no_cut", 3, 80), index=1, exit=3)
        validate_trace(last, "cut_failure 2 timing 470 1 1 1 0\n"
                       "prior_cut_us 1 2200 100 1200 120 900 900", "follow")
        validate_handoffs(last, evidence.replace("220 900", "120 900"), "follow")
        totals = dict(counts=dict(no_cut=1, resumed=1), passed=1, checks_pass=False)

        def read(a, b, threshold=120):
            rows = map(json.dumps, (header, a, b, totals))
            return next(summarize(rows, sync_threshold_us=threshold))

        self.assertNotIn("checkpoint_sync", read(first, last, None))
        report = read(first, last)
        costs, = report["save_latency"]
        # Two first windows, one second window and one target. The failed
        # attempt contributes only its completed first window.
        self.assertEqual(costs["save"], dict(observed=4, p50_us=200, p95_us=1200,
                                              p99_us=1200, max_us=1200, at_least=3))
        self.assertEqual(costs["file"]["p99_us"], 220)
        self.assertEqual(costs["directory"]["observed"], 4)
        self.assertNotIn("seal", costs)
        self.assertNotIn("request_to_durable", costs)
        a, b, c = report["checkpoint_sync"]
        self.assertEqual([(r["version"], r["target"], r["saves"]) for r in (a, b, c)],
                         [(1, False, 2), (2, False, 1), (3, True, 1)])
        self.assertEqual(a["file"], dict(median_us=170, max_us=220, at_least=2))
        self.assertEqual(b["directory"]["at_least"], 0)
        self.assertEqual(c["file"]["at_least"], 1)
        self.assertNotIn("activity", a)
        self.assertEqual(a["prewrite"]["at_least"], dict(saves=2, traced=0))
        phases = [dict(version=i, stage_us=400, staged_lead_us=20*i, wait_to_collect_us=30,
                       intent_sync_us=40, window_sync_us=250) for i in (1, 2, 3)]
        observed = dict(first, storage=phases)
        mixed = read(observed, last, 220)
        p, q, r = mixed["checkpoint_sync"]
        # A legacy row has no request timestamp. Do not synthesize zero waits.
        costs, = mixed["save_latency"]
        self.assertEqual(costs["wait_to_collect"]["observed"], 3)
        self.assertEqual(costs["request_to_guard"]["observed"], 2)
        self.assertNotIn("intent_directory", costs)
        self.assertNotIn("intent_queue", costs)
        self.assertNotIn("handoff_sync", mixed)
        self.assertEqual(costs["request_to_durable"],
                         dict(observed=3, p50_us=530, p95_us=1330, p99_us=1330,
                              max_us=1330, at_least=2))
        failed = dict(last, storage=[dict(phases[0], wait_to_collect_us=700)])
        costs, = read(observed, failed, 220)["save_latency"]
        self.assertEqual(costs["request_to_durable"]["observed"], 4)
        self.assertEqual(costs["request_to_durable"]["max_us"], 2000)
        self.assertEqual(p["prewrite"]["below"], dict(saves=1, traced=0))
        self.assertEqual(p["prewrite"]["at_least"]["pending_us"]["median"], 10)
        self.assertEqual(q["prewrite"]["below"]["pending"], 0)
        self.assertEqual(r["prewrite"]["below"]["staged_lead_us"]["minimum"], 60)
        self.assertNotIn("stage_end_to_file_us", r["prewrite"]["below"])
        with self.assertRaises(ValueError):
            read(dict(first, storage=list(reversed(phases))), last)
        with self.assertRaises(ValueError):
            read(dict(first, storage=phases[:2]), last)
        with self.assertRaises(ValueError):
            read(first, last, 0)
        prior, second = first["handoffs"]
        for change in (dict(version=3), dict(prior_save_us=1199), dict(prior_directory_sync_us=981),
                       dict(prior_file_sync_us=True), dict(grant_slack_us=0)):
            with self.assertRaises(ValueError):
                read(dict(first, handoffs=[dict(prior, **change), second]), last)
        with self.assertRaises(ValueError):
            read(dict(first, handoffs=[second]), last)
        with self.assertRaises(ValueError):
            read(first, dict(result="no_cut", index=1, exit=3, passed=False))

    def test_layout_profiles(self):
        from stream_profiles import compare, distribution
        from stream_takeover import trial
        self.assertEqual(distribution([1, 3, 2] + [4]*16 + [7])["p95"], 4)
        header = dict(rounds=8, max_first_start_us=80, mode="hot", device=1,
                      sha256=dict(binary="probe", binary_b="probe", processes="x", alternate_processes="y"))
        rows = []
        for i in range(8):
            _, _, tags = trial(i, True, True, "hot")
            if i == 0:
                item = dict(parse("no_cut", 3, 80), index=i, exit=3, **tags)
                validate_trace(item, "cut_failure 1 timing 50 2 2 2 0 0 2 0 0 0 0 0 0 0\n"
                               "cut_timing 1 0\ncut_event group/a/0 missed_slot 0 -1 -1 50 50\n"
                               "cut_event group/a/1 missed_slot 80 -1 -1 130 130\n", "hot")
            else:
                item = dict(parse(self.sample, 0, 80), index=i, exit=0, **tags)
                validate_trace(item, "reap_us 90 1100 310", "hot")
                if i == 1:
                    validate_handoffs(item, "storage_us 1 500 300 5 20 160", "hot")
            rows.append(item)
        totals = dict(counts=dict(no_cut=1, resumed=7), passed=7, checks_pass=False)
        batch = [header, *rows, totals]
        reverse = dict(header, sha256=dict(header["sha256"], processes="y", alternate_processes="x"))
        result = compare(map(json.dumps, batch + [reverse, *rows, totals]))
        for key in ("x", "y"):
            self.assertEqual(result[key]["attempts"], 8)
            self.assertEqual(result[key]["passed"], 7)
            self.assertEqual(result[key]["timing_attempts"], {"group/a": 1})
            self.assertEqual(result[key]["timing_events"], {"group/a": 2})
            self.assertEqual(result[key]["first_window_missed_by_node"], {"group/a": 2})
            self.assertEqual(result[key]["opening_missed_by_node"], {"group/a": 1})
            self.assertEqual(result[key]["first_window"],
                             dict(traced_failures=1, missed_slots=2, affected=1,
                                  opening_missed=1, opening_affected=1))
            self.assertEqual(result[key]["missed_slot_runs"], {
                "group/a": dict(attempts=1, consecutive_attempts=1, longest=2)})
            self.assertEqual(result[key]["latency"]["save_us"]["n"], 7)
            self.assertEqual(result[key]["latency"]["master_exit_us"], distribution([1100]*7))
            self.assertEqual(result[key]["latency"]["worker_reap_us"], distribution([310]*7))
            # A legacy sample with no storage trace is not a zero wait.
            self.assertEqual(result[key]["latency"]["prewrite_sync_us"], distribution([20]))
            self.assertEqual(result[key]["latency"]["stage_us"], distribution([200]))
            self.assertEqual(result[key]["latency"]["wait_to_collect_us"], distribution([5]))
            self.assertEqual(result[key]["latency"]["request_to_durable_us"], distribution([505]))
            self.assertNotIn("seal_sync_us", result[key]["latency"])
            self.assertEqual(result[key]["latency"]["group_exit_us"], distribution([1410]*7))
            self.assertEqual(result[key]["sync_spikes"], {
                "prewrite_sync_us": dict(observed=1, at_least=0),
                "file_sync_us": dict(observed=7, at_least=0)})
        lower = compare(map(json.dumps, batch + [reverse, *rows, totals]), 20)
        self.assertEqual(lower["x"]["sync_threshold_us"], 20)
        self.assertEqual(lower["x"]["sync_spikes"]["prewrite_sync_us"]["at_least"], 1)
        self.assertEqual(lower["y"]["sync_spikes"]["file_sync_us"]["at_least"], 7)
        with self.assertRaises(ValueError):
            compare(map(json.dumps, batch), 0)
        load = dict(cpus=[8, 9], busy=[8])
        fixed = dict(header, fixed_load=load)
        report, = summarize(map(json.dumps, [fixed, *rows, totals]))
        self.assertEqual(report["fixed_load"], load)
        for bad in (None, {}, dict(load, busy=[9]), dict(load, busy=[8, 8]),
                    dict(load, cpus=[8, 8]), dict(load, cpus=[]), dict(cpus=[0], busy=[False])):
            with self.assertRaises(ValueError):
                list(summarize(map(json.dumps, [dict(header, fixed_load=bad), *rows, totals])))
        for other in (header, dict(header, fixed_load=dict(load, busy=[]))):
            with self.assertRaisesRegex(ValueError, "mixed captures"):
                compare(map(json.dumps, [fixed, *rows, totals, other, *rows, totals]))
        for bad in (dict(header, device=2), dict(header, max_first_start_us=81),
                    dict(header, sha256=dict(header["sha256"], binary_b="other"))):
            with self.assertRaises(ValueError):
                compare(map(json.dumps, batch + [bad, *rows, totals]))
        with self.assertRaises(ValueError):
            compare(map(json.dumps, batch[:-1]))

    def test_single_capture_layout_binding(self):
        import hashlib
        from stream_profiles import single

        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "layout.yaml"
            path.write_bytes(b"kind: Processes\n")
            key = hashlib.sha256(path.read_bytes()).hexdigest()
            header = dict(rounds=2, mode="hot", max_first_start_us=80,
                          sha256=dict(binary="probe", processes=key))
            row = dict(parse(self.sample, 0, 80), index=1, exit=0)
            validate_trace(row, "reap_us 90 1100 310", "hot")
            missing = dict(parse("no_cut", 3, 80), index=0, exit=3)
            validate_trace(missing, "cut_failure 1 timing 50 1 1 1 0 0 1 0 0 0 0 0 0 0\n"
                           "cut_timing 1 0\ncut_event task/0 missed_slot 0 -1 -1 50 60\n", "hot")
            totals = dict(counts=dict(no_cut=1, resumed=1), passed=1, checks_pass=False)
            batch = [header, missing, row, totals]

            def read(rows):
                return single(map(json.dumps, rows), path)[key]

            report = read(batch)
            self.assertEqual((report["attempts"], report["committed"], report["passed"]), (2, 1, 1))
            self.assertEqual(report["capture"], header)
            for bad in ([], batch + batch, batch[:-1], batch[:-1] + [dict(totals, checks_pass=True)],
                        [dict(header, sha256=dict(header["sha256"], binary_b="probe")), *batch[1:]],
                        [dict(header, sha256=dict(header["sha256"], alternate_processes=key)), *batch[1:]]):
                with self.assertRaises(ValueError):
                    read(bad)
            path.write_bytes(b"kind: Changed\n")
            with self.assertRaises(ValueError):
                read(batch)

    def test_presync_during_observed_exit(self):
        from stream_boundary import exit_sample
        from stream_profiles import distribution, profile

        def sample(start, end, wait):
            row = parse(self.sample, 0, 80)
            validate_trace(row, "reap_us 90 1100 310\npromotion_us -1 5 10 20 0 25\n"
                           f"presync_us {start} {end} 1\nmaster_wait_us {wait} 1090\n", "hot")
            return row

        rows = [sample(10, 80, -10), sample(20, 540, 450), sample(100, 540, 550)]
        self.assertEqual([exit_sample(r)[1]["exit_presync_overlap_us"] for r in rows], [0, 450, 440])
        self.assertEqual([exit_sample(r)[1]["exit_before_presync_us"] for r in rows], [0, 0, 10])
        self.assertEqual([exit_sample(r)[1]["exit_presync_to_wait_us"] for r in rows], [0, 0, 100])
        self.assertNotIn("exit_wait_setup_us", exit_sample(rows[0])[1])
        measured = dict(rows[-1], parent_wait=dict(entered_us=570, sampled_us=1095,
                                                   queue_ns=None, activity=None))
        parts = exit_sample(measured)[1]
        self.assertEqual(parts["exit_wait_setup_us"], 20)
        self.assertEqual(parts["exit_before_wait_other_us"], 130)
        fields = ("exit_before_presync_us", "exit_presync_overlap_us", "exit_presync_to_wait_us",
                  "exit_wait_setup_us", "exit_wait_us", "wait_to_reap_us")
        self.assertEqual(sum(parts[k] for k in fields), measured["master_exit_us"])
        latency = profile(rows)["latency"]
        self.assertEqual(latency["standby_presync_us"], distribution([70, 520, 440]))
        self.assertEqual(latency["exit_presync_overlap_us"], distribution([0, 450, 440]))
        self.assertEqual(latency["group_exit_us"], distribution([1410]*3))
        with self.assertRaises(ValueError):
            sample(20, 540, 449)  # standby cannot enter wait before the barrier ends

    def test_presync_during_release(self):
        from stream_profiles import profile
        from stream_boundary import exit_sample

        def sample(job="20 1504", start=30, end=1503, wait=-40, mode="hot"):
            row = parse(self.sample, 0, 80)
            validate_trace(row, "reap_us 90 1100 310\npromotion_us -1 5 10 20 0 25\n"
                           f"master_wait_us {wait} 1090\npresync_job_us {job}\n"
                           f"presync_us {start} {end} 1\npresync_split_us {start} {start}\n", mode)
            return row

        row = sample()
        d = exit_sample(row)[1]
        for name, expected in (("presync_dispatch_us", 10), ("exit_presync_overlap_us", 1100),
                               ("wait_presync_overlap_us", 1090), ("worker_presync_overlap_us", 310),
                               ("presync_after_group_us", 3), ("group_to_barriers_us", 3),
                               ("presync_join_delay_us", 1)):
            self.assertEqual(d[name], expected)
        self.assertNotIn("exit_presync_to_wait_us", d)
        delayed = exit_sample(sample(start=1501))[1]
        self.assertEqual(delayed["presync_after_group_us"], 2)
        self.assertEqual(delayed["exit_presync_overlap_us"], 0)
        self.assertEqual(delayed["worker_presync_overlap_us"], 0)
        self.assertEqual(delayed["group_to_barriers_us"], 3)
        report = profile([row, sample(end=700)])
        self.assertEqual(report["exit_by_presync"]["during_release"]["committed"], 2)
        self.assertEqual(report["latency"]["exit_to_release_us"]["median"], 1415)
        for bad in ("20", "20 1506", "20 1499", "20 1502", "31 1504", "-1 1504",
                    "20 1504\npresync_job_us 20 1504"):
            with self.assertRaises(ValueError):
                sample(bad)
        with self.assertRaises(ValueError):
            sample(wait=-71)
        with self.assertRaises(ValueError):
            sample(mode="paired")

    def test_individual_standby_barriers(self):
        from stream_boundary import exit_sample
        from stream_profiles import profile

        def sample(parts):
            row = parse(self.sample, 0, 80)
            validate_trace(row, "reap_us 90 1100 310\npromotion_us -1 5 10 20 0 25\n"
                           "master_wait_us 600 1090\n" + parts, "hot")
            return row

        early = "presync_us 10 540 1\n"
        both = sample(early + "presync_split_us 100 115\n")
        d = exit_sample(both)[1]
        self.assertEqual([d[k] for k in ("presync_image_us", "presync_gap_us", "presync_directory_us")],
                         [90, 15, 425])
        parts = ("exit_image_overlap_us", "exit_gap_overlap_us", "exit_directory_overlap_us",
                 "exit_before_wait_other_us", "exit_wait_us", "wait_to_reap_us")
        self.assertEqual([d[k] for k in parts], [10, 15, 425, 150, 490, 10])
        self.assertEqual(sum(d[k] for k in parts), both["master_exit_us"])
        directory = sample(early + "presync_split_us -1 10\nload_image_us 1 25\n")
        late = sample("load_image_us 0 0\n")
        summary = profile([both, directory, late, sample(early), dict(result="no_cut")])
        groups = summary["exit_by_presync"]
        self.assertEqual(set(groups), {"serial", "directory", "combined_only", "unobserved"})
        self.assertEqual(sum(g["committed"] for g in groups.values()), summary["committed"])
        self.assertEqual(sum(g["passed"] for g in groups.values()), summary["passed"])
        self.assertNotIn("standby_presync_us", groups["unobserved"]["latency"])
        self.assertNotIn("presync_image_us", groups["combined_only"]["latency"])
        report = summary["latency"]
        self.assertEqual(report["presync_image_us"]["n"], 1)
        self.assertEqual(report["presync_directory_us"]["n"], 2)
        self.assertEqual(report["load_image_us"]["n"], 2)
        self.assertEqual(report["load_image_us"]["maximum"], 24)
        self.assertEqual(report["exit_wait_us"]["n"], 4)
        for bad in ("presync_split_us 10 10", early + "presync_split_us 5 10",
                    early + "presync_split_us -1 11", early + "presync_split_us 160 150",
                    early + "presync_split_us 15 541", early + "presync_split_us 20 20\npresync_split_us 20 20",
                    "load_image_us 0 26", "load_image_us 5 4", "load_image_us 1 2\nload_image_us 1 2"):
            with self.assertRaises(ValueError):
                sample(bad)

    def test_parallel_standby_barriers(self):
        from stream_boundary import exit_sample

        def sample(parts):
            row = parse(self.sample, 0, 80)
            validate_trace(row, "reap_us 90 1100 310\npromotion_us -1 5 10 20 0 25\n"
                           "master_wait_us 600 1090\npresync_us 10 540 1\npresync_pair_us " + parts, "hot")
            return exit_sample(row)[1]

        for stamps, common, gap in (("10 300 100 540", 200, 0), ("90 540 10 220", 130, 0),
                                    ("10 540 90 300", 210, 0), ("310 540 10 300", 0, 10),
                                    ("10 80 90 540", 0, 10), ("10 540 10 540", 530, 0)):
            d = sample(stamps)
            self.assertEqual(d["presync_concurrent_us"], common)
            self.assertEqual(d["presync_gap_us"], gap)
            self.assertEqual(d["exit_directory_overlap_us"] + d["exit_image_overlap_us"]
                             - d["exit_concurrent_us"] + d["exit_gap_overlap_us"], 450)
        for bad in ("10 9 90 540", "10 540 91 90", "10 70 90 541", "11 70 90 540",
                    "10 540 10", "10 540 11 90\npresync_pair_us 10 540 11 90",
                    "10 540 11 90\npresync_split_us 10 10"):
            with self.assertRaises(ValueError):
                sample(bad)

    def test_sync_spikes(self):
        from stream_profiles import profile
        item = dict(result="rejected", passed=False, collect_us=120, save_us=6000, file_sync_us=2500,
                    intent_us=-1, master_exit_us=3000, worker_reap_us=40,
                    barriers=dict(save=[dict(seal=dict(elapsed_us=2000))]))
        short = dict(item, master_exit_us=30, worker_reap_us=500,
                     standby_intent=dict(directory_begin_us=100, directory_end_us=2099))
        result = profile([dict(result="no_cut"), item, short])
        self.assertEqual(result["latency"]["group_exit_us"]["maximum"], 3040)
        self.assertEqual(result["sync_spikes"]["seal_sync_us"], dict(observed=2, at_least=2))
        self.assertEqual(result["sync_spikes"]["intent_directory_us"], dict(observed=1, at_least=0))
        self.assertNotIn("prewrite_sync_us", result["sync_spikes"])

    def test_missed_slot_runs(self):
        from stream_profiles import profile

        def missed(*ticks):
            return dict(result="no_cut", timing_details=[
                dict(task=f"source/{i}", constraint="missed_slot") for i in ticks])

        first = missed(4, 1, 4, 3, 6)
        first["timing_details"].append(dict(task="source/2", constraint="deadline"))
        result = profile([first, missed(7, 9), dict(result="no_cut")])
        self.assertEqual(result["missed_slot_runs"], {
            "source": dict(attempts=2, consecutive_attempts=1, longest=2)})
        self.assertEqual(result["timing_events"], {"source": 8})

    def test_initial_misses(self):
        from stream_profiles import profile
        first = dict(result="no_cut", failed_version=1, failed_begin_us=0, timing_details=[
            dict(task="a/0", constraint="budget", planned_us=0),
            dict(task="a/1", constraint="missed_slot", planned_us=50),
            dict(task="b/0", constraint="missed_slot", planned_us=0)])
        result = profile([first, dict(first, failed_version=2, failed_begin_us=100)])
        self.assertEqual(result["first_window_missed_by_node"], {"a": 1, "b": 1})
        self.assertEqual(result["opening_missed_by_node"], {"b": 1})
        self.assertEqual(result["timing_events"], {"a": 4, "b": 2})

    def test_timing_offsets(self):
        header = dict(rounds=4, max_first_start_us=80, mode="paired", sha256={})
        rows = []
        for i, (version, begin, planned) in enumerate(((1, 0, 0), (2, 95000, 100000), (1, 0, 0))):
            offset = planned - begin
            item = dict(parse("no_cut", 3, 80), index=i, exit=3)
            text = (f"cut_failure {version} timing 50 1 1 1 {offset} 0 1 0 0 0 0 0 0 0\n"
                    f"cut_timing {version} {begin}\n"
                    f"cut_event source/0 missed_slot {planned} -1 -1 {planned+50} {planned+50}\n")
            if version == 2:
                text += "prior_cut_us 1 2000 250 1500 550 700 250"
            validate_trace(item, text, "paired")
            rows.append(item)
        rows.append(dict(parse("no_cut", 3, 80), index=3, exit=3))
        totals = dict(counts=dict(no_cut=4), passed=0, checks_pass=False)
        capture = list(map(json.dumps, [header, *rows, totals]))
        self.assertNotIn("timing", next(summarize(capture)))
        report, = summarize(capture, timing=True)
        self.assertEqual((report["no_cut"], report["traced_windows"]), (4, 3))
        self.assertEqual(report["timing"], [
            dict(version=1, offset_us=0, constraint="missed_slot", task="source/0", count=2),
            dict(version=2, offset_us=5000, constraint="missed_slot", task="source/0", count=1)])

    def test_exit_usage(self):
        trace = "reap_us 90 1100 310\n"
        line = "exit_usage 300 7 1 500 0 8 120 4000 860 8 1 502 0 8 120 4000\n"
        row = dict(parse(self.sample, 0, 80), index=0, exit=0)
        validate_trace(row, trace + line, "hot")
        self.assertEqual(row["exit_usage"]["before"]["cpu_us"], 300)
        self.assertEqual(row["exit_usage"]["after"]["cpu_us"], 860)
        header = dict(rounds=1, max_first_start_us=80, mode="hot", sha256={})
        totals = dict(counts=dict(resumed=1), passed=1, checks_pass=True)

        def read(record):
            return next(summarize(map(json.dumps, (header, record, totals)), trace_slack=True))
        self.assertEqual(read(row)["passed"], 1)
        for bad in (line + line, line.replace("860", "299"), line.replace("860", "-1"),
                    line.replace("860 8", "860"), line.replace("502", "499")):
            with self.assertRaises(ValueError):
                validate_trace(parse(self.sample, 0, 80), trace + bad, "hot")
        with self.assertRaises(ValueError):
            validate_trace(parse("no_cut", 3, 80), line, "hot")
        for bad in ({}, None, {"after": {}}, {"before": [], "after": []}):
            with self.assertRaises(ValueError):
                read(dict(row, exit_usage=bad))
        for value in (True, 299, -1, 1000.5):
            row["exit_usage"]["after"]["cpu_us"] = value
            with self.assertRaises(ValueError):
                read(row)

    def test_master_footprint(self):
        from stream_takeover import check_footprint
        line = "master_footprint 80 2 82000 5400 68 60 18\n"
        base = "reap_us 80 1100 320\n"
        trace = parse(self.sample, 0, 80)
        validate_trace(trace, base + line, "hot")
        self.assertEqual(trace["master_footprint"]["pte_kib"], 68)
        check_footprint(trace, True)
        with self.assertRaises(ValueError):
            check_footprint(parse(self.sample, 0, 80), True)
        for bad in (line + line, line.replace("80 ", "81 "), line.replace("2 ", "0 "),
                    line.replace("68 ", ""), line.replace("82000", "5000")):
            with self.assertRaises(ValueError):
                validate_trace(parse(self.sample, 0, 80), base + bad, "hot")
        with self.assertRaises(ValueError):
            validate_trace(parse("no_cut", 3, 80), line, "hot")

    def test_worker_exit_inventory(self):
        first = "worker_exit 1 2 2 220 -9\n"
        last = "worker_exit 2 2 1 310 1\n"
        total = "reap_us 90 1100 310\n"
        record = parse(self.sample, 0, 80)
        validate_trace(record, first + last + total, "hot")
        self.assertEqual(record["worker_exits"][1],
                         dict(order=2, count=2, domain=1, after_master_us=310, code=1))
        for invalid in (last, first, first + first, last + first,
                        *(first + "worker_exit " + fields + "\n" for fields in (
                            "2 2 1 219 0", "2 2 1 311 -9", "2 2 2 222 -9", "2 2 3 250 0",
                            "2 3 1 310 1", "2 2 1 310 -65", "2 2 1 310 256", "2 2 1 310"))):
            with self.assertRaises(ValueError):
                validate_trace(parse(self.sample, 0, 80), total + invalid, "hot")
        with self.assertRaises(ValueError):
            validate_trace(parse("no_cut", 3, 80), first + last, "hot")

    def test_exit_margins(self):
        from stream_boundary import exit_sample, exit_stats
        trace = ("worker_exit 1 2 2 220 -9\nworker_exit 2 2 1 300 1\nreap_us 90 1100 310\n"
                 "master_footprint 80 2 82000 5400 68 60 18\n"
                 "exit_usage 300 7 1 500 0 8 120 4000 860 8 1 502 0 8 120 4000\n")
        row = dict(parse(self.sample, 0, 80), index=0, exit=0)
        validate_trace(row, trace, "hot")
        header = dict(rounds=1, max_first_start_us=80, mode="hot", sha256={}, audit_master=True)
        totals = dict(counts=dict(resumed=1), passed=1, checks_pass=True)

        def read(flag):
            batch = (dict(header, audit_master=flag), row, totals)
            return next(summarize(map(json.dumps, batch), exits=True))["exits"][0]

        group = read(True)
        self.assertEqual(group["margin"], {"remaining": 1})
        for key, value in (("master_elapsed_us", 80), ("master_cpu_us", 560), ("first_worker_us", 220),
                           ("remaining_workers_us", 80), ("group_empty_us", 10)):
            self.assertEqual(group["metrics"][key]["median"], value)
        self.assertEqual(group["metrics"]["master_minor_faults"]["median"], 2)
        self.assertEqual(group["metrics"]["master_voluntary"]["median"], 1)
        self.assertNotIn("master_to_notice_us", group["metrics"])
        for notice in (-1, 0, 600, 1100):
            stage, observed = exit_sample(dict(row, promotion={"loss_notice_us": notice}))
            self.assertEqual(stage, "remaining")
            if notice < 0:
                self.assertNotIn("notice_to_reap_us", observed)
                self.assertNotIn("commit_to_notice_us", observed)
                self.assertNotIn("notice_slack_us", observed)
            else:
                self.assertEqual(observed["master_to_notice_us"], notice)
                self.assertEqual(observed["notice_to_reap_us"], 1100-notice)
                self.assertEqual(observed["commit_to_notice_us"], 90+notice)
                self.assertEqual(observed["notice_slack_us"], row["release_slack_us"]+1410-notice)
        for flag in (0, 1, None, False):
            with self.assertRaises(ValueError):
                read(flag)
        for slack, stage in ((-1500, "already_expired"), (-1410, "observer"), (-310, "master"),
                             (-90, "first_worker"), (-10, "remaining_workers"), (0, "group_empty")):
            self.assertEqual(exit_sample(dict(row, release_slack_us=slack))[0], stage)
        legacy = {k: v for k, v in row.items() if k not in ("worker_exits", "master_footprint", "exit_usage")}
        mixed = exit_stats(map(exit_sample, [row, dict(legacy, release_slack_us=0), {"result": "no_cut"}]))
        self.assertEqual(mixed["margin"], dict(remaining=1, untraced_workers=1, no_cut=1))
        self.assertEqual(mixed["metrics"]["master_threads"]["observed"], 1)
        self.assertEqual(mixed["metrics"]["reap_us"]["observed"], 2)

    def test_retiring_planner_hint(self):
        header = dict(rounds=1, max_first_start_us=80, mode="hot", sha256={})
        totals = dict(counts=dict(resumed=1), passed=1, checks_pass=True)

        def read(row):
            return next(summarize(map(json.dumps, (header, row, totals)), exits=True))

        def capture(fields):
            row = dict(parse(self.sample, 0, 80), index=0, exit=0)
            validate_trace(row, "reap_us 90 1100 310", "hot")
            validate_handoffs(row, "retiring_hint_us " + fields, "hot")
            return row

        for fields, state in (("0 -1 -1 -1", "off"), ("100 60 -1 -1", "unseen"),
                              ("50 60 50 -1", "entered"), ("50 60 10 55", "parked")):
            row = capture("1 30 " + fields)
            sample, = read(row)["retiring_hints"]
            self.assertEqual((sample["state"], sample["version"]), (state, 1))
            self.assertEqual(sample["metrics"]["sample_to_exit_us"]["median"], 30)
            self.assertEqual(sample["metrics"]["commit_to_sample_us"]["median"], 60)
            row["retiring_hint"]["version"] = True
            with self.assertRaises(ValueError):
                read(row)
            del row["retiring_hint"]
            self.assertNotIn("retiring_hints", read(row))
        for fields in ("2 30 50 60 10 55", "1 91 50 60 10 55", "1 -1 50 60 10 55", "1 30 50 60",
                       "1 30 0 0 -1 -1", "1 30 50 60 61 -1", "1 30 50 60 20 49", "1 30 50 60 -1 60",
                       "1 30 50 60 20 61", "1 30 50 100 10 55", "1 30 1001 60 10 -1",
                       "1 30 50 60 10 55\nretiring_hint_us 1 30 50 60 10 55"):
            with self.assertRaises(ValueError):
                capture(fields)
        with self.assertRaises(ValueError):
            validate_handoffs(parse("no_cut", 3, 80), "retiring_hint_us 1 0 0 -1 -1 -1", "hot")

    def test_worker_wait_by_restore_margin(self):
        trace = ("worker_exit 1 2 2 220 -9\nworker_exit 2 2 1 300 1\n"
                 "reap_us 90 1100 310\npromotion_us -1 5 10 20 140 25\n")
        item = dict(parse(self.sample, 0, 80), index=0, exit=0)
        validate_trace(item, trace, "hot")
        legacy = dict(item, index=1, collecting_slack_us=3300, release_slack_us=1300, remaining_us=635)
        del legacy["worker_exits"]
        header = dict(rounds=2, max_first_start_us=80, mode="hot", sha256={})
        totals = dict(counts=dict(resumed=2), passed=2, checks_pass=True)
        lines = list(map(json.dumps, (header, item, legacy, totals)))
        report, = summarize(lines, trace_slack=True, exits=True)
        groups = report["slack"][0]["restore_margin_us"]
        observed = groups["251_500"]["exit_metrics"]
        self.assertEqual(sum(group["observed"] for group in report["slack"][0]["commit_margin_us"].values()), 2)
        for bucket in report["slack"][0]["commit_margin_us"].values():
            exits = bucket["exits_by_outcome"]["untraced"]
            self.assertEqual(exits["attempts"], bucket["observed"])
            self.assertNotIn("commit_to_notice_us", exits["metrics"])
        self.assertEqual(observed["worker_2_wait_us"]["median"], 220)
        self.assertEqual(observed["worker_1_wait_us"]["median"], 80)
        self.assertEqual(observed["worker_1_after_master_us"]["median"], 300)
        self.assertEqual(observed["group_empty_us"]["median"], 10)
        self.assertNotIn("worker_1_wait_us", groups["501_1000"]["exit_metrics"])
        self.assertEqual(groups["501_1000"]["exit_metrics"]["worker_reap_us"]["median"], 310)
        plain, = summarize(lines, trace_slack=True)
        self.assertNotIn("exit_metrics", plain["slack"][0]["restore_margin_us"]["251_500"])
        self.assertTrue(all("exits_by_outcome" not in g for g in plain["slack"][0]["commit_margin_us"].values()))
        with self.assertRaises(ValueError):
            restore_margins([({}, False, None)], [])

    def test_master_wait_observations(self):
        from stream_boundary import exit_sample
        trace = "reap_us 90 1100 310\npromotion_us 600 5 10 20 140 25\n"

        def parse_trace(lines, mode="follow"):
            item = dict(parse(self.sample, 0, 80), index=0, exit=0)
            validate_trace(item, lines, mode)
            return item

        probe = "master_wait_us 605 1090\n"
        original = parse_trace(trace)
        measured = parse_trace(trace+probe)
        self.assertNotIn("exit_wait_us", exit_sample(original)[1])
        self.assertEqual(exit_sample(original)[0], exit_sample(measured)[0])
        fields = ("exit_to_wait_us", "exit_wait_us", "wait_to_reap_us")
        self.assertEqual([exit_sample(measured)[1][k] for k in fields], [605, 485, 10])
        early = trace.replace("promotion_us 600", "promotion_us -1")
        hot = parse_trace(early+"master_wait_us -3012 1090\n", "hot")
        self.assertEqual([exit_sample(hot)[1][k] for k in fields], [0, 1090, 10])
        from stream_boundary import exit_stats
        # Move the exclusive limit to wait entry, observation and wait4
        # respectively. A waiter already blocked at exit incurs no lead.
        cuts = [dict(measured, release_slack_us=t-1410) for t in (605, 1090, 1100)]
        cuts.extend([dict(hot, release_slack_us=-1410), dict(hot, release_slack_us=-1409),
                     dict(original, release_slack_us=-310), dict(measured, release_slack_us=-309)])
        self.assertEqual(exit_sample(cuts[0])[1]["wait_entry_slack_us"], 0)
        self.assertEqual(exit_sample(cuts[1])[1]["observed_slack_us"], 0)
        phases = exit_stats(map(exit_sample, cuts))
        self.assertEqual(phases["master_crossing"], dict(before_wait=1, waiting=2,
                                                         after_observation=1, untraced=1))
        self.assertEqual(phases["margin"]["master"], sum(phases["master_crossing"].values()))
        for bad in ("599 780", "700 699", "600 1101", "601", "601 602 603"):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                parse_trace(trace+"master_wait_us "+bad+"\n")
        with self.assertRaises(ValueError):
            parse_trace(trace+probe+probe)
        with self.assertRaises(ValueError):
            parse_trace(early+"master_wait_us -3012 -1\n", "hot")
        with self.assertRaises(ValueError):
            validate_trace(parse("no_cut", 3, 80), probe, "hot")

        def read(item, flag):
            header = dict(rounds=1, mode="hot", max_first_start_us=80, sha256={}, audit_wait=flag)
            totals = dict(counts=dict(resumed=1), passed=1, checks_pass=True)
            return next(summarize(map(json.dumps, [header, item, totals]), exits=True))["exits"][0]["metrics"]

        self.assertEqual(read(hot, True)["exit_wait_us"]["median"], 1090)
        for flag in (False, 1, None):
            with self.assertRaises(ValueError):
                read(hot, flag)
        with self.assertRaises(ValueError):
            read(parse_trace(early, "hot"), True)
        for value in (None, {}, dict(begin_us=True, observed_us=1), dict(begin_us=1, observed_us=1101)):
            with self.assertRaises(ValueError):
                read(dict(hot, master_wait=value), True)

    def test_wait_overrun_queue_comparison(self):
        from stream_boundary import exit_stats

        def crossing(slack, **extra):
            return ("master", dict(wait_entry_slack_us=1, observed_slack_us=slack, **extra))

        others = [("master", {}), crossing(1),
                  ("master", dict(wait_entry_slack_us=0, observed_slack_us=-1)),
                  ("worker", dict(wait_entry_slack_us=1, observed_slack_us=-1))]
        self.assertNotIn("wait_overrun", exit_stats(others))
        samples = [crossing(0), crossing(-1), crossing(-2, parent_queue_ns=1999),
                   crossing(-2, parent_queue_ns=2000), crossing(-2, parent_queue_ns=2001),
                   crossing(-1, parent_queue_ns=0)]
        result = exit_stats(others + samples)
        split = result["wait_overrun"]
        self.assertEqual(split, dict(at_limit=1, queue_unknown=1, queue_below=2, queue_at_least=2))
        self.assertEqual(sum(split.values()), result["master_crossing"]["waiting"])

    def test_parent_wait_counters(self):
        from stream_boundary import exit_sample
        trace = "reap_us 90 1100 310\npromotion_us -1 5 10 20 140 25\n"
        wait = "master_wait_us -3012 1090\n"
        probe = "parent_wait -3000 1095 1500000 12000 1 0\n"

        def read(text):
            result = dict(parse(self.sample, 0, 80), index=0, exit=0)
            validate_trace(result, text, "hot")
            return result

        item = read(trace+wait+probe)
        stage, sample = exit_sample(item)
        self.assertEqual(stage, exit_sample(read(trace+wait))[0])
        self.assertEqual(sample["parent_queue_ns"], 1500000)
        self.assertEqual(sample["parent_cpu_ns"], 12000)
        self.assertEqual(sample["parent_pre_exit_us"], 3012)
        late = exit_sample(read(trace+"master_wait_us 100 1090\nparent_wait 130 1095 0 12000 1 0\n"))[1]
        self.assertEqual((late["exit_to_wait_us"], late["exit_wait_us"], late["wait_to_reap_us"]),
                         (130, 960, 10))
        self.assertEqual(sample["parent_before_us"]+sample["parent_waitid_us"]+
                         sample["parent_after_us"], 3012+1095)
        missing = exit_sample(read(trace+wait+"parent_wait -3012 1090 -1 -1 -1 -1\n"))[1]
        self.assertNotIn("parent_queue_ns", missing)
        self.assertNotIn("parent_cpu_ns", missing)
        for bad in (probe, wait+probe+probe, wait+probe.replace("-3000", "-3013"),
                    wait+probe.replace("1095", "1101"), wait+probe.replace("1095", "1089"),
                    wait+probe.replace("1500000", "-2"), wait+probe.replace("1500000", "4108000"),
                    wait+probe.replace("12000", "4108000"), wait+probe.replace("12000", "-1")):
            with self.assertRaises(ValueError):
                read(trace+bad)

        def replay(row, flag=True, observed=True):
            header = dict(rounds=1, mode="hot", max_first_start_us=80, sha256={},
                          audit_parent=flag, audit_wait=observed)
            totals = dict(counts=dict(resumed=1), passed=1, checks_pass=True)
            return next(summarize(map(json.dumps, [header, row, totals]), exits=True))["exits"][0]["metrics"]

        self.assertEqual(replay(item)["parent_cpu_ns"]["median"], 12000)
        for row, flag, observed in [(item, False, True), (item, 1, True), (read(trace), True, False),
                                    (read(trace+wait), True, True)]:
            with self.assertRaises(ValueError):
                replay(row, flag, observed)
        for change in ({"entered_us": False}, {"queue_ns": -1}, {"queue_ns": True}, {"activity": {}}):
            with self.assertRaises(ValueError):
                replay(dict(item, parent_wait=dict(item["parent_wait"], **change)))

    def test_worker_stop_observations(self):
        from stream_boundary import exit_sample
        trace = ("worker_exit 1 2 2 220 -9\nworker_exit 2 2 1 300 1\n"
                 "reap_us 90 1100 310\npromotion_us 600 5 10 20 140 25\n")
        first = "worker_stop_us 1 850 840 830 810 790 818 470\n"
        second = "worker_stop_us 2 830 820 805 750 730 710 390\n"

        def parse_trace(lines):
            item = dict(parse(self.sample, 0, 80), index=0, exit=0)
            validate_trace(item, lines, "follow")
            return item

        item = parse_trace(trace+first+second)
        _, stats = exit_sample(item)
        self.assertEqual(stats["worker_1_stop_delivery_us"], 10)
        self.assertEqual(stats["worker_1_stopped_return_after_accept_us"], 8)
        self.assertEqual(stats["worker_2_stopped_return_after_accept_us"], -40)
        self.assertEqual(stats["worker_1_close_us"], 20)
        self.assertEqual(stats["worker_1_close_to_checkpoint_us"], 320)
        self.assertEqual(stats["worker_1_close_to_reap_us"], 2280)
        self.assertEqual(stats["worker_2_close_to_reap_us"], 2140)
        old = parse_trace(trace)
        self.assertNotIn("worker_1_close_us", exit_sample(old)[1])
        for bad in (first, second+first, first+first, first+second+second,
                    first.replace("840", "851")+second, first.replace("810", "7950")+second,
                    first.replace("790", "469")+second, first.replace("818", "499")+second,
                    first.replace("470", "199")+second, first.replace("470", "501")+second,
                    first+second.replace("390", ""), first+second.replace("710", "-1")):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                parse_trace(trace+bad)
        with self.assertRaises(ValueError):
            validate_trace(parse("no_cut", 3, 80), first+second, "hot")

        header = dict(rounds=1, max_first_start_us=80, mode="hot", sha256={})
        totals = dict(counts=dict(resumed=1), passed=1, checks_pass=True)

        def read(row, flag):
            value = dict(row, promotion=dict(row["promotion"], loss_notice_us=-1))
            batch = (dict(header, audit_stops=flag), value, totals)
            return next(summarize(map(json.dumps, batch), exits=True))["exits"][0]["metrics"]

        self.assertEqual(read(item, True)["worker_2_close_to_reap_us"]["median"], 2140)
        for flag in (False, None, 1):
            with self.assertRaises(ValueError):
                read(item, flag)
        with self.assertRaises(ValueError):
            read(old, True)
        invalid = dict(item, worker_stops=[dict(item["worker_stops"][0], domain=True),
                                           item["worker_stops"][1]])
        with self.assertRaises(ValueError):
            read(invalid, True)

    def test_worker_to_directory(self):
        from stream_boundary import exit_sample
        trace = ("worker_exit 1 2 2 220 -9\nworker_exit 2 2 1 300 1\n"
                 "reap_us 90 1100 310\npromotion_us 600 5 10 20 140 25\n"
                 "standby_intent_us -1 -1 10 20 30 35 105 11034 2 1\n")
        item = dict(parse(self.sample, 0, 80), index=0, exit=0)
        validate_trace(item, trace, "follow")
        stage, observed = exit_sample(item)
        self.assertEqual(stage, "remaining")
        self.assertEqual(observed["worker_2_slack_us"], 1090)
        self.assertEqual(observed["worker_1_slack_us"], 1010)
        self.assertEqual(observed["worker_2_to_directory_us"], 680)
        self.assertEqual(observed["worker_1_to_directory_us"], 600)
        self.assertEqual(observed["directory_begin_slack_us"], 410)
        self.assertEqual(observed["directory_end_slack_us"], 340)
        self.assertEqual(observed["standby_directory_us"], 70)
        self.assertEqual(observed["notice_to_directory_us"], 1400)
        self.assertEqual(observed["reap_to_directory_us"], 590)
        legacy = {k: v for k, v in item.items() if k != "worker_exits"}
        self.assertNotIn("worker_1_to_directory_us", exit_sample(legacy)[1])
        del legacy["standby_intent"]
        self.assertNotIn("directory_begin_slack_us", exit_sample(legacy)[1])
        self.assertNotIn("notice_to_directory_us", exit_sample(legacy)[1])
        del item["standby_intent"]
        self.assertEqual(exit_sample(item)[1]["worker_1_slack_us"], 1010)
        self.assertNotIn("worker_1_to_directory_us", exit_sample(item)[1])

    def test_commit_margin_boundaries(self):
        from stream_boundary import commit_margins
        def sample(start, marker=None, passed=False):
            path = dict(save=start, observer=start-1, master_exit=start-21,
                        worker_reap=start-30, restore=start-40)
            if marker is not None:
                marker = dict(directory_begin=marker[0], directory_end=marker[1])
            return path, passed, marker
        rows = [({}, False, None)] + [sample(v) for v in
                (-1, 0, 1, 2000, 2001, 2500, 2501, 2750, 2751, 3000, 3001)]
        self.assertEqual({k: v["observed"] for k, v in commit_margins(rows).items()},
                         {"expired": 2, "1_2000": 2, "2001_2500": 2, "2501_2750": 2,
                          "2751_3000": 2, "over_3000": 1})
        cohort = [sample(2600), sample(2600, (0, -20)), sample(2600, (50, 0)),
                  sample(2600, (60, 5)), sample(2600, (80, 6), True)]
        g = commit_margins(cohort)["2501_2750"]
        self.assertEqual((g["observed"], g["passed"]), (5, 1))
        self.assertEqual(g["outcomes"], dict(untraced=1, expired_before=1, crossed=1,
                                              rejected_after=1, passed=1))
        self.assertEqual(g["elapsed"]["commit_to_reap"]["median_us"], 30)
        self.assertEqual(g["elapsed"]["directory"]["observed"], 4)
        self.assertEqual(g["elapsed"]["shortfall"]["min_us"], 1)
        self.assertEqual(g["directory_margins"]["begin"]["positive"], 3)
        self.assertNotIn("exits_by_outcome", g)
        observations = [("no_cut", {})] + [
            ("remaining", dict(observer_us=1, master_exit_us=20, worker_reap_us=9,
                               release_slack_us=2570, commit_to_notice_us=i+1))
            for i in range(5)]
        attempts = [({}, False, None), *cohort]
        joined = commit_margins(attempts, observations)["2501_2750"]["exits_by_outcome"]
        self.assertEqual({k: v["attempts"] for k, v in joined.items()}, g["outcomes"])
        self.assertEqual(joined["crossed"]["metrics"]["commit_to_notice_us"]["median"], 3)
        self.assertEqual(joined["passed"]["metrics"]["commit_to_notice_us"]["median"], 5)
        for incorrect in (observations[:-1], observations[::-1]):
            with self.assertRaises(ValueError):
                commit_margins(attempts, incorrect)
        observations[3][1].update(directory_begin_slack_us=50, directory_end_slack_us=-1)
        with self.assertRaisesRegex(ValueError, "unmatched directory"):
            commit_margins(attempts, observations)
        observations[3][1]["directory_end_slack_us"] = 0
        self.assertEqual(commit_margins(attempts, observations)["2501_2750"]["passed"], 1)
        observations[2][1]["release_slack_us"] -= 1
        with self.assertRaises(ValueError):
            commit_margins(attempts, observations)
        for invalid in (sample(2600, (2600, 1)), sample(2600, (1, 2)), sample(2600, (0, 0), True)):
            with self.assertRaises(ValueError):
                commit_margins([invalid])

    def test_restore_margin_boundaries(self):
        rows = [({}, False, None), (dict(collecting=50, verify=10), False, None)]
        for us in (-1, 0, 1, 250, 251, 500, 501, 1000, 1001):
            rows.append((dict(collecting=1500, restore=us), False, None))
        groups = restore_margins(rows)
        self.assertEqual({k: v["observed"] for k, v in groups.items()},
                         {"expired": 2, "1_250": 2, "251_500": 2, "501_1000": 2, "over_1000": 1})
        for stats in groups.values():
            self.assertEqual(stats["traced"], 0)
            self.assertNotIn("phases", stats)
            self.assertNotIn("crossed_directory", stats)

    def test_standby_restore(self):
        log = "reap_us 90 1100 310\npromotion_us -1 5 10 20 140 25\n"
        def restore(raw):
            item = dict(parse(self.sample, 0, 80), index=0, exit=0)
            validate_trace(item, log + "standby_restore_us " + raw + "\n", "hot")
            return item
        row = restore("3 10 10 20 25 25 350")
        self.assertEqual(row["standby_restore"]["acked_us"], [25, 25, 350])
        from stream_profiles import profile
        old = dict(row)
        del old["standby_restore"]
        costs = profile([row, old])["latency"]
        self.assertEqual(costs["restore_us"]["n"], 2)
        fields = ["restore_send_us", "restore_ack_1_us", "restore_ack_2_us",
                  "restore_ack_3_us", "restore_return_us"]
        self.assertEqual([costs[k]["n"] for k in fields], [1] * 5)
        self.assertEqual([costs[k]["median"] for k in fields], [20, 5, 0, 325, 0])
        for bad in ("", "2 1 2 3", "1 1 2 3 4", "1 -1 0", "2 10 9 20 30", "2 10 20 19 25",
                    "2 10 20 25 24", "1 0 351", "1 0 1\nstandby_restore_us 1 1 2", "17" + " 1"*34):
            with self.assertRaises(ValueError):
                restore(bad)
        header = dict(rounds=1, max_first_start_us=80, mode="hot", sha256={})
        totals = dict(counts=dict(resumed=1), passed=1, checks_pass=True)
        def replay():
            return list(summarize(map(json.dumps, (header, row, totals)), trace_slack=True))
        report, = replay()
        details = report["slack"][0]["standby_restore"]
        self.assertEqual({k: v["median_us"] for k, v in details.items()},
                         {"send": 20, "first_ack": 5, "remaining_acks": 325, "return": 0})
        self.assertEqual(report["slack"][0]["elapsed"]["restore"]["median_us"], 350)
        row["standby_restore"]["sent_us"][0] = True
        with self.assertRaises(ValueError):
            replay()

    def test_standby_grant(self):
        log = ("reap_us 90 1100 310\npromotion_us -1 5 10 20 140 25\n"
               "standby_intent_us -1 -1 10 20 30 35 105 11034 2 1\n")
        def grant(stamps, domain=None):
            raw = self.sample
            trace = log + "standby_grant_us " + stamps + "\n"
            if domain:
                raw = raw.replace("resumed 1000 80", "rejected 1000 1 -500")
                trace += f"standby_reject activation {domain}\n"
            item = dict(parse(raw, 3 if domain else 0, 80), index=0, exit=3 if domain else 0)
            validate_trace(item, trace, "hot")
            return item
        self.assertEqual(grant("1 334 0", 1)["standby_grant"]["first_check_slack_us"], 0)
        self.assertEqual(grant("1 335 -1", 1)["standby_grant"]["first_check_slack_us"], -1)
        self.assertEqual(grant("1 333 1", 2)["standby_grant"]["first_check_slack_us"], 1)
        for stamps, domain in (("0 335 0", None), ("1 333 1", 1), ("0 335 0", 2),
                               ("0 10 324", None), ("1 -2 336", None), ("1 2", None),
                               ("0 1 334\nstandby_grant_us 0 1 334", None)):
            with self.assertRaises(ValueError):
                grant(stamps, domain)
        def checked(readings, rejected=False):
            probe = self.sample
            extra = ""
            if rejected:
                probe = probe.replace("resumed 1000 80", "rejected 1000 1 -500")
                extra = "standby_reject activation 2\n"
            record = parse(probe, 3 if rejected else 0, 80)
            validate_trace(record, log + "standby_grant_us 1 10 324\nstandby_checks_us " +
                           readings + "\n" + extra, "hot")
            return record
        self.assertEqual(checked("3 324 324 5")["standby_checks"]["slack_us"], [324, 324, 5])
        self.assertEqual(checked("3 324 0", True)["standby_checks"]["domains"], 3)
        for bad in ("2 324", "2 325 5", "3 324 5 10", "2 324 0", "0 324", "17 324",
                    "1 324 5", "1 324\nstandby_checks_us 1 324"):
            with self.assertRaises(ValueError):
                checked(bad)
        for bad in ("3 324 -5 -6", "2 324 1", "1 324"):
            with self.assertRaises(ValueError):
                checked(bad, True)
        sample = grant("1 10 324")
        header = dict(rounds=1, max_first_start_us=80, mode="hot", sha256={})
        totals = dict(counts=dict(resumed=1), passed=1, checks_pass=True)
        def replay():
            return list(summarize(map(json.dumps, (header, sample, totals)), timing=True, sync_threshold_us=20))
        report, = replay()
        self.assertEqual(report["standby_grants"][0]["first_check_slack_us"], 324)
        stats, = report["standby_intent_latency"]
        self.assertEqual(stats["directory_end_to_check"]["p50_us"], 16)
        sample["standby_grant"]["after_intent_us"] = True
        with self.assertRaises(ValueError):
            replay()

    def test_standby_reject(self):
        row = self.sample.replace("resumed 1000 80", "rejected 1000 1 -500")
        log = ("reap_us 90 1100 310\npromotion_us -1 5 10 20 140 25\n"
               "standby_intent_us -1 -1 10 20 30 35 105 11034 2 1\n")
        def reject(detail, sample=row):
            item = parse(sample, 3, 80)
            validate_trace(item, log + "standby_reject " + detail, "hot")
            self.assertFalse(item["passed"])
            return item["standby_reject"]
        self.assertEqual(reject("activation 2"), dict(phase="activation", domain=2))
        self.assertEqual(reject("timing 29 1 0")["first_observed_us"], 29)
        self.assertEqual(reject("timing -1 3 2")["incomplete"], 2)
        failed = dict(parse(row, 3, 80), index=0, exit=3)
        validate_trace(failed, log + "standby_reject timing 12 2 1", "hot")
        header = dict(rounds=1, max_first_start_us=80, mode="hot", sha256={})
        totals = dict(counts=dict(rejected=1), passed=0, checks_pass=False)
        report, = summarize(map(json.dumps, (header, failed, totals)), timing=True)
        self.assertEqual(report["standby_rejections"], [
            dict(index=0, group="single", stage="after_intent", intent_slack_us=335,
                 phase="timing", first_observed_us=12, events=2, incomplete=1)])
        failed["standby_reject"]["events"] = True
        with self.assertRaises(ValueError):
            list(summarize(map(json.dumps, (header, failed, totals))))
        for invalid in ("activation 0", "activation 17", "activation 1 3", "timing -2 3 2",
                        "timing 25 0 0", "timing 10 0 -1", "activation 1\nstandby_reject activation 2"):
            with self.assertRaises(ValueError):
                reject(invalid)
        with self.assertRaises(ValueError):
            reject("timing 10 1 1", row.replace("1000 1 -500", "665 1 -500").replace("3000", "2665"))
        with self.assertRaises(ValueError):
            validate_trace(parse(self.sample, 0, 80), log + "standby_reject activation 1", "hot")

    def test_standby_rewrite(self):
        trace = "reap_us 90 1100 310\npromotion_us -1 5 10 20 140 25\n"
        row = dict(parse(self.sample, 0, 80), index=0, exit=0)
        validate_trace(row, trace + "standby_rewrite_us 5 85 105\n", "hot")
        header = dict(rounds=1, max_first_start_us=80, mode="hot", sha256={})
        totals = dict(counts=dict(resumed=1), passed=1, checks_pass=True)
        report, = summarize(map(json.dumps, (header, row, totals)), timing=True, exits=True,
                            sync_threshold_us=60, trace_slack=True)
        costs, = report["standby_intent_latency"]
        from stream_profiles import profile
        latency = profile([row])["latency"]
        self.assertEqual(latency["verify_to_durable_us"]["median"],
                         row["verify_us"] + row["restore_us"] + row["intent_us"])
        self.assertEqual(latency["intent_rewrite_sync_us"]["median"], 80)
        self.assertNotIn("intent_directory_us", latency)
        self.assertIn("file", costs)
        self.assertNotIn("directory", costs)
        self.assertNotIn("rename", costs)
        for bad in ("-1 -1 105", "8 7 105", "5 85 80", "5 85 10000", "5 85",
                    "5 85 105\nstandby_intent_us -1 -1 10 20 30 35 105 11034 2 1"):
            with self.assertRaises(ValueError):
                validate_trace(parse(self.sample, 0, 80), trace + "standby_rewrite_us " + bad, "hot")

    def test_standby_intent(self):
        trace = "reap_us 90 1100 310\npromotion_us -1 5 10 20 140 25\n"
        marker = "standby_intent_us -1 -1 10 20 30 35 105 11034 2 1\n"
        header = dict(rounds=1, max_first_start_us=80, mode="hot", sha256={})
        totals = dict(counts=dict(resumed=1), passed=1, checks_pass=True)
        for file in (False, True):
            first = dict(parse(self.sample, 0, 80), index=0, exit=0)
            validate_trace(first, trace + (marker.replace("-1 -1", "1 7") if file else marker), "hot")
            report, = summarize(map(json.dumps, (header, first, totals)), timing=True,
                                sync_threshold_us=60, trace_slack=True)
            path, = report["slack"]
            points = path["standby_intent"]
            group = path["restore_margin_us"]["251_500"]
            self.assertEqual((group["observed"], group["traced"], group["passed"]), (1, 1, 1))
            self.assertEqual((group["entered_positive"], group["crossed_directory"],
                              group["finished_positive"]), (1, 0, 1))
            self.assertEqual(group["elapsed"]["master_exit"]["median_us"], 1100)
            self.assertEqual(group["elapsed"]["worker_reap"]["median_us"], 310)
            self.assertEqual(group["phases"]["rename"]["median_us"], 10)
            self.assertEqual(group["phases"]["directory"]["median_us"], 70)
            self.assertEqual(points["directory_begin"]["median_us"], 410)
            self.assertEqual(points["directory_end"]["median_us"], 340)
            self.assertEqual(sum(x["median_us"] for x in path["elapsed"].values()), 3000 - 335)
            rejected = dict(first, result="rejected", passed=False, exit=3, collecting_slack_us=2590,
                            release_slack_us=590, reconciliations=1, remaining_us=-75)
            del rejected["first_start_us"]
            failure = dict(counts=dict(rejected=1), passed=0, checks_pass=False)
            failed, = summarize(map(json.dumps, (header, rejected, failure)), timing=True, trace_slack=True)
            details = failed["slack"][0]["standby_intent"]
            self.assertEqual(failed["slack"][0]["restore_margin_us"]["1_250"]["crossed_directory"], 0)
            # The directory ends at exactly the activation boundary.
            end = dict(rejected, collecting_slack_us=2660, release_slack_us=660, remaining_us=-5)
            report_end, = summarize(map(json.dumps, (header, end, failure)), trace_slack=True)
            group = report_end["slack"][0]["restore_margin_us"]["1_250"]
            self.assertEqual((group["entered_positive"], group["crossed_directory"],
                              group["finished_positive"], group["passed"]), (1, 1, 0, 0))
            from stream_boundary import exit_sample
            self.assertEqual(exit_sample(end)[1]["directory_end_slack_us"], 0)
            self.assertEqual(exit_sample(rejected)[1]["directory_end_slack_us"], -70)
            self.assertNotIn("notice_to_directory_us", exit_sample(first)[1])
            self.assertEqual(details["directory_begin"]["positive"], 0)
            self.assertEqual(details["directory_end"]["median_us"], -70)
            self.assertEqual(list(failed["crossed_barriers"].values()), [{"standby_intent_before_directory": 1}])
            stats, = report["standby_intent_latency"]
            self.assertEqual(stats["directory"]["p99_us"], 70)
            self.assertEqual(stats["directory"]["at_least"], 1)
            self.assertEqual(stats["close"]["max_us"], 10)
            self.assertEqual(stats["rename"]["max_us"], 10)
            self.assertEqual(stats.get("file", {}).get("max_us"), 6 if file else None)
            for offset, phase in ((7, "file_sync" if file else "before_close"), (20, "close"),
                                  (30, "rename"), (35, "before_directory"), (105, "directory_sync"),
                                  (110, "after_directory")):
                row = dict(first, release_slack_us=555 + offset)
                self.assertEqual(crossed_barrier(row, "intent"), "standby_intent_" + phase)
            for changed in (dict(intent_us=110.0), dict(release_slack_us=555, collecting_slack_us=2555)):
                with self.assertRaisesRegex(ValueError, "standby intent"):
                    list(summarize(map(json.dumps, (header, dict(first, **changed), totals))))
            first["standby_intent"]["renamed_us"] = 36
            with self.assertRaises(ValueError):
                list(summarize(map(json.dumps, (header, first, totals))))
        for bad in (marker, trace + marker * 2, trace + marker.replace("-1 -1", "-1 5"),
                    trace + marker.replace("10 20", "21 20"), trace + marker.replace("105", "111"),
                    trace + marker.replace("11034", "71000"), trace + marker.replace("2 1", "-2 1"),
                    trace + marker.replace("2 1", "2")):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                validate_trace(parse(self.sample, 0, 80), bad, "hot")

    def test_promotion(self):
        trace = "reap_us 90 1100 310\npromotion_us -1 5 10 20 140 25\n"
        observed = parse(self.sample, 0, 80)
        activity = "promotion_thread 11034 2 1\n"
        validate_trace(observed, trace + activity, "hot")
        self.assertEqual(observed["promotion_activity"]["cpu_ns"], 11034)
        for bad in (trace + activity*2, trace + activity.replace("11034", "141000"),
                    activity + "reap_us 90 1100 310", trace + "promotion_thread -1 0 -1"):
            with self.assertRaises(ValueError):
                validate_trace(parse(self.sample, 0, 80), bad, "hot")
        first = dict(parse(self.sample, 0, 80), index=0, exit=0)
        validate_trace(first, trace, "hot")
        self.assertEqual(boundary(first, 80), "resumed")
        self.assertEqual(first["promotion"]["sync_us"], 140)
        for bad in (trace + "promotion_us -1 5 10 20 140 25", trace.replace("-1", "1"),
                    trace.replace("5 10", "-1 10"), trace.replace("140", "-1"),
                    trace.replace("140", "146"), trace.replace("140 25", "140"),
                    trace.replace("5 10", "340 10")):
            with self.assertRaises(ValueError):
                validate_trace(parse(self.sample, 0, 80), bad, "hot")
        with self.assertRaises(ValueError):
            validate_trace(parse("no_cut", 3, 80), trace.splitlines()[1], "hot")
        header = dict(rounds=1, max_first_start_us=80, mode="hot", sha256={})
        totals = dict(counts=dict(resumed=1), passed=1, checks_pass=True)
        def report(item, counts=totals):
            return next(summarize(map(json.dumps, (header, item, counts)), trace_slack=True))["slack"][0]

        with self.assertRaises(ValueError):
            report(dict(first, collect_us=300.0))
        target = report(first)
        self.assertEqual((target["side"], target["layout"], target["version"], target["attempts"],
                          target["committed"], target["passed"]), ("single", "a", 1, 1, 1, 1))
        self.assertEqual([s["median_us"] for s in target["stages"].values()],
                         [3000, 2700, 2500, 2410, 1310, 1000, 995, 985, 965, 825, 800, 795, 445, 335])
        self.assertEqual(sum(s["median_us"] for s in target["elapsed"].values()), 3000-335)
        self.assertEqual(target["elapsed"]["verify_remainder"]["median_us"], 5)
        self.assertEqual(target["elapsed"]["promotion_sync"]["median_us"], 140)
        self.assertNotIn("standby_intent", target)
        self.assertEqual(target["restore_margin_us"]["251_500"]["traced"], 0)
        self.assertNotIn("restore_margin_us", report({k: v for k, v in first.items() if k != "promotion"}))
        self.assertNotIn("verify", report({k: v for k, v in first.items() if k != "promotion"})["stages"])
        empty = report(dict(parse("no_cut", 3, 80), index=0, exit=3),
                       dict(counts=dict(no_cut=1), passed=0, checks_pass=False))
        self.assertEqual((empty["attempts"], empty["committed"], empty["stages"]), (1, 0, {}))
        self.assertEqual(empty["elapsed"], {})
        partial = parse("cut 2175 300 200 120 60 1500 hot 80000 -1 -1 -1 rejected 175 0 -30", 3, 80)
        validate_trace(partial, trace.replace("140 25", "140 -1"), "hot")
        observed = report(dict(partial, index=0, exit=3),
                          dict(counts=dict(rejected=1), passed=0, checks_pass=False))["stages"]
        self.assertEqual(observed["promotion_sync"], dict(observed=1, positive=0, min_us=0,
                                                          median_us=0, max_us=0))
        self.assertNotIn("promotion_load", observed)
        self.assertNotIn("verify", observed)
        late = dict(partial, index=0, exit=3, collecting_slack_us=2174, release_slack_us=174)
        stats = report(late, dict(counts=dict(rejected=1), passed=0, checks_pass=False))
        self.assertEqual(stats["stages"]["promotion_sync"]["median_us"], -1)
        self.assertEqual(stats["elapsed"]["promotion_sync"]["median_us"], 140)
        self.assertNotIn("promotion_load", stats["elapsed"])
        self.assertNotIn("verify_remainder", stats["elapsed"])
        first["promotion"]["load_us"] = -1
        with self.assertRaises(ValueError):
            list(summarize(map(json.dumps, [header, first, totals])))
        for slack, phase in ((5, "release_gap"), (15, "promotion_lock"), (35, "promotion_identity"),
                             (175, "promotion_sync"), (200, "promotion_load"), (201, "incomplete_verify")):
            row = parse(f"cut {2000+slack} 300 200 120 60 1500 hot 80000 -1 -1 -1 rejected {slack} 0 -50",
                        3, 80)
            evidence = trace.replace("-1 5", "950 5")
            if slack == 5:
                evidence = evidence.replace("10 20 140 25", "-1 -1 -1 -1")
            validate_trace(row, evidence, "follow")
            self.assertEqual(boundary(row, 80), phase)
            with self.assertRaises(ValueError):
                validate_trace(row, evidence.replace("950", "1101"), "follow")

    def test_elapsed_intervals(self):
        paths = [dict(collecting=10, collect=10-n, save=-n) for n in range(20)]
        paths.append(dict(collecting=10, collect=10))
        stats = elapsed_stats(paths)
        self.assertEqual(stats["collect"], dict(observed=21, min_us=0, median_us=9,
                                                p95_us=18, max_us=19))
        self.assertEqual(stats["save"], dict(observed=20, min_us=10, median_us=10,
                                             p95_us=10, max_us=10))
        with self.assertRaises(ValueError):
            elapsed_stats([dict(collecting=1, collect=2)])

    def test_failed_primary_clock(self):
        def failed(slack, ready=140, total=200):
            grant = slack - total
            attempt = parse("no_cut", 3, 80)
            prior = f"1 {slack+300} 100 200 70 80"
            evidence = (f"cut_failure 2 timing {grant} 1 1 1 0\n"
                        f"prior_cut_us {prior} {slack}\n"
                        f"primary_cut_us {prior} 5\n"
                        f"handoff_us 2 {slack} 40 150 {ready} {total} {grant}")
            validate_trace(attempt, evidence, "paired")
            validate_handoffs(attempt, evidence, "paired")
            return attempt

        for slack, stage in ((-300, "collecting"), (-200, "collect"), (0, "save"),
                             (40, "before_intent"), (140, "intent_and_ready"),
                             (150, "intent"), (200, "guard"), (201, "grant_early")):
            self.assertEqual(primary_boundary(failed(slack), "paired"), stage)
        self.assertEqual(primary_boundary(failed(151, 180), "paired"), "ready")
        self.assertEqual(primary_boundary({}, "hot"), "unobserved")
        for grant, stage in ((0, "initial_late"), (1, "initial_early")):
            self.assertEqual(primary_boundary(dict(failed_version=1, grant_slack_us=grant),
                                              "hot"), stage)
        attempt = failed(80)
        for bad in (dict(attempt, handoffs=[]), dict(attempt, prior_save_us=160),
                    dict(attempt, grant_slack_us=0), dict(attempt, failed_version=4)):
            with self.assertRaises(ValueError):
                primary_boundary(bad, "paired")
        attempt["handoffs"][0]["intent_us"] = 170
        with self.assertRaises(ValueError):
            primary_boundary(attempt, "paired")

    def test_paired_coverage(self):
        evidence = ("coverage_us 1 90000 0\ncoverage_us 2 75000 75055\n"
                    "coverage_us 3 77000 77040\nreap_us 90 1100 310\n")
        item = parse(self.sample, 0, 80)
        validate_trace(item, evidence, "paired")
        self.assertEqual(item["overlap_us"], [75055, 77040])
        for bad in (evidence.replace("75055", "-1"), evidence.replace("77000", "77001"),
                    evidence.replace("310", "311"), evidence.replace(" 2 ", " 3 "),
                    evidence.split("\n", 1)[1], evidence + evidence):
            with self.assertRaises(ValueError):
                validate_trace(item, bad, "paired")
        with self.assertRaises(ValueError):
            validate_trace(item, evidence, "paired-even")
        with self.assertRaises(ValueError):
            validate_trace(parse("no_cut", 3, 80), evidence, "paired")

    def test_no_cut_details(self):
        row = "cut_failure 1 timing -50 6 2 1 0"
        item = parse("no_cut", 3, 1000)
        validate_trace(item, row, "paired")
        self.assertEqual(item["failed_version"], 1)
        self.assertEqual(item["first_missed_offset_us"], 0)
        self.assertEqual(item["grant_slack_us"], -50)
        self.assertNotIn("by_limit", item)
        self.assertFalse(item["passed"])
        item = parse("no_cut", 3, 1000)
        validate_trace(item, "cut_failure 1 coverage 10 0 0 0 -1", "paired")
        self.assertIsNone(item["first_missed_offset_us"])
        for bad in (row + "\n" + row, row.replace("1 timing", "4 timing"),
                    row.replace("timing", "save"), row.replace("6 2", "0 2"),
                    row.replace("1 0", "1 -1"), "cut_failure 1 timing 0 0 0 0 -1",
                    "cut_failure 2 bad 0 0 0 0 -1"):
            with self.assertRaises(ValueError):
                validate_trace(parse("no_cut", 3, 1000), bad, "paired")
        with self.assertRaises(ValueError):
            validate_trace(parse(self.sample, 0, 80), row + "\nreap_us 90 1100 310", "hot")

    def test_presync(self):
        rows = ("coverage_us 1 77000 0\ncoverage_us 2 77000 100\ncoverage_us 3 77000 100\n"
                "reap_us 90 1100 310\npromotion_us 450 5 10 20 0 25\n")
        early = "presync_us 10 540 1\n"
        item = parse(self.sample, 0, 80)
        validate_trace(item, rows + early, "paired")
        self.assertTrue(item["presync"]["reused"])
        header = dict(rounds=1, max_first_start_us=80, mode="paired", sha256={})
        counts = dict(counts=dict(resumed=1), passed=1, checks_pass=True)
        def report(sample):
            lines = map(json.dumps, (header, dict(sample, index=0, exit=0), counts))
            return next(summarize(lines, trace_slack=True))["slack"][0]

        metrics = report(item)
        self.assertEqual(metrics["presync"], dict(observed=1, reused=1, median_us=530, max_us=530))
        self.assertEqual(sum(x["median_us"] for x in metrics["elapsed"].values()), 3000-335)
        for changed in (dict(reused=1), dict(end_us=541), dict(begin_us=False)):
            with self.assertRaises(ValueError):
                report(dict(item, presync={**item["presync"], **changed}))
        fallback = parse(self.sample, 0, 80)
        validate_trace(fallback, rows.replace("20 0 25", "20 140 25") + "presync_us 10 540 0", "paired")
        self.assertFalse(fallback["presync"]["reused"])
        for bad in (early*2, "presync_us 0 541 0", "presync_us 20 10 0", "presync_us -1 2 1",
                    "presync_us 10 30 2", "presync_us 2 1", early + "promotion_thread 10 1 0"):
            with self.assertRaises(ValueError):
                validate_trace(parse(self.sample, 0, 80), rows + bad, "paired")
        for bad in (rows.replace("20 0 25", "20 2 25"), rows.split("promotion_us")[0]):
            with self.assertRaises(ValueError):
                validate_trace(parse(self.sample, 0, 80), bad + early, "paired")
        direct = "reap_us 90 1100 310\npromotion_us -1 5 10 20 0 25\n"
        item = parse(self.sample, 0, 80)
        validate_trace(item, direct + "presync_us 10 1190 1", "hot")
        self.assertTrue(item["presync"]["reused"])
        for evidence in ("presync_us 3 1191 1", "presync_us 4 3 0"):
            with self.assertRaises(ValueError):
                validate_trace(parse(self.sample, 0, 80), direct + evidence, "hot")
        with self.assertRaises(ValueError):
            validate_trace(parse(self.sample, 0, 80), direct + early, "follow")

    def test_extended_coverage(self):
        for n, mode in ((5, "paired-five"), (6, "paired-six")):
            item = parse(self.sample, 0, 80)
            evidence = "".join(f"coverage_us {i} 77000 {100 if i > 1 else 0}\n"
                               for i in range(1, n+1)) + "reap_us 90 1100 310\n"
            validate_trace(item, evidence, mode)
            check_coverage(item, mode)
            for bad in (dict(overlap_us=[100]*(n-2)), dict(overlap_us=[-1]*(n-1)),
                        dict(ready_to_collect_us=[76999]*n), dict(result="no_cut")):
                with self.assertRaises(ValueError):
                    check_coverage(dict(item, **bad), mode)
            with self.assertRaises(ValueError):
                check_coverage(dict(result="no_cut", failed_version=n+1), mode)
            with self.assertRaises(ValueError):
                validate_trace(parse(self.sample, 0, 80), evidence, "paired-even")

    def test_rejected_window_counts(self):
        base = "cut_failure 1 timing 50 4 3 1 0 "
        item = parse("no_cut", 3, 80)
        validate_trace(item, base + "2 1 1 0 0 0 0 0 1", "paired")
        self.assertEqual(item["missing_inputs"], 2)
        self.assertEqual(item["by_limit"], dict(missed_slot=1, budget=1, deadline=0, cutoff=0,
                                                visibility=0, age=0, skew=0, end_to_end=1))
        for suffix in ("2", "2 1 1 0 0 0 0 0", "2 1 1 0 0 0 0 0 1 0",
                       "-1 1 1 0 0 0 0 0 1", "4 1 1 0 0 0 0 0 1", "2 0 2 0 0 0 0 0 1",
                       "2 1 0 0 0 0 0 0 1", "2 1 2 -1 0 0 0 0 1"):
            with self.assertRaises(ValueError):
                validate_trace(parse("no_cut", 3, 80), base + suffix, "paired")

    def test_rejected_task_details(self):
        failure = "cut_failure 1 timing 50 2 3 1 0 0 1 1 1 0 0 0 0 0\n"
        header = "cut_timing 1 0\n"
        missed = "cut_event position/0 missed_slot 0 -1 -1 50 50\n"
        over = "cut_event source/0 budget 2 7 99 20 21\n"
        late = "cut_event source/0 deadline 2 7 99 90 99\n"
        text = failure + header + missed + over + late
        item = parse("no_cut", 3, 80)
        validate_trace(item, text, "paired")
        self.assertEqual(item["failed_begin_us"], 0)
        self.assertIsNone(item["timing_details"][0]["started_us"])
        self.assertEqual(item["timing_details"][1]["finished_us"], 99)
        for bad in (text + header, text + over, text.replace(header, ""), text.replace(late, ""),
                    text.replace(header, "cut_timing 2 100000\n"), text.replace("20 21", "20 20"),
                    text.replace("7 99 90", "8 99 90"), text.replace("slot 0", "slot 1"),
                    text.replace("90 99", "90 100"), text.replace("budget", "other"),
                    text.replace("budget 2 7", "budget 2 -1"), text.replace("50 50", "50 49")):
            with self.assertRaises(ValueError):
                validate_trace(parse("no_cut", 3, 80), bad, "paired")

    def test_prior_cut(self):
        row = "cut_failure 2 timing -50 6 2 1 0\n"
        prior = "prior_cut_us 1 2000 250 1500 550 700 250"
        item = parse("no_cut", 3, 1000)
        validate_trace(item, row + prior, "follow")
        self.assertEqual(item["durable_to_guard_us"], 300)
        self.assertEqual(item["prior_version"], 1)
        self.assertFalse(item["passed"])
        handoff = "handoff_us 2 250 30 270 169 300 -50"
        validate_handoffs(item, handoff, "follow")
        self.assertEqual(item["handoffs"][0]["intent_after_ready_us"], 101)
        self.assertNotIn("prior_observer_us", item["handoffs"][0])
        cut = "primary_cut_us 1 2000 250 1500 550 700 25\n"
        validate_handoffs(item, cut + handoff, "follow")
        self.assertEqual(item["handoffs"][0]["observer_to_intent_us"], 5)
        with self.assertRaisesRegex(ValueError, "records disagree"):
            validate_handoffs(item, cut.replace("550", "551") + handoff, "follow")
        for bad in ("", handoff.replace("250", "249").replace("-50", "-51"),
                    handoff.replace("270", "301"), handoff.replace("169", "301")):
            with self.assertRaises(ValueError):
                validate_handoffs(item, bad, "follow")
        for bad in (prior, row, row + prior + "\n" + prior, row + prior.replace("us 1", "us 2"),
                    row + prior.replace("1500", "1499"), row + prior.replace("700", "999"),
                    row.replace("-50", "251") + prior):
            with self.assertRaises(ValueError):
                validate_trace(parse("no_cut", 3, 1000), bad, "paired")

    def test_sealed_page(self):
        trace = ("storage_us 1 900 500 520 100 0\nimage_bytes 1 333 4096 4096 4046 8 8\n"
                 "save_sync_us 1 5 125 -1 -1\nseal_sync_us 1 130 190 60 5000 1 0\n")
        sample = self.sample.replace("120 60", "120 0")
        row = parse(sample, 0, 80)
        validate_handoffs(row, trace, "hot")
        self.assertEqual(row["barriers"]["save"][0]["seal"]["elapsed_us"], 60)
        body = "body_write_us 1 1 4\n"
        validate_handoffs(row, trace + body, "hot")
        for bad in (body + body, "body_write_us 2 1 4", "body_write_us 1 -1 3",
                    "body_write_us 1 3 2", "body_write_us 1 3 6"):
            with self.assertRaises(ValueError):
                validate_handoffs(parse(sample, 0, 80), trace + bad, "hot")
        validate_trace(row, "reap_us 90 1100 310", "hot")
        header = dict(rounds=1, max_first_start_us=80, mode="hot", sha256={})
        totals = dict(counts=dict(resumed=1), passed=1, checks_pass=True)
        rows = map(json.dumps, (header, dict(row, index=0, exit=0), totals))
        report = next(summarize(rows, sync_threshold_us=60))
        self.assertNotIn("handoff_sync", report)  # No successor marker after a target cut.
        costs, = report["save_latency"]
        self.assertEqual(costs["save"]["p99_us"], 200)
        self.assertEqual(costs["seal"]["at_least"], 1)
        self.assertEqual(costs["body_write"]["p99_us"], 3)
        self.assertEqual(costs["write_to_sync"]["p99_us"], 1)
        self.assertNotIn("directory", costs)
        self.assertEqual(crossed_barrier(dict(row, collecting_slack_us=450), "save"), "save_seal_sync")
        # Snapshot 60 us after durable. Only offsets 125..130 of the
        # 200 us save are between the body and seal sync barriers.
        for age in (130, 133, 135):
            item = dict(parse(sample, 0, 80), index=0, exit=0)
            validate_trace(item, "reap_us 90 1100 310", "hot")
            validate_handoffs(item, trace + f"retiring_hint_us 1 30 100 {age} 5 101\n", "hot")
            group, = next(summarize(map(json.dumps, (header, item, totals)), exits=True))["retiring_hints"]
            self.assertEqual(group["state"], "parked")
            for outside in (129, 136):
                item["retiring_hint"]["age_us"] = outside
                with self.assertRaisesRegex(ValueError, "seal interval"):
                    next(summarize(map(json.dumps, (header, item, totals))))
        for bad in (trace.split("seal_sync_us")[0], trace + trace.splitlines()[-1],
                    trace.replace("4046", "4096"), trace.replace("130", "110"),
                    trace.replace("-1 -1", "0 0"), trace.replace("5000", "62000"),
                    trace.replace("190 60", "191 20"), trace.replace("190 60", "201 71")):
            with self.assertRaises(ValueError):
                validate_handoffs(parse(sample, 0, 80), bad, "hot")

    def test_image_accounting(self):
        stage = "storage_us 1 900 500 520 100 280\n"
        def image(fields):
            return "image_bytes " + fields + "\n"
        for fields in ("1 333 8192 8192 135 16 16", "1 333 0 391 391 0 8",
                       "1 333 150 391 391 8 -1", "1 333 4096 4096 4096 -1 8",
                       "1 5000 5058 5058 962 16 16"):
            item = parse(self.sample, 0, 80)
            validate_handoffs(item, stage + image(fields), "hot")
            self.assertEqual(item["images"][0]["written_bytes"], int(fields.split()[4]))
        valid = image("1 333 8192 8192 391 16 16")
        for bad in (valid, stage + valid + valid, stage + image("1 333 0 391 391 0"),
                    *(stage + image(f) for f in ("2 333 8192 8192 391 16 16", "1 0 0 58 58 0 8",
                       "1 333 0 391 135 0 8", "1 333 58 391 391 0 8", "1 333 8192 8192 8192 16 16",
                       "1 333 8192 8191 391 16 16", "1 333 8192 8192 390 16 16",
                       "1 333 8192 8192 391 -2 8", "1 333 4096 4096 3840 8 8",
                       "1 333 8388667 8388667 391 0 0"))):
            with self.assertRaises(ValueError):
                validate_handoffs(parse(self.sample, 0, 80), bad, "hot")

    def test_reservation_offset(self):
        stage = "storage_us 1 900 500 520 100 280 "
        for offset in (100, 110, 120):
            item = parse(self.sample, 0, 80)
            validate_handoffs(item, stage + str(offset), "hot")
            self.assertEqual(item["storage"][0]["reserve_offset_us"], offset)
        for bad in ("99", "121", "-1", "110 110", "x"):
            with self.assertRaises(ValueError):
                validate_handoffs(parse(self.sample, 0, 80), stage + bad, "hot")

    def test_storage_preparation(self):
        stage = "storage_us 1 900 500 520 100 280\n"
        item = parse(self.sample, 0, 80)
        validate_handoffs(item, stage, "hot")
        self.assertEqual(item["storage"], [dict(version=1, stage_us=400, staged_lead_us=500,
                                                wait_to_collect_us=520, intent_sync_us=100,
                                                window_sync_us=280)])
        for bad in (stage + stage, stage.replace("us 1", "us 2"), stage.replace("500", "901"),
                    stage.replace("280", "301"), stage.replace("520", "-1"), stage.replace("280", "")):
            with self.assertRaises(ValueError):
                validate_handoffs(parse(self.sample, 0, 80), bad, "hot")
        with self.assertRaises(ValueError):
            validate_handoffs(parse("no_cut", 3, 80), stage, "paired")

    def test_paired_intent_prewrite(self):
        trace = ("primary_cut_us 1 2200 100 1200 220 900 30\nprimary_cut_us 2 950 20 80 30 40 78\n"
                 "handoff_us 2 900 30 380 400 430 470\nhandoff_us 3 850 80 710 560 810 40\n"
                 "storage_us 1 900 500 520 100 0 110\nstorage_us 2 900 500 520 0 0 10\n"
                 "storage_us 3 900 500 520 80 0 100\n")
        stages = ("intent_stage 1 paired 40\nintent_stage 2 reused -1\n"
                  "intent_stage 3 paired 60\n")

        def observe(events):
            item = dict(parse(self.sample, 0, 80), index=0, exit=0)
            validate_trace(item, "reap_us 90 1100 310", "follow")
            validate_handoffs(item, events, "follow")
            return item

        def report(item):
            header = dict(rounds=1, max_first_start_us=80, mode="follow", sha256={})
            totals = dict(counts=dict(resumed=1), passed=1, checks_pass=True)
            return next(summarize(map(json.dumps, (header, item, totals)), sync_threshold_us=50))

        self.assertNotIn("intent_stages", report(observe(trace)))
        item = observe(trace + stages)
        first, second, last = report(item)["intent_stages"]
        self.assertEqual(first["following_sync"], latency_stats([40], 50))
        self.assertEqual(first["staging_sync"], latency_stats([100], 50))
        self.assertEqual(second["stage"], "reused")
        self.assertNotIn("following_sync", second)
        self.assertTrue(last["target"])
        self.assertNotIn("directory", last)
        for bad in (stages + stages, stages.splitlines()[0], stages.replace("1 paired", "2 paired"),
                    stages.replace("reused", "single"), stages.replace("paired 40", "single -1"),
                    stages.replace("paired 40", "paired 101"), stages.replace("paired 40", "paired -1"),
                    stages.replace("reused -1", "reused 0"), stages.replace("paired 60", "other -1")):
            with self.assertRaises(ValueError):
                observe(trace + bad)
        with self.assertRaises(ValueError):
            observe(trace.replace("520 0 0", "520 1 0") + stages)
        for key, value in (("intent_stage", "reused"), ("following_sync_us", False)):
            changed = observe(trace + stages)
            changed["storage"][0][key] = value
            with self.assertRaises(ValueError):
                report(changed)
        del item["storage"][1]["following_sync_us"]
        with self.assertRaises(ValueError):
            report(item)

    def test_all_primary_handoffs(self):
        item = parse(self.sample, 0, 80)
        first = "handoff_us 2 900 30 380 400 430 470\n"
        second = "handoff_us 3 850 80 710 560 810 40\n"
        validate_handoffs(item, first + second, "paired")
        self.assertEqual([r["intent_us"] for r in item["handoffs"]], [350, 630])
        self.assertEqual([r["intent_after_ready_us"] for r in item["handoffs"]], [0, 150])
        cuts = "primary_cut_us 1 2200 100 1200 220 900 30\nprimary_cut_us 2 950 20 80 30 40 78\n"
        validate_handoffs(item, cuts + first + second, "paired")
        self.assertEqual([r["prior_save_us"] for r in item["handoffs"]], [1200, 80])
        self.assertEqual([r["observer_to_intent_us"] for r in item["handoffs"]], [0, 2])
        self.assertNotIn("prepare_us", item["handoffs"][0])
        work = "intent_work_us 2 30 30 30 0 350\nintent_work_us 3 78 79 79 200 300\n"
        validate_handoffs(item, work + cuts + first + second, "paired")
        self.assertEqual([r["prepare_us"] for r in item["handoffs"]], [0, 1])
        self.assertEqual([r["queue_to_intent_us"] for r in item["handoffs"]], [0, 1])
        self.assertEqual([r["intent_directory_sync_us"] for r in item["handoffs"]], [350, 300])
        wakes = "intent_wake 2 1\nintent_wake 3 2\n"
        validate_handoffs(item, wakes + work + cuts + first + second, "paired")
        self.assertEqual([r["intent_wake"] for r in item["handoffs"]], ["unlocked", "polling"])
        hints = "intent_hint_us 2 20 30 3 22\nintent_hint_us 3 250 190 20 -1\n"
        tail = wakes + work + cuts + first + second
        validate_handoffs(item, hints + tail, "paired")
        self.assertEqual(item["handoffs"][1]["intent_hint"]["entered_us"], 20)
        for bad in (hints + hints, hints.split("\n", 1)[0]+"\n", hints.replace("us 2", "us 3"),
                    hints.replace("3 22", "3 19"), hints.replace("3 22", "-1 22"),
                    hints.replace("3 22", "31 31"), hints.replace("3 22", "3 -1"),
                    hints.replace("20 -1", "-1 -1"), hints.replace("250", "1001"),
                    hints.replace("250", "1000"), hints.replace("190", "90")):
            with self.assertRaises(ValueError):
                validate_handoffs(item, bad + tail, "paired")
        for idle in ("0 -1 -1 -1", "30 10 -1 -1"):
            validate_handoffs(item, hints.replace("20 30 3 22", idle) + tail, "paired")
        item["handoffs"][0]["intent_hint"]["budget_us"] = True
        with self.assertRaises(ValueError):
            check_storage(item, "paired")
        for bad in (wakes.split("\n", 1)[1], wakes+wakes, wakes.replace("3 2", "2 2"),
                    wakes.replace("2 1", "2 -1"), wakes.replace("3 2", "3 3")):
            with self.assertRaises(ValueError):
                validate_handoffs(item, bad + work + cuts + first + second, "paired")
        stage = "".join(f"storage_us {i} 7000 1000 10 400 2400\n" for i in (1, 2, 3))
        validate_handoffs(item, stage + work + cuts + first + second, "paired")
        self.assertEqual(len(item["storage"]), 3)
        with self.assertRaises(ValueError):
            validate_handoffs(item, stage.replace("2400", "2400 500", 1) + work + cuts + first + second, "paired")
        with self.assertRaises(ValueError):
            validate_handoffs(item, stage.split("\n", 1)[1] + work + cuts + first + second, "paired")
        for bad in (work.split("\n", 1)[1], work + work, work.replace("us 3", "us 2"),
                    work.replace("78", "77"), work.replace("78", "80"), work.replace("79 79", "79 78"),
                    work.replace("79 79", "80 81"), work.replace("350", "351"),
                    work.replace("200", "-1"), work.replace("200 300", "200")):
            with self.assertRaises(ValueError):
                validate_handoffs(item, bad + cuts + first + second, "paired")
        with self.assertRaises(ValueError):
            validate_handoffs(item, work + first + second, "paired")
        with self.assertRaises(ValueError):
            validate_handoffs(item, work + cuts + first + second.replace("710 560", "710 78"), "paired")
        for bad in (cuts.split("\n", 1)[1], cuts + cuts, cuts.replace("us 2", "us 1"),
                    cuts.replace("950", "951"), cuts.replace("900", "990"),
                    cuts.replace("78", "-1"), cuts.replace("78", "81"), cuts.replace("40 78", "40")):
            with self.assertRaises(ValueError):
                validate_handoffs(item, bad + first + second, "paired")
        for bad in (first, first + first, second + first, (first + second).replace("810", "811"),
                    (first + second).replace("80 710", "720 710"), first + second + second):
            with self.assertRaises(ValueError):
                validate_handoffs(item, bad, "paired")
        with self.assertRaises(ValueError):
            validate_handoffs(parse("no_cut", 3, 80), first, "paired")

    def test_failed_rounds(self):
        self.assertFalse(parse("no_cut", 3, 1000)["passed"])
        for stages, calls in (("-1 -1 -1", 0), ("210 -1 -1", 1), ("210 801 -1", 1)):
            row = f"cut 3000 300 200 120 60 1500 hot 80000 {stages} rejected 1000 {calls} -50"
            self.assertFalse(parse(row, 3, 1000)["passed"])

    def test_invalid_evidence(self):
        for row, code in ((self.sample, 3), ("no_cut", 0), ("", 0), (self.sample + " extra", 0),
                          (self.sample.replace("120", "180"), 0),
                          (self.sample.replace("3000", "3001"), 0),
                          (self.sample.replace("350", "-1"), 0),
                          (self.sample.replace("350", "690"), 0),
                          (self.sample.replace("80000", "999"), 0)):
            with self.subTest(row=row, code=code), self.assertRaises(ValueError):
                parse(row, code, 1000)


if __name__ == "__main__":
    unittest.main()
