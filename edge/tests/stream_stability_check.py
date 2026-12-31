"""Exercise the resource gate with a simulated clock and /proc samples."""
from collections import Counter
from io import StringIO
from pathlib import Path
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "benchmarks"))
import stream_stability as gate


class Stability(unittest.TestCase):
    def simulate(self, mutate=lambda sample, tick: None, *, failed=False, lost=False, lock=None, rr=False):
        clock = SimpleNamespace(tick=0)
        service = SimpleNamespace(pid=1, returncode=int(failed),
                                  poll=lambda: None if clock.tick < 300 else int(failed))
        load = [SimpleNamespace(poll=lambda: 1 if lost else None)]

        def advance(seconds):
            self.assertEqual(seconds, 0.2)
            clock.tick += 1

        def snapshot(pid, root, verify_rr):
            self.assertEqual(verify_rr, rr)
            sample = Counter(processes=5, threads=10, descriptors=49, rss_kib=20000,
                             virtual_kib=350000, files=4, disk_bytes=24576)
            mutate(sample, clock.tick)
            return sample

        clock.monotonic = lambda: clock.tick/5
        clock.sleep = advance
        with patch.object(gate, "time", clock), patch.object(gate, "snapshot", snapshot):
            return gate.measure(service, load, None, 600, True, True, lock, rr)

    def test_realtime(self):
        self.assertEqual(self.simulate(lambda s, t: s.update(rr_threads=4), rr=True)["rr_full"], 300)
        with self.assertRaisesRegex(RuntimeError, "expected four"):
            self.simulate(lambda s, t: s.update(rr_threads=3 if t == 120 else 4), rr=True)
        with self.assertRaisesRegex(RuntimeError, "rr_threads over budget"):
            self.simulate(lambda s, t: s.update(rr_threads=5 if t == 1 else 4), rr=True)

    def test_locked_image(self):
        def pinned(s, t):
            s.update(locked_processes=3, max_locked_kib=4096)
        self.assertEqual(self.simulate(pinned, lock=4096)["locked_full"], 300)
        with self.assertRaisesRegex(RuntimeError, "max_locked_kib over budget"):
            self.simulate(pinned, lock=4095)
        with self.assertRaisesRegex(RuntimeError, "insufficient locked samples"):
            self.simulate(lambda s, t: pinned(s, t) if t > 61 else None, lock=4096)

    def test_descriptor_exit_race(self):
        proc = Path("/proc/example")
        with patch.object(gate.os, "listdir", return_value=["0", "2"]):
            self.assertEqual(gate.descriptor_count(proc), 2)
        with patch.object(gate.os, "listdir", side_effect=PermissionError):
            with patch.object(Path, "read_text", return_value="State: Z\n"):
                self.assertIsNone(gate.descriptor_count(proc))
            with patch.object(Path, "read_text", return_value="VmSize: 40 kB\n"):
                with self.assertRaises(PermissionError):
                    gate.descriptor_count(proc)
            with patch.object(Path, "read_text", side_effect=PermissionError):
                with self.assertRaises(PermissionError):
                    gate.descriptor_count(proc)

    def test_start_latency(self):
        trace = ("phase,count,p50_us,p95_us,p99_us,p999_us,max_us,ge_1ms\n"
                 "opening,1199,20,200,790,1100,1400,2\n"
                 "interior,1200,10,20,30,40,200,0\n"
                 "min_activate_lead_us,-15\n")
        row = "checkpoint,600,1,10000,500,9900,2000,8900,7000\n"
        audited = gate.read_latency(StringIO(trace+row), 600, True)
        self.assertEqual(audited["checkpoint"]["max_cut_us"], 10000)
        for bad in ("", row.replace("600", "599"), row.replace("10000", "9999"),
                    row.replace("9900", "950"), row.replace("7000", "9999"), row+row):
            with self.subTest(bad=bad), self.assertRaises(RuntimeError):
                gate.read_latency(StringIO(trace+bad), 600, True)
        result = gate.read_latency(StringIO(trace), 600)
        self.assertEqual(result["min_activate_lead_us"], -15)
        self.assertEqual(result["start_latency"]["opening"]["p999_us"], 1100)
        for bad in (trace.replace("1199", "1198"), trace.replace("interior", "opening"),
                    trace.replace("790", "1201"), trace.replace("1400", "18000"),
                    trace.replace("1400,2", "1400,0"), trace.replace("20,200", "-1,200"),
                    trace.split("min_activate")[0], trace+"unexpected\n"):
            with self.subTest(bad=bad), self.assertRaises(RuntimeError):
                gate.read_latency(StringIO(bad), 600)

    def test_flat(self):
        result = self.simulate()
        self.assertEqual(result["full"], 300)
        self.assertEqual(result["mean_growth"], dict(rss_kib=0, descriptors=0, threads=0))

    def test_peak(self):
        for name, cap in gate.LIMITS.items():
            with self.subTest(name=name), self.assertRaisesRegex(RuntimeError, name+" over budget"):
                self.simulate(lambda s, t: s.update({name: cap}) if t == 100 else None)

    def test_growth_below_peak(self):
        for name, delta in dict(threads=2, descriptors=2, rss_kib=8193).items():
            with self.subTest(name=name), self.assertRaisesRegex(RuntimeError, name+" growth"):
                self.simulate(lambda s, t: s.update({name: delta}) if t >= 150 else None)

    def test_invalid_schedule(self):
        for args in (["--sealed-checkpoint"], ["--steady-minutes", "1", "--sealed-checkpoint"],
                     ["--rtkit-rr"], ["--rtkit-rr", "--steady-minutes", "1", "--rtkit-nice", "-10"],
                     ["--rtkit-rr", "--steady-minutes", "1", "--fair-slice-us", "100"],
                     ["--steady-minutes", "1", "--workers-on-control"],
                     ["--workers-on-control", "--control-cpus", "4"],
                     ["--rtkit-nice", "-10"], ["--steady-minutes", "1", "--rtkit-nice", "0"],
                     ["--steady-minutes", "1", "--rtkit-nice", "-21"],
                     ["--lock-image-kib", "10"], ["--steady-minutes", "1", "--lock-image-kib", "0"],
                     ["--steady-minutes", "1", "--lock-image-kib", "2147483648"],
                     ["--control-cpus", "4"], ["--steady-minutes", "1", "--control-cpus", "0"],
                     ["--steady-minutes", "1", "--control-cpus", "5"],
                     ["--audit-dispatch"], ["--guard", "--interior-poll-us", "10"],
                     ["--steady-minutes", "1", "--interior-poll-us", "0"],
                     ["--steady-minutes", "1", "--interior-poll-us", "1001"],
                     ["--fair-slice-us", "100"], ["--guard", "--timer-slack-ns", "1"],
                     ["--steady-minutes", "1", "--fair-slice-us", "99"],
                     ["--steady-minutes", "1", "--fair-slice-us", "100001"],
                     ["--steady-minutes", "1", "--timer-slack-ns", "0"],
                     ["--steady-minutes", "1", "--timer-slack-ns", "1000001"]):
            with self.subTest(args=args), patch.object(sys, "argv", ["test", "exe", "root", *args]), \
                    patch.object(sys, "stderr", StringIO()), self.assertRaises(SystemExit) as error:
                gate.main()
            self.assertEqual(error.exception.code, 2)

    def test_incomplete(self):
        with self.assertRaisesRegex(RuntimeError, "exit=1"):
            self.simulate(failed=True)
        with self.assertRaisesRegex(RuntimeError, "lost competing"):
            self.simulate(lost=True)
        with self.assertRaisesRegex(RuntimeError, "full=0"):
            self.simulate(lambda s, t: s.subtract(processes=1))
        with self.assertRaisesRegex(RuntimeError, "insufficient samples"):
            self.simulate(lambda s, t: s.subtract(processes=1) if t < 25 else None)


if __name__ == "__main__":
    unittest.main()
