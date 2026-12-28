"""Exercise the resource gate with a simulated clock and /proc samples."""
from collections import Counter
from pathlib import Path
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "benchmarks"))
import stream_stability as gate


class Stability(unittest.TestCase):
    def simulate(self, mutate=lambda sample, tick: None, *, failed=False, lost=False):
        clock = SimpleNamespace(tick=0)
        service = SimpleNamespace(pid=1, returncode=int(failed),
                                  poll=lambda: None if clock.tick < 300 else int(failed))
        load = [SimpleNamespace(poll=lambda: 1 if lost else None)]

        def advance(seconds):
            self.assertEqual(seconds, 0.2)
            clock.tick += 1

        def snapshot(pid, root):
            sample = Counter(processes=5, threads=10, descriptors=49, rss_kib=20000,
                             virtual_kib=350000, files=4, disk_bytes=24576)
            mutate(sample, clock.tick)
            return sample

        clock.monotonic = lambda: clock.tick/5
        clock.sleep = advance
        with patch.object(gate, "time", clock), patch.object(gate, "snapshot", snapshot):
            return gate.measure(service, load, None, 600, True, True)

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
