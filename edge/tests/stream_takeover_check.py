"""Offline validation of the optional host takeover measurement."""
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "benchmarks"))
from stream_takeover import parse, validate_trace


class Takeover(unittest.TestCase):
    sample = "cut 3000 300 200 120 60 1500 hot 80000 200 350 110 resumed 1000 80"

    def test_inclusive_limit(self):
        self.assertTrue(parse(self.sample, 0, 80)["passed"])
        self.assertFalse(parse(self.sample, 0, 79)["passed"])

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

    def test_prior_cut(self):
        row = "cut_failure 2 timing -50 6 2 1 0\n"
        prior = "prior_cut_us 1 2000 250 1500 550 700 250"
        item = parse("no_cut", 3, 1000)
        validate_trace(item, row + prior, "follow")
        self.assertEqual(item["durable_to_guard_us"], 300)
        self.assertEqual(item["prior_version"], 1)
        self.assertFalse(item["passed"])
        for bad in (prior, row, row + prior + "\n" + prior, row + prior.replace("us 1", "us 2"),
                    row + prior.replace("1500", "1499"), row + prior.replace("700", "999"),
                    row.replace("-50", "251") + prior):
            with self.assertRaises(ValueError):
                validate_trace(parse("no_cut", 3, 1000), bad, "paired")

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
