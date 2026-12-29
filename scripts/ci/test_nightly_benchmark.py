#!/usr/bin/env python3

import json
import os
import subprocess
import sys
import tempfile
import unittest

import nightly_benchmark

SCRIPT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "nightly_benchmark.py")


def record(cpu, reference_cpu=10.0, use_case="canary_release", unsupported=(), failed=()):
    def system(value):
        return {"insert samples per second": 1000.0, "cpu seconds": value, "median query ms": 2.0,
                "p99 query ms": 3.0, "peak resident bytes": 5, "disk bytes": "not measured"}
    return {"use_case": use_case, "run_id": "x", "details": {
        "arm_name": "noraw-eps0.01", "reference": "VictoriaMetrics", "candidate": "AsapDB",
        "unsupported": {q: "why" for q in unsupported}, "failed": {q: "why" for q in failed},
        "systems": {"VictoriaMetrics": system(reference_cpu), "AsapDB": system(cpu)}}}


class NightlyBenchmarkTest(unittest.TestCase):
    def night(self, root, records, *flags, machine="m1", trials=None):
        results = os.path.join(root, "index.json")
        with open(results, "w") as f:
            json.dump(records, f)
        done = subprocess.run(
            [sys.executable, SCRIPT, "--results", results, "--history", os.path.join(root, "history.json"),
             "--summary", os.path.join(root, "summary.md"), "--commit", "a" * 40, "--asapbench-commit", "b" * 40,
             "--machine", machine, "--trials", str(trials or len(records)), "--date", "2026-12-29", *flags],
            capture_output=True, text=True)
        self.assertEqual(done.stderr, "")
        with open(os.path.join(root, "summary.md")) as f:
            return done.returncode, done.stdout, f.read()

    def test_a_night_worse_by_more_than_the_margin_gets_a_warning_and_passes(self):
        with tempfile.TemporaryDirectory() as root:
            code, _, text = self.night(root, [record(1.0), record(1.1), record(9.0)])
            self.assertEqual(code, 0)
            self.assertIn("No earlier comparable night", text)
            code, out, text = self.night(root, [record(1.15)] * 3)
            self.assertEqual((code, out), (0, ""))
            self.assertIn("benchmark: as usual", text)
            code, out, text = self.night(root, [record(1.5)] * 3)
            self.assertEqual(code, 0)
            self.assertIn("::warning title=Nightly benchmark::canary_release: CPU seconds is 33.3% worse", out)
            self.assertIn("benchmark: worse than usual", text)
            self.assertIn("**33.3% worse**", text)
            with open(os.path.join(root, "history.json")) as f:
                self.assertEqual(len(json.load(f)), 3)

    def test_nights_of_another_machine_or_number_of_trials_are_not_compared(self):
        with tempfile.TemporaryDirectory() as root:
            self.night(root, [record(1.0)] * 3)
            self.assertEqual(self.night(root, [record(5.0)] * 3, machine="m2")[1], "")
            self.assertEqual(self.night(root, [record(5.0)] * 2)[1], "")

    def test_a_missing_result_trial_or_answer_fails_the_night(self):
        with tempfile.TemporaryDirectory() as root:
            code, out, _ = self.night(root, [record(1.0, unsupported=["entropy", "new"], failed=["q1"])],
                                      "--expect", "canary_release", "--expect", "autoscaling",
                                      "--known-unsupported", "entropy", trials=3)
        self.assertEqual(code, 1)
        for reason in ("autoscaling: no result", "canary_release: 1 of 3 trials have a result",
                       "query q1 failed", "query new is not supported"):
            self.assertIn(reason, out)
        self.assertNotIn("query entropy", out)

    def test_higher_and_lower_are_better_where_they_should_be(self):
        self.assertGreater(nightly_benchmark.worse_by(50, 100, True), 0)
        self.assertLess(nightly_benchmark.worse_by(50, 100, False), 0)
        self.assertIsNone(nightly_benchmark.worse_by(None, 100, False))


if __name__ == "__main__":
    unittest.main()
