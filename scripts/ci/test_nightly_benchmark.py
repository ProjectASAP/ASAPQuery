#!/usr/bin/env python3

import json
import os
import subprocess
import sys
import tempfile
import unittest

import nightly_benchmark

SCRIPT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "nightly_benchmark.py")


QUERIES = {"p99": "quantile_over_time(0.99, latency[5m])", "total": "sum_over_time(bytes[5m])",
           "top": "topk(2, sum by (client) (count_over_time(requests[5m])))"}


def write_answers(run, p99=(0.01, 0.03, 0.02, 0.02), total=(0.0, 1e-13), top=("a", "b")):
    """What ASAPBench writes beside its index: each answer's error, and both systems' answers."""
    def row(query, metric, value, time=0, **labels):
        return {"time": time, "metric": metric, "value": value, "labels": {"query": query, **labels}}
    os.makedirs(os.path.join(run, "low_level"), exist_ok=True)
    with open(os.path.join(run, "low_level.json"), "w") as f:
        json.dump([row("total", "relative_error", e) for e in total] + [row("p99", "relative_error", 9.0)], f)
    with open(os.path.join(run, "low_level", "city-1.json"), "w") as f:
        json.dump([row("p99", "rank_error", e) for e in p99], f)
    with open(os.path.join(run, "query_result.json"), "w") as f:
        json.dump([row("top", "value", 1.0, client=c, arm="exact") for c in ("a", "b")]
                  + [row("top", "value", 1.0, client=c, arm="approx") for c in top], f)


def record(cpu, reference_cpu=10.0, use_case="canary_release", unsupported=(), failed=()):
    def system(value):
        return {"insert samples per second": 1000.0, "cpu seconds": value, "median query ms": 2.0,
                "p99 query ms": 3.0, "peak resident bytes": 5, "disk bytes": "not measured"}
    return {"use_case": use_case, "run_id": "x", "details": {
        "arm_name": "noraw-eps0.01", "reference": "VictoriaMetrics", "candidate": "AsapDB",
        "promql": {q: text for q, text in QUERIES.items() if q not in failed},
        "reference_vs_truth": {"p99": {"answers": 4}, "total": {"answers": 2}},
        "unsupported": {q: "why" for q in unsupported}, "failed": {q: "why" for q in failed},
        "systems": {"VictoriaMetrics": system(reference_cpu), "AsapDB": system(cpu)}}}


class NightlyBenchmarkTest(unittest.TestCase):
    def night(self, root, records, *flags, machine="m1", trials=None, **answers):
        results = os.path.join(root, "index.json")
        write_answers(os.path.join(root, "x"), **answers)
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

    def test_answers_further_off_than_usual_get_a_warning(self):
        with tempfile.TemporaryDirectory() as root:
            self.night(root, [record(1.0)] * 3)
            with open(os.path.join(root, "history.json")) as f:
                answers = json.load(f)[0]["use_cases"]["canary_release"]["answers"]
            self.assertEqual(answers["p99"], {"measure": "rank error", "error": 0.02})
            self.assertEqual(answers["top"], {"measure": "wrong entries", "error": 0.0})
            code, out, text = self.night(root, [record(1.0)] * 3)
            self.assertEqual((code, out), (0, ""))
            self.assertIn("| total, mean relative error | exact | exact |", text)
            code, out, _ = self.night(root, [record(1.0)] * 3, p99=(0.03,) * 4, total=(0.0, 0.1), top=("a", "c"))
            self.assertEqual(code, 0)
            for warning in ("p99, mean rank error is 3.000%, usually 2.000%",
                            "total, mean relative error is 5.000%, usually 0.000%",
                            "top, mean wrong entries is 50.000%, usually 0.000%"):
                self.assertIn(warning, out)

    def test_a_missing_or_infinitely_wrong_answer_counts_as_entirely_wrong(self):
        with tempfile.TemporaryDirectory() as root:
            write_answers(root, p99=(0.0, 0.0), total=(0.0, "inf"), top=())
            answers = nightly_benchmark.answer_errors(root, record(1.0)["details"])
        self.assertEqual({q: a["error"] for q, a in answers.items()}, {"p99": 0.5, "total": 0.5, "top": 1.0})

    def test_a_query_without_a_known_accuracy_fails_the_night(self):
        with tempfile.TemporaryDirectory() as root:
            code, out, _ = self.night(root, [record(1.0)], total=())
        self.assertEqual(code, 1)
        self.assertIn("nothing says how accurate total is", out)

    def test_higher_and_lower_are_better_where_they_should_be(self):
        self.assertGreater(nightly_benchmark.worse_by(50, 100, True), 0)
        self.assertLess(nightly_benchmark.worse_by(50, 100, False), 0)
        self.assertIsNone(nightly_benchmark.worse_by(None, 100, False))


if __name__ == "__main__":
    unittest.main()
