#!/usr/bin/env python3
"""Compare tonight's benchmark of AsapDB with earlier nights and add it to the history.

ASAPBench's use-case script writes one record per use case and trial (`index.json`), and beside it a
directory per record with the error of each answer against the exact one. This takes the median over the
trials, compares it with the median of the last nights that ran the same ASAPBench commit with the same
trials on the same machine, and writes a Markdown summary. It warns when AsapDB got worse by more than the
margin or its answers are further off, and fails when a use case has no result or a query without an answer.
`nightly_benchmark.html` draws the history.

The reference system is the same version every night: when its numbers move too, the machine changed.
"""

import argparse
import glob
import json
import os
import statistics
import sys

# name in the record, column title, whether higher is better, whether a change is worth a warning
METRICS = (("insert samples per second", "samples written per second", True, True),
           ("cpu seconds", "CPU seconds", False, True),
           ("peak resident bytes", "peak memory, bytes", False, True),
           ("disk bytes", "disk, bytes", False, True),
           ("median query ms", "median query, ms", False, True),
           ("p99 query ms", "99th percentile query, ms", False, False))

RANK, RELATIVE, WRONG = "rank error", "relative error", "wrong entries"
# An exact answer differs from another exact one by rounding only.
EXACT = 1e-9


def read_rows(run, kind):
    """The rows of one kind; ASAPBench splits some over several files."""
    out = []
    for path in [os.path.join(run, f"{kind}.json"), *glob.glob(os.path.join(glob.escape(run), kind, "*.json"))]:
        if os.path.exists(path):
            with open(path) as f:
                out += json.load(f)
    return out


def wrong_entries(run):
    """Per query: the share of the exact list that AsapDB's list leaves out, for each evaluation."""
    lists = {}
    for row in read_rows(run, "query_result"):
        labels = dict(row["labels"])
        arm = labels.pop("arm")
        arms = lists.setdefault((labels["query"], row["time"]), {})
        arms.setdefault(arm, set()).add(json.dumps(labels, sort_keys=True))
    out = {}
    for (query, _), arms in lists.items():
        if arms.get("exact"):
            out.setdefault(query, []).append(len(arms["exact"] - arms.get("approx", set())) / len(arms["exact"]))
    return out


def answer_errors(run, details):
    """Per query: which error is measured, and its mean over the answers.

    A top-k list is measured by its wrong entries, a quantile by how far its rank is off, and any other
    answer by its relative error. An answer that is missing or infinitely off counts as entirely wrong.
    """
    recorded = {}
    for row in read_rows(run, "low_level"):
        if row["metric"] in ("rank_error", "relative_error"):
            by_metric = recorded.setdefault(row["labels"]["query"], {})
            error = row["value"] if isinstance(row["value"], (int, float)) else 1.0  # "inf" and "nan" are text
            by_metric.setdefault(row["metric"], []).append(error)
    wrong = wrong_entries(run) if any(text.startswith("topk(") for text in details["promql"].values()) else {}
    out = {}
    for query, text in details["promql"].items():
        if text.startswith("topk("):
            measure, errors, answers = WRONG, wrong.get(query, []), 0
        else:
            by_metric = recorded.get(query, {})
            measure = RANK if "rank_error" in by_metric else RELATIVE
            errors = by_metric.get(measure.replace(" ", "_"), [])
            answers = details["reference_vs_truth"].get(query, {}).get("answers", 0)
        if errors:
            missing = max(0, answers - len(errors))
            out[query] = {"measure": measure, "error": (sum(errors) + missing) / (len(errors) + missing)}
    return out


def median_errors(trials):
    out = {}
    for query in {query for trial in trials for query in trial}:
        found = [trial[query] for trial in trials if query in trial]
        out[query] = {"measure": found[0]["measure"], "error": statistics.median(e["error"] for e in found)}
    return dict(sorted(out.items()))


def medians(records, system):
    out = {}
    for name, *_ in METRICS:
        values = [record["details"]["systems"][system].get(name) for record in records]
        values = [value for value in values if isinstance(value, (int, float))]
        if values:
            out[name] = statistics.median(values)
    return out


def tonight(records, runs):
    """Per use case: the arm, each system's medians over the trials, how far AsapDB's answers are off, and
    the queries that got no answer."""
    by_use_case = {}
    for record in records:
        by_use_case.setdefault(record["use_case"], []).append(record)
    out = {}
    for use_case, trials in sorted(by_use_case.items()):
        details = trials[0]["details"]
        out[use_case] = {
            "arm": details["arm_name"],
            "trials": len(trials),
            "candidate": medians(trials, details["candidate"]),
            "reference": medians(trials, details["reference"]),
            "answers": median_errors([answer_errors(os.path.join(runs, trial["run_id"]), trial["details"])
                                      for trial in trials]),
            "queries": sorted(details["promql"]),
            "unsupported": sorted({query for trial in trials for query in trial["details"]["unsupported"]}),
            "failed": sorted({query for trial in trials for query in trial["details"]["failed"]})}
    return out


def comparable(night, entry):
    return all(night[key] == entry[key] for key in ("asapbench_commit", "machine", "trials"))


def usual(nights, use_case, arm, role, metric):
    values = [night["use_cases"][use_case][role][metric] for night in nights
              if use_case in night["use_cases"] and night["use_cases"][use_case]["arm"] == arm
              and metric in night["use_cases"][use_case][role]]
    return statistics.median(values) if values else None


def usual_error(nights, use_case, arm, query, measure):
    errors = [night["use_cases"][use_case]["answers"][query]["error"] for night in nights
              if use_case in night["use_cases"] and night["use_cases"][use_case]["arm"] == arm
              and night["use_cases"][use_case].get("answers", {}).get(query, {}).get("measure") == measure]
    return statistics.median(errors) if errors else None


def worse_by(value, before, higher_is_better):
    """How much worse, as a fraction of the better number's side: 0.1 is 10% worse, below 0 is better."""
    if not value or not before:
        return None
    return before / value - 1 if higher_is_better else value / before - 1


def percent(change):
    return "" if change is None else f"{abs(change):.1%} {'worse' if change > 0 else 'better'}"


def compare(entry, nights, margin, expected, known_unsupported):
    """The summary's table rows, the reasons for the night to fail, and what got worse."""
    rows, problems, warnings = [], [], []
    for use_case in expected:
        if use_case not in entry["use_cases"]:
            problems.append(f"{use_case}: no result")
    for use_case, result in entry["use_cases"].items():
        if result["trials"] != entry["trials"]:
            problems.append(f"{use_case}: {result['trials']} of {entry['trials']} trials have a result")
        for query in result["failed"]:
            problems.append(f"{use_case}: query {query} failed")
        for query in result["unsupported"]:
            if query not in known_unsupported:
                problems.append(f"{use_case}: query {query} is not supported")
        for metric, title, higher_is_better, warn in METRICS:
            value = result["candidate"].get(metric)
            before = usual(nights, use_case, result["arm"], "candidate", metric)
            change = worse_by(value, before, higher_is_better)
            reference = worse_by(result["reference"].get(metric),
                                 usual(nights, use_case, result["arm"], "reference", metric), higher_is_better)
            regressed = warn and change is not None and change > margin
            if regressed:
                warnings.append(f"{use_case}: {title} is {percent(change)} than usual")
            rows.append((use_case, title, value, before, change, reference, regressed))
        for query in result["queries"]:
            if query in result["unsupported"] or query in result["failed"]:
                continue
            if query not in result["answers"]:
                problems.append(f"{use_case}: nothing says how accurate {query} is")
                continue
            measure, error = result["answers"][query]["measure"], result["answers"][query]["error"]
            before = usual_error(nights, use_case, result["arm"], query, measure)
            title = f"{query}, mean {measure}"
            regressed = before is not None and error > max(before * (1 + margin), EXACT)
            change = worse_by(error, before, False) if before is not None and before > EXACT else None
            if regressed:
                warnings.append(f"{use_case}: {title} is {error:.3%}, usually {before:.3%}")
            rows.append((use_case, title, error, before, change, None, regressed))
    return rows, problems, warnings


def number(value, title=""):
    if value is not None and title.endswith((RANK, RELATIVE, WRONG)):
        return "exact" if value <= EXACT else f"{value:.3%}"
    return "" if value is None else f"{value:,.0f}" if abs(value) >= 1000 else f"{value:.3g}"


def summary(entry, nights, rows, problems, warnings, margin):
    verdict = "failed" if problems else "worse than usual" if warnings else "as usual" if nights else "first night"
    lines = [f"## AsapDB nightly benchmark: {verdict}", "",
             f"AsapDB `{entry['commit'][:8]}`, ASAPBench `{entry['asapbench_commit'][:8]}`, machine "
             f"{entry['machine']}, median of {entry['trials']} trials.", ""]
    lines.append(f"Usual is the median of the last {len(nights)} comparable nights. A change worse than {margin:.0%} "
                 "gets a warning, except for the 99th percentile." if nights
                 else "No earlier comparable night: this one is the first to compare with.")
    lines += ["", *[f"- {line}" for line in problems + warnings], "",
              "| Use case | Measurement | Tonight | Usual | AsapDB | Reference system |", "|---|---|---|---|---|---|"]
    for use_case, title, value, before, change, reference, regressed in rows:
        mark = "**" if regressed else ""
        shown = percent(change) or ("worse" if regressed else "")
        lines.append(f"| {use_case} | {title} | {number(value, title)} | {number(before, title)} | "
                     f"{mark}{shown}{mark} | {percent(reference)} |")
    return "\n".join(lines) + "\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--results", required=True, help="the index.json ASAPBench wrote tonight")
    parser.add_argument("--history", required=True, help="JSON list of nights; tonight is added to it")
    parser.add_argument("--summary", required=True, help="the Markdown file to write")
    parser.add_argument("--commit", required=True, help="the AsapDB commit measured")
    parser.add_argument("--asapbench-commit", required=True)
    parser.add_argument("--machine", required=True)
    parser.add_argument("--trials", type=int, required=True)
    parser.add_argument("--run-url", default="")
    parser.add_argument("--date", required=True)
    parser.add_argument("--expect", action="append", default=[], metavar="USE_CASE",
                        help="repeatable; a use case that must have a result, by the name in its records")
    parser.add_argument("--known-unsupported", action="append", default=[], metavar="QUERY",
                        help="repeatable; a query AsapDB is known not to support")
    parser.add_argument("--margin", type=float, default=0.10)
    parser.add_argument("--nights", type=int, default=5, help="how many earlier nights make up the usual number")
    args = parser.parse_args()

    records, history = [], []
    if os.path.exists(args.results):
        with open(args.results) as f:
            records = json.load(f)
    if os.path.exists(args.history):
        with open(args.history) as f:
            history = json.load(f)
    entry = {"date": args.date, "commit": args.commit, "asapbench_commit": args.asapbench_commit,
             "machine": args.machine, "trials": args.trials, "run_url": args.run_url,
             "use_cases": tonight(records, os.path.dirname(args.results))}
    nights = [night for night in history if comparable(night, entry)][-args.nights:]
    rows, problems, warnings = compare(entry, nights, args.margin, args.expect, set(args.known_unsupported))
    with open(args.summary, "w") as f:
        f.write(summary(entry, nights, rows, problems, warnings, args.margin))
    with open(args.history, "w") as f:
        json.dump([*history, entry], f, indent=1)
    for problem in problems:
        print(f"::error title=Nightly benchmark::{problem}")
    for warning in warnings:
        print(f"::warning title=Nightly benchmark::{warning}")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
