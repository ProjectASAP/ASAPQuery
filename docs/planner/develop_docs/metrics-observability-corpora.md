# Metrics-observability corpus coverage

> **Status.** The executable corpus test, `metrics_observability.rs`, was deleted
> when each planning stage became its own crate: a frontend crate's tests may not
> call Stage 0 or Stage 1. The fixtures stay, for the Pass 1 coverage tests that
> replace it. The sections below describe the deleted test.

This note describes the PromQL corpora derived from the metrics-observability
benchmark dump and the commands used to reproduce their measurements. The
audience is developers evaluating changes to the PromQL front end or ASAP
replacement logic. Measured counts intentionally belong in the pull request
description, not in this document or the tests, because the benchmark data and
planner behavior can change.

## Sources and preprocessing

The benchmark source is the `queries/` directory under the local benchmark
checkout. The extractor takes that benchmark checkout as its first argument;
the path is intentionally environment-specific and is not recorded here.

```text
<benchmark-root>/metrics_observability/queries
```

The extractor converts query logs, Grafana dashboard JSON, and Prometheus YAML
rules into deduplicated, one-query-per-line fixtures:

```sh
python3 tools/planner/metrics_observability/extract_promql.py \
  <benchmark-root>/metrics_observability \
  crates/core/planner/asap-frontend-promql/tests/lowering_corpora/metrics_observability
```

The generated corpora are CMU logs, CMU dashboards, CMU rules, Claude logs,
Grafana dashboards, Kubernetes-mixin dashboards, Kubernetes-mixin alerts,
Kubernetes-mixin rules, and Promset. Grafana variable entries are retained in
the fixtures so extraction changes remain visible; some are not standalone
PromQL (`label_values(...)`, dashboard values, or template-bearing
expressions).

The repository already contains separate corpora for Prometheus examples,
o11y-bench, and awesome-prometheus-alerts. They are not duplicated here.

## Tool roles

- `extract_promql.py` is a benchmark-ingestion tool. It handles the source
  formats and writes deterministic fixtures; it does not parse or judge
  PromQL.
- `metrics_observability.rs` is the executable corpus test. It runs the
  PromQL parser/lowerer and Stage 1 (logical ASAP-aware optimization) on each
  query, and prints the current measurements. Each corpus also has a coverage
  ratchet: the test fails when fewer queries get an ASAP candidate, or more
  fail Stage 1, than the counts committed in the test. Raise the ratchet when
  coverage improves.
- `summarize_misses.py` is an optional report formatter. It consumes the
  test's opt-in `POST_ASAP_MISS` lines and groups misses by coarse root shape.

The test prints totals, parse errors, lowering errors, pre-ASAP successes,
post-ASAP candidates, unchanged queries, and post-ASAP errors. `Pre-ASAP` means
that parsing and lowering produced an `OperatorNode` DAG. `Post-ASAP candidate`
means that some Stage 1 candidate of the query, run alone through
the facade's planning stages (`asap_planner::run_planning`) with the built-in models, contains an ASAP operator
(`contains_asap()`). `Unchanged` is a successful pre-ASAP query whose Stage 1
candidates are all exact.

## What is measured

Each query is planned alone, with an approximate target (ε = 0.01) on
lowering and no data facts, so the measurement shows which queries Pass 1
and Pass 2 can give a summary candidate. It does not measure sharing across
queries or which plan Stage 3 selects.

## Alerts

The CMU rules corpus includes alert and recording-rule YAML under `cmu_chad`,
including `alerting_rules.yaml`, `recording_rules.yaml`, and exported
Prometheus rules. The existing awesome-prometheus-alerts corpus separately
covers its alert expressions. Kubernetes-mixin alert YAML is not included in
the new six-corpus baseline; only its generated dashboards are.

## Common sketch-only misses

The miss-report helper groups successful pre-ASAP queries without a
post-ASAP candidate into coarse root-pattern categories. These are diagnostic,
not semantic equivalence classes. Common categories include selector-root
binary expressions, parenthesized/binary expressions, bare selectors, and
root functions such as `sum`, `histogram_quantile`, `increase`, `absent`,
`topk`, and `scalar`.

Many misses are expected because the isolated strategy only replaces a
bindable aggregate at the query root. A nested aggregate can be sketchable
even when the root expression is a selector, binary expression, or another
non-bindable function.

## Reproducing and refreshing the baseline

From the metrics-observability worktree:

```sh
# Regenerate fixtures when benchmark source files change.
python3 tools/planner/metrics_observability/extract_promql.py \
  <benchmark-root>/metrics_observability \
  crates/core/planner/asap-frontend-promql/tests/lowering_corpora/metrics_observability

# Re-run totals, errors, pre-ASAP, and sketch-only post-ASAP candidates.
cargo test -p asap-frontend-promql --test metrics_observability -- --nocapture

# Recreate the miss-pattern report.
METRICS_OBSERVABILITY_REPORT=1 \
  cargo test -p asap-frontend-promql --test metrics_observability -- --nocapture \
  > /tmp/metrics-observability-report.txt 2>&1
python3 tools/planner/metrics_observability/summarize_misses.py \
  /tmp/metrics-observability-report.txt
```

After changes to parser or lowering logic, capture the printed counts and miss
categories in the pull request description. The test intentionally avoids
coverage floors and corpus-size assertions; its stable guarantees are that
fixtures are non-empty, every query is classified exactly once, and processing
does not panic.
