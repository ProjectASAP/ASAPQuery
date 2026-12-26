# Metrics-observability corpus extractor

`extract_promql.py` turns the metrics-observability benchmark dump into the
PromQL corpus fixtures in
`crates/core/planner/asap-frontend-promql/tests/lowering_corpora/metrics_observability/`:
one deduplicated, whitespace-normalized query per line, one file per source.

## What it reads

The benchmark checkout's `metrics_observability/` folder, given as the first
argument. Its path is environment-specific and is not recorded here. The
extractor handles these source formats and does not parse or judge PromQL:

- query logs (`query=` or `"query":` fields);
- dashboard JSON (every `expr`, `expression`, `query` or `queryText` string);
- Prometheus YAML rules (`expr:` lines, block scalars included);
- CSV query lists.

Grafana variable entries are kept in the fixtures so that extraction changes
stay visible, although some are not standalone PromQL (`label_values(...)`,
dashboard values, or template-bearing expressions).

The repository's other corpora (Prometheus examples, o11y-bench,
awesome-prometheus-alerts) are separate folders under `lowering_corpora/`
and are not duplicated here.

## Regenerate the fixtures

When the benchmark's source files change:

```sh
python3 tools/planner/metrics_observability/extract_promql.py \
  <benchmark-root>/metrics_observability \
  crates/core/planner/asap-frontend-promql/tests/lowering_corpora/metrics_observability \
  --cluster-monitoring-dir <subfolder> --generated-logs-dir <subfolder>
```

One fixture per source:

| Fixture | Source under `<benchmark-root>/metrics_observability/queries/` |
|---|---|
| `cluster_monitoring_logs.txt`, `_dashboards.txt`, `_rules.txt` | one monitored cluster's query logs, Grafana dashboards and rule files (the `--cluster-monitoring-dir` subfolder) |
| `generated_query_logs.txt` | generated query logs (the `--generated-logs-dir` subfolder) |
| `grafana_dashboards.txt` | `grafana_dashboards/` (public Grafana dashboards) |
| `kubernetes_mixin_alerts.txt`, `_dashboards.txt`, `_rules.txt` | `kubernetes-mixin/` |
| `promset.txt` | `kaggle_promeset/` (CSV query lists) |

Without the two options, those four fixtures are left as they are.

The output is deterministic, so the diff of the fixtures shows what changed.

## Who reads the fixtures

`crates/core/planner/asap-frontend-promql/tests/lowering_corpora/metrics_observability/metrics_observability_corpus.rs`
lowers every query in them through the PromQL frontend. No query may panic
(a panic names the query), and each file's counts (lowered, Grafana
variable entries, no metric name, rejected by the frontend, refused by the
parser) are pinned: 3004 of the 5132 queries lower today. Regenerating the
fixtures or changing what lowers updates that table.
