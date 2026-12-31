# Supported queries

Which PromQL and SQL patterns AsapDB answers, and the error type of each.

Every query on this page is planned by `asapdb-cli plan` and can be
answered exactly (`"max_error": 0` with `"failure_probability": 0`; for
the SQL rows, see [SQL window boundaries](#sql-window-boundaries)). The **Approximate with** column says
which [error metric](../concepts/accuracy-targets.md) AsapDB can trade
accuracy in for that query, and the sketch it keeps to do so:

- **relative**: within ε times the true value (DDSketch for quantiles;
  for distinct counts KMV, a sketch that keeps the k smallest hashes of the
  values it sees);
- **rank**: for a quantile, the returned value's rank is within ε·n of the
  requested rank (KLL);
- **—**: AsapDB answered the query exactly whatever the target's metric
  (absolute, relative or rank): no sketch was cheaper, or none applies.

Whether a sketch is chosen depends on cost. On small data an exact answer
is often cheaper, and AsapDB picks it even when the target allows error.
The column was found by planning each example with a target of
`max_error: 0.05`, `failure_probability: 0.05` in each metric, on large
sources: 1,000,000 series each, sampled every 100 ms.

<!-- include: docs/examples/user-guide/supported-queries-data.json -->
```json
{
  "arrival": {"ingesting": {"rows_per_second": 10000000.0}},
  "sources": {
    "http_requests_total": {"series_count": 1000000, "sample_interval": 100,
                            "metric_type": "counter",
                            "distinct_values_per_label": {"job": 10, "instance": 1000}},
    "request_latency_seconds": {"series_count": 1000000, "sample_interval": 100,
                                "metric_type": "gauge",
                                "column_signs": {"value": "non_negative"},
                                "column_magnitudes": {"value": {"min_abs": 0.001,
                                                                "max_abs": 10.0}},
                                "distinct_values_per_label": {"job": 10, "instance": 1000}},
    "http_request_duration_seconds_bucket": {"series_count": 1000000, "sample_interval": 100,
                                             "metric_type": "histogram"},
    "http_requests": {"series_count": 1000000, "sample_interval": 100,
                      "metric_type": "gauge",
                      "column_signs": {"value": "non_negative"},
                      "distinct_values_per_label": {"job": 10, "instance": 1000,
                                                    "user": 100000, "path": 100}}
  }
}
```
<!-- end include -->

The tables below are a test: CI plans every example with
`asapdb-cli plan` and fails if a row's answer differs from the table
(`bins/asapdb-cli/tests/user_guide.rs`). A pattern that is not listed may
still plan; plan it to find out ([Writing a workload](writing-a-workload.md)).

## PromQL

### Selectors and label filters

| Query shape | Example (PromQL) | Approximate with |
|---|---|---|
| Instant selector with a label filter | `http_requests_total{job="api"}` | — |
| Regular-expression filter | `sum by (job) (rate(http_requests_total{job=~"api.*"}[5m]))` | — |
| Negative filter | `sum(rate(http_requests_total{job!="api"}[5m]))` | — |

### Counters: `rate`, `irate`, `increase`

| Query shape | Example (PromQL) | Approximate with |
|---|---|---|
| `rate` | `rate(http_requests_total[5m])` | — |
| `irate` | `irate(http_requests_total[5m])` | — |
| `increase` | `increase(http_requests_total[1h])` | — |
| Sum of rates by label | `sum by (job) (rate(http_requests_total[5m]))` | — |
| Ratio of two aggregations | `sum by (job) (rate(http_requests_total[5m])) / sum by (job) (rate(http_requests_total[1h]))` | — |

### Over time, per series: `*_over_time`

| Query shape | Example (PromQL) | Approximate with |
|---|---|---|
| `sum_over_time` | `sum_over_time(request_latency_seconds[5m])` | — |
| `count_over_time` | `count_over_time(request_latency_seconds[5m])` | — |
| `avg_over_time` | `avg_over_time(request_latency_seconds[5m])` | — |
| `min_over_time` | `min_over_time(request_latency_seconds[5m])` | — |
| `max_over_time` | `max_over_time(request_latency_seconds[5m])` | — |
| `stddev_over_time` | `stddev_over_time(request_latency_seconds[5m])` | — |
| `last_over_time` | `last_over_time(request_latency_seconds[5m])` | — |
| `quantile_over_time` | `quantile_over_time(0.99, request_latency_seconds[5m])` | relative (DDSketch), rank (KLL) |
| `distinct_over_time` (distinct values) | `distinct_over_time(request_latency_seconds[5m])` | relative (KMV) |

### Across series: aggregation operators

| Query shape | Example (PromQL) | Approximate with |
|---|---|---|
| `sum` | `sum(request_latency_seconds)` | — |
| `count` | `count(request_latency_seconds)` | — |
| `avg` by label | `avg by (job) (request_latency_seconds)` | — |
| `min` | `min(request_latency_seconds)` | — |
| `max` by label | `max by (job) (request_latency_seconds)` | — |
| `quantile` | `quantile(0.99, request_latency_seconds)` | relative (DDSketch), rank (KLL) |
| `quantile` by label | `quantile by (job) (0.99, request_latency_seconds)` | relative (DDSketch), rank (KLL) |
| `topk` | `topk(10, sum by (instance) (rate(http_requests_total[5m])))` | — |
| Distinct label values (`count` of `count by`) | `count(count by (instance) (http_requests_total))` | — |
| `histogram_quantile` over a classic histogram | `histogram_quantile(0.99, sum by (le) (rate(http_request_duration_seconds_bucket[5m])))` | — |

### Instant and range queries

A query is asked at one time (instant, `/api/v1/query`) or over a time
range (`/api/v1/query_range`). Plan a range query with the entry's
`range_evaluation`; here, the last hour at 1 min steps
(`{"step_ms": 60000, "span_ms": 3600000}`).

| Asked as | Example (PromQL) | Approximate with |
|---|---|---|
| range | `sum by (job) (rate(http_requests_total[5m]))` | — |
| range | `quantile_over_time(0.99, request_latency_seconds[5m])` | relative (DDSketch), rank (KLL) |

## ClickHouse SQL

A SQL workload reads tables that are stored metrics, named with
`asapdb-cli plan --sql-tables` ([ClickHouse](../connectors/clickhouse.md)).
The examples read this table:

<!-- include: docs/examples/user-guide/sql-tables.json -->
```json
[{"name": "http_requests", "time_column": "time", "label_columns": ["job", "instance", "path", "user"]}]
```
<!-- end include -->

Each query covers a trailing window ending now, written
`WHERE time BETWEEN DATEADD(s, -60, NOW()) AND NOW()` or
`time >= DATEADD(s, -60, NOW()) AND time < NOW()`.

### SQL window boundaries

AsapDB reads every SQL trailing window of width w as `(now - w, now]`
(here w = 60 s), so that the summaries it keeps for each window can answer
it. A sample stamped exactly on a bound can therefore be counted
differently from ClickHouse: one exactly at `now - w` is left out for `>=` and `BETWEEN`, and one
exactly at `now` is counted for `< NOW()`. Those boundary samples are not
covered by the accuracy target, even an exact one, and `asapdb-cli plan
--report` lists the note `trailing_window_boundary_rows` under
`accuracy_notes` for each such query. Every SQL row below carries it.

To keep each bound exactly as written, set `"exact_bounds": true` in the
query's `requirements`. The note goes away, but a `>=`, `BETWEEN` or
`< NOW()` window then no longer lines up with the summaries AsapDB keeps
for each window and is read from the raw samples. The plan costs more (for
every SQL example below, the exact plan with `exact_bounds` costs more
than without it), and a deployment that keeps no raw samples gets no plan
for the query. A window written `time > DATEADD(s, -60, NOW())`, already
`(now - w, now]`, is still answered from the summaries.

| Query shape | Example (ClickHouse SQL) | Approximate with |
|---|---|---|
| `SUM` over the whole table | `SELECT SUM(value) FROM http_requests WHERE time BETWEEN DATEADD(s, -60, NOW()) AND NOW()` | — |
| `SUM` with `GROUP BY` | `SELECT job, SUM(value) FROM http_requests WHERE time BETWEEN DATEADD(s, -60, NOW()) AND NOW() GROUP BY job` | — |
| `COUNT` with `GROUP BY` | `SELECT job, COUNT(value) FROM http_requests WHERE time BETWEEN DATEADD(s, -60, NOW()) AND NOW() GROUP BY job` | — |
| `AVG` with `GROUP BY` | `SELECT job, AVG(value) FROM http_requests WHERE time BETWEEN DATEADD(s, -60, NOW()) AND NOW() GROUP BY job` | — |
| `MIN` with `GROUP BY` | `SELECT job, MIN(value) FROM http_requests WHERE time BETWEEN DATEADD(s, -60, NOW()) AND NOW() GROUP BY job` | — |
| `MAX` with `GROUP BY` | `SELECT job, MAX(value) FROM http_requests WHERE time BETWEEN DATEADD(s, -60, NOW()) AND NOW() GROUP BY job` | — |
| `quantile` | `SELECT quantile(0.99)(value) FROM http_requests WHERE time BETWEEN DATEADD(s, -300, NOW()) AND NOW()` | relative (DDSketch), rank (KLL) |
| `quantile` with `GROUP BY` | `SELECT job, quantile(0.99)(value) FROM http_requests WHERE time BETWEEN DATEADD(s, -60, NOW()) AND NOW() GROUP BY job` | relative (DDSketch), rank (KLL) |
| `COUNT(DISTINCT ...)` | `SELECT COUNT(DISTINCT user) FROM http_requests WHERE time BETWEEN DATEADD(s, -60, NOW()) AND NOW()` | relative (KMV) |
| Top rows: `ORDER BY ... LIMIT` | `SELECT user, COUNT(value) AS requests FROM http_requests WHERE time BETWEEN DATEADD(s, -60, NOW()) AND NOW() GROUP BY user ORDER BY requests DESC LIMIT 10` | — |
| Label filter in `WHERE` | `SELECT job, SUM(value) FROM http_requests WHERE time BETWEEN DATEADD(s, -60, NOW()) AND NOW() AND path = '/login' GROUP BY job` | — |
| Half-open window | `SELECT job, SUM(value) FROM http_requests WHERE time >= DATEADD(s, -60, NOW()) AND time < NOW() GROUP BY job` | — |
| `HAVING` | `SELECT job, SUM(value) FROM http_requests WHERE time BETWEEN DATEADD(s, -60, NOW()) AND NOW() GROUP BY job HAVING SUM(value) > 100` | — |
| Aggregation over a subquery | `SELECT job, SUM(v) FROM (SELECT job, instance, SUM(value) AS v FROM http_requests WHERE time BETWEEN DATEADD(s, -60, NOW()) AND NOW() GROUP BY job, instance) GROUP BY job` | — |

## What AsapDB does not plan

`asapdb-cli plan` refuses these, and names the reason:

| Pattern | The error says |
|---|---|
| A metric declared `"metric_type": "native_histogram"` | `unsupported feature: native histogram samples have no IR representation` |
| A Grafana variable in a range, such as `[$__rate_interval]` | `PromQL parse error: unexpected character inside brackets: '$'` |

A dashboard variable in a label value, such as `{service="$service"}`,
is not refused: it plans as the literal text `$service`, which no real
query matches. List one query per value instead ([Limits in v1](v1-limits.md)).

A workload with `"language": "metricsql"` is planned by `asapdb-cli plan`
with its PromQL parser, so write those queries in PromQL.

## What happens to other queries at query time

AsapDB answers a query from the plan only when its text is one of the
workload's queries, exactly (for ClickHouse SQL, except for its window's
absolute time). Every other query is forwarded to the database behind
AsapDB (`--prometheus-url`, `--clickhouse-url` or the raw store) and its
response carries `x-asap-execution: forwarded`; with `--no-forward` it is
refused instead ([Query AsapDB](../query.md)).

A planned query can still be forwarded when the plan cannot answer it at
that moment, for example before its window's data has arrived or when the
engine fails on it. Its response then also carries `x-asap-forward-reason`
with why ([Query not supported](../troubleshooting/query-not-supported.md)).
