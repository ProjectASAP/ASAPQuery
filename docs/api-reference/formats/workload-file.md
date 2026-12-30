# Workload file

The JSON file that lists your queries and what is known about your data.

`asapdb-cli plan --workload`, `asapdb-server --workload`, `asap_planner
--workload` and the Plan Viewer read it; the library reads it as a
`PlanningWorkload`. An unknown field is an error. Writing one is explained
in [Writing a workload](../../user-guide/workload/writing-a-workload.md).

## Example

The bundled
[Example 1](https://github.com/ProjectASAP/AsapDB/blob/main/docs/examples/planner-layering-example1.json): two PromQL
queries asked every 10 s, the first exact, the second within 1 % with
probability 99.9 %.

```json
{
  "query_workload": {
    "language": "promql",
    "repeating_queries": [
      {
        "query": "sum by (job) (rate(http_requests_total[1m]))",
        "demand": {"fixed_interval_at": {"interval": 10000, "evaluation_phase": 0}},
        "requirements": {"accuracy": {"max_error": 0.0, "failure_probability": 0.0}},
        "predictability": {"predictable": {"known_at": null}}
      },
      {
        "query": "topk by (job) (10, sum_over_time(http_requests_total[1m]))",
        "demand": {"fixed_interval_at": {"interval": 10000, "evaluation_phase": 0}},
        "requirements": {"accuracy": {"max_error": 0.01, "failure_probability": 0.001},
                         "max_latency_ms": 100.0},
        "predictability": {"predictable": {"known_at": null}}
      }
    ]
  },
  "data_workload": {
    "arrival": {"ingesting": {"rows_per_second": 66666.7}},
    "sources": {
      "http_requests_total": {"series_count": 1000000, "metric_type": "counter",
                               "sample_interval": 15000}
    }
  }
}
```

Times are in milliseconds.

## Top level

| Field | Required | Holds |
|---|---|---|
| `query_workload` | yes | The queries ([below](#query_workload)) |
| `data_workload` | no | What is known about the data ([below](#data_workload)) |

## `query_workload`

| Field | Required | Holds |
|---|---|---|
| `language` | yes | `"promql"`, `"metricsql"`, or SQL: `{"sql": "datafusion_sql"}`, `{"sql": "clickhouse_sql"}` or `"datafusion"` (read as `{"sql": "datafusion_sql"}`) |
| `repeating_queries` | no | Queries asked again and again, such as dashboard panels ([entry](#a-repeating-query)) |
| `query_batch` | no | Queries asked a fixed number of times, such as reports ([entry](#a-batch-query)) |
| `group_latency_bounds` | no | Latency bounds over several queries together: `{"query_indices": [0, 1], "max_latency_ms": 200.0}` |
| `free_variables` | no | Values a query reads that are bound when it runs |

### A repeating query

| Field | Required | Holds |
|---|---|---|
| `query` | yes | The query text, exactly as it will be sent |
| `demand` | yes | How often it is asked: `{"fixed_interval_at": {"interval": 10000, "evaluation_phase": 0}}` (every 10 s, at times that are multiples of 10 s plus the phase), `{"scheduled": [t1, t2, …]}` or `{"estimated_rate": {"expected_rate": 0.1, "observed_at": null, "valid_for": null}}` |
| `requirements` | yes | Its [requirements](#requirements) |
| `predictability` | yes | `{"predictable": {"known_at": null}}`, `"ad_hoc"` or `"unknown"` |
| `range_evaluation` | no | For a range query: `{"step_ms": 60000, "span_ms": 3600000}` (the last hour at 1 min steps) |

### A batch query

| Field | Required | Holds |
|---|---|---|
| `query` | yes | The query text |
| `requirements` | yes | Its [requirements](#requirements) |
| `predictability` | yes | As for a repeating query |
| `invocations` | yes | How many times it is asked |
| `execute_at` | no | When it is asked, if known |
| `range_evaluation` | no | As for a repeating query |

### Requirements

| Field | Default | Holds |
|---|---|---|
| `accuracy` | exact | The [accuracy target](../../user-guide/concepts/accuracy-targets.md): `max_error` (required, 0 for exact), `failure_probability`, `accuracy_metric` (`"absolute"`, `"relative"`, `"rank"`, `"absolute_stream_l1"` or `"absolute_stream_l2"`; unset accepts any) and `accuracy_scope` (`"whole_result"`, the default, `"per_value"` or `{"groups_with_record_share_at_least": 0.05}`) |
| `max_latency_ms` | none | The latency bound for one answer |
| `exact_bounds` | `false` | SQL only |

## `data_workload`

| Field | Required | Holds |
|---|---|---|
| `arrival` | yes | How data arrives: `{"ingesting": {"rows_per_second": 1000.0}}`, `{"mixed": {"rows_per_second": 1000.0}}`, `"at_rest"` or `"unknown"`. `ingesting` and `mixed` also take `max_out_of_order_ms`: how late a row may arrive relative to the newest row of its series (unset: a PromQL source arrives in order, and a SQL source gets no ingestion-time counter build) |
| `sources` | no | Facts per metric (PromQL, MetricsQL) or table (SQL), keyed by its name |

Each source's facts are optional; an unknown fact is never taken as zero.

| Fact | Holds |
|---|---|
| `series_count` | Series (PromQL) or groups of rows (SQL) the source holds |
| `sample_interval` | How often each series is sampled, in ms (PromQL, MetricsQL) |
| `metric_type` | `"counter"`, `"gauge"`, `"histogram"`, `"native_histogram"` or `"summary"`, as the exporter's `# TYPE` says |
| `column_signs` | The sign of a column, e.g. `{"value": "non_negative"}` |
| `column_magnitudes` | Bounds on a column's non-zero magnitudes, e.g. `{"value": {"min_abs": 0.001, "max_abs": 10000.0}}` |
| `distinct_values_per_label` | Distinct values per label or column, e.g. `{"job": 25}` |
| `distinct_values_per_label_set` | Distinct combinations of dependent labels, e.g. `[{"labels": ["service", "endpoint"], "distinct_values": 625}]` |
| `rows_held` | Rows the source holds at rest |
| `max_distinct_per_group_per_evaluation` | At most how many distinct items one group counts per evaluation, by grouping label or column, e.g. `{"host": 7200}` when no host has more than 7,200 distinct values in the longest window any query reads. It lets a distinct count per host use an HLL that is still exact |
| `stream_norms`, `max_distinct_per_evaluation`, `zipf_exponent_per_label`, `distinct_series_in_window` | Further statistics some summaries' error bounds read |

### How the planner uses the facts

- **Groups of a `by (...)` or `GROUP BY`.** A grouping's group count is the
  product of its keys' `distinct_values_per_label` counts (a key's counts
  add over the sources it reads), at most the `series_count` of its sources
  (their product over several sources) and at most the rows it reads per
  evaluation. A key with no declared count assumes nothing: the grouping
  is then counted at the smaller of the other two.
- **Dependent labels.** Over one source, with keys that are its rows'
  unchanged labels, `distinct_values_per_label_set` counts apply: the group
  count is the smallest product of declared set and label counts whose
  labels cover the keys, so `by (service, endpoint)` with
  `[{"labels": ["service", "endpoint"], "distinct_values": 625}]` is 625
  groups rather than 25 × 625.
- **DDSketch size.** A DDSketch over a column with `column_magnitudes` is
  costed at the buckets its rows are expected to span within the declared
  range; the range caps that span and floors it. Without a range, nine
  decades are assumed. The range is read per series name, so a histogram
  family's range does not apply to its `_sum`, `_count` or `_bucket` series.
- **Values per answer.** The number of values one evaluation returns is at
  most the `series_count` of the sources it reads (and, when every grouping
  key declares a count, at most their product); a whole-result accuracy
  target splits its failure probability over them.

Counts must be upper bounds, counting a missing label (or NULL) as one
more value; a count that is too small makes the planner under-charge.

The planner prices a scan from the source's arrival rate (`series_count`
with `sample_interval`, or the workload's `rows_per_second`) or from
`rows_held`; a source with neither fails to plan, with an error naming the
source and the missing fact.

The Rust types are `asap_types::workload::PlanningWorkload` and the types
it holds ([Inputs](../../library-user-guide/inputs.md) describes them for
library users).
