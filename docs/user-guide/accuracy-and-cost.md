# Accuracy and cost

How wrong an answer can be, and how memory buys accuracy.

## What an accuracy target says

Each query in your workload has an accuracy target, its
`requirements.accuracy` ([Accuracy targets](concepts/accuracy-targets.md)):

- **The error bound, `max_error` (ε).** How far the answer may be from the
  true one.
- **The failure probability, `failure_probability` (δ).** The largest
  chance that the error exceeds ε: `0.01` means at least 99 evaluations out
  of 100 are within ε. Leaving it out sets no requirement on how often the
  bound may fail (AsapDB then sizes sketches with its default).
- **The error metric, `accuracy_metric`.** What ε is measured in:
  `absolute` (in the value's own units), `relative` (a fraction of the true
  value: 0.01 is within 1 %) or `rank` (for a quantile, how far the
  returned value's rank may be from the requested one, as a fraction of
  the values). Without it, any metric that keeps the error within ε is
  accepted.
- **What the target covers, `accuracy_scope`.** A query's answer can hold
  many values, such as one per series or per group.
    - `whole_result`, the default: every value of one evaluation is within
      ε at the same time, with probability at least 1 − δ. AsapDB splits δ
      over the values, so a result of many series needs each value to fail
      less often, and a bigger sketch, than one value would.
    - `per_value`: each value is within ε with probability at least 1 − δ
      on its own; nothing is promised about all values at once.
    - `{"groups_with_record_share_at_least": 0.05}`: only the groups
      holding at least 5 % of the records are covered, together.

```json
"requirements": {"accuracy": {"max_error": 0.01, "failure_probability": 0.01,
                              "accuracy_metric": "relative"}}
```

For a p99 latency query, this asks that in at least 99 evaluations out of
100, every p99 the query returns is within 1 % of the true p99.

**To ask for the exact answer**, write both bounds as zero:
`{"max_error": 0.0, "failure_probability": 0.0}`. A `max_error` of 0
without `failure_probability` is not exact. Leaving out `accuracy`
altogether also asks for the exact answer.

## Exact or approximate

An exact answer reads every sample in the query's window, or exact
aggregates kept as samples arrive. An approximate answer reads a sketch: a
small summary of fixed size with a known error, such as DDSketch or KLL for
quantiles ([Plan and summaries](concepts/plan-and-summaries.md)). Which
query patterns can be answered approximately, and in which error metric,
is listed in [Supported queries](workload/supported-queries.md).

A target that allows error does not force a sketch. AsapDB picks the
cheapest plan that meets every target ([Cost](concepts/cost.md)); when
keeping the samples costs less than a sketch, the answer is exact.

## A tighter target costs more memory

A smaller ε needs a bigger sketch. This workload asks for the p99 of
1,000 latency series sampled every 100 ms, over the last 5 minutes, every
minute, within 5 % relative error. It declares that the latencies are
never negative and lie between 1 ms and 10 s (`column_magnitudes`), which
sizes the DDSketch:

<!-- include: docs/examples/user-guide/p99-latency-workload.json -->
```json
{
  "query_workload": {
    "language": "promql",
    "repeating_queries": [
      {
        "query": "quantile_over_time(0.99, request_latency_seconds[5m])",
        "demand": {"fixed_interval_at": {"interval": 60000, "evaluation_phase": 0}},
        "requirements": {"accuracy": {"max_error": 0.05, "failure_probability": 0.01,
                                      "accuracy_metric": "relative"}},
        "predictability": {"predictable": {"known_at": null}}
      }
    ]
  },
  "data_workload": {
    "arrival": {"ingesting": {"rows_per_second": 10000.0}},
    "sources": {
      "request_latency_seconds": {"series_count": 1000, "sample_interval": 100,
                                  "metric_type": "gauge",
                                  "column_signs": {"value": "non_negative"},
                                  "column_magnitudes": {"value": {"min_abs": 0.001,
                                                                  "max_abs": 10.0}}}
    }
  }
}
```
<!-- end include -->

Planning it with `asapdb-cli plan --report report.json`, then again with
other targets (`failure_probability` stays `0.01`), gives:

| `accuracy_metric` | `max_error` | Sketch kept | Average memory | Peak memory | Cost per second |
|---|---|---|---|---|---|
| `relative` | 0.05 | DDSketch | 3.2 MB | 5.1 MB | 1.58 |
| `relative` | 0.01 | DDSketch | 9.8 MB | 14.7 MB | 2.41 |
| `rank` | 0.05 | KLL | 11.9 MB | 17.5 MB | 3.32 |
| `rank` | 0.01 | KLL | 22.3 MB | 34.2 MB | 4.99 |
| `rank` | 0.001 | none (raw samples) | 0.1 MB | 24.0 MB | 5.40 |
| exact | 0 | none (raw samples) | 0.1 MB | 24.0 MB | 5.40 |

Memory is in MB (10^6 bytes), from the report's `predicted_usage`:
`average_memory_bytes` is the memory held over time, and
`peak_memory_bytes` the most held at once, including a query's working
memory. The cost is the report's `cost_per_second`, a ranking of plans
under the built-in costs rather than a bill ([Cost](concepts/cost.md)).
CI plans this workload at each target and fails if the table differs
(`bins/asapdb-cli/tests/user_guide.rs`).

What the table shows:

- Going from 5 % to 1 % relative error keeps a bigger DDSketch: more
  memory and a higher cost.
- The metric matters: a rank target keeps a KLL sketch, which here needs
  more memory than a DDSketch at the same ε.
- At a rank error of 0.1 %, a sketch would cost more than the exact answer,
  so AsapDB answers exactly from the raw samples. The exact plan holds
  little memory between queries but reads every sample of the window at
  each query, and costs the most here.

## See the summaries and their cost

- **`asapdb-cli plan --report report.json`** writes the selected plan's
  predicted cost (`cost_per_second`) and resource use (`predicted_usage`:
  CPU, memory, disk), in total, per step and per query. It also prints
  each fact about your data it had to assume, such as a DDSketch's value
  range, so you can declare the real one.
- **The plan file** (`--out plan.json`) names each sketch it keeps, as
  `"Sketch": "DDSketch"`:
  `grep -o '"Sketch": "[A-Za-z]*"' plan.json | sort -u` lists them.
- **The [Plan Viewer](plan-viewer.md)** draws the plan, with each step's
  cost and the views AsapDB keeps. A workload you open in it is planned
  with accuracy targets ignored, so to see the plan for your targets, use
  `asapdb-cli plan`.

## When no plan meets the target

With AsapDB's default deployment settings the raw samples are kept, so an
exact answer is always possible: a target never makes planning fail, at
worst it makes the answer exact and the plan more expensive. The same
holds for a SQL query with `exact_bounds` on a `>=`, `BETWEEN` or
`< NOW()` window, which is read from the raw samples
([SQL window boundaries](workload/supported-queries.md#sql-window-boundaries)).

When the deployment keeps no raw samples, passed as
`asapdb-cli plan --deployment-capabilities` with
`{"raw_data_retained": false}`
([format](../api-reference/formats/deployment-capabilities.md)), a query
whose target no sketch meets has no plan, and `asapdb-cli plan` fails with
`no valid candidate`, naming the query and why, here
`raw_data_not_retained`. Loosen the target, choose another error metric,
or keep the raw samples. A SQL query with `exact_bounds` on a `>=`,
`BETWEEN` or `< NOW()` window gets no plan there either, whatever its
target.

A latency target (`max_latency_ms`) does not make planning fail under
the default cost model: the report lists each latency target the plan is
predicted to miss under `exceeded_latency_targets`.
