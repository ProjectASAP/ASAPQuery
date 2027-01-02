# Workload

The queries you tell AsapDB about up front, each fully written out.

## What a workload is

A workload lists the queries you will ask, written out in full, how often
each is asked, how accurate each answer must be, and what is known about
the data (how many series each metric has, how often it is sampled, its
type). AsapDB needs it up front because it decides, before any data
arrives, which summaries to keep so that exactly these queries are fast.

## Example workload

The bundled [Example 1](https://github.com/ProjectASAP/AsapDB/blob/main/docs/examples/planner-layering-example1.json) (a [workload file](../../api-reference/formats/workload-file.md)), trimmed:

```json
{
  "query_workload": {
    "language": "promql",
    "repeating_queries": [
      {
        "query": "sum by (job) (rate(http_requests_total[1m]))",
        "demand": {"fixed_interval_at": {"interval": 10000, "evaluation_phase": 0}},
        "requirements": {"accuracy": {"max_error": 0.0, "failure_probability": 0.0,
                                      "accuracy_scope": "whole_result"}}
      },
      {
        "query": "topk by (job) (10, sum_over_time(http_requests_total[1m]))",
        "demand": {"fixed_interval_at": {"interval": 10000, "evaluation_phase": 0}},
        "requirements": {"accuracy": {"max_error": 0.01, "failure_probability": 0.001,
                                      "accuracy_scope": "whole_result"},
                         "max_latency_ms": 100.0}
      }
    ]
  },
  "data_workload": {
    "sources": {
      "http_requests_total": {"series_count": 1000000, "metric_type": "counter",
                               "sample_interval": 15000}
    }
  }
}
```

The first query must be exact. The second sets `max_error` 0.01 and
`failure_probability` 0.001 but no `accuracy_metric`, so any guarantee that
keeps the error within 0.01 in some metric (absolute, relative or rank)
with probability at least 99.9 % is accepted ([Accuracy targets](accuracy-targets.md)).
Both are asked every 10 s. AsapDB prepares their answers at the multiples of 10 s,
and a request for any other time gets the last one that is ready
([Which time an answer is for](../query.md#which-time-an-answer-is-for)).

## Source facts

`data_workload.sources` says what is known about each metric, and the
planner uses it as written. Planning runs before any data arrives, so the
metric types Remote Write metadata or OTLP points carry are never read:

- Declare each metric's `metric_type` as one of `counter`, `gauge`,
  `histogram`, `native_histogram` or `summary`, matching its exporter's
  `# TYPE`. It is never inferred from the metric's name.
- A counter's values are non-negative by definition. Any other metric's
  sign is unknown unless declared in `column_signs`, for example
  `{"value": "non_negative"}` for a latency. A summary's relative error
  bound for a quantile holds only over values of one sign, so without raw
  data a query that needs it over a metric of unknown sign is refused at
  planning, with a message naming `column_signs`.
- ASAPQuery's configs list each metric's labels only, so a workload moved
  from ASAPQuery declares each metric's type and sign here.

```json
"sources": {"request_latency_seconds": {
  "series_count": 3, "sample_interval": 1000,
  "metric_type": "gauge", "column_signs": {"value": "non_negative"}}}
```

## How the workload changes over time

In v1 the workload is a fixed batch: it is planned once, by `asapdb plan` or at the server's start,
and the server installs that one plan at startup. To change the workload,
change the file and restart the server: a server started with `--workload` plans again.
