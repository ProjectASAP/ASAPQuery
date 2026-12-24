# Limits in v1

What v1 does not support yet, and how to work around it.

## Every query must be fully written out

A query is answered from the plan only when its text is exactly one of the
workload's queries (for ClickHouse SQL, except for its window's absolute
time). Dashboard variables such as `$service` are not supported: a
dashboard query with a variable substituted is a different text, and it is
forwarded.

## Workaround

List one query per value you use: `sum(rate(errors_total{service="api"}[5m]))`,
`sum(rate(errors_total{service="web"}[5m]))`, and so on.

## Other limits in v1

- One plan, installed at startup: to change the workload, plan again and
  restart.
- A range query is answered from the plan only within the history the plan
  keeps; plan dashboard ranges with the workload's `range_evaluation`
  (`{"step_ms": 60000, "span_ms": 3600000}`).
- SQL is ClickHouse SQL over tables that are stored metrics; Elasticsearch
  queries are not served.
- Views refreshed on first read are not supported: every view is
  refreshed at ingestion or computed per query.

## What later versions will add

Free variables (queries whose value, such as a set of hosts, is bound when
they are asked) and replanning while the server runs.
