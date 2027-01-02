# Query AsapDB

Ask with PromQL or SQL, from Grafana or your own code.

## PromQL over the Prometheus HTTP API

`/api/v1/query` and `/api/v1/query_range` take the same parameters as
Prometheus (GET or POST):

```sh
curl -sG -i http://localhost:8088/api/v1/query \
  --data-urlencode 'query=sum by (job) (rate(http_requests_total[1m]))'

curl -sG http://localhost:8088/api/v1/query_range \
  --data-urlencode 'query=sum by (job) (rate(http_requests_total[1m]))' \
  --data-urlencode "start=$(($(date +%s) - 60))" \
  --data-urlencode "end=$(date +%s)" --data-urlencode 'step=10'
```

A query whose text is one of the workload's queries is answered from the
plan. A range query is answered with one evaluation per step; if any step
cannot be answered (for example, older than the history the plan keeps),
the whole request is forwarded. Every response says who answered it:

| `x-asap-execution` | Meaning |
|---|---|
| `plan` | Answered by AsapDB from its plan |
| `forwarded` | Answered by the [existing database](two-ways-to-run.md); a planned query that could not be answered also carries `x-asap-forward-reason` |
| `refused` | No existing database can answer it: a Prometheus `execution` error (422) giving the reason, or, for a ClickHouse query, 501 with the reason as plain text |

### Which time an answer is for

AsapDB prepares each query of the workload at the multiples of its `interval`, and
waits 15 s for late samples (`ingest.allowed_lateness_ms`). You can ask for any time:
you get the answer of the last prepared time that is ready. For a query sent "now"
with an interval of 10 s, that is 15 to 25 s ago, plus the time until the next
sample arrives.

When samples stop arriving, or arrive less often than about every 90 s, AsapDB may
refuse a query or forward it to the existing database, because its newest data is too
old. The [HTTP API](../api-reference/index.md#the-time-of-an-answer) has the exact limit.

Each value in the response carries its time. If it is not the time you asked for, the
response has the header `x-asap-evaluation-time`. A range query's start and end move
back in the same way, and its step must be a multiple of the interval. The
[HTTP API](../api-reference/index.md#the-time-of-an-answer) has the exact rules.

A program that stores the answers, such as a recording rule, should use the time in
the response, not the time of its request.

## SQL

AsapDB serves ClickHouse's HTTP routes, `/clickhouse/query` (GET or POST,
`query` in the URL, a form or the body; TabSeparated answers) and
`/clickhouse/ping`, for a SQL workload, whose tables
the setting `planning.sql_tables` names. A request is answered from the plan when it is
a planned query except for its window's absolute time. See the
[ClickHouse connector](connectors/clickhouse.md).

## Grafana

Add `http://localhost:8088` as a Prometheus data source. Panels whose query
is in the workload are answered by AsapDB; every other panel is forwarded,
so existing dashboards keep working in drop-in mode.

A panel needs no time shift: the newest points are left out until they are ready.
Set the panel's *Min interval* to the query's `interval`, so that the step Grafana
chooses is a multiple of it.

## Reading the error bound of an answer

The response does not carry an error bound. An answer with
`x-asap-execution: plan` is within the accuracy target the workload set
for that query ([Accuracy targets](concepts/accuracy-targets.md)); a
forwarded answer is whatever the other database returns. `asapdb plan
--cost-report` writes the plan's predicted cost per query.
