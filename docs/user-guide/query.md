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
| `forwarded` | Sent to the `query_fallback` database (or the raw store) and returned as is; a planned query that could not be answered also carries `x-asap-forward-reason` |
| `refused` | Without a `query_fallback`: a Prometheus `execution` error (422) giving the reason. A ClickHouse query the plan does not answer is refused with 501 and the reason as plain text whenever no `clickhouse` `query_fallback` is set. |

## SQL

AsapDB serves ClickHouse's HTTP routes, `/clickhouse/query` (GET or POST,
`query` in the URL, a form or the body; TabSeparated answers) and
`/clickhouse/ping`, for a SQL workload planned with
`asapdb plan --sql-tables`. A request is answered from the plan when it is
a planned query except for its window's absolute time. See the
[ClickHouse connector](connectors/clickhouse.md).

## Grafana

Add `http://localhost:8088` as a Prometheus data source. Panels whose query
is in the workload are answered by AsapDB; every other panel is forwarded,
so existing dashboards keep working in drop-in mode.

## Reading the error bound of an answer

The response does not carry an error bound. An answer with
`x-asap-execution: plan` is within the accuracy target the workload set
for that query ([Accuracy targets](concepts/accuracy-targets.md)); a
forwarded answer is whatever the other database returns. `asapdb plan
--report` writes the plan's predicted cost per query.
