# ClickHouse

Available: planned ClickHouse SQL is answered by AsapDB, and the rest is forwarded to ClickHouse.

## Status

Available. AsapDB plans ClickHouse SQL workloads over tables that are
stored metrics, answers the planned queries, and forwards the rest to a
ClickHouse server.

## What works

- Plan a SQL workload (language `{"sql": "clickhouse_sql"}`) over the tables
  named by the setting `planning.sql_tables` (or `asapdb plan --sql-tables tables.json`), each a stored metric's
  samples: `[{"name": "cpu_usage", "time_column": "time", "label_columns": ["L1", "L2"]}]`.
- Send the samples as metrics by any [ingest path](../ingest-data.md).
- Query `/clickhouse/query` (GET or POST; `query` in the URL, a form or the
  body) and `/clickhouse/ping`. A request is the plan's when it is a
  planned query except for its window's absolute time: the planned
  `... WHERE time BETWEEN DATEADD(s, -10, NOW()) AND NOW()` answers
  `... BETWEEN DATEADD(s, -10, '2025-10-01 00:00:10') AND '2025-10-01 00:00:10'`
  evaluated at 00:00:10. Datetime strings are read as UTC.
- Answers are TabSeparated: label columns by name, then the value. A
  request for another format is forwarded.
- The [setting](../operate/configuration.md)
  `existing_database: {type: clickhouse, url: ..., database: default, ingest_through: existing_database}`
  forwards every query the plan does not answer, with the client's
  credentials: `Authorization`, `X-ClickHouse-User` and `X-ClickHouse-Key`
  as sent, and the URL's `user` and `password` parameters sent as
  `X-ClickHouse-User` and `X-ClickHouse-Key`. A query received by `GET` is
  sent by `GET`, which ClickHouse runs read-only. Without
  it, such queries are refused with 501 and the reason as
  plain text.

A planned window is `(T - w, T]` whether the query writes `BETWEEN` or
`time >= … AND time < …`, so a sample stamped exactly at a window's edge
may be counted differently from ClickHouse.

## How to follow progress

Changes land in the
[AsapDB repository](https://github.com/ProjectASAP/AsapDB).
