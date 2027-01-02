# API Reference

The HTTP APIs, the file formats and the Rust crates.

## File formats

- [Workload file](formats/workload-file.md): the queries and what is known about the data.
- [Plan file](formats/plan-file.md): the plan the planner writes and the server installs.
- [Deployment capabilities](formats/deployment-capabilities.md): what a deployment can run, which the planner plans for.

## HTTP

`asapdb serve` serves every route on `--listen` (default `0.0.0.0:8088`).
The settings named here are described in the
[configuration file reference](../cli-reference/configuration.md). An ingest
route is served only when `data_sources` lists its source; otherwise it answers
404.

| Route | Method | What it does |
|---|---|---|
| `/api/v1/write` | POST | Prometheus Remote Write 1.0 (snappy protobuf) |
| `/api/v1/import` | POST | VictoriaMetrics Remote Write, from vmagent (the same protobuf, zstd-compressed) |
| `/v1/metrics` | POST | OTLP/HTTP metrics (protobuf, optionally gzip) |
| `MetricsService/Export` (gRPC) | | OTLP/gRPC, with the `otlp` data source's `grpc_listen` |
| `/api/v1/query` | GET, POST | Prometheus instant query |
| `/api/v1/query_range` | GET, POST | Prometheus range query |
| `/clickhouse/query` | GET, POST | ClickHouse SQL (TabSeparated answers) |
| `/clickhouse/ping` | GET | ClickHouse liveness |
| `/api/v1/precompute/watermark` | POST | Event-time barrier: close windows up to a time |
| `/api/v1/status/asap` | GET | The installed plan, the watermark, engine state and ingestion counters (JSON) |
| `/metrics` | GET | The server's own measurements (Prometheus text format) |
| `/-/ready` | GET | Readiness: 503 while the server plans its workload or loads its plan and stored views, and once the engine's threads have exited |

While the server plans its workload or loads its plan, only
`/api/v1/status/asap` answers; every other path answers 503.

A data source's route answers 404 unless `data_sources` lists it. With a
`prometheus` or `victoriametrics` `existing_database`, every request to a path that
is not in this table is passed on to it; without one, it answers 404.

### Ingest

#### Replies

Remote Write and `/api/v1/import` answer:

- **204** when the request is ingested.
- **400** for a body that does not decode, or naming the first sample that
  breaks its metric's declared sign (below). The request's other samples
  are ingested: a partial write, as Remote Write 2.0 allows. Senders do not
  retry a 400.
- **413** for a body over the compressed size limit.
- **503** when admitting the request would leave more than
  `ingest.max_queued_samples_per_thread` samples waiting for one ingest thread.
  Senders retry. A request into an empty queue is always admitted. When
  `ingest.max_queued_windows` ended windows wait for their computation, AsapDB
  takes no more samples from the queues, so they fill and the 503s follow. With
  `ingest_through: asapdb`, Remote Write also gets 503 when more than
  `existing_database.write_queue_max_bytes` wait to be written to the existing
  database.
- **500** when the engine's threads have exited (`/-/ready` then fails too).

From SIGTERM or SIGINT until exit, ingest routes and barriers answer 503,
so senders retry against the restarted server. Another
spelling or name of an ingest path, such as `/api/v1/write/` or `/api/v1/push`,
answers 404 and names the path to use; it is not passed on to the existing
database. With `ingest_through: asapdb`, neither are samples in a format that
AsapDB does not read, such as `/api/v1/import/csv` or InfluxDB's `/write`.

`/v1/metrics` answers as OTLP/HTTP asks: 200 with a protobuf
`ExportMetricsServiceResponse` whose `partial_success` counts rejected
points, or a `google.rpc.Status` body with 400, 413 (over the compressed size limit),
415 (OTLP/JSON is not decoded), 503 or 500. Over gRPC a refusal is `InvalidArgument`,
`Unavailable` (retried by senders) or `Internal`, and a message over the
size limit is `ResourceExhausted`.

#### Which samples are kept

- Only metrics some query of the plan reads are stored; other samples are
  counted as unrouted.
- A sample more than `ingest.max_future_ms` (default 5 min) ahead of the wall
  clock is dropped.
- A sample at a time its series already has is dropped; the first value is
  kept, as Prometheus does.
- A sample later than `ingest.allowed_lateness_ms` behind the newest sample is
  late. Within its views' retention it is merged into the stored window;
  beyond it, it is dropped.
- The first window of each view may have started before the server did, so it is
  not computed, unless `ingest.first_sample_timestamp_ms` says when the first sample of
  the data was taken.
- A stale marker (Remote Write) is kept, and an OTLP point flagged "no
  recorded value" becomes one.

#### Sign checks

A sample whose value breaks the sign its metric declares is refused, since
the plan's accuracy guarantees rely on it (a DDSketch's relative error
holds only over values of one sign). A metric declares its sign in the
workload's `data_workload.sources`, with `column_signs` (for example
`{"value": "non_negative"}` for a latency) or `metric_type: "counter"`,
whose values are non-negative. The plan file carries the sign. Remote Write and `/api/v1/import` answer
400 naming the first such sample; OTLP counts them in `partial_success`;
file ingest skips and logs them. A counter reset, zero and NaN break no
sign. A histogram or summary `_sum` or `_count` with no declared sign is
ingested and counted as `outcome="sign_unverified"`. All refusals are
counted in `asap_samples_total{outcome="rejected_sign"}`.

#### OTLP labels

An OTLP data point becomes a sample of the series named by its metric
(`<name>_sum` and `<name>_count` for histograms and summaries), labeled as
Prometheus' OTLP receiver labels it by default:

- the point's attributes, their names escaped (`http.method` becomes
  `http_method`);
- `job` from the resource's `service.namespace` and `service.name`, and
  `instance` from `service.instance.id`;
- other resource attributes only when the `otlp` data source's
  `promote_resource_attributes` names them.

Scope attributes are not labels. Sums with DELTA temporality are rejected
and counted in `asap_otlp_rejected_points_total`. With `--collector-views`,
the collector's view states also arrive on `/v1/metrics`, as metrics named
`<metric>.asap_view.<node id>`.

#### Event-time barrier

`POST /api/v1/precompute/watermark?time_ms=T` states that every sample at
or before `T` has been written. It answers once the writes acknowledged
before it have been ingested and every window ending at or before `T`
(capped at the wall clock) is refreshed, with `{"barrier_ms": B}`, the
barrier in force. A repeated or lower `T` does nothing. With several
producers, send it only after all of them have written through `T`.

Without a barrier, windows close as later samples arrive, or, when no
sample arrives, by wall-clock time after `ingest.allowed_lateness_ms` plus 1 s.

### Query

The body of a request may have at most 10 MiB, as with Prometheus; a larger one
gets 413. A request that is only passed on to the existing database, such as
`/api/v1/series`, has no limit in AsapDB. If its body breaks off or is not valid
HTTP, it gets 400.

Every response says who answered it in the `x-asap-execution` header:

| `x-asap-execution` | Meaning |
|---|---|
| `plan` | Answered from the installed plan: its views, raw data and shared query-time results |
| `forwarded` | Answered by the existing database, and its answer returned as is. A planned query that could not be answered also carries `x-asap-forward-reason`. |
| `refused` | No existing database can answer it (the default): a Prometheus `execution` error (422) whose `error` gives the reason. A ClickHouse query is refused with 501 and the reason as plain text. |

#### Prometheus: `/api/v1/query`, `/api/v1/query_range`

A query whose text is one of the plan's queries is answered from the plan, at
[the last time that is ready](#the-time-of-an-answer). A range query is answered
with one evaluation per step, as a Prometheus matrix. If the data of a step is no
longer kept, or is missing because the server started later, the whole request is
forwarded, or refused without an `existing_database`. Plan a dashboard's range requests with the workload's
`range_evaluation` (`{"step_ms": 60000, "span_ms": 3600000}`) so the plan
keeps every step's window. Any other query is forwarded with its
end-to-end headers, such as `Authorization` and `X-Scope-OrgID`. When
the existing database does not start to answer within
`existing_database.timeout_seconds`, the query gets 502. A redirect (307 or 308)
of the existing database is followed for a query. Another request that is passed
on is not kept in memory, so if it has a body, its client gets the redirect with
its `Location`.

Answers at a time the watermark has passed are cached and reused by later
requests at that time (settings `query.result_cache` and `query.result_cache_max_bytes`).

##### The time of an answer

AsapDB prepares a query of the workload at fixed times: with `"interval": 10000`,
at every multiple of 10 s. (Every 5 s when `evaluation_phase`, or the step in
`range_evaluation`, is 5 s.) Such a time is ready when AsapDB has all its samples,
which includes waiting `ingest.allowed_lateness_ms` for late ones. A request for
another time is answered at the last ready time before it.

Example: an interval of 10 s, and samples complete up to 12:00:31.

| Request | Answered at |
|---|---|
| Instant query, `time` 12:00:47 | 12:00:30 |
| Instant query, `time` 12:00:20 | 12:00:20 |
| Instant query, `time` 12:00:17 | 12:00:10 |
| Range query, 11:55:47 to 12:00:47, step 10 s | 11:55:40 to 12:00:30 |

- A range query's `start` and `end` both move back, so steps that are not ready are
  left out. When none of its steps is ready, as for a range of the last 10 s, it gets
  one step: the last ready time. Its step must be a multiple of the interval.
- Each value carries the time it was computed for. When that is not the time asked
  for, the response also has the header `x-asap-evaluation-time`, in Unix seconds:
  `1798750700` for an instant query, or the first and the last step of a range
  query, `1798750540/1798750830`.
- When the workload lists one query with several intervals, an instant query uses the
  latest ready time of any of them. A range query uses the first one that divides its
  step.
- AsapDB does not answer from data that is too old. The time used is at most one
  interval, plus `ingest.allowed_lateness_ms`, plus 90 s, before the time asked for
  (or before now, when that is earlier). With the default settings and an interval of
  10 s, that is 115 s. Without an `existing_database`, a range query still gets its
  older steps, through the last ready time.
- A plan that scans raw samples gets a new ready time only when a sample arrives. If
  its samples arrive less often than about every 90 s, its queries are refused or
  forwarded part of the time.
- A query is forwarded, or refused without an `existing_database`, when no time is
  ready (for example right after the first start), when the newest data is too old
  (for example after the samples stopped), when the data is missing, or when the step
  does not fit. The reason names the interval. When data is missing, it also names
  the newest time with all samples.

A query that the workload lists without a fixed interval (`scheduled`,
`estimated_rate`, or in `query_batch`) is evaluated at exactly the time asked for.
So is a SQL query, whose text names its times.

#### ClickHouse: `/clickhouse/query`, `/clickhouse/ping`

For a SQL workload, whose tables the setting `planning.sql_tables` names. `query` is read
from the URL, a form or the body. A request is the plan's when it is a
planned SQL query except for its window's absolute time: the planned
`... WHERE time BETWEEN DATEADD(s, -10, NOW()) AND NOW()` answers
`... BETWEEN DATEADD(s, -10, '2025-10-01 00:00:10') AND '2025-10-01 00:00:10'`
evaluated at 00:00:10. Datetime strings are read as UTC. The plan answers
in TabSeparated, label columns by name, then the value; a request for
another format is forwarded. A planned window is `(T - w, T]` whether the
query writes `BETWEEN` or `time >= … AND time < …`, so a sample stamped
exactly at a window's edge may be counted differently from ClickHouse.

Queries the plan does not answer go to a `clickhouse` `existing_database` (a `GET` is sent
by `GET`, which ClickHouse runs read-only), with the client's credentials;
without it they are refused with 501. Elasticsearch's query routes are not
served.

### Status and measurements

`GET /api/v1/status/asap` returns JSON with `state` (`running`, `planning`, or
`not ready` while the server loads its plan and the stored views, and once the
engine has stopped). A server that has not installed its plan returns nothing
else. The other fields are `plan_id` (the installed
plan's id, its DAG's hash), `queries` (the plan's queries, in root order),
`watermark_ms` (ingestion's watermark in milliseconds, the one
`asap_watermark_lag_seconds` measures; `null` before ingestion has one),
`samples_queued`, `precompute_backlog`, `ingestion` (the
engine's counters: `samples_accepted`, `samples_duplicate`,
`samples_dropped_late`, `samples_dropped_future`, `samples_unrouted`,
`samples_merged_late`, `windows_refreshed`, `windows_failed`,
`windows_skipped_first`, `windows_skipped_expired`,
`windows_closed_by_wall_clock`, `windows_already_stored`) and `raw_forward` (the
writes to the existing database with `ingest_through: asapdb`, else `null`). `asapdb status` prints it with the
sample counts and raw data from `/metrics`.

`GET /metrics` returns, in the Prometheus text format:

- thread CPU and wall time per phase,
  `asap_phase_cpu_seconds_total{phase=...}` (`remote_write_decode`,
  `otlp_decode`, `append`, `precompute` per refresh group, `query` per
  query text);
- query latency, sample counters `asap_samples_total{outcome=...}`, window
  counters, backlogs and watermark lag;
- bytes held by raw panes and views, RSS, and the CPU time of the process
  and of each thread;
- the view tier: `asap_view_cache_*`, `asap_view_{pending,pinned,file}_bytes`,
  `asap_view_cold_reads_total`, `asap_view_files_set_aside_total`,
  `asap_view_windows_not_persisted_total`;
- `asap_windows_closed_by_wall_clock_total`, `asap_collector_states_*`.

Point a Prometheus at it to watch the server.

## Rust

The crates are not published to crates.io or docs.rs yet. Build their API
documentation from a checkout:

```sh
cargo doc --workspace --no-deps --open
```

Each library crate's public API is also kept as a text snapshot,
`public-api.txt`, next to its `Cargo.toml`
([repository layout](../developer-guide/repo-layout.md)).
