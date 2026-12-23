[![MVP CI](https://github.com/ProjectASAP/ASAPQuery-backend/actions/workflows/mvp-ci.yml/badge.svg)](https://github.com/ProjectASAP/ASAPQuery-backend/actions/workflows/mvp-ci.yml)

# ASAPQuery-backend

ASAPQuery-backend is the deployment that executes
[ASAPPlanner](https://github.com/ProjectASAP/ASAPPlanner)'s plans for PromQL
workloads over Prometheus Remote Write data.

Following the Planner's
[planning stages](https://github.com/ProjectASAP/ASAPPlanner/blob/main/docs/design_docs/proposals/planner-layering.md),
the Planner decides everything about a plan: which summaries to use, how to
share them, what to materialize and which plan is cheapest. The backend
supplies its deployment inputs (`DeploymentCapabilities` and Stage 3's
`CostInputs`), then executes the one selected `PhysicalASAPDAG` as given,
with the Planner's executor (`asap-executor`).

```text
PlanningWorkload (JSON)       DeploymentCapabilities + CostInputs
          \                             /
           planner: asap_planner::plan_installable
                         |
           plan.json: InstallablePlan (selected PhysicalASAPDAG with each
                      view's and query-time Scan's retention_ms, query texts)
           report.json: SelectedPlanReport (cost, predicted usage)
                         |
           data_plane: Remote Write in, Prometheus query API out
```

## How the data plane executes a plan

The data plane keeps one time-indexed store, which the executor reads
through its `DataStore` interface:

- **Raw data:** every Remote Write sample of a metric some `Scan` of the
  plan reads, as a time series table `(ts, value, $promql_series_identity,
  labels...)`, held columnar in panes whose width divides every refresh
  window. The DAG's own `TimeRange`s keep each window, an instant
  selector's latest sample per series, and drop stale markers.
- **Materialized views:** each view's rows, appended by the ingestion run
  that refreshed them with the `(start, end]` they cover, and kept for the
  view's `retention_ms`.

**Threads.** `--ingest-threads` `ingest-N` shards (default a quarter of the
cores, at least 1) each store the samples of their series, an `ingest`
coordinator keeps the watermark over them and closes windows,
`--precompute-threads` `precompute-N` workers (default a quarter of the
cores, 1 to 4) compute the closed windows' views in parallel and a
`precompute` committer stores each refresh group's windows in window order,
and `query-N` worker threads (`--query-threads`, default one per core)
answer queries, each over the newest published snapshot of the store. See
[docs/design/data-plane-demo.md](docs/design/data-plane-demo.md).

**Ingestion.** The plan lists its views refreshed at ingestion by refresh
group (`InstallablePlan::ingestion_refresh_groups`): views with one window
width `W` and phase `p`. A group's window `(e - W, e]`, `e = p (mod W)`,
closes when the watermark reaches `e`: the newest sample of a scanned metric,
capped at the wall clock, minus `--allowed-lateness-ms` (default 15 s). By
default (`--precompute-mode push`) the ingest shards fold samples into the
open windows' pipelines as they arrive, in batches of up to
`--push-batch-samples` (default 32,768) or `--push-batch-max-ms` (default
1 s), with open-window state under `--precompute-memory-budget-bytes`
(default: no limit); at the window's close the shards' partials are combined
and each view's rows appended. Groups that cannot be pushed, and all groups
under `--precompute-mode window`, run one ingestion run per closed window
over the buffered raw samples. A window without samples is stored empty, not
missing. The first window of each group may have started before the data
plane did, so it is skipped, unless `--stream-start-ms` says where the
producers' stream starts. Windows that would already be dropped when the
watermark jumps are skipped. Raw samples are kept while a window still to be
refreshed or a query-time `Scan` (back to its `retention_ms`) reads them.
The plan's retention counts back from the newest evaluation, but ingestion
refreshes windows ahead of the queries it answers, so views and query-time
raw samples are kept `--view-retention-margin-ms` (default 60 s) longer: a
query up to that far behind the newest refreshed window is still answered.

Samples more than `--max-future-ms` (default 5 min) ahead of the wall clock
are dropped. Remote Write gets 503 when admitting it would leave more than
`--max-queued-samples` (default 2,000,000) samples waiting for an ingest
shard it reaches (a request into an empty queue is always admitted), and
500 if the engine's threads have exited, which also makes `/-/ready`
fail. On SIGTERM or SIGINT the data plane shuts down: Remote Write, OTLP and
barriers get 503 from then on (senders retry against the restarted data
plane), every refreshed window still queued for the view files is written
and synced, and the servers finish the requests in flight; it then exits 0.
The whole shutdown takes at most `--shutdown-timeout-seconds` (default 20):
past it, requests still in flight are dropped, and if refreshed windows are
still unwritten it logs that they are lost and exits 1. Samples of windows
still open are lost either way (raw samples are not persisted).
The ingest coordinator waits while `--max-precompute-backlog` (default 256) closed windows await
their refresh, so a precompute that cannot keep up pushes back on Remote
Write. `/api/v1/status/asap` reports the engine's `ingestion` counters
(samples accepted, late, future, unrouted; windows refreshed, failed,
skipped) and the precompute backlog as JSON.

A producer can close windows without waiting for later samples:
`POST /api/v1/precompute/watermark?time_ms=T` states that every sample at or
before `T` has been written. It answers once the writes acknowledged before it
have been ingested and every window ending at or before `T` (capped at the
wall clock) is refreshed. A repeated or lower `T` does nothing. The response is
`{"barrier_ms": B}`, the barrier in force. With several producers, send the
barrier only after all of them have written through `T`.

When no sample arrives at all, the last windows still close by wall-clock
time: event time is taken to advance with the wall clock from the newest
sample, so a window closes once no sample has come for `e - t` plus
`--allowed-lateness-ms` plus 1 s, `e` the window's end and `t` the newest
sample time; that time is measured on a monotonic clock, so a step of the
system clock does not shorten it. A stream behind the wall clock (a
replay) waits as long as a live one. A later sample for such a window is late. These windows are
counted in `asap_windows_closed_by_wall_clock_total`.

**Queries.** An instant query whose text is one of the plan's queries is
answered by one query run of its root at its evaluation time `T`
(`x-asap-execution: plan`). The run reads the views the root reaches,
through the windows its `TimeRange`s select, and the raw samples its
query-time `Scan`s read; every view read must find rows tiling its window,
or the query is not answered. Each run is limited to
`--run-memory-limit-bytes` (default 4 GiB). Anything else is forwarded to
Prometheus with its end-to-end headers, such as `Authorization` and
`X-Scope-OrgID` (`x-asap-execution: forwarded`); a planned query that could
not be answered also says why in `x-asap-forward-reason`. A query reads the
newest published snapshot when its run starts; it does not wait for writes
still queued (a barrier does). What runs once is the plan's decision: a
query-time `OneEvaluation` node that several queries read is computed once
per evaluation time, by the first query that needs it while the others
wait, and kept in the view store's query-time partition for
`--query-time-results-retention-ms` (default 60 s) behind the watermark;
only at a time the watermark has passed, whose inputs are complete
(`--no-shared-results` computes it in every query's run, for comparison).
A plan that would compute any other node in several queries' runs is
refused. Runs in progress hold up to `--query-threads` times the run
memory limit, plus the query-time results (`--query-time-results-max-bytes`,
default 1 GiB) and queued requests.

**Measurements.** `GET /metrics` exports, in the Prometheus text format,
the thread CPU and wall time of each phase
(`asap_phase_cpu_seconds_total{phase=...}`: `remote_write_decode`,
`otlp_decode`, `append`, `precompute` per refresh group, `query` per query text), query
latency, sample and window counters, the backlogs, the watermark lag, the
bytes held by raw panes and views, RSS, and each thread's CPU time by
name; the view tier and push precompute add `asap_view_cache_*`,
`asap_view_{pending,pinned,file}_bytes`, `asap_view_cold_reads_total`,
`asap_view_cold_read_bytes_total`, `asap_view_segments_marked_cold_total`,
`phase="view_decode"`, `asap_precompute_state_bytes`,
`asap_precompute_open_instances`, `asap_window_commit_lag_seconds` and
`asap_samples_total{outcome="merged_late"}`. `crates/benchmarks/scripts/profile.sh` records a flamegraph of a running data plane;
`cargo run --release -p data_plane --example ingest_bench -- 10000 300`
measures ingest throughput in process (the micro benchmarks are in
`crates/benchmarks/micro/`).

A range query (`/api/v1/query_range`) whose text is one of the plan's
queries is answered with one evaluation per step, at most one step per
query worker at a time, as a Prometheus matrix; it is not answered if any
step is not, and the remaining steps are then not run. Plan a dashboard's range requests with the workload's
`range_evaluation` (`{"step_ms": 60000, "span_ms": 3600000}`), so the plan
delivers every step time.

Final answers are kept in a result cache (`--result-cache-bytes`, default
256 MiB; `--no-result-cache` turns it off): an answer at a time the
watermark has passed, or of a query that reads no raw samples, is reused by
later instant queries and range steps at that time.

**Persistence and tiered views.** Views are written to `--view-dir`
(default `asap-views`; `--no-view-persistence` keeps views in memory only):
per refresh group and per retention of its views, a directory
`group-<index>/retention-<ms>/` of time segments, each holding
`--view-segment-ms` (default 900,000) of windows, one record per refreshed
window with one columnar fragment per view. A segment is deleted once
every window in it is past its views' retention. The files are both the
views' recovery and their cold tier: decoded windows stay in memory up to
`--view-cache-max-bytes` (default: `memory.max` less the other bounded
pools and 10 % headroom; no limit outside a cgroup) and leave it after `--view-cache-idle-ms` (default 60 s, or for a view
twice the newest interval between evaluations of the slowest query reading
it, when that is longer and at most 30 min) without a read; an evicted window is read back from its fragment, by `mmap` of sealed
segments or `pread` (`--view-read`), with states read in place. Encoding,
writing and syncing run on `--persist-threads` `persist-N` threads (default
a quarter of the cores, 1 to 4; refresh group `g` goes to thread `g % n`,
so each file has one writer and keeps window order) after the window is
published, so disk I/O does not slow refreshes; windows queued past
`--max-persist-backlog-bytes` (default 256 MiB) are counted
(`asap_view_persist_over_bound_total`, `asap_persist_backlog_bytes`).
Design: [tiered view storage](docs/design/tiered-view-storage.md).
Files are synced every
`--view-sync-interval-ms` (default 5,000, VictoriaMetrics' default
`-inmemoryDataFlushInterval` as of v1.155.0), so a refreshed window is
durable within that interval, the same guarantee VictoriaMetrics gives its
in-memory data; 0 syncs after every window. A segment names the plan,
group, format version and the executor's state format (ASAPPlanner's
`STATE_FORMAT_VERSION`) it was written for; another plan's, group's,
version's or state format's segment is set aside (`*.stale`), never read.
Raw samples are not persisted, so its windows stay missing: after an
upgrade that changes either format, queries over that history answer
`NotReady` until the views' retention passes (counted in
`asap_view_files_set_aside_total`). At startup the
segments are indexed from their record heads without decoding fragments; a
torn last record, or the first record that does not decode and everything
after it, is cut off; and a window a view already stores is not refreshed
for it again. Raw samples and open
windows are not persisted, so after a restart the windows whose samples
arrived before it stay missing (`--stream-start-ms` no longer makes the
first window complete). Sketch states are stored as `asap_sketchlib`'s
ASAPv1 bytes, read and rebuilt through each executor kernel's `sketch()`
and `restore_from_disk`: DDSketch, KLL, Count-Min, KMV, HyperLogLog,
weighted frequency (Count-Min or Count Sketch, with or without a heap),
UnivMon, Hydra-KLL and Hydra-Count-Min (one grid per window, shared by its
groups). A UnivMon whose heaps mix key types has no ASAPv1 encoding; its
windows are counted in `asap_view_windows_not_persisted_total`.

Not supported yet: views refreshed on first read (so the backend declares
`query_time_results_retained: false`), SQL.

## Running

```sh
# Plan the planner-layering Example 1 with this backend's capabilities.
cargo run -p planner -- \
  --workload docs/examples/planner-layering-example1.json --out plan.json --report report.json

# Serve Remote Write on /api/v1/write and the query API on /api/v1/query[_range].
cargo run -p data_plane -- --plan plan.json \
  --workload docs/examples/planner-layering-example1.json --prometheus-url http://localhost:9090
```

`--workload` gives the data plane the workload the plan was planned from
(refused unless its queries are the plan's). A sample of a metric (or SQL
table) the plan reads whose value breaks the sign the workload declares for
it (`column_signs`, e.g. `{"value": "non_negative"}` for a latency, or the
metric typed `counter`) is refused, since the plan's accuracy guarantees
rely on that sign (a DDSketch's relative error holds for values of one
sign). Remote Write and `/api/v1/import` answer 400 naming the first such
sample, having ingested the request's other samples: a partial write, as
Remote Write 2.0 allows (a Remote Write 1.0 receiver such as Prometheus
rolls the whole request back on a 400); senders do not retry it. In
forward mode the raw store still receives the whole body, refused samples
included. OTLP counts them in the reply's `partial_success` (per sample: a
histogram point gives several); file ingest skips and logs them. All are
counted in `asap_samples_total{outcome="rejected_sign"}`. A histogram or
summary `_sum` or `_count` is non-negative only by the Planner's default
for a family that declares no sign, and observations may be negative: such
samples are ingested, counted in `outcome="sign_unverified"`, and the first
is logged. A counter reset, zero and NaN break no sign (a zero of the other
sign is stored as the declared sign's zero). Without `--workload`, no sign
is checked.

`deployment/Dockerfile` builds both binaries into one image
(`docker build -f deployment/Dockerfile -t asap-backend .` from the
repository root), and `deployment/docker-compose.yml` plans a workload
(`WORKLOAD`, Example 1 by default) and serves the plan on port 8088.

Besides Prometheus Remote Write, the data plane ingests VictoriaMetrics
Remote Write (the same protobuf, zstd-compressed) on `/api/v1/import` and
OTLP/HTTP metrics (protobuf, optionally gzip) on `/v1/metrics`, the routes
ASAPQuery serves them on. An OTLP data point becomes a sample of the series
named by its metric (`<name>_sum` and `<name>_count` for histograms and
summaries), labeled as Prometheus' OTLP receiver labels it by default: the
point's attributes, their names escaped (`http.method` is `http_method`),
plus `job` from the resource's `service.namespace`/`service.name` and
`instance` from its `service.instance.id`. Other resource attributes are
labels only when named by `--otlp-promote-resource-attributes a,b` (as
Prometheus' `promote_resource_attributes`); with `--collector-views`, the
file's `promote_resource_attributes` (written by `planner
--otlp-promote-resource-attributes a,b`) is used, and a data-plane flag
naming other attributes refuses to start. Scope attributes are not labels.
Sums with DELTA temporality are rejected, counted on `/metrics`
(`asap_otlp_rejected_points_total`); a point flagged "no recorded value"
gives Prometheus' stale marker, as Prometheus writes it and as Remote Write
stale markers are kept. The `otlp` crate's docs list the rules and where
they differ from Prometheus. `/api/v1/import` answers as
Remote Write does (400, 503, 500); `/v1/metrics` answers as OTLP/HTTP asks:
200 with a protobuf `ExportMetricsServiceResponse` (its `partial_success`
counting rejected points), or a `google.rpc.Status` body with 400, 415
(OTLP/JSON, not decoded), 503 or 500. `--otlp-grpc-listen 0.0.0.0:4317`
also serves OTLP over gRPC (`MetricsService/Export`, gzip accepted), each
request ingested and answered as a `/v1/metrics` body; a refusal is
`InvalidArgument`, `Unavailable` (retried by senders) or `Internal`, and a
message over the body size limit as sent `ResourceExhausted` (one that
gunzips past the decompressed limit is `InvalidArgument`, as
`/v1/metrics` answers 400). Neither
route nor the gRPC service is served in forward mode, which delivers only
Remote Write bodies to the raw store.

`--ingest-file data.csv` ingests a CSV or JSON-lines file at startup, with
the options of ASAPQuery's file ingest sources (`ingest: {type: csv}` and
`{type: json}`): `--ingest-format csv|json`, `--ingest-metric-name`,
`--ingest-value-col`, `--ingest-label-cols a,b`, `--ingest-timestamp-col`
(CSV: integer milliseconds; JSON: an integer or a `YYYY-MM-DD HH:MM:SS` UTC
time, in `--ingest-timestamp-unit seconds|millis`), and for a CSV without a
timestamp column `--ingest-start-ts-ms` and `--ingest-ts-step-ms` (row `i`
at `start + i * step`). Each row is one sample, its labels the label
columns; rows go to the engine in batches of `--ingest-batch-size`, as
Remote Write samples do. With `--ingest-file-advance-watermark` the
event-time barrier is then raised to the file's newest sample, refreshing
every window ending by then at once; use it only when the file is the
only producer, since the barrier makes later Remote Write or OTLP samples
at or before it late. A row that does not parse stops the data plane.
Not with `--raw-store-url`.

`--deployment-capabilities caps.json` replaces the default
`DeploymentCapabilities`: every summary the Planner's executor builds, raw
data kept by the data plane, and no query-time result kept across
evaluations. For example `{"raw_data_retained": false}` makes the Planner
build every input at ingestion time.

Source facts: the workload's `data_workload.sources` says what is known
about each metric, and the control plane gives it to the Planner as
written. Planning runs before ingestion, so the metric types Remote Write
metadata or OTLP points carry are not read: declare each metric's
`metric_type` (`counter`, `gauge`, `histogram`, `native_histogram`,
`summary`) as its exporter's `# TYPE` says; the Planner never infers it
from a name. A counter's samples are non-negative by definition, so its
`value` is taken as non-negative without a declaration. A gauge's sign is
unknown unless declared, per metric, in `column_signs`:

```json
"sources": {"request_latency_seconds": {
  "series_count": 3, "sample_interval": 1000,
  "metric_type": "gauge", "column_signs": {"value": "non_negative"}}}
```

Without raw data, a quantile's relative error bound holds only over values
of one sign. Declared non-negative, a ratio of quantiles such as
`quantile_over_time(0.9, m[5m]) / quantile_over_time(0.5, m[5m])` is
planned over one DDSketch both quantiles read, within the workload's
relative error; over a gauge of unknown sign it is refused, and the
refusal names `column_signs`, the declaration that would give a plan. The data
plane does not check the declaration: a negative sample of a metric
declared non-negative voids the error bound of the answers that read it.
ASAPQuery's configs (the controller's and streaming config's `metrics`)
list each metric's labels only, with no type or sign, so a workload moved
from ASAPQuery declares both here.

Collector views: the control plane's `--collector-capabilities caps.json`
(the collector's `asap-collector --print-capabilities`) with
`--emit-collector-views cv.json` writes the views the collector builds
(`--plan plan.json` reads a plan written before instead of planning
`--workload`). The data plane started with `--collector-views cv.json` does
not build those views: their states arrive on `/v1/metrics` in metrics named
`<metric>.asap_view.<node id>`, counted in `asap_collector_states_*` and
`asap_collector_view_windows_total` on `/metrics`. The data plane saves
the file in `--view-dir` once started; after a restart with another plan, states that
collectors which have not reloaded send under a changed view's old key
mark that view's windows incomplete. See docs/design/collector-sketch-ingest.md §6 and §8.

`--cost-inputs costs.json` replaces the Planner's default `CostInputs`
(Stage 3's cost model, resource speed and measured operation costs); an
omitted field keeps its default, cost model 1 with illustrative unit costs.
`--measured-operation-costs table.json` gives Stage 3 the deployment's
measured operation costs (`MeasuredOperationCosts`).
`--ignore-accuracy-guarantees` accepts every query output whatever its
accuracy guarantee, so candidates are compared on cost alone.
`--report report.json` writes Stage 3's `SelectedPlanReport`: the plan's
cost and predicted usage per node and per query. The data facts the plan
assumed are printed. The Planner returns a plan only when its executor
compiles it; otherwise the control plane fails.

SQL workloads: the control plane plans a workload whose language is
`{"sql": "clickhouse_sql"}` over the tables `--sql-tables tables.json`
names, each a stored metric's samples (`[{"name": "cpu_usage",
"time_column": "time", "label_columns": ["L1", "L2"]}]`: columns time,
`value` and the labels). The data plane serves ClickHouse's routes on
ASAPQuery's paths, `GET` and `POST /clickhouse/query` (`query` in the URL,
a form or the body; TabSeparated answers) and `GET /clickhouse/ping`. A
request is the plan's when it is a planned SQL query but for its window's
absolute time, as ASAPQuery matches SQL: the planned `... WHERE time
BETWEEN DATEADD(s, -10, NOW()) AND NOW()` answers `... BETWEEN DATEADD(s,
-10, '2025-10-01 00:00:10') AND '2025-10-01 00:00:10'` evaluated at
00:00:10. Datetime strings are read as UTC (ClickHouse and ASAPQuery read
them in the server's time zone). The plan answers in TabSeparated, label
columns by name, then the value, as ASAPQuery's ClickHouse adapter writes
them; a request for another format (`default_format`,
`X-ClickHouse-Format`) is forwarded. A planned window is the Planner's
`(T - w, T]` whether the query writes `BETWEEN` (SQL's `[T - w, T]`) or
`time >= … AND time < …` (`[T - w, T)`): a sample stamped exactly at a
window's start, or for the half-open form at its end, is counted
differently from ClickHouse.

`--clickhouse-url URL` (with `--clickhouse-database`, default `default`)
forwards every ClickHouse query the plan does not answer to that server (a
query received by `GET` is sent by `GET`, which ClickHouse runs
read-only); without it they are refused (501 with the reason, as ASAPQuery
answers a query it does not support), in forward mode too. `--elastic-url URL` (with `--elastic-index`) serves
Elasticsearch's routes, `POST /_sql` and `POST /_search`, all forwarded.
Forwarded queries carry the client's credentials (`Authorization`; for
ClickHouse also `X-ClickHouse-User` and `X-ClickHouse-Key`, or `user` and
`password` in the URL), and the server's answer is returned as is
(`x-asap-execution: forwarded`). Neither flag can be used with
`--no-forward`.

`POST /api/v1/rqe_query` takes ASAPQuery's RQE body, `{"expr": <tree>,
"time": <unix seconds>}`, and answers the tree as the one PromQL query it
asks, written canonically (`RqeExpr::to_promql` in `prometheus_http::rqe`):
a `sum` leaf is `sum by (job) (sum_over_time(data[1m]))`, a
`topk_by_value` leaf `topk by (job) (3, …)` over it, `agg` and `binary`
nodes the PromQL aggregation and arithmetic. The installed plan must hold
a query of that meaning, however spelled (labels in any order, `[60m]` or
`[1h]`, extra parentheses: `prometheus_http::promql_normal_form`); a
top-k leaf is also answered by ASAPQuery's per-series form
`topk by (job) (3, sum_over_time(data[1m]))`. The answer is Prometheus
instant-vector JSON at the request's time, never forwarded; leaf ids are
not read.
A tree the plan does not hold, an invalid one, or one with a `quantile`,
`cardinality` or SQL (`value`) leaf, which PromQL cannot ask, is 400
`bad_data`; a window not stored yet is an empty result.

`--forward-timeout-seconds` bounds each forwarded query (default 120, matching
Prometheus's default query timeout); a query that runs longer gets 502.

`--no-forward` makes every answer ASAP's: the data plane never sends a query
to Prometheus. It refuses to start with a plan that has a query it cannot
run, and answers any query the plan does not answer (not planned, a window
not stored) with a Prometheus `execution` error (422,
`x-asap-execution: refused`) whose `error` is the reason a forwarded query's
`x-asap-forward-reason` would give.

## Repository layout

| Path | Holds |
|---|---|
| `crates/planner/` | package `planner`: workload → `asap-planner` → plan file |
| `crates/common/` | package `common`: the engine boundary's types and the `FallbackClient` trait |
| `crates/data-plane/` | package `data_plane`: the binary, its CLI and HTTP routes, and the engine that wires the crates below |
| `crates/data-plane/ingest-engine/` | package `ingest_engine`: ingest shards, the ingest coordinator, push pipelines and the precompute pool |
| `crates/data-plane/query-engine/` | package `query_engine`: planned queries on the query workers, and the result cache |
| `crates/data-plane/storage-engine/` | package `storage_engine`: raw samples and views in memory, the view cache, segments, persistence and the persist threads |
| `crates/self-instrumentation/` | package `self_instrumentation`: the backend's measurements of itself, exported on `/metrics` |
| `crates/benchmarks/` | the backend alone: `micro/` benchmarks (examples of `data_plane`) and `scripts/` |
| `crates/adapters/ingestion-adapter/prometheus-remote-write/` | package `prometheus_remote_write`: Remote Write v1 decoding and validation; its protobuf reader and series cache also serve `otlp` |
| `crates/adapters/ingestion-adapter/victoriametrics-remote-write/` | package `victoriametrics_remote_write`: VictoriaMetrics Remote Write (the Remote Write protobuf, zstd-compressed), `POST /api/v1/import` |
| `crates/adapters/ingestion-adapter/file-ingest/` | package `file_ingest`: CSV and JSON-lines files read into samples, with ASAPQuery's file ingest options, `--ingest-file` |
| `crates/adapters/ingestion-adapter/otlp/` | package `otlp`: OTLP metrics decoding into samples, the OTLP replies, `POST /v1/metrics`, and the OTLP/gRPC `MetricsService` |
| `crates/adapters/query-adapter/clickhouse-http/` | package `clickhouse_http`: the `query` parameter, TabSeparated bodies and the fallback client of a ClickHouse server, `/clickhouse/query` |
| `crates/adapters/query-adapter/elastic-http/` | package `elastic_http`: `_sql` and `_search` bodies and the fallback client of an Elasticsearch server, `POST /_sql`, `POST /_search` |
| `crates/adapters/query-adapter/prometheus-http/` | package `prometheus_http`: query parameters, response bodies and the fallback client of a Prometheus-compatible server; ASAPQuery's RQE trees (`rqe`), `POST /api/v1/rqe_query` |
| `eval/` | comparisons with other systems and the live demo; see [eval/README.md](eval/README.md) |
| `deployment/` | the backend's Docker image (`Dockerfile`) and Compose file; `monitoring/`: Prometheus, exporters and Grafana for the demo and the comparisons |
| `docs/` | design documents and `examples/` workloads |
| `scripts/` | CI and the Planner dependency updater |

The layout and its boundaries are in `docs/design/repo-layout.md`
(#874).

## Development

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
```

The Planner revision is pinned in `Cargo.toml`, with `asap_sketchlib` and the collector contract
at the same Planner revision; see
[scripts/ci/README.md](scripts/ci/README.md).
