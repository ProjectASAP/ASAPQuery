# Load data

Get data into AsapDB: as the database in standalone mode, as a copy of the stream in drop-in mode.

In both modes the server ingests the same way. AsapDB stores only metrics
the workload's queries read, and keeps only what its plan needs.

## Prometheus remote_write

In `prometheus.yml` (add it next to your existing targets in drop-in mode):

```yaml
remote_write:
  - url: http://localhost:8088/api/v1/write
```

Any Remote Write 1.0 sender works the same way (snappy-compressed
protobuf to `POST /api/v1/write`).

## Other ingest paths

| Path | How |
|---|---|
| OTLP/HTTP | `POST /v1/metrics` (protobuf, optionally gzip); OTLP/JSON is not accepted |
| OTLP/gRPC | `MetricsService/Export`, served when the server starts with `--otlp-grpc-listen 0.0.0.0:4317` |
| VictoriaMetrics Remote Write | `POST /api/v1/import` (the Remote Write protobuf, zstd-compressed) |
| CSV or JSON-lines file | Read at startup with `--ingest-file data.csv` |

With `--raw-store-url` (forward mode) only Remote Write is accepted.

### OTLP labels

An OTLP data point becomes a sample of the series named by its metric
(`<name>_sum` and `<name>_count` for histograms and summaries), labeled as
Prometheus' OTLP receiver labels it by default:

- the point's attributes, their names escaped (`http.method` becomes
  `http_method`);
- `job` from the resource's `service.namespace` and `service.name`, and
  `instance` from `service.instance.id`;
- other resource attributes only when named by
  `--otlp-promote-resource-attributes`.

Scope attributes are not labels. Sums with DELTA temporality are rejected
and counted in `asap_otlp_rejected_points_total`. A point flagged "no
recorded value" becomes a Prometheus stale marker.

### SQL tables whose rows rarely repeat

A row of a SQL table is a sample, and by default each of its text columns
is a label of the row's series. A table of events (packets, log lines) then
has about one series per row, and storing and reading so many series is
slow and takes memory. For such a table, name the few columns that should
form the series, its *series key*, in a JSON file given to
`--table-layouts`:

```json
{"packets": {"series_key": ["src_p16"]}}
```

The other text columns are stored as fields of each row. The queries and
their answers do not change. A good key has some tens to thousands of
values, and is one the queries group or filter by. Rows are spread over the
ingest threads by their series, so a key with very few values keeps some
threads idle.

- Every column still counts when repeated rows are dropped: two rows at one
  time that differ in any column are both kept.
- Such a table is for SQL only: the server does not start with a plan that
  reads it with PromQL, which needs each label set as its own series.
- Raw rows kept to compute views again are not compressed for such a table.

### Files

`--ingest-file` reads a CSV (a header row naming the columns) or a
JSON-lines file at startup, while the server already answers queries. Each
row is one sample of `--ingest-metric-name`, its value in
`--ingest-value-col` and its labels in `--ingest-label-cols`. Timestamps
come from `--ingest-timestamp-col` (CSV: integer milliseconds; JSON: an
integer or a `YYYY-MM-DD HH:MM:SS` UTC time, in `--ingest-timestamp-unit`),
or, for a CSV without one, from `--ingest-start-ts-ms` plus
`--ingest-ts-step-ms` per row. A row that does not parse stops the server.
When the file is the only producer, `--ingest-file-advance-watermark`
closes every window up to the file's newest sample once it is read.

```sh
asapdb-server --plan plan.json --ingest-file data.csv \
  --ingest-metric-name cpu_usage --ingest-value-col value \
  --ingest-label-cols host,region --ingest-timestamp-col ts
```

## What happens to each sample

- Only metrics some query of the plan reads are stored; others are counted
  as unrouted.
- A sample more than `--max-future-ms` (default 5 min) ahead of the wall
  clock is dropped.
- A sample at a time its series already has is dropped; the first value is
  kept, as Prometheus does.
- A window closes `--allowed-lateness-ms` (default 15 s) after a later
  sample passes its end; when no sample arrives, it closes by wall-clock
  time after that plus 1 s. A sample for a closed window is late: within
  its views' retention it is merged into the stored window, beyond it it
  is dropped.
- The first window of each refresh group may have started before the
  server did, so it is skipped, unless `--stream-start-ms` says where the
  stream starts.
- Stale markers are kept.

### Sign checks

When the server is started with `--workload`, a sample whose value breaks
the sign its metric declares is refused, since the plan's accuracy
guarantees rely on it. A metric declares its sign in the workload's
`data_workload.sources`, with `column_signs` (for example
`{"value": "non_negative"}` for a latency) or `metric_type: "counter"`.
Remote Write and `/api/v1/import` answer 400 naming the first such sample,
having ingested the request's other samples; OTLP counts them in the
reply's `partial_success`; file ingest skips and logs them.

### Replies and back-pressure

Remote Write and `/api/v1/import` answer 204 when ingested, 400 for a body
that does not decode or a sample that breaks its sign, 503 when the server
is behind (senders retry), and 500 when its engine has stopped. The
[API reference](../api-reference/index.md#ingest) lists every reply.

### Closing windows now

A producer that has written everything up to a time can close the windows
up to it without waiting for later samples:

```sh
curl -X POST "http://localhost:8088/api/v1/precompute/watermark?time_ms=$(($(date +%s) * 1000))"
```

## Checking that data arrives

`/api/v1/status/asap` shows the engine's `ingestion` counters (samples accepted, late,
future, unrouted; windows refreshed), and `/metrics` has
`asap_samples_total{outcome=...}`:

```sh
curl -s http://localhost:8088/api/v1/status/asap
curl -s http://localhost:8088/metrics | grep asap_samples_total
```

Many `unrouted` samples mean the metric is in no query of the workload.
