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

## Other data sources

The server accepts data only from the sources its
[configuration](operate/configuration.md) lists under `data_sources`. By
default that is Prometheus Remote Write alone. A route of a source that is not
listed answers 404. List each type at most once.

| `type` | How data arrives |
|---|---|
| `prometheus_remote_write` | `POST /api/v1/write` |
| `victoriametrics_remote_write` | vmagent sends to `POST /api/v1/import` ([below](#victoriametrics-remote-write)) |
| `otlp` | OTLP/HTTP: `POST /v1/metrics` (protobuf, optionally gzip; OTLP/JSON is not accepted). OTLP/gRPC: `MetricsService/Export` on the address `grpc_listen` names, for example `0.0.0.0:4317` |
| `file` | A CSV or JSON-lines file, read at startup |

```yaml
data_sources:
  - type: prometheus_remote_write
  - type: otlp
    grpc_listen: 0.0.0.0:4317
```

With `existing_database` and `ingest_through: asapdb`, `prometheus_remote_write`
must be the only source ([Two ways to run](two-ways-to-run.md#samples-go-through-asapdb)).

### VictoriaMetrics Remote Write

vmagent can send samples in VictoriaMetrics' own Remote Write protocol: the
message of Prometheus Remote Write 1.0, compressed with zstd. With the source
`victoriametrics_remote_write`, AsapDB accepts it on `/api/v1/import`. Start
vmagent with these two flags:

```text
-remoteWrite.url=http://localhost:8088/api/v1/import
-remoteWrite.forceVMProto=true
```

### OTLP labels

An OTLP data point becomes a sample of the series named by its metric
(`<name>_sum` and `<name>_count` for histograms and summaries), labeled as
Prometheus' OTLP receiver labels it by default:

- the point's attributes, their names escaped (`http.method` becomes
  `http_method`);
- `job` from the resource's `service.namespace` and `service.name`, and
  `instance` from `service.instance.id`;
- other resource attributes only when the source's
  `promote_resource_attributes` names them.

Scope attributes are not labels. Sums with DELTA temporality are rejected
and counted in `asap_otlp_rejected_points_total`. A point flagged "no
recorded value" becomes a Prometheus stale marker.

### Files

A `file` source is a CSV (a header row naming the columns) or a JSON-lines
file, read at startup while the server already answers queries:

```yaml
data_sources:
  - type: file
    path: data.csv
    metric: cpu_usage
    value_column: value
    label_columns: [host, region]
    timestamp_column: ts
    close_windows_at_end_of_file: true
```

Each row is one sample of `metric`. Timestamps come from `timestamp_column`
(CSV: integer milliseconds; JSON: an integer in `timestamp_unit`, or a
`YYYY-MM-DD HH:MM:SS` UTC time), or, for a CSV without one, from
`first_row_time_ms` plus `time_between_rows_ms` per row. A row that does not
parse stops the server. With `close_windows_at_end_of_file`, AsapDB does not wait for
late samples at the end of the file: once it has read the last row, it computes every window up to the
file's newest sample. This needs the file to be the only data source.

When the file holds your data from its very first sample on, set
`ingest.first_sample_timestamp_ms` to the time of that sample, so that queries
over the beginning of the file are answered too. This works at the first start only
([The first window](operate/configuration.md#the-first-window)). To load the file
again, use a new data directory (`storage.data_dir`).

## What happens to each sample

- Only metrics some query of the plan reads are stored; others are counted
  as unrouted.
- A sample more than `ingest.max_future_ms` (default 5 min) ahead of the wall
  clock is dropped.
- A sample at a time its series already has is dropped; the first value is
  kept, as Prometheus does.
- A window closes `ingest.allowed_lateness_ms` (default 15 s) after a later
  sample passes its end; when no sample arrives, it closes by wall-clock
  time after that plus 1 s. A sample for a closed window is late: within
  its views' retention it is merged into the stored window, beyond it it
  is dropped.
- The first window of each view may have started before the server did, so it is
  not computed, unless `ingest.first_sample_timestamp_ms` says when the first sample of
  the data was taken ([The first window](operate/configuration.md#the-first-window)).
  After a restart, or with an existing database, the plan does not answer a
  query that reads raw samples from before the server received all of them either.
- Stale markers are kept.

### Sign checks

A sample whose value breaks the sign its metric declares is refused, since
the plan's accuracy guarantees rely on it. A metric declares its sign in the workload's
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

`asapdb status` shows how many samples arrived, and what happened to them:

```sh
asapdb status
```

Many samples under `ignored: no planned query reads the metric` mean that the
metric is in no query of the workload. `/api/v1/status/asap` has the same counts
as JSON, and `/metrics` as `asap_samples_total{outcome=...}`
([Monitoring](operate/monitoring.md)).
