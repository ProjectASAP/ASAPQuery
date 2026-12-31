# Configuration file reference

Every key of `asapdb.yaml`, with its default.

`asapdb serve`, `check`, `plan` and `explain` read the file that `--config`
names. A key left out takes its default, and an unknown key is an error.
`--set` names a key by its path, such as `threads.ingest`, or a whole group,
and reads the value as YAML:

```sh
asapdb serve --plan plan.json --config asapdb.yaml \
  --set threads.ingest=8 \
  --set 'existing_database={type: prometheus, url: http://prometheus:9090, ingest_through: existing_database}'
```

[Configuration](../user-guide/operate/configuration.md) explains which
settings to change and when.

The tables are rendered from the settings' definition in the code. A test
fails when they differ, and
`UPDATE_CLI_REFERENCE=1 cargo test -p asap-data-plane-server --lib cli_reference`
rewrites them.

## Keys

<!-- generated:start asapdb.yaml -->

### Top level

| Key | Default | Description |
|---|---|---|
| `data_sources` | `[{"type":"prometheus_remote_write"}]` | Where data comes from, one entry per source, each with its `type`. The server accepts data from these sources only. |
| `query_fallback` |  | The database that answers the queries the plan does not answer. Without it, they are refused. |
| `shutdown_timeout_seconds` | `20` | On SIGTERM or SIGINT, how long the shutdown may take in all: the refreshed windows still queued are written and synced, then the servers finish the requests in flight. Past it the server exits anyway, with status 1 if windows were left unwritten. |

### `data_sources`, `type: prometheus_remote_write`

Prometheus Remote Write, on `POST /api/v1/write`.

### `data_sources`, `type: victoriametrics_remote_write`

VictoriaMetrics' Remote Write, on `POST /api/v1/import`.

### `data_sources`, `type: otlp`

OTLP metrics, on `POST /v1/metrics` and optionally over gRPC.

| Key | Default | Description |
|---|---|---|
| `grpc_listen` |  | Also accept OTLP over gRPC on this address (`0.0.0.0:4317` by convention). |
| `promote_resource_attributes` | `[]` | OTLP resource attributes, by their OTLP names, that are labels of every series of their resource, as Prometheus' `otlp.promote_resource_attributes`. With `--collector-views`, that file's list is used, and this one, if given, must name the same attributes. Without either, a resource gives only `job` (from `service.namespace` and `service.name`) and `instance` (from `service.instance.id`). |

### `data_sources`, `type: file`

A CSV or JSON-lines file, read once at startup after the plan is ready. The server answers queries meanwhile; a row that does not parse stops it.

| Key | Default | Description |
|---|---|---|
| `advance_watermark` | `false` | Once the file is read, raise the event-time barrier to its newest sample, so every window ending by then is refreshed at once. Only when the file is the only source: the barrier makes any other sample at or before it late. |
| `batch_size` | `1000` | Rows handed to the engine at once (0 is 1). |
| `format` | `csv` | `csv` (a header row naming the columns) or `json` (one JSON object per line). |
| `label_cols` | `[]` | The columns that are labels. |
| `metric` | required | Every sample's metric name. |
| `path` | required | The file. |
| `start_ts_ms` | `0` | CSV without a timestamp column: the first row's timestamp (ms). |
| `timestamp_col` |  | The column holding each row's timestamp: integer milliseconds (CSV), or an integer or `YYYY-MM-DD HH:MM:SS` UTC time in `timestamp_unit` (JSON, which requires it). A CSV row without one is at `start_ts_ms + row * ts_step_ms`. |
| `timestamp_unit` |  | JSON only: `seconds` (the default) or `millis`. |
| `ts_step_ms` |  | CSV without a timestamp column: milliseconds between rows. |
| `value_col` | required | The column holding each row's value. |

### `ingest`

Lateness, the first window, and back-pressure.

| Key | Default | Description |
|---|---|---|
| `allowed_lateness_ms` | `15000` | How long after the newest sample passes a window's end it is refreshed. While no sample arrives, event time is taken to advance with the wall clock: a window closes once no sample has come for its end less the newest sample time, plus this, plus 1 s. |
| `max_future_ms` | `300000` | Samples further ahead of the wall clock than this are dropped. |
| `max_precompute_backlog` | `256` | Windows closed and not yet refreshed beyond which ingestion waits (and writes then get 503). |
| `max_queued_samples` | `2000000` | Samples queued for one ingest thread beyond which writes get 503. |
| `stream_start_ms` |  | Where the producers' stream starts (ms since the epoch): every raw sample at or after it is written to the server, so a first window that starts at or after it is complete and is refreshed. By default the first window each refresh group sees is skipped. With view persistence, any start on a data directory that ever held view data is a restart, whatever the plan or stream start: its first window is skipped (the samples before the restart are gone), so start a new stream on an empty directory. With `storage.persist_views: false` a restart cannot be detected: remove this key when restarting a stream that has already begun. |

### `limits`

Resource limits.

| Key | Default | Description |
|---|---|---|
| `run_memory_bytes` | `4294967296` | The most bytes one ingestion or query run may hold. |

### `listen`

The addresses the server listens on.

| Key | Default | Description |
|---|---|---|
| `http` | `0.0.0.0:8088` | Address of every HTTP route: ingestion, the query APIs, status and `/metrics`. `--listen` sets it. |

### `log`

The server's log.

| Key | Default | Description |
|---|---|---|
| `level` | `info` | The least severe messages logged: `error`, `warn`, `info`, `debug` or `trace`. The `RUST_LOG` environment variable overrides it. |

### `planning`

What the planner plans for, for `asapdb plan` and for a server given a workload.

| Key | Default | Description |
|---|---|---|
| `cost_inputs` |  | The cost inputs (a JSON file): the cost model, the resource speed and the measured operation costs. A field left out takes the planner's default. |
| `deployment_capabilities` |  | The deployment capabilities (a JSON file). A field the file leaves out keeps what this server executes and keeps, as does no file. |
| `ignore_accuracy_guarantees` | `false` | Accept every query output regardless of its accuracy guarantee: plans are compared on cost alone. |
| `measured_operation_costs` |  | The measured cost of each operation (a JSON file), in place of the cost inputs' table. Without either, every operation is costed from the planner's formulas. |
| `sql_tables` |  | The tables a SQL workload reads (a JSON file): a list of `{"name", "time_column", "label_columns"}`, each a stored metric's samples. |

### `precompute`

How the views of a window are built.

| Key | Default | Description |
|---|---|---|
| `memory_budget_bytes` |  | `push` only: bytes of open-window state all ingest threads may hold together. Default: no limit. |
| `mode` | `push` | `push`: each ingest thread folds its samples into the open windows as they arrive; views that cannot be built that way, such as wider levels of a window chain, are built when their window closes. `window`: every view is built when its window closes, from the buffered raw samples. |
| `push_batch_max_ms` | `1000` | `push` only: an ingest thread also folds its pending samples once the oldest of them is this old. |
| `push_batch_samples` | `32768` | `push` only: an ingest thread folds its pending samples once this many are pending (0: fold every request's samples at once). |

### `query`

The results kept between queries.

| Key | Default | Description |
|---|---|---|
| `query_time_results_max_bytes` | `1073741824` | The most bytes of query-time results kept. |
| `query_time_results_retention_ms` | `60000` | How long a query-time result is kept behind the watermark. |
| `result_cache` | `true` | Keep final query answers, so a repeated request computes only the steps not answered before. |
| `result_cache_bytes` | `268435456` | The most bytes of final query answers kept. |
| `shared_results` | `true` | Compute a result several queries read at one evaluation time once; `false` computes it in every query's run (for comparison). |

### `query_fallback`, `type: prometheus`

A Prometheus server, for PromQL queries.

| Key | Default | Description |
|---|---|---|
| `timeout_seconds` | `120` | Seconds a forwarded query may take before it fails with 502. |
| `url` | required | The server's base URL. |

### `query_fallback`, `type: victoriametrics`

A VictoriaMetrics server, for PromQL queries.

| Key | Default | Description |
|---|---|---|
| `timeout_seconds` | `120` | Seconds a forwarded query may take before it fails with 502. |
| `url` | required | The server's base URL. |

### `query_fallback`, `type: clickhouse`

A ClickHouse server, for SQL queries.

| Key | Default | Description |
|---|---|---|
| `database` | `default` | The database forwarded queries run in. |
| `timeout_seconds` | `120` | Seconds a forwarded query may take before it fails with 502. |
| `url` | required | The base URL of the server's HTTP interface. |

### `storage`

The data directory and the views in it.

| Key | Default | Description |
|---|---|---|
| `data_dir` |  | The directory the server keeps its files in: the views in `views/`, and the plan it made from a workload. `--data-dir` sets it. Default: `asapdb-data` in the working directory. |
| `label_pushdown` | `true` | Read only the series a query's label predicates select from the raw samples; `false` reads every series in the time range (for comparison; the answers are the same). |
| `max_persist_backlog_bytes` | `268435456` | Bytes of refreshed windows queued for the persist threads beyond which further windows are counted; refreshes never wait for the disk. |
| `persist_views` | `true` | Write the views to `data_dir` and read them back at startup; `false` keeps them in memory only. |
| `view_cache_idle_ms` |  | A decoded window not read for this long leaves memory (0: never). Default: 60 s, or for a view twice the newest interval between evaluations of the slowest query reading it, when that is longer and at most 30 min. |
| `view_cache_max_bytes` |  | Bytes of decoded view windows kept in memory; the other windows are read from the view files. 0: every read is served from the files. Default: from the cgroup's `memory.max`, or no limit. Needs `persist_views`. |
| `view_read` | `mmap` | How cold view windows are read: `mmap` (sealed segments mapped) or `pread`. |
| `view_retention_margin_ms` | `60000` | How much longer than the plan's retention views and raw samples are kept, so a query this far behind the newest refreshed window is still answered. |
| `view_segment_ms` | `900000` | Milliseconds of windows per view file segment; segments past every view's retention are deleted. |
| `view_sync_interval_ms` | `5000` | How often the view files are synced to disk: a refreshed window is durable within this long (0: after every window). |

### `threads`

The thread pools; a pool left out is sized from the cores.

| Key | Default | Description |
|---|---|---|
| `ingest` |  | Ingest threads: each routes and appends the samples of the series hashed to it. Default: a quarter of the cores, at least 1. |
| `persist` |  | Threads that write the view files. Default: a quarter of the cores, from 1 to 4. |
| `precompute` |  | Threads computing closed windows at once. 1 computes one window at a time. Default: a quarter of the cores, from 1 to 4. |
| `query` |  | Query threads, the most queries run at once. Queries may hold up to this many times `limits.run_memory_bytes`. Default: one per core. |

<!-- generated:end -->
