# CLI Reference

Every command and flag of `asapdb`.

| Command | Purpose |
|---|---|
| [`asapdb serve`](#asapdb-serve) | Run a server |
| [`asapdb check`](#asapdb-check) | Validate a configuration |
| [`asapdb plan`](#asapdb-plan) | Plan a workload |
| [`asapdb explain`](#asapdb-explain) | Show how a plan runs |
| [`asapdb status`](#asapdb-status) | Report a server's state |
| [`asapdb query`](#asapdb-query) | Send one query |

Every input has a named flag; no command takes a positional argument. A
command exits with code 0 when it succeeds, 1 when it fails and 2 on a
usage error; `status` has [more codes](#asapdb-status).

The planner has its own developer command line,
[`asap_planner`](#asap_planner), for inspecting plans and planning many
workloads in a batch.

The option tables between the `generated` markers are rendered from the
executable's clap definition, so they say what `--help` says; a test fails
when they differ, and
`UPDATE_CLI_REFERENCE=1 cargo test -p asapdb --bins cli_reference` rewrites
them.

## `asapdb serve`

```text
asapdb serve --plan <PLAN> [OPTIONS]
```

Runs a server for a plan: it ingests samples, keeps the plan's views, and
answers queries. The routes are listed in
[API reference](../api-reference/index.md).

```sh
asapdb serve --plan plan.json
```

<!-- generated:start asapdb serve -->
### Plan and workload

| Flag | Default | Description |
|---|---|---|
| `--plan <PLAN>` | required | The plan file `asapdb plan --out` wrote |
| `--collector-views <COLLECTOR_VIEWS>` |  | The collector-views file `asapdb plan --collector-views` wrote for the plan: its views are built by the collector, whose states arrive on `/v1/metrics`, not by this data plane. Refused when it is of another plan. Saved in `--view-dir`: after a restart with another plan, a state that a collector which has not reloaded sends under the previous plan's view key marks the windows it was for incomplete |

### Query forwarding

| Flag | Default | Description |
|---|---|---|
| `--prometheus-url <PROMETHEUS_URL>` | `http://localhost:9090` | Prometheus base URL that answers forwarded queries |
| `--forward-timeout-seconds <FORWARD_TIMEOUT_SECONDS>` | `120` | Seconds a forwarded query may take before it fails with 502 |
| `--no-forward` | off | Never forward a query to Prometheus: refuse a plan with a query the data plane cannot run, and answer any query the plan does not answer with an error giving the reason |
| `--raw-store-url <RAW_STORE_URL>` |  | Forward mode (off by default): deliver every accepted Remote Write request to this raw store (a VictoriaMetrics single-node base URL), which also answers every query the plan does not answer and every other API path, in place of `--prometheus-url`. Cannot be used with `--no-forward` |
| `--clickhouse-url <CLICKHOUSE_URL>` |  | A ClickHouse server's HTTP interface base URL: ClickHouse's query route, `/clickhouse/query`, forwards every query the plan does not answer to it; without it they are refused. Cannot be used with `--no-forward` |
| `--clickhouse-database <CLICKHOUSE_DATABASE>` | `default` | The database forwarded ClickHouse queries run in |
| `--raw-forward-queue-bytes <RAW_FORWARD_QUEUE_BYTES>` | `268435456` | Forward mode: bytes of Remote Write bodies queued or in flight to the raw store beyond which writes are refused with 503 |
| `--raw-forward-concurrency <RAW_FORWARD_CONCURRENCY>` | `4` | Forward mode: Remote Write requests delivered to the raw store at once |

### Listening and protocols

| Flag | Default | Description |
|---|---|---|
| `--listen <LISTEN>` | `0.0.0.0:8088` | Address of every HTTP route: Remote Write, VictoriaMetrics import, OTLP over HTTP, the query APIs, status and `/metrics` |
| `--otlp-grpc-listen <OTLP_GRPC_LISTEN>` |  | Also serve OTLP over gRPC on this address (`0.0.0.0:4317` by convention), ingested as `/v1/metrics` ingests OTLP over HTTP. Off by default. Not with `--raw-store-url`: forward mode ingests no OTLP |
| `--otlp-promote-resource-attributes <OTLP_PROMOTE_RESOURCE_ATTRIBUTES>` |  | OTLP resource attributes, by their OTLP names, that are labels of every series of their resource (comma-separated), as Prometheus' `otlp.promote_resource_attributes`. With `--collector-views`, the file's `promote_resource_attributes` is used and this flag, if given, must name the same attributes. Without either, a resource gives only `job` (from `service.namespace` and `service.name`) and `instance` (from `service.instance.id`) |

### File ingest at startup

| Flag | Default | Description |
|---|---|---|
| `--ingest-file <INGEST_FILE>` |  | The file to ingest at startup. Not with `--raw-store-url`: forward mode delivers only Remote Write bodies to the raw store |
| `--ingest-file-advance-watermark` | off | Once the file is ingested, raise the event-time barrier to its newest sample, so every window ending by then is refreshed at once. Only when the file is the only producer: the barrier makes any Remote Write or OTLP sample at or before it late |
| `--ingest-format <csv\|json>` | `csv` | `csv` (a header row naming the columns) or `json` (one JSON object per line) |
| `--ingest-metric-name <INGEST_METRIC_NAME>` |  | Every sample's metric name |
| `--ingest-value-col <INGEST_VALUE_COL>` |  | The column holding each row's value |
| `--ingest-label-cols <INGEST_LABEL_COLS>` |  | The columns that are labels (comma-separated) |
| `--ingest-timestamp-col <INGEST_TIMESTAMP_COL>` |  | The column holding each row's timestamp: integer milliseconds (CSV), or an integer or `YYYY-MM-DD HH:MM:SS` UTC time in `--ingest-timestamp-unit` (JSON; required). A CSV without one gets `--ingest-start-ts-ms + row * --ingest-ts-step-ms` |
| `--ingest-timestamp-unit <INGEST_TIMESTAMP_UNIT>` |  | JSON only: `seconds` (the default) or `millis` |
| `--ingest-start-ts-ms <INGEST_START_TS_MS>` | `0` | CSV without a timestamp column: the first row's timestamp (ms) |
| `--ingest-ts-step-ms <INGEST_TS_STEP_MS>` |  | CSV without a timestamp column: milliseconds between rows |
| `--ingest-batch-size <INGEST_BATCH_SIZE>` | `1000` | Rows handed to the engine at once (0 is 1) |

### Lateness, watermark and back-pressure

| Flag | Default | Description |
|---|---|---|
| `--allowed-lateness-ms <ALLOWED_LATENESS_MS>` | `15000` | How long after the newest sample passes a window's end it is refreshed. While no sample arrives, event time is taken to advance with the wall clock: a window closes once no sample has come for its end less the newest sample time, plus this, plus 1 s |
| `--max-future-ms <MAX_FUTURE_MS>` | `300000` | Samples further ahead of the wall clock than this are dropped |
| `--stream-start-ms <STREAM_START_MS>` |  | Where the producers' stream starts (ms since the epoch): every raw sample at or after it is written to the data plane, so a first window that starts at or after it is complete and is refreshed. By default the first window each refresh group sees is skipped. With view persistence, any start on a view directory that ever held view data is a restart, whatever the plan or stream start: its first window is skipped (the samples before the restart are gone), so start a new stream on an empty directory. With `--no-view-persistence` a restart cannot be detected: drop this flag when restarting a stream that has already begun |
| `--max-queued-samples <MAX_QUEUED_SAMPLES>` | `2000000` | Samples queued for one ingest shard beyond which Remote Write gets 503 |
| `--max-precompute-backlog <MAX_PRECOMPUTE_BACKLOG>` | `256` | Refresh windows closed and not yet refreshed beyond which ingestion waits (and Remote Write then gets 503) |

### Storage and persistence

| Flag | Default | Description |
|---|---|---|
| `--view-retention-margin-ms <VIEW_RETENTION_MARGIN_MS>` | `60000` | How much longer than the plan's retention views and raw samples are kept, so a query this far behind the newest refreshed window is still answered |
| `--persist-threads <PERSIST_THREADS>` |  | Threads that write the view files (each the files of every n-th refresh group). Default: a quarter of the cores, from 1 to 4 |
| `--max-persist-backlog-bytes <MAX_PERSIST_BACKLOG_BYTES>` | `268435456` | Bytes of refreshed windows queued for the persist threads beyond which further windows are counted; refreshes never wait for the disk |
| `--run-memory-limit-bytes <RUN_MEMORY_LIMIT_BYTES>` | `4294967296` | The most bytes one ingestion or query run may hold |
| `--no-label-pushdown` | off | Read every series of a raw read's time range, in query and ingestion runs, whatever the Scan's label predicates select (for comparison; the answers are the same) |
| `--query-time-results-retention-ms <QUERY_TIME_RESULTS_RETENTION_MS>` | `60000` | How long a query-time result is kept behind the watermark |
| `--query-time-results-max-bytes <QUERY_TIME_RESULTS_MAX_BYTES>` | `1073741824` | The most bytes of query-time results kept |
| `--no-result-cache` | off | Do not keep final query answers: every request computes every step |
| `--result-cache-bytes <RESULT_CACHE_BYTES>` | `268435456` | The most bytes of final query answers the result cache keeps |
| `--view-dir <VIEW_DIR>` | `asap-views` | Where the materialized views are persisted (time segments per refresh group and retention) and read back from: at startup, and for windows evicted from memory |
| `--no-view-persistence` | off | Keep the materialized views in memory only |
| `--view-sync-interval-ms <VIEW_SYNC_INTERVAL_MS>` | `5000` | How often the view files are synced to disk: a refreshed window is durable within this long (0: after every window). The default is VictoriaMetrics' default -inmemoryDataFlushInterval |
| `--view-cache-max-bytes <VIEW_CACHE_MAX_BYTES>` |  | Bytes of decoded view windows kept in memory; the other windows are read from the view files (mapped segments, states read in place). 0: every read is served from the files. Default: from the cgroup's memory.max, or no limit. Needs view persistence |
| `--view-cache-idle-ms <VIEW_CACHE_IDLE_MS>` |  | A decoded window not read for this long leaves memory (0: never). Default: 60 s, or for a view twice the newest interval between evaluations of the slowest query reading it, when that is longer and at most 30 min |
| `--view-segment-ms <VIEW_SEGMENT_MS>` | `900000` | Milliseconds of windows per view file segment; segments past every view's retention are deleted |
| `--view-read <mmap\|pread>` | `mmap` | How cold view windows are read: `mmap` (sealed segments mapped) or `pread`. Values: `mmap`: Sealed segments mapped, each fragment decompressed from the mapping; the active segment read with `pread`; `pread`: Every fragment read with `pread` into a buffer. |

### Threads and parallelism

| Flag | Default | Description |
|---|---|---|
| `--ingest-threads <INGEST_THREADS>` |  | Ingest shard threads: each routes and appends the samples of the series hashed to it. Default: a quarter of the cores, at least 1 |
| `--precompute-mode <window\|push>` | `push` | How the views of a closed window are built: `push` (each ingest shard folds its samples into the open windows' pipelines as they arrive; groups that cannot be built that way, such as wider levels of a window chain, are built when their window closes) or `window` (one ingestion run per closed window over buffered raw samples). Values: `window`: Every task is built when its window closes, from the raw samples the shards buffered for it (`--precompute-mode=window`); `push`: A task the parallelism plan allows is built as samples arrive: each ingest shard folds its samples into its own copy of the window's run; at close the copies are joined and committed. The other tasks are built when their window closes. |
| `--precompute-memory-budget-bytes <PRECOMPUTE_MEMORY_BUDGET_BYTES>` |  | With `--precompute-mode push`: bytes of open-window state all shards may hold together |
| `--push-batch-samples <PUSH_BATCH_SAMPLES>` | `32768` | With `--precompute-mode push`: a shard folds its pending samples once this many are pending (0: fold every request's samples at once) |
| `--push-batch-max-ms <PUSH_BATCH_MAX_MS>` | `1000` | With `--precompute-mode push`: a shard also folds its pending samples once the oldest of them is this old |
| `--precompute-threads <PRECOMPUTE_THREADS>` |  | Threads computing closed refresh windows at once: windows of different refresh groups, and of one group, run in parallel and are stored in window order. 1 computes one window at a time. Default: a quarter of the cores, from 1 to 4 |
| `--query-threads <QUERY_THREADS>` |  | Query worker threads, the most queries run at once (default: one per core). Queries may hold up to this many times the run memory limit |
| `--no-shared-results` | off | Compute a query-time OneEvaluation node in every query's run instead of once per evaluation time (for comparison) |

### Shutdown

| Flag | Default | Description |
|---|---|---|
| `--shutdown-timeout-seconds <SHUTDOWN_TIMEOUT_SECONDS>` | `20` | On SIGTERM or SIGINT, how long the shutdown may take in all: the refreshed windows still queued are written and synced, then the servers finish the requests in flight. Past it the data plane exits anyway, with status 1 if windows were left unwritten |

<!-- generated:end -->

## `asapdb check`

```text
asapdb check --plan <PLAN> [OPTIONS]
```

Checks, without starting a server, whether `asapdb serve` starts with the
same flags. It exits with code 0 when it finds no error; otherwise it
prints the error and exits with code 1.

```sh
asapdb check --plan plan.json
```

<!-- generated:start asapdb check -->
### Plan and workload

| Flag | Default | Description |
|---|---|---|
| `--plan <PLAN>` | required | The plan file `asapdb plan --out` wrote |
| `--collector-views <COLLECTOR_VIEWS>` |  | The collector-views file `asapdb plan --collector-views` wrote for the plan: its views are built by the collector, whose states arrive on `/v1/metrics`, not by this data plane. Refused when it is of another plan. Saved in `--view-dir`: after a restart with another plan, a state that a collector which has not reloaded sends under the previous plan's view key marks the windows it was for incomplete |

### Query forwarding

| Flag | Default | Description |
|---|---|---|
| `--prometheus-url <PROMETHEUS_URL>` | `http://localhost:9090` | Prometheus base URL that answers forwarded queries |
| `--forward-timeout-seconds <FORWARD_TIMEOUT_SECONDS>` | `120` | Seconds a forwarded query may take before it fails with 502 |
| `--no-forward` | off | Never forward a query to Prometheus: refuse a plan with a query the data plane cannot run, and answer any query the plan does not answer with an error giving the reason |
| `--raw-store-url <RAW_STORE_URL>` |  | Forward mode (off by default): deliver every accepted Remote Write request to this raw store (a VictoriaMetrics single-node base URL), which also answers every query the plan does not answer and every other API path, in place of `--prometheus-url`. Cannot be used with `--no-forward` |
| `--clickhouse-url <CLICKHOUSE_URL>` |  | A ClickHouse server's HTTP interface base URL: ClickHouse's query route, `/clickhouse/query`, forwards every query the plan does not answer to it; without it they are refused. Cannot be used with `--no-forward` |
| `--clickhouse-database <CLICKHOUSE_DATABASE>` | `default` | The database forwarded ClickHouse queries run in |
| `--raw-forward-queue-bytes <RAW_FORWARD_QUEUE_BYTES>` | `268435456` | Forward mode: bytes of Remote Write bodies queued or in flight to the raw store beyond which writes are refused with 503 |
| `--raw-forward-concurrency <RAW_FORWARD_CONCURRENCY>` | `4` | Forward mode: Remote Write requests delivered to the raw store at once |

### Listening and protocols

| Flag | Default | Description |
|---|---|---|
| `--listen <LISTEN>` | `0.0.0.0:8088` | Address of every HTTP route: Remote Write, VictoriaMetrics import, OTLP over HTTP, the query APIs, status and `/metrics` |
| `--otlp-grpc-listen <OTLP_GRPC_LISTEN>` |  | Also serve OTLP over gRPC on this address (`0.0.0.0:4317` by convention), ingested as `/v1/metrics` ingests OTLP over HTTP. Off by default. Not with `--raw-store-url`: forward mode ingests no OTLP |
| `--otlp-promote-resource-attributes <OTLP_PROMOTE_RESOURCE_ATTRIBUTES>` |  | OTLP resource attributes, by their OTLP names, that are labels of every series of their resource (comma-separated), as Prometheus' `otlp.promote_resource_attributes`. With `--collector-views`, the file's `promote_resource_attributes` is used and this flag, if given, must name the same attributes. Without either, a resource gives only `job` (from `service.namespace` and `service.name`) and `instance` (from `service.instance.id`) |

### File ingest at startup

| Flag | Default | Description |
|---|---|---|
| `--ingest-file <INGEST_FILE>` |  | The file to ingest at startup. Not with `--raw-store-url`: forward mode delivers only Remote Write bodies to the raw store |
| `--ingest-file-advance-watermark` | off | Once the file is ingested, raise the event-time barrier to its newest sample, so every window ending by then is refreshed at once. Only when the file is the only producer: the barrier makes any Remote Write or OTLP sample at or before it late |
| `--ingest-format <csv\|json>` | `csv` | `csv` (a header row naming the columns) or `json` (one JSON object per line) |
| `--ingest-metric-name <INGEST_METRIC_NAME>` |  | Every sample's metric name |
| `--ingest-value-col <INGEST_VALUE_COL>` |  | The column holding each row's value |
| `--ingest-label-cols <INGEST_LABEL_COLS>` |  | The columns that are labels (comma-separated) |
| `--ingest-timestamp-col <INGEST_TIMESTAMP_COL>` |  | The column holding each row's timestamp: integer milliseconds (CSV), or an integer or `YYYY-MM-DD HH:MM:SS` UTC time in `--ingest-timestamp-unit` (JSON; required). A CSV without one gets `--ingest-start-ts-ms + row * --ingest-ts-step-ms` |
| `--ingest-timestamp-unit <INGEST_TIMESTAMP_UNIT>` |  | JSON only: `seconds` (the default) or `millis` |
| `--ingest-start-ts-ms <INGEST_START_TS_MS>` | `0` | CSV without a timestamp column: the first row's timestamp (ms) |
| `--ingest-ts-step-ms <INGEST_TS_STEP_MS>` |  | CSV without a timestamp column: milliseconds between rows |
| `--ingest-batch-size <INGEST_BATCH_SIZE>` | `1000` | Rows handed to the engine at once (0 is 1) |

### Lateness, watermark and back-pressure

| Flag | Default | Description |
|---|---|---|
| `--allowed-lateness-ms <ALLOWED_LATENESS_MS>` | `15000` | How long after the newest sample passes a window's end it is refreshed. While no sample arrives, event time is taken to advance with the wall clock: a window closes once no sample has come for its end less the newest sample time, plus this, plus 1 s |
| `--max-future-ms <MAX_FUTURE_MS>` | `300000` | Samples further ahead of the wall clock than this are dropped |
| `--stream-start-ms <STREAM_START_MS>` |  | Where the producers' stream starts (ms since the epoch): every raw sample at or after it is written to the data plane, so a first window that starts at or after it is complete and is refreshed. By default the first window each refresh group sees is skipped. With view persistence, any start on a view directory that ever held view data is a restart, whatever the plan or stream start: its first window is skipped (the samples before the restart are gone), so start a new stream on an empty directory. With `--no-view-persistence` a restart cannot be detected: drop this flag when restarting a stream that has already begun |
| `--max-queued-samples <MAX_QUEUED_SAMPLES>` | `2000000` | Samples queued for one ingest shard beyond which Remote Write gets 503 |
| `--max-precompute-backlog <MAX_PRECOMPUTE_BACKLOG>` | `256` | Refresh windows closed and not yet refreshed beyond which ingestion waits (and Remote Write then gets 503) |

### Storage and persistence

| Flag | Default | Description |
|---|---|---|
| `--view-retention-margin-ms <VIEW_RETENTION_MARGIN_MS>` | `60000` | How much longer than the plan's retention views and raw samples are kept, so a query this far behind the newest refreshed window is still answered |
| `--persist-threads <PERSIST_THREADS>` |  | Threads that write the view files (each the files of every n-th refresh group). Default: a quarter of the cores, from 1 to 4 |
| `--max-persist-backlog-bytes <MAX_PERSIST_BACKLOG_BYTES>` | `268435456` | Bytes of refreshed windows queued for the persist threads beyond which further windows are counted; refreshes never wait for the disk |
| `--run-memory-limit-bytes <RUN_MEMORY_LIMIT_BYTES>` | `4294967296` | The most bytes one ingestion or query run may hold |
| `--no-label-pushdown` | off | Read every series of a raw read's time range, in query and ingestion runs, whatever the Scan's label predicates select (for comparison; the answers are the same) |
| `--query-time-results-retention-ms <QUERY_TIME_RESULTS_RETENTION_MS>` | `60000` | How long a query-time result is kept behind the watermark |
| `--query-time-results-max-bytes <QUERY_TIME_RESULTS_MAX_BYTES>` | `1073741824` | The most bytes of query-time results kept |
| `--no-result-cache` | off | Do not keep final query answers: every request computes every step |
| `--result-cache-bytes <RESULT_CACHE_BYTES>` | `268435456` | The most bytes of final query answers the result cache keeps |
| `--view-dir <VIEW_DIR>` | `asap-views` | Where the materialized views are persisted (time segments per refresh group and retention) and read back from: at startup, and for windows evicted from memory |
| `--no-view-persistence` | off | Keep the materialized views in memory only |
| `--view-sync-interval-ms <VIEW_SYNC_INTERVAL_MS>` | `5000` | How often the view files are synced to disk: a refreshed window is durable within this long (0: after every window). The default is VictoriaMetrics' default -inmemoryDataFlushInterval |
| `--view-cache-max-bytes <VIEW_CACHE_MAX_BYTES>` |  | Bytes of decoded view windows kept in memory; the other windows are read from the view files (mapped segments, states read in place). 0: every read is served from the files. Default: from the cgroup's memory.max, or no limit. Needs view persistence |
| `--view-cache-idle-ms <VIEW_CACHE_IDLE_MS>` |  | A decoded window not read for this long leaves memory (0: never). Default: 60 s, or for a view twice the newest interval between evaluations of the slowest query reading it, when that is longer and at most 30 min |
| `--view-segment-ms <VIEW_SEGMENT_MS>` | `900000` | Milliseconds of windows per view file segment; segments past every view's retention are deleted |
| `--view-read <mmap\|pread>` | `mmap` | How cold view windows are read: `mmap` (sealed segments mapped) or `pread`. Values: `mmap`: Sealed segments mapped, each fragment decompressed from the mapping; the active segment read with `pread`; `pread`: Every fragment read with `pread` into a buffer. |

### Threads and parallelism

| Flag | Default | Description |
|---|---|---|
| `--ingest-threads <INGEST_THREADS>` |  | Ingest shard threads: each routes and appends the samples of the series hashed to it. Default: a quarter of the cores, at least 1 |
| `--precompute-mode <window\|push>` | `push` | How the views of a closed window are built: `push` (each ingest shard folds its samples into the open windows' pipelines as they arrive; groups that cannot be built that way, such as wider levels of a window chain, are built when their window closes) or `window` (one ingestion run per closed window over buffered raw samples). Values: `window`: Every task is built when its window closes, from the raw samples the shards buffered for it (`--precompute-mode=window`); `push`: A task the parallelism plan allows is built as samples arrive: each ingest shard folds its samples into its own copy of the window's run; at close the copies are joined and committed. The other tasks are built when their window closes. |
| `--precompute-memory-budget-bytes <PRECOMPUTE_MEMORY_BUDGET_BYTES>` |  | With `--precompute-mode push`: bytes of open-window state all shards may hold together |
| `--push-batch-samples <PUSH_BATCH_SAMPLES>` | `32768` | With `--precompute-mode push`: a shard folds its pending samples once this many are pending (0: fold every request's samples at once) |
| `--push-batch-max-ms <PUSH_BATCH_MAX_MS>` | `1000` | With `--precompute-mode push`: a shard also folds its pending samples once the oldest of them is this old |
| `--precompute-threads <PRECOMPUTE_THREADS>` |  | Threads computing closed refresh windows at once: windows of different refresh groups, and of one group, run in parallel and are stored in window order. 1 computes one window at a time. Default: a quarter of the cores, from 1 to 4 |
| `--query-threads <QUERY_THREADS>` |  | Query worker threads, the most queries run at once (default: one per core). Queries may hold up to this many times the run memory limit |
| `--no-shared-results` | off | Compute a query-time OneEvaluation node in every query's run instead of once per evaluation time (for comparison) |

### Shutdown

| Flag | Default | Description |
|---|---|---|
| `--shutdown-timeout-seconds <SHUTDOWN_TIMEOUT_SECONDS>` | `20` | On SIGTERM or SIGINT, how long the shutdown may take in all: the refreshed windows still queued are written and synced, then the servers finish the requests in flight. Past it the data plane exits anyway, with status 1 if windows were left unwritten |

<!-- generated:end -->

## `asapdb plan`

```text
asapdb plan --workload <WORKLOAD> [-o <PLAN>] [OPTIONS]
asapdb plan --from-plan <PLAN> --collector-capabilities <CAPS> --collector-views <OUT>
```

Plans a [workload](../api-reference/formats/workload-file.md) and prints a
summary: the views the server would keep, how it would answer each query,
the predicted cost, and the facts about the data the planner had to
assume. `-o` also writes the [plan](../api-reference/formats/plan-file.md),
which `asapdb serve --plan` runs. It fails when no plan meets the
workload's requirements.

With `--collector-capabilities`, it also writes the part of the plan that a
collector runs, for `asapdb serve --collector-views` and for the collector.
`--from-plan` does only that, for a plan saved earlier.

```sh
# Print the summary only.
asapdb plan --workload docs/examples/planner-layering-example1.json

# Also save the plan and the cost report.
asapdb plan --workload docs/examples/planner-layering-example1.json \
  -o plan.json --report report.json

# Write the collector views of a plan saved earlier.
asapdb plan --from-plan plan.json \
  --collector-capabilities caps.json --collector-views views.json
```

<!-- generated:start asapdb plan -->
### Inputs

| Flag | Default | Description |
|---|---|---|
| `--workload <WORKLOAD>` |  | Planner `PlanningWorkload` (JSON) |
| `--from-plan <FROM_PLAN>` |  | A plan this command wrote before, in place of planning `--workload`: only its collector views are written |
| `--sql-tables <SQL_TABLES>` |  | The tables a SQL workload reads (JSON): a list of `{"name", "time_column", "label_columns"}`, each a stored metric's samples |

### Collector

| Flag | Default | Description |
|---|---|---|
| `--collector-capabilities <COLLECTOR_CAPABILITIES>` |  | What the collector runs (`asap-collector --print-capabilities`): the views it can build in place of the data plane |
| `--collector-views <COLLECTOR_VIEWS>` |  | Where to write the collector-views file the collector and the data plane (`--collector-views`) load |
| `--otlp-promote-resource-attributes <OTLP_PROMOTE_RESOURCE_ATTRIBUTES>` |  | OTLP resource attributes, by their OTLP names, that are labels of every series of their resource (comma-separated), as Prometheus' `otlp.promote_resource_attributes`: written to the collector-views file, which the collector and the data plane's OTLP path both read. Without it, a resource gives only `job` (from `service.namespace` and `service.name`) and `instance` (from `service.instance.id`) |

### Planning

| Flag | Default | Description |
|---|---|---|
| `--deployment-capabilities <DEPLOYMENT_CAPABILITIES>` |  | Planner `DeploymentCapabilities` (JSON); defaults to what this backend's data plane executes and keeps |
| `--cost-inputs <COST_INPUTS>` |  | Planner `CostInputs` (JSON): Stage 3's cost model, resource speed and measured operation costs; an omitted field takes the Planner's default |
| `--measured-operation-costs <MEASURED_OPERATION_COSTS>` |  | Planner `MeasuredOperationCosts` (JSON) that Stage 3 costs operators from, in place of the cost inputs' table; by default every node is costed from the Planner's formulas |
| `--ignore-accuracy-guarantees` | off | Accept every query output regardless of its accuracy guarantee: candidates are compared on cost alone; executability checks still apply |

### Outputs

| Flag | Default | Description |
|---|---|---|
| `--out <OUT>` |  | Where to write the plan, which `asapdb serve --plan` runs |
| `--report <REPORT>` |  | Where to write Stage 3's report of the selected plan: its cost and predicted resource usage, per node and per query |

<!-- generated:end -->

## `asapdb explain`

```text
asapdb explain --plan <PLAN> [OPTIONS]
```

Shows which threads run each part of a saved plan, and when: each task
(node parallelism), its data parallelism, merge points and build timing.
The formats are text, a text timeline, JSON (`asapdb-parallelism/v1`) and
one HTML page that opens offline. The page opens on a Timeline tab: the
tasks on the threads that run them over a few windows of schematic time,
with each copy's slice, the waits between threads and the views each query
reads (`--format timeline-text` prints the same as text); its Tasks tab
shows each task as a box of nodes.

```sh
asapdb explain --plan plan.json
asapdb explain --plan plan.json --cores 16 --format json
asapdb explain --plan plan.json --format html -o plan.html
```

<!-- generated:start asapdb explain -->
### Input

| Flag | Default | Description |
|---|---|---|
| `--plan <PLAN>` | required | The plan file (`asapdb plan --out`) |

### Threads

| Flag | Default | Description |
|---|---|---|
| `--cores <CORES>` |  | The cores the server's default thread counts are taken from (default: this host's) |
| `--shards <SHARDS>` |  | Ingest shards (the server's `--ingest-threads`; default a quarter of the cores, at least 1) |
| `--close-time-workers <CLOSE_TIME_WORKERS>` |  | Close-time workers (the server's `--precompute-threads`; default a quarter of the cores, 1 to 4) |
| `--query-workers <QUERY_WORKERS>` |  | Query workers (the server's `--query-threads`; default one per core) |
| `--build-as-samples-arrive <true\|false>` | `true` | Whether a task may be built as samples arrive (the server's `--precompute-mode push`, its default); `false` builds every task when its window closes |
| `--no-shared-results` | off | Compute a query-time OneEvaluation node in every query's run (the server's `--no-shared-results`) |

### Output

| Flag | Default | Description |
|---|---|---|
| `--format <text\|timeline-text\|json\|html>` | `text` | Output format. Values: `text`: Plain text; `timeline-text`: The timeline as text: the tasks on the threads that run them, over a few windows of schematic time; `json`: JSON (`asapdb-parallelism/v1`); `html`: One HTML page that opens offline. |
| `--out <OUT>` |  | Where to write the output (default: standard output) |

<!-- generated:end -->

## `asapdb status`

```text
asapdb status [--server <URL>]
```

Reports a server's state on its first line, with an exit code per state:

| State | Exit code | Meaning |
|---|---|---|
| `running` | 0 | Accepts data and queries |
| `planning` | 5 | Answers HTTP, plan not ready |
| `not ready` | 3 | Answers HTTP, engine stopped |
| `unreachable` | 4 | No HTTP answer |

Any other failure, such as an answer from a server that is not AsapDB,
exits with code 1. For a server that has its plan, it also prints the
plan's id and queries, the watermark, the windows closed and not yet
refreshed, the samples by what ingestion did with them
(`asap_samples_total`) and the raw data held.

```sh
asapdb status
asapdb status --server http://10.0.0.5:8088 --timeout 5
```

<!-- generated:start asapdb status -->
### Server

| Flag | Default | Description |
|---|---|---|
| `--server <SERVER>` | `http://localhost:8088` | The server's base URL (its `--listen` address) |
| `--timeout <TIMEOUT>` | `30` | Seconds one request may take, from sending it to reading the whole response (connecting may take 5 of them) |

<!-- generated:end -->

## `asapdb query`

```text
asapdb query --query-string <QUERY> [--time <T> | --start <S> --end <E> --step <D>] [OPTIONS]
```

Sends one query to a running server and prints its answer. PromQL goes to
`/api/v1/query` (an instant query, at `--time`) or `/api/v1/query_range`
(a range query); SQL goes to `/clickhouse/query`. The answer prints as a
table, a column per label then `time` and `value` (`(no series)` when
there is none), or with `--format json` as the server's response body.
Who answered goes to standard error: the plan, the `query_fallback`
database, or nobody when the server refused the query. It exits with code 1,
and the server's reason, when the query fails.

```sh
asapdb query --query-string 'sum by (job) (rate(http_requests_total[1m]))'
asapdb query --query-string 'sum by (job) (sum_over_time(data[1m]))' \
  --start 100 --end 120 --step 10 --format json
asapdb query --language sql --query-string "SELECT job, SUM(value) FROM data WHERE time BETWEEN DATEADD(s, -10, NOW()) AND NOW() GROUP BY job"
```

<!-- generated:start asapdb query -->
### Query

| Flag | Default | Description |
|---|---|---|
| `--query-string <QUERY_STRING>` | required | The query text |
| `--language <promql\|sql>` | `promql` | The query's language. Values: `promql`: PromQL, on `/api/v1/query` or `/api/v1/query_range`; `sql`: SQL, on `/clickhouse/query`. |
| `--time <TIME>` |  | PromQL: the instant query's evaluation time (Unix seconds or RFC 3339; default: the server's now) |
| `--start <START>` |  | PromQL: a range query's first evaluation time (Unix seconds or RFC 3339) |
| `--end <END>` |  | PromQL: a range query's last evaluation time |
| `--step <STEP>` |  | PromQL: a range query's step (seconds or a duration such as `15s`) |

### Output

| Flag | Default | Description |
|---|---|---|
| `--format <table\|json>` | `table` | `table` (the default), or `json`: the server's response body as it came (for SQL, ClickHouse's TabSeparated text). Values: `table`: A column per label, then `time` and `value`; `json`: The server's response body as it came. |

### Server

| Flag | Default | Description |
|---|---|---|
| `--server <SERVER>` | `http://localhost:8088` | The server's base URL (its `--listen` address) |
| `--timeout <TIMEOUT>` | `30` | Seconds one request may take, from sending it to reading the whole response (connecting may take 5 of them) |

<!-- generated:end -->

## `asap_planner`

```text
asap_planner (--workload <file>)... --run-until stage0|stage1_pass1|stage1_pass2|stage2|stage3
  [--format text|json] [--verbose] [--out <file>] [--sql-catalog-table <json>]...
  [--cost-inputs <file>] [--deployment-capabilities <file>]
  [--ignore-accuracy-guarantees] [--plan-file <file>] [--report-file <file>]
  [--price-plan <file>] [--search-space-pruning <rule>=on|off]...
```

Runs the planner's stages on a workload up to `--run-until` and prints each
stage's output; package `asap-planner-cli`, run with
`cargo run --release -p asap-planner-cli --bin asap_planner -- …`. A usage
error exits with status 2; an unreadable input or a failed stage with
status 1. A walk-through is in
[Inspect plans](../library-user-guide/inspect-plans.md).

`asap_planner` is not a clap program, so this table is written by hand;
`scripts/ci/check_docs.py` checks that it names exactly the flags of the
command's usage line.

| Flag | Default | Description |
|---|---|---|
| `--workload <file>` | required | A [workload file](../api-reference/formats/workload-file.md); repeat it to plan several files together (sources they share must have the same facts) |
| `--run-until <stage>` | required | The last stage to run: `stage0`, `stage1_pass1`, `stage1_pass2`, `stage2` or `stage3` |
| `--format text\|json` | `text` | `json` writes an `asap-stage-pipeline/v2` document for the Plan Viewer |
| `--verbose` | off | Text only: print every candidate, edge and pruned candidate in full |
| `--out <file>` | standard output | Where to write the output |
| `--sql-catalog-table <json>` | none | One table a SQL workload reads: `{"name", "columns": [{"name", "type", "nullable"}], "time_index"}`; repeat it per table |
| `--cost-inputs <file>` | built-in usage-over-time model | Stage 3's `CostInputs` JSON; an omitted field takes its default. Stage 3 implements cost model 1 and cost model 3's `lowest_mean_latency` (with calibrated latency); others end with `UnsupportedCostModel` |
| `--deployment-capabilities <file>` | the Planner's executor's summaries | A [deployment capabilities](../api-reference/formats/deployment-capabilities.md) file |
| `--ignore-accuracy-guarantees` | off | Accept every query output regardless of its accuracy guarantee |
| `--plan-file <file>` | none | Also write the selected plan as a [plan file](../api-reference/formats/plan-file.md); needs `--run-until stage3`. Not written when Stage 3 selects no plan |
| `--report-file <file>` | none | Also write the selected plan's `SelectedPlanReport` JSON (predicted usage per node and per query, recommended threads); without a costed plan, nothing is written and the run exits 1 |
| `--price-plan <file>` | none | Needs `--report-file`: instead of planning, cost the plan file `<file>` for the workload and cost inputs, and write its report |
| `--search-space-pruning <rule>=on\|off` | every rule on | Switch one exact search-space pruning rule, or `all`; repeatable. For verifying and measuring the pruning |
