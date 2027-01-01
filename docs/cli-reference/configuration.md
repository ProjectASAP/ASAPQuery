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

These words are used below, and the
[glossary](../user-guide/concepts/glossary.md) defines more:

- A **series** is all samples of one metric with the same labels.
- A **window** is a period of time, such as 10 seconds, whose samples are
  computed together.
- A **view** is a result that AsapDB computes ahead of time from the samples of
  each window, such as the sum per job. Queries are answered from views.
- A **collector** is a separate program near your applications that can compute
  some of the views and send them to AsapDB.
- **Raw samples** are the samples as they arrived, before AsapDB computes
  anything from them.
- An **accuracy target** says how wrong the answer of a query may be.
- The **existing database** is the one that AsapDB runs in front of, such as
  Prometheus. It answers the queries that the plan does not.

The tables are rendered from the settings' definition in the code. A test
fails when they differ, and
`UPDATE_CLI_REFERENCE=1 cargo test -p asap-data-plane-server --lib cli_reference`
rewrites them.

## Keys

<!-- generated:start asapdb.yaml -->

### Top level

| Key | Default | Description |
|---|---|---|
| `data_sources` | `[{"type":"prometheus_remote_write"}]` | The ways in which samples reach AsapDB, one entry per source, each with its `type`. AsapDB accepts samples from these sources only. |
| `shutdown_timeout_seconds` | `20` | When you stop the server (SIGTERM or SIGINT), it first finishes its work: it writes its last windows to disk, it sends to the existing database the writes that it accepted but has not sent yet, and it answers the requests in progress. This setting is the longest time, in seconds, that this may take. Windows and writes that are left then are lost; the log says how many, and the server exits with status 1. Raise it when that happens; stopping the server can then take longer. |

### `data_sources`, `type: prometheus_remote_write`

Prometheus, or another sender of Prometheus Remote Write 1.0, sends its samples to `POST /api/v1/write`.

### `data_sources`, `type: victoriametrics_remote_write`

vmagent sends its samples to `POST /api/v1/import` in VictoriaMetrics' own Remote Write protocol: the message of Prometheus Remote Write 1.0, compressed with zstd. Start vmagent with `-remoteWrite.url=http://<server>:8088/api/v1/import` and `-remoteWrite.forceVMProto=true`.

### `data_sources`, `type: otlp`

OpenTelemetry senders send their metrics to `POST /v1/metrics` (OTLP over HTTP) and, if you set `grpc_listen`, over gRPC.

| Key | Default | Description |
|---|---|---|
| `grpc_listen` |  | The address on which AsapDB also accepts OTLP over gRPC, usually `0.0.0.0:4317`. Default: no gRPC. |
| `promote_resource_attributes` | `[]` | An OpenTelemetry sender describes itself with resource attributes, such as `service.name` or `k8s.namespace.name`. By default, AsapDB uses only three of them, as the labels `job` (from `service.namespace` and `service.name`) and `instance` (from `service.instance.id`). The attributes that you list here become labels of every series too. Set it when your queries filter or group by such an attribute; there can then be more series, which take more memory. With `--collector-views`, AsapDB takes the list from that file, and the server does not start if you give a different list here. |

### `data_sources`, `type: file`

AsapDB reads the samples from a CSV or JSON-lines file, once, when the server starts. The server already answers queries while it reads. A row that AsapDB cannot read stops the server.

| Key | Default | Description |
|---|---|---|
| `close_windows_at_end_of_file` | `false` | After the end of a window, AsapDB normally waits for late samples before it computes the window. With `true`, AsapDB does not wait at the end of the file: once it has read the last row, it computes every window up to the newest sample in the file. Set it when the file holds all the data. It needs the file to be the only data source, because samples of other sources would then count as late. |
| `first_row_time_ms` |  | CSV without `timestamp_column` only: the time of the first row, as Unix time in milliseconds. Default: 0. |
| `format` | `csv` | `csv`: the first row names the columns. `json`: each line is one JSON object. |
| `label_columns` | `[]` | The columns that become labels. |
| `metric` | required | The name of the metric that all samples of the file belong to. |
| `path` | required | The file to read. |
| `time_between_rows_ms` |  | CSV without `timestamp_column` only, and required there: the time between one row and the next, in milliseconds. |
| `timestamp_column` |  | The column with the time of each row. In a CSV file, a time is a whole number of milliseconds. In a JSON file, it is a whole number in `timestamp_unit` or a UTC time such as `2026-01-31 12:00:00`. A JSON file needs this setting. For a CSV file without such a column, set `time_between_rows_ms`. |
| `timestamp_unit` |  | JSON only: the unit of times given as numbers, `seconds` (the default) or `milliseconds`. |
| `value_column` | required | The column with the value of each sample. |

### `existing_database`

The database that AsapDB runs in front of. AsapDB passes the queries that its plan does not answer on to this database. Unless the database is ClickHouse, AsapDB also passes on every other request that it does not serve itself, such as `/api/v1/labels`. Without this group, AsapDB refuses them.

| Key | Default | Description |
|---|---|---|
| `database` |  | `clickhouse` only: the ClickHouse database in which the queries run. Default: `default`. |
| `ingest_through` | required | Where your senders send their samples. `existing_database`: to the existing database, which sends AsapDB a copy. Choose this when that database already receives the samples. `asapdb`: to AsapDB, which also writes them to the existing database. Choose this when your senders can send to one address only. It needs the type `victoriametrics`, and `prometheus_remote_write` as the only data source: AsapDB passes each write on unchanged, as Prometheus Remote Write to `/api/v1/write`, and VictoriaMetrics is the only database for which it supports that. |
| `max_concurrent_writes` |  | Only with `ingest_through: asapdb`: how many write requests AsapDB sends to the existing database at the same time. Default: 4. Raise it when the metric `asap_raw_forward_queued_bytes` keeps growing while the existing database is not busy; that database then has more work at once. |
| `timeout_seconds` | `120` | How long, in seconds, AsapDB waits for the existing database when it passes a request on: until the response begins, and then for each next part of it. The time that the client takes to send its request or to read the response does not count. When the database takes longer, the client gets 502, or a response that breaks off if it had already begun. Raise it when slow queries fail with 502; a client then waits longer when the database hangs. |
| `type` | required | `prometheus` or `victoriametrics` for PromQL queries, `clickhouse` for SQL queries. |
| `url` | required | The base URL of the database, for example `http://prometheus:9090`. For ClickHouse, the URL of its HTTP interface. |
| `write_queue_max_bytes` |  | Only with `ingest_through: asapdb`. AsapDB keeps samples in memory until the existing database takes them. This setting limits that memory. At the limit, AsapDB answers new writes with 503. Default: 268435456 (256 MiB). Raise it when writes get 503 while the existing database is slow or down for a short time; the waiting samples take more memory, and more of them are lost if AsapDB is killed. |

### `ingest`

How AsapDB handles late samples, its first window, and more samples than it can process.

| Key | Default | Description |
|---|---|---|
| `allowed_lateness_ms` | `15000` | Samples can arrive late, so AsapDB does not compute a window at the moment it ends. This setting is the time, in milliseconds, that it waits first. When no more samples arrive, AsapDB uses its own clock to tell that the time is over. A sample that arrives even later is added to the finished window, but the answers given before were computed without it. If AsapDB no longer keeps the window, the sample is dropped. Raise it when many samples arrive that late; the results of every window are then ready that much later. |
| `first_sample_timestamp_ms` |  | A server usually starts in the middle of a window. It may have missed samples of that window, so it does not compute it, and the plan does not answer queries for it. After a restart, or with an existing database, the plan does not answer a query that reads raw samples either, until all of them were taken more than `allowed_lateness_ms` after the first sample that arrived. If AsapDB receives your data from its very first sample on, set this to the time of that sample (Unix time in milliseconds), and AsapDB computes the window that contains it too, and answers from the first query on. Do not set it when your senders already sent samples before the server started: the first answers are then wrong, and nothing tells you. After a restart, AsapDB skips the first window and waits for complete raw samples also with this setting, because samples were lost. Keep the same value at every start: when you add, change or remove this setting later, AsapDB stops using the views that it has stored. Remove it before a restart that AsapDB cannot recognize ([when this is](../user-guide/operate/configuration.md#the-first-window)). |
| `max_future_ms` | `300000` | AsapDB drops a sample whose time is more than this many milliseconds ahead of the server's clock, because one such sample could end windows too early. Raise it when the clock of a sender runs ahead and AsapDB drops its samples; a sample with a wrong time can then make the samples of other senders late. |
| `max_queued_samples_per_thread` | `2000000` | Each ingest thread has a queue of samples that it has not processed yet. This setting limits the number of samples in one queue. AsapDB answers a write that does not fit with 503, and the sender can send it again. Raise it when short bursts of writes get 503; the waiting samples take more memory. |
| `max_queued_windows` | `256` | When a time window ends, AsapDB computes its views. This setting limits how many ended windows may wait for that computation. At the limit, AsapDB takes no more samples from its queues until it catches up, and it answers new writes with 503 when a queue is full. Raise it when many windows end at the same time and writes get 503; the waiting windows take more memory. |

### `limits`

Limits that protect the machine.

| Key | Default | Description |
|---|---|---|
| `max_memory_bytes_per_run` | `4294967296` | The most memory that one computation may use: that of one query (for a range query, of each of its points in time), or that of one window. One that needs more fails. The limit is for each of them, not for all together: up to `threads.query` queries, and several windows, are computed at the same time, so they can take several times this value. `precompute.max_memory_bytes` is different: it limits the memory of all windows whose views AsapDB builds while samples arrive, together. Raise it when a query or a window fails with `execution memory limit exceeded`. |

### `listen`

The address on which the server can be reached.

| Key | Default | Description |
|---|---|---|
| `http` | `0.0.0.0:8088` | The address and port of the server, for writes, queries, its status and its metrics. `--listen` sets it. |

### `log`

What the server writes to its log.

| Key | Default | Description |
|---|---|---|
| `level` | `info` | How much the server logs: `error` (the least), `warn`, `info`, `debug` or `trace` (the most). Use `debug` to investigate a problem; the log then gets much larger. The environment variable `RUST_LOG` overrides this setting. |

### `planning`

What the planner takes into account when it makes a plan. `asapdb plan` uses these settings, and so does a server that is given a workload.

| Key | Default | Description |
|---|---|---|
| `cost_inputs` |  | A JSON file with the numbers by which the planner compares plans: the price of CPU work, memory and disk, the speed of the machine, and the measured time of each operation. Without a file, or for a field that the file leaves out, the planner uses built-in values. Set it when you know the prices or have measured the times on your own machine; you must measure them again when the machine changes. The repository has files to start from, in `tools/planner/dag-viewer/cost-inputs/`. |
| `deployment_capabilities` |  | A JSON file that says what the planner may use: whether AsapDB may keep raw samples, which kinds of sketches it may keep (a sketch is a small summary of many samples that gives approximate answers), and rules for what a plan must not contain. The [format](../api-reference/formats/deployment-capabilities.md) lists the fields. Without a file, or for a field that the file leaves out, the planner may use all that this server can do. Set it to rule something out; the plan can then cost more. |
| `ignore_accuracy_guarantees` | `false` | The planner normally accepts only a plan that is proven to meet the accuracy target of every query. With `true`, the planner skips this check and takes the cheapest plan. Set it when no plan meets the targets and a rough answer is good enough; answers can then miss their targets. |
| `sql_tables` |  | Needed when the workload has SQL queries: a JSON file with the tables that they read. It is a list such as `[{"name": "cpu_usage", "time_column": "time", "label_columns": ["host"]}]`. Each table holds the samples of the metric with the same name, and their values are in the column `value`. |

### `precompute`

How AsapDB computes the views of a window.

| Key | Default | Description |
|---|---|---|
| `max_memory_bytes` |  | Only with `mode: push`. AsapDB builds the views of a window in memory until the window has ended and is computed. This setting limits that memory. If the limit is reached while an earlier window is about to be finished, AsapDB waits for that, because it frees memory. Otherwise it gives up the window whose views take the most memory: the plan does not answer queries that need this window. Other windows are not affected. Default: no limit. Set it when these views could use up the machine's memory. |
| `mode` | `push` | Keep the default: [#1303](https://github.com/ProjectASAP/AsapDB/issues/1303) will remove this setting. `push`: AsapDB adds each sample to the views when the sample arrives, where the plan allows it. `window`: AsapDB keeps the samples of a window and computes the views when the window ends. |

### `query`

The results that AsapDB keeps in memory to answer later queries faster.

| Key | Default | Description |
|---|---|---|
| `result_cache` | `true` | AsapDB keeps the answers of queries. When a query is repeated, AsapDB computes only the times that it has not answered before. Set it to `false` to save this memory when the same query is rarely repeated for the same times; AsapDB then computes every query in full. The planner takes this setting into account. So when you change it, a server that is given a workload makes a new plan at the next start, and if the new plan differs, the views stored for the old one are no longer used. |
| `result_cache_max_bytes` |  | The most memory that the answers kept by `result_cache` may take. At the limit, AsapDB drops the answers that were not used for the longest time. Default: 268435456 (256 MiB). Lower it when the machine runs out of memory; AsapDB then computes more repeated queries again. Only with `result_cache: true`. |
| `shared_results_max_bytes` | `1073741824` | Several planned queries can need the same intermediate result. AsapDB then computes it once and keeps it in memory for the others. This setting limits the memory that these results take. At the limit, AsapDB drops the oldest ones. Lower it when the machine runs out of memory; AsapDB then computes some of these results more than once. |

### `storage`

Where AsapDB stores the views, and how long it keeps them.

| Key | Default | Description |
|---|---|---|
| `data_dir` |  | The directory in which the server keeps its files: the views, and the plan that it made from a workload. Only one server at a time can use a directory. `--data-dir` sets it. Default: `asapdb-data` in the working directory. |
| `extra_retention_ms` | `60000` | AsapDB deletes views and samples when the planned queries no longer need them. This setting keeps them for this many milliseconds longer, so that the plan can also answer a query for a time slightly in the past. Raise it when the plan does not answer such queries; the views and samples then take more memory and disk. |
| `persist_views` | `true` | AsapDB stores the views on disk and reads them back when it starts. With `false`, AsapDB keeps the views only in memory, and a restart loses them. Set it to `false` when nothing needs to survive a restart, for example in a test; all views must then fit in memory. |
| `view_cache_max_bytes` |  | AsapDB stores the views on disk and keeps copies in memory, so that queries are faster. This setting limits the memory that the copies take. 0: every query reads from disk. Default: AsapDB works out a limit from the memory limit of its container (the cgroup's `memory.max`); without one, there is no limit. Lower it when the machine runs out of memory; queries then read from disk more often and are slower. Only with `persist_views: true`. |
| `view_cache_retention_period_ms` |  | AsapDB stores the views on disk. When a query reads the view of a window, a copy stays in memory, so that the next read is faster. This setting says how long, in milliseconds, the copy stays after it was last read; every read starts the time again. Then only the copy in memory goes away: the stored view stays on disk. If you do not set it, the time is 1 minute, or twice the interval of a query that repeats regularly, at most 30 minutes. If you set it, your value applies to every copy. 0: no time limit. Raise it when a query that is asked only now and then is slow each time; more memory is then used ([example](../user-guide/operate/configuration.md#how-long-views-stay-in-memory)). Only with `persist_views: true`. |
| `view_sync_interval_ms` |  | AsapDB writes new views to files. At this interval, in milliseconds, it makes sure that they have reached the disk. A power failure can lose the views written since the last time. 0: after every window. Default: 5000. Raise it when this slows down a busy disk; a power failure can then lose more. Only with `persist_views: true`. |

### `threads`

How many threads AsapDB uses for each kind of work. The defaults depend on the number of CPU cores.

| Key | Default | Description |
|---|---|---|
| `ingest` |  | The threads that take in samples. Each series belongs to one of them. Default: a quarter of the cores, at least 1. Raise it when writes get 503 while the CPU is not busy; less CPU is then left for queries. |
| `persist` |  | The threads that write views to disk. Default: a quarter of the cores, at least 1 and at most 4. Raise it when the metric `asap_persist_backlog_windows` keeps growing while the disk is not busy; more CPU then goes to writing files. Only with `storage.persist_views: true`. |
| `precompute` |  | The threads that compute the views of ended windows. Default: a quarter of the cores, at least 1 and at most 4. Raise it when `windows waiting` in `asapdb status` keeps growing; less CPU is then left for writes and queries. |
| `query` |  | The threads that run queries. This is also how many queries run at the same time; the others wait. Default: one per core. Lower it when queries take the CPU that writes need; more queries then wait. |

<!-- generated:end -->
