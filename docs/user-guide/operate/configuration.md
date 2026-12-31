# Configuration

Every setting, its default, and when to change it.

`asapdb serve` needs one input, a workload or a plan. Everything else has a
default. Put the settings you change in a YAML file and pass it with
`--config`:

```yaml
# asapdb.yaml
data_sources:
  - type: prometheus_remote_write
  - type: otlp
    grpc_listen: 0.0.0.0:4317

existing_database:
  type: prometheus
  url: http://prometheus:9090
  ingest_through: existing_database

storage:
  data_dir: /var/lib/asapdb

threads:
  query: 8
```

```sh
asapdb check --workload workload.json --config asapdb.yaml
asapdb serve --workload workload.json --config asapdb.yaml
```

- `--listen` and `--data-dir` set `listen.http` and `storage.data_dir`.
- `--set threads.query=16` sets any key. The value is read as YAML, so a
  list or a group works too: `--set 'data_sources=[{type: otlp}]'`.
- A flag overrides the file. An unknown key is an error.
- A relative path in the file starts from the file's directory. A relative
  path in a flag starts from the working directory.

The [configuration file reference](../../cli-reference/configuration.md) lists
every key with its default and its exact meaning.

## Basic settings

Only you know these values.

| Setting | Default | What it says |
|---|---|---|
| `listen.http` | `0.0.0.0:8088` | The address and port of the server |
| `data_sources` | `prometheus_remote_write` | How data arrives. Only the listed sources are accepted ([Load data](../load-data.md)) |
| `existing_database` | none | AsapDB runs in front of this database ([Two ways to run](../two-ways-to-run.md)). Without it, queries the plan does not answer are refused |
| `storage.data_dir` | `asapdb-data` | Where the server keeps its plan and its views. One server at a time uses a directory |
| `planning.sql_tables` | none | The tables a SQL workload reads |

## Advanced

AsapDB chooses a default for each setting below. Each row says when to change it
and what the change costs.

### Late data and back-pressure

| Setting | Default | When to change it, and the cost |
|---|---|---|
| `ingest.allowed_lateness_ms` | `15000` | Raise it when samples arrive later than that and are counted as `dropped_late` or `merged_late`; every window is then answered that much later. |
| `ingest.max_future_ms` | `300000` | Raise it when a sender's clock runs ahead and its samples are counted as `dropped_future`; one wrong timestamp can then close windows early, which makes the other senders' samples late. |
| `ingest.stream_start_ms` | none | Set it when the senders start after the server and the first window must be answered; if samples from after that time are missing, the first answers are wrong. |
| `ingest.max_queued_samples` | `2000000` | Raise it when short bursts get 503; the samples waiting take more memory. |
| `ingest.max_precompute_backlog_windows` | `256` | Raise it when many windows close at once and writes get 503 until they are computed; the windows waiting take more memory. |

### Memory and CPU

| Setting | Default | When to change it, and the cost |
|---|---|---|
| `threads.ingest` | a quarter of the cores | Raise it when writes get 503 while cores are idle; fewer cores are left for queries. |
| `threads.precompute` | a quarter of the cores, at most 4 | Raise it when `precompute_backlog` in `asapdb status` keeps growing; fewer cores are left for ingestion and queries. |
| `threads.query` | the cores | Lower it when queries take the CPU that ingestion needs; more queries then wait for a thread. |
| `threads.persist` | a quarter of the cores, at most 4 | Raise it when `asap_persist_backlog_windows` keeps growing on a disk that is not busy; more CPU goes to writing files. |
| `limits.max_memory_bytes_per_run` | 4 GiB | Raise it when a query or a window fails because it reached this limit; the queries may then use up to this many bytes times `threads.query`. |
| `precompute.memory_budget_bytes` | no limit | Set it when open windows could use up the machine's memory; a window that does not fit is dropped, and the plan cannot answer the queries that read it. |
| `query.result_cache` | `true` | Turn it off when the same query is never sent twice for the same times; a repeated range query then computes every step again, and the plan keeps the history of the whole range. |
| `query.result_cache_max_bytes` | 256 MiB | Lower it when the machine runs out of memory; more repeated queries are then computed again. |
| `query.query_time_results_max_bytes` | 1 GiB | Lower it when the machine runs out of memory; queries that share a result then compute it again. |
| `storage.view_cache_max_bytes` | from the cgroup's `memory.max` | Lower it when the machine runs out of memory; queries then read more windows from disk and get slower. |
| `storage.view_cache_idle_ms` | 1 minute, or longer for a view that slow queries read | Raise it when a query that is asked only now and then is slow each time; windows then stay in memory longer. |

### Disk and shutdown

| Setting | Default | When to change it, and the cost |
|---|---|---|
| `storage.persist_views` | `true` | Turn it off when nothing needs to survive a restart, as in a test; all views then stay in memory. The data directory must still be writable when the server is given a workload, because it saves the plan there. |
| `storage.view_sync_interval_ms` | `5000` | Raise it when syncing slows down a busy disk; a power loss then loses more of the newest windows. |
| `storage.view_retention_margin_ms` | `60000` | Raise it when queries for a time slightly in the past are not answered by the plan; views and raw samples are then kept longer, which takes memory and disk. |
| `shutdown_timeout_seconds` | `20` | Raise it when the log says that windows were lost at shutdown; stopping the server can then take that long. |

### The existing database

| Setting | Default | When to change it, and the cost |
|---|---|---|
| `existing_database.timeout_seconds` | `120` | Raise it when slow queries to the existing database fail with 502; a client then waits longer when that database hangs. |
| `existing_database.write_queue_max_bytes` | 256 MiB | Raise it when writes get 503 while the existing database is briefly slow or down; the waiting samples take memory and are lost if AsapDB is killed. |
| `existing_database.write_concurrency` | `4` | Raise it when `asap_raw_forward_queued_bytes` keeps growing while the existing database is not busy; that database gets more requests at once. |

### Planning and logs

`asapdb plan`, and a server given a workload, plan with the `planning` settings.

| Setting | Default | When to change it, and the cost |
|---|---|---|
| `planning.deployment_capabilities` | what the server can run | Set it to rule something out, such as keeping raw samples; the plan can then cost more. |
| `planning.cost_inputs` | the planner's built-in costs | Set it when you have measured costs on your machine; you must measure again when the machine changes. |
| `planning.ignore_accuracy_guarantees` | `false` | Turn it on when no plan meets the accuracy targets and an estimate is good enough; answers can then miss their targets. |
| `log.level` | `info` | Use `debug` to investigate a problem; the log gets much larger. The `RUST_LOG` environment variable overrides it. |

## Planning at startup

A server given `--workload` opens its ports, then plans. Until the plan is
ready, `asapdb status` prints `planning`, data and queries get 503, and OTLP
over gRPC gets `UNAVAILABLE`; Prometheus and OTLP senders retry both. The same
holds while the server then loads the plan and the stored views, with the
state `not ready`. If
planning fails, the server exits with the planner's error.

The server saves the plan in the data directory (`plan.json`) and reuses it at
the next start, unless the workload, the `planning` settings or the AsapDB
version changed. A changed plan discards the stored views. A running server locks
its data directory, so a second server given the same directory fails.

`asapdb --version` prints the version, which includes the git commit the
executable was built from:

- A build with uncommitted changes always plans again, because its planner may
  differ from that of any earlier build. The log says so.
- A build without git data (a source archive, or an image built without
  `ASAPDB_COMMIT`) knows only the package version, and reuses the plan of any
  build of that version. To plan again, delete `plan-inputs.json`.

To review or fix a plan first, make it with `asapdb plan --workload
workload.json --out plan.json` and start the server with `--plan plan.json`.

## Docker

`deployment/docker-compose.yml` reads these environment variables:

| Variable | Default | Meaning |
|---|---|---|
| `WORKLOAD` | `docs/examples/planner-layering-example1.json` | The workload file the server plans at its first start |
| `EXISTING_DATABASE` | none: queries the plan does not answer are refused | The `existing_database` setting on one line |
| `ASAPDB_COMMIT` | none | The git commit of the build, shown by `asapdb --version` |
| `DATA_PLANE_PORT` | `8088` | The host port of the server |

```sh
ASAPDB_COMMIT=$(git rev-parse HEAD) WORKLOAD=/path/to/workload.json \
EXISTING_DATABASE='{type: prometheus, url: "http://prometheus:9090", ingest_through: existing_database}' \
  docker compose -f deployment/docker-compose.yml up --build
```
