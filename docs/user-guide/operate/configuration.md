# Configuration

The settings of a server, their defaults, and when to change them. The keys of
the `otlp` and `file` data sources are in [Load data](../load-data.md#other-data-sources).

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
| `existing_database` | none | AsapDB runs in front of this [existing database](../concepts/glossary.md) ([Two ways to run](../two-ways-to-run.md)). Without it, queries the plan does not answer are refused |
| `storage.data_dir` | `asapdb-data` | Where the server keeps its plan and its views. One server at a time uses a directory |
| `planning.sql_tables` | none | A JSON file with the tables that a SQL workload reads |

## Advanced

AsapDB has a default for each setting below. Each row says what the setting
does, when to change it, and what the change costs. Two settings need more words
and have a section of their own.

AsapDB computes a [view](../concepts/glossary.md) for one
[window](../concepts/glossary.md) of time after another, such as every 10
seconds. The settings use these two words.

### Late samples and too many samples

| Setting | Default | What it does | When to change it, and the cost |
|---|---|---|---|
| `ingest.allowed_lateness_ms` | `15000` | Samples can arrive late. AsapDB waits this long for them before it computes a window. | Raise it when samples often arrive after their window was computed; every window is then computed that much later. |
| `ingest.max_future_ms` | `300000` | AsapDB drops a sample whose time is further ahead of the server's clock than this. | Raise it when the clock of a sender runs ahead and AsapDB drops its samples; a sample with a wrong time can then make the samples of other senders late. |
| `ingest.first_sample_timestamp_ms` | none | The time of the first sample of your data, if AsapDB receives the data from its start. | See [The first window](#the-first-window). |
| `ingest.max_queued_samples_per_thread` | `2000000` | Each ingest thread has a queue of samples that it has not processed yet. This is the largest number of samples in one queue. A write that does not fit gets 503. | Raise it when short bursts of writes get 503; the waiting samples take more memory. |
| `ingest.max_queued_windows` | `256` | When a window ends, AsapDB computes its views. This many ended windows may wait for that. At the limit, AsapDB takes no more samples from its queues until it catches up, and a write gets 503 when a queue is full. | Raise it when many windows end at the same time and writes get 503; the waiting windows take more memory. |

#### The first window

A server usually starts in the middle of a window. It cannot know whether it
missed samples of that window, so it does not compute it. If AsapDB receives your
data from its very first sample on, set `ingest.first_sample_timestamp_ms` to the
time of that sample (Unix time in milliseconds). The server then also computes
the window that contains it. Do not set it when your senders already sent samples
before the server started: the first answers are then wrong, and nothing tells
you.

For example, a test writes data that begins at 12:00:00, and asks for the sum of
the first 10 seconds. Without the setting, the plan does not answer that query.
With `ingest.first_sample_timestamp_ms` set to 12:00:00, it does. If you set 12:00:00
but the samples start to arrive only at 12:00:04, the first answer is too small,
and nothing tells you.

Choose the value before the first start, and keep it. When you add, change or
remove the setting later, AsapDB stops using the views that it has stored, as
if the data directory were empty. With the same value, a restart continues with
the stored views. With `storage.persist_views: false` there are no stored views,
and the samples that arrived while the server was down are missing, so remove
the setting before you restart the server.

### Memory and CPU

| Setting | Default | What it does | When to change it, and the cost |
|---|---|---|---|
| `threads.ingest` | a quarter of the cores | The threads that take in samples. | Raise it when writes get 503 while the CPU is not busy; less CPU is then left for queries. |
| `threads.precompute` | a quarter of the cores, at most 4 | The threads that compute the views of ended windows. | Raise it when `windows waiting` in `asapdb status` keeps growing; less CPU is then left for writes and queries. |
| `threads.query` | the cores | The threads that run queries. This many queries run at the same time; the others wait. | Lower it when queries take the CPU that writes need; more queries then wait. |
| `threads.persist` | a quarter of the cores, at most 4 | The threads that write views to disk. | Raise it when the metric `asap_persist_backlog_windows` keeps growing while the disk is not busy; more CPU then goes to writing files. Only with `storage.persist_views: true`. |
| `limits.max_memory_bytes_per_run` | 4 GiB | The most memory that the computation of one query (for a range query, of each of its points in time), or of one window, may use. One that needs more fails. The limit is for each of them, while `precompute.max_memory_bytes` is for many windows together. | Raise it when a query or a window fails with `execution memory limit exceeded`. Up to `threads.query` queries, and several windows, are computed at the same time, so they can take several times this value. |
| `precompute.max_memory_bytes` | no limit | AsapDB builds the views of a window in memory until the window ends. This is the most memory that they may take, all together. At the limit, AsapDB gives up the window that takes the most, unless an earlier window is about to be finished and frees memory. | Set it when these views could use up the machine's memory; the plan then cannot answer the queries that read a window that was given up. |
| `precompute.mode` | `push` | `push`: AsapDB adds each sample to the views when it arrives. `window`: AsapDB computes the views when the window ends. | Keep the default. [#1303](https://github.com/ProjectASAP/AsapDB/issues/1303) will remove this setting. |
| `query.result_cache` | `true` | AsapDB keeps the answers of queries. When a query is repeated, it computes only the times that it has not answered before. | Turn it off when the same query is rarely repeated for the same times; AsapDB then computes every query in full. A change makes a server that is given a workload plan again, which can discard the stored views. |
| `query.result_cache_max_bytes` | 256 MiB | The most memory that those answers may take. | Lower it when the machine runs out of memory; AsapDB then computes more repeated queries again. Only with `query.result_cache: true`. |
| `query.shared_results_max_bytes` | 1 GiB | Several planned queries can need the same intermediate result. AsapDB computes it once and keeps it for the others. This is the most memory that these results may take. | Lower it when the machine runs out of memory; AsapDB then computes some of these results more than once. |
| `storage.view_cache_max_bytes` | from the container's memory limit; without one, no limit | AsapDB stores the views on disk and keeps copies in memory. This is the most memory that the copies may take. | Lower it when the machine runs out of memory; queries then read from disk more often and are slower. |
| `storage.view_cache_retention_period_ms` | about 1 minute | How long a copy stays in memory after it was last read. The stored view stays on disk. | See [How long views stay in memory](#how-long-views-stay-in-memory). |

#### How long views stay in memory

AsapDB stores the views on disk. When a query reads a view window, a copy stays
in memory, so that the next read is faster.
`storage.view_cache_retention_period_ms` says how long the copy stays after it
was last read; every read starts the time again. Then only the copy in memory
goes away: the stored view stays on disk, and the next query reads it from there.
Raise the setting when a query that is asked only now and then is slow each time;
more memory is then used.

For example, take a dashboard that is opened every 10 minutes. With `60000` (1
minute), it reads from disk each time. With `900000` (15 minutes), it reads from
memory.

If you do not set it, a copy stays for 1 minute, or longer when AsapDB sees that
a query repeats regularly: after a query has repeated at an interval of at most
15 minutes, its copies stay for twice that interval. So set it for queries that
are asked at irregular times, or less often than every 15 minutes.

### Disk and shutdown

| Setting | Default | What it does | When to change it, and the cost |
|---|---|---|---|
| `storage.persist_views` | `true` | AsapDB stores the views on disk and reads them back when it starts. | Turn it off when nothing needs to survive a restart, for example in a test; all views must then fit in memory. A server that is given a workload still saves its plan in the data directory. |
| `storage.view_sync_interval_ms` | `5000` | How often AsapDB makes sure that new views have reached the disk. | Raise it when this slows down a busy disk; a power failure can then lose more of the newest views. Only with `storage.persist_views: true`. |
| `storage.extra_retention_ms` | `60000` | AsapDB deletes views and [raw samples](../concepts/glossary.md) when the planned queries no longer need them. This setting keeps them this much longer. | Raise it when the plan does not answer queries for a time slightly in the past; the views and samples then take more memory and disk. |
| `shutdown_timeout_seconds` | `20` | When you stop the server, it first writes its last windows to disk, sends the writes that still wait to the existing database, and answers the requests in progress. This is the longest time that this may take. | Raise it when the log says that windows or writes were lost; stopping the server can then take longer. |

What is left at the end of `shutdown_timeout_seconds` is lost. The log says how
many windows, and how many writes and bytes, and the server exits with status 1.

### The existing database

| Setting | Default | What it does | When to change it, and the cost |
|---|---|---|---|
| `existing_database.timeout_seconds` | `120` | How long AsapDB waits for the existing database when it passes a request on: until the response begins, and then for each next part of it. The time that the client takes does not count. | Raise it when slow queries fail with 502; a client then waits longer when the database hangs. |
| `existing_database.write_queue_max_bytes` | 256 MiB | Only with `ingest_through: asapdb`. AsapDB keeps samples in memory until the existing database takes them. This is the most memory that they may take. At the limit, writes get 503. | Raise it when writes get 503 while the database is slow or down for a short time; the waiting samples take more memory, and more of them are lost if AsapDB is killed. |
| `existing_database.max_concurrent_writes` | `4` | Only with `ingest_through: asapdb`. How many write requests AsapDB sends to the existing database at the same time. | Raise it when the metric `asap_raw_forward_queued_bytes` keeps growing while the database is not busy; that database then has more work at once. |

### Planning and logs

`asapdb plan`, and a server that is given a workload, plan with the `planning`
settings.

| Setting | Default | What it does | When to change it, and the cost |
|---|---|---|---|
| `planning.deployment_capabilities` | all that the server can do | A file that says what the planner may use, such as raw samples or some kinds of sketches ([format](../../api-reference/formats/deployment-capabilities.md)). | Set it to rule something out, such as keeping raw samples; the plan can then cost more. |
| `planning.cost_inputs` | built-in values | A file with the numbers by which the planner compares plans: the price of CPU work, memory and disk, the speed of the machine, and the measured time of each operation. | Set it when you know the prices or have measured the times on your own machine; you must measure them again when the machine changes. |
| `planning.ignore_accuracy_guarantees` | `false` | The planner normally accepts only a plan that is proven to meet the [accuracy targets](../concepts/glossary.md). With `true`, it takes the cheapest plan. | Turn it on when no plan meets the targets and a rough answer is good enough; answers can then miss their targets. |
| `log.level` | `info` | How much the server logs. | Use `debug` to investigate a problem; the log then gets much larger. The environment variable `RUST_LOG` overrides it. |

## Planning at startup

A server given `--workload` opens its ports, then plans. Until the plan is
ready, `asapdb status` prints `planning`, data and queries get 503, and OTLP
over gRPC gets `UNAVAILABLE`; Prometheus and OTLP senders retry both. The same
holds while the server then loads the plan and the stored views, with the
state `not ready`. If
planning fails, the server exits with the planner's error.

The server saves the plan in the data directory (`plan.json`) and reuses it at
the next start, unless the workload, the `planning` settings (or the files they
name), `query.result_cache` or the AsapDB version changed. A changed plan discards the stored views. A running server locks
its data directory, so a second server given the same directory fails.

`asapdb --version` prints the version, which includes the git commit the
executable was built from:

- A build with uncommitted changes, or one that does not know its commit (from a
  source archive, or an image built without `ASAPDB_COMMIT`), plans again at
  every start, because its planner may differ from that of any earlier build. The
  log says so.

To review or fix a plan first, make it with `asapdb plan --workload
workload.json --out plan.json` and start the server with `--plan plan.json`.

## Docker

Docker Compose files run AsapDB with Grafana, one for each of the
[two ways to run](../two-ways-to-run.md). The files in `deployment/` are for your own
data, and have no example in them. The files in `quickstart/` are the same deployment
with an example workload, sample data for it, and a dashboard with its results:

| File | What it starts |
|---|---|
| `deployment/standalone.yml` | AsapDB, Grafana (port 3000), and a small Prometheus that records only the metrics of AsapDB itself |
| `deployment/drop-in.yml` | The same, and Prometheus or VictoriaMetrics behind AsapDB |
| `quickstart/standalone.yml`, `quickstart/drop-in.yml` | The same as the file of that name in `deployment/`, with the example |

To try the example, no setting is needed:

```sh
docker compose -f quickstart/standalone.yml up -d
```

Open Grafana on port 3000 after about two minutes. The example's queries read a full
minute of data, and AsapDB waits for late samples before it answers. Until then, the
request rate is too low, and the panel with the 99th percentile shows an error.

The quickstart always runs with AsapDB's default settings, not with yours. Stop it before
you start your own deployment on the same host, because both use the same ports and the
container name `asapdb`. This stops every part of it and deletes its data:

```sh
docker compose -p asapdb-quickstart down -v
```

To deploy AsapDB, first copy the file with its settings out of the repository, so that an
update does not touch your settings and a password in them is not committed by mistake:

```sh
cp deployment/asapdb.yaml /path/to/asapdb.yaml
```

Then start it with your workload file, and send your samples to port 8088. With
`drop-in.yml` and Prometheus, send them to Prometheus on port 9090 instead, which sends
AsapDB a copy:

```sh
WORKLOAD=/path/to/workload.json ASAPDB_CONFIG=/path/to/asapdb.yaml GRAFANA_PASSWORD=choose-one \
ASAPDB_COMMIT="$(git describe --always --dirty --exclude '*' --abbrev=40)" \
  docker compose -f deployment/standalone.yml up -d --build
```

After you change the settings or the workload file, run `docker restart asapdb`. After you
update the repository, run the `up` command again, with `--build`.

For a database that you already run, write
[`existing_database`](../../cli-reference/configuration.md#existing_database) in the
settings; a database on the Docker host has the address `host.docker.internal`. A setting
that names a file works only if you also mount that file in the container, and port 4317,
for OTLP over gRPC, is not published: add `volumes` or `ports` to the service `asapdb` in a
second Compose file, and name it after the first (`-f deployment/standalone.yml -f mine.yml`).

Docker Compose reads these environment variables:

| Variable | Default | Meaning |
|---|---|---|
| `WORKLOAD` | none; required by `deployment/` | The absolute path of the workload file. Every user must be able to read it. In `quickstart/`, it takes the place of the example, and the sample data follows it; after you edit the file there, run `docker compose -p asapdb-quickstart restart asapdb sample-data` |
| `ASAPDB_CONFIG` | `deployment/asapdb.yaml` | `deployment/` only: the absolute path of your copy of that file. Every user must be able to read it, or only AsapDB's user: `sudo chown 10001` and `sudo chmod 600`, for a file with a password |
| `DATABASE` | `prometheus` | `drop-in.yml` only: `prometheus`, which keeps 15 days of data, or `victoriametrics`, which keeps 1 month. The files in `deployment/databases/` say how to change that. They set `existing_database` themselves and replace all of that group in your settings, also `timeout_seconds` and `write_queue_max_bytes`; to change those, add them in `deployment/databases/` |
| `LISTEN_ADDRESS` | `127.0.0.1` | The host address of every port. With the default, only programs on the host can connect. A sender in a container on the same host, such as an existing Prometheus that sends AsapDB a copy, does not need more: let it join the network `asapdb_default` and send to `http://asapdb:8088/api/v1/write`. Senders on other machines need `0.0.0.0`. AsapDB asks for no password, so do that only on a network you trust |
| `GRAFANA_PASSWORD` | `admin` | The password of Grafana's user `admin`, who can change everything. Set it before the first start; later, change it in Grafana. Anyone can view the dashboards without it |
| `ASAPDB_COMMIT` | none | When building the image: the git commit of the build, shown by `asapdb --version`, with `-dirty` after it if there are uncommitted changes. Without it, the server plans again at every start |

Set the same variables for every `up`, or write them in `deployment/.env`, which the
quickstart does not read. When you change from one file or database to another, add
`--remove-orphans`.

To stop the deployment, run `docker compose -p asapdb down`; with `-v`, it also deletes
the data of AsapDB, Grafana and every database that you used.
