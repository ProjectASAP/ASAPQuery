# AsapDB command line

Status: proposal, not implemented. An agent drafted the text at a maintainer's
request. A maintainer still has to review and own the design.

## TLDR

AsapDB should have one command, `asapdb`, for every task: plan a workload (the
list of queries to answer quickly), check a configuration, run a server, ask
whether a server is running, and send a query. Today, users choose between two
executables, `asapdb-server` and `asapdb-cli`, and configure the server through
54 flags. A server also cannot start until the user has made a plan file, the
planner's saved decision on how to answer the workload, with a separate command.

In the end state, a first use takes two commands:

```sh
asapdb serve --workload workload.json
asapdb query 'sum by (job) (rate(http_requests_total[1m]))'
```

The end state has three main changes:

- **One command:** users always type `asapdb <subcommand>`. One executable,
  `asapdb`, replaces `asapdb-server` and `asapdb-cli`.
- **One configuration file:** `asapdb serve` runs the file, and `asapdb check`
  validates the file.
- **Planning at startup:** `asapdb serve` accepts a workload and plans the
  workload itself. A plan file becomes optional.

## Background

AsapDB answers a known set of queries quickly by computing parts of the answers
while data arrives. A user goes through three stages:

1. The user describes the queries, and what is known about the data, in a JSON
   file.
2. The planner reads the file and decides what to compute and store.
3. The server follows the planner's decision. Prometheus or another sender
   writes samples to the server, and dashboards query the server over HTTP.

A server can send a query outside the known set to another database, such as
Prometheus.

## Glossary

- **Workload:** the JSON file that lists the queries and describes the data.
- **Plan:** the planner's decision for one workload. A plan can be saved as a
  JSON file.
- **Sample:** one value of one metric at one time.
- **View:** a stored, partly computed result that the server keeps up to date.
- **Watermark:** the time up to which the server treats the data as complete.
- **Collector:** an optional, separate process that computes some views before
  the data reaches the server.
- **Collector views file:** the part of a plan that the collector runs.
- **Engine:** the part of the server that stores samples, builds views and
  computes answers. The engine includes the executor, which runs plans, and the
  storage engine, which keeps samples and views.
- **Raw store:** an optional VictoriaMetrics database to which the server passes
  every sample it receives.
- **Data directory:** the directory where the server keeps its files.
- **Remote Write:** the HTTP protocol Prometheus uses to send samples.

## Users and measures of success

- **Operators** deploy a server and need a configuration they can review, check
  and keep in version control.
- **Dashboard and query authors** need to query a server and see whether the
  server is running.
- **Developers and researchers** need reproducible plans and every tuning
  setting.

The design succeeds when:

- A new user gets from a workload to an answered query with the two commands in
  the TLDR.
- `asapdb check` finds every error in a configuration that can be found without
  writing files or contacting other servers.
- Each setting has one key in the configuration file. Commands that share a
  setting use the same name.

## Ideal state

### Commands

| Command | Purpose |
|---|---|
| `asapdb serve` | Run a server |
| `asapdb check` | Validate a configuration |
| `asapdb plan` | Plan a workload |
| `asapdb explain` | Show how a plan runs |
| `asapdb status` | Report a server's state |
| `asapdb query` | Send one query or a batch |

#### `asapdb serve`: run a server

```sh
asapdb serve asapdb.yaml
asapdb serve asapdb.yaml --listen 127.0.0.1:9000   # a flag overrides the file
asapdb serve --workload workload.json              # no file: defaults
```

#### `asapdb check`: validate a configuration

```sh
asapdb check asapdb.yaml
```

`check` accepts the same arguments as `serve`. `check` runs the server's
startup, including planning, but opens no port, writes no file and contacts no
other server. `check` reuses a saved plan when `serve` would. `check` exits with
code 0 when it finds no error. Otherwise, `check` prints the server's error and
exits with code 1. `check` cannot find a port already in use or a full disk.

`asapdb check asapdb.yaml --connect` also contacts each database that the
`forward` section names, and fails if one does not answer. `serve` tries the
same databases at startup, but only logs a warning, because a database that is
down may come back.

#### `asapdb plan`: plan a workload and see the result

```sh
asapdb plan workload.json                 # print a summary
asapdb plan workload.json -o plan.json    # also save the plan
asapdb plan asapdb.yaml                   # plan what `serve` would plan
```

The summary lists the views the server would keep, how each query would be
answered, the predicted cost, and the facts about the data that the planner had
to assume.

Given `asapdb.yaml`, `plan` uses the file's workload and `planning` settings, so
the summary matches the plan that `serve` would make.

`plan` keeps today's options for planning inputs and for the JSON cost report
(`--report`). `plan` also writes the collector views file, because the file is
part of the plan's output:

```sh
asapdb plan workload.json -o plan.json \
  --collector-capabilities caps.json --collector-views views.json

# From a plan saved earlier:
asapdb plan --from-plan plan.json \
  --collector-capabilities caps.json --collector-views views.json
```

#### `asapdb explain`: show how a plan runs

```sh
asapdb explain plan.json
asapdb explain plan.json --format html -o plan.html
```

`explain` shows which threads run each part of a saved plan, and when. `explain`
keeps today's four output formats and the `--cores` option. `--set` changes
thread counts, as in `serve`. `explain` no longer accepts a workload; the user
runs `asapdb plan` first.

#### `asapdb status`: ask whether a server is running

```sh
asapdb status
asapdb status --server http://10.0.0.5:8088
```

The first line gives one of four states. Each state has its own exit code, so a
script can use `status` without parsing the text:

| State | Exit code | Meaning |
|---|---|---|
| `running` | 0 | Accepts data and queries |
| `planning` | 5 | Answers HTTP, plan not ready |
| `not ready` | 3 | Answers HTTP, engine stopped |
| `unreachable` | 4 | No HTTP answer |

Any other failure, such as an answer from a server that is not AsapDB, exits
with code 1. A usage error exits with code 2.

For a reachable server, `status` also prints the plan's id and queries, the
watermark, and how many samples were accepted or dropped.

#### `asapdb query`: send one query or a batch

```sh
asapdb query 'sum by (job) (rate(http_requests_total[1m]))'
asapdb query 'sum by (job) (rate(http_requests_total[1m]))' \
  --start 100 --end 120 --step 10
asapdb query 'SELECT ...' --language sql
```

`query` prints a table, or the server's response body with `--format json`.
`query` also reports whether the plan answered the query, the server forwarded
the query to another database, or the server refused the query.

A batch is a file of queries sent to the server in one request:

```sh
asapdb query --file <batch file>
```

`query` prints one result per query, in the file's order, and reports for each
result who answered the query. Queries that arrive together can share work,
which separate requests cannot.

TODO: link the issue that defines the batch file format and the server endpoint
for batches.

`query` exits with code 0 when every query succeeds, with code 1 when any query
fails, and with code 2 on a usage error.

### Configuration file

`serve` and `check` read one YAML file. A minimal file names a workload:

```yaml
workload: workload.json
```

A typical file also sets the address, the database for other queries, and the
data directory:

```yaml
workload: workload.json
listen:
  http: 0.0.0.0:8088
forward:
  prometheus_url: http://prometheus:9090
storage:
  data_dir: /var/lib/asapdb
log:
  level: info
```

`log.level` defaults to `info`, so a new user sees the plan and the listening
address. The `RUST_LOG` environment variable overrides `log.level`.

The file follows four rules:

- An unknown key is an error, so a misspelled setting is never ignored.
- A relative path in the file is relative to the file's directory. A relative
  path in a flag is relative to the working directory.
- A setting that is left out takes its default.
- A flag overrides the file. `--workload` without `--plan` also overrides the
  file's `plan`, so the server plans the new workload.

Common settings have their own flags: `--workload`, `--plan`, `--listen`,
`--prometheus-url`, `--no-forward` and `--data-dir`. Every other setting is
reachable through `--set`, which takes the setting's name in the file:

```sh
asapdb serve asapdb.yaml --set threads.ingest=8 \
  --set 'ingest.otlp_promote_resource_attributes=[host.name, region]'
```

`--set` reads the value as YAML.

The [appendix](#appendix-server-flags-to-configuration-keys) lists every
setting.

### Planning at startup

The configuration names a workload, a plan, or both:

| Given | Server behavior |
|---|---|
| Workload only | Plans, then serves |
| Plan only | Serves the plan |
| Both | Serves the plan |

When both are given, the workload must contain the plan's queries. The server
then uses the workload only to reject samples whose sign contradicts the
workload, such as a negative counter.

A server that plans at startup saves the plan in its data directory. The next
start reuses the saved plan if the workload, the `planning` settings and the
AsapDB version are all unchanged. The server compares the contents of the files,
not their paths. Otherwise, the server plans again. The server logs whether it
reused the plan or planned again. The plan is saved even when views are kept
only in memory.

Reuse matters because stored views belong to one plan. When the plan changes,
the server today sets the old views aside and never reads them again, so new
views must fill from new data. An unchanged restart must therefore not change
the plan. A separate proposal, [Identifying stored
views](stored-view-identity.md), would let a view survive a change of plan.

The server opens its port before it plans. Until the plan is ready, `status`
reports `planning`, and the server refuses data and queries with HTTP status
503. Prometheus keeps the refused samples and sends them again.

TODO: link the issue for the code changes that open the port before planning.

If planning fails, the server exits with the planner's error. The server never
falls back to an older plan, because an older plan may not answer the new
queries.

A deployment with a collector must use a saved plan, because the collector and
the server must run the same plan. A configuration that sets `collector_views`
without `plan` is an error.

### File loading

AsapDB has no command or setting that loads a file. Data arrives through Remote
Write or OpenTelemetry (OTLP). If users need file loading later, a separate
command should provide it, not a `serve` setting: `serve` with a file leaves
unclear whether the server answers queries before the file is loaded.

### Developer tools

`asap_planner`, which prints the planner's internal stages, stays a separate
developer tool.

## Current state

### Commands

Two executables exist, and neither works as a single entry point:

| Task | Command today |
|---|---|
| Plan | `asapdb-cli plan --workload W --out P` |
| Show how a plan runs | `asapdb-cli parallelism --plan P` |
| Validate | `asapdb-cli check` + server flags |
| Run | `asapdb-server --plan P` |
| Status | `asapdb-cli status` |
| Query | `asapdb-cli query Q` |
| Import | `asapdb-cli import --ingest-file F` |

The same first use as in the TLDR takes three commands:

```sh
asapdb-cli plan --workload workload.json --out plan.json
asapdb-server --plan plan.json --workload workload.json
asapdb-cli query 'sum by (job) (rate(http_requests_total[1m]))'
```

### Gaps

- **Users must pick an executable.** `asapdb-cli` already links the planner and
  the engine, so the separate executables do not make the CLI small.
- **No configuration file exists.** The server has 54 flags, and `check` repeats
  all of them.
- **The server cannot plan.** `--plan` is required. The Docker Compose
  deployment runs a separate planning container first.
- **`plan` prints little.** Planning requires `--out`, and predicted costs
  appear only in a JSON report.
- **`status` cannot report a stopped server as a state.** `status` fails with an
  error when the server is unreachable.
- **Unreachable databases go unnoticed.** At startup, neither the server
  nor `check` checks that the forwarding databases answer.
- **The default log hides normal startup.** The server prints only errors unless
  the user sets `RUST_LOG`.
- **Some settings have two names.** For example, the server's `--ingest-threads`
  is `--shards` in `parallelism`.
- **File loading is confusing.** The server's `--ingest-file` and `asapdb-cli
  import` load the same files in different ways, and neither can load arbitrary
  history, because a server may drop old samples.
- **Queries cannot be sent as a batch.** Each request holds one query.

The server's HTTP endpoints already provide everything that `status` and single
queries need, except the `planning` state. Batches need a new endpoint.

## Path to the ideal state

Each step can be merged separately. Steps 1 to 4 only add to the current
executables, and step 5 switches users to the new command.

1. **Add the configuration file.** Define one Rust type for the file, and build
   today's `ServerArgs` from the type. Test that `check` and `serve` reject the
   same invalid files with the same message. Add `log.level`, `check --connect`
   and the startup warning.
2. **Plan at startup.** Accept a workload without a plan, then save and reuse
   the plan. Open the port before planning. Let `plan` read `asapdb.yaml`. Test a
   restart with an unchanged workload, a restart with a changed workload, a
   planning failure, and requests sent during planning.
3. **Improve the output.** Print the plan summary, and add the four `status`
   states and their exit codes.
4. **Add batch queries.** Add `query --file` after the batch endpoint exists and
   the batch file format is decided. Test that results keep the file's order and
   that one failing query does not stop the others.
5. **Switch to one executable.** Add `asapdb` with all six subcommands. Remove
   `asapdb-server`, `asapdb-cli`, the old server flags, `import`,
   `--ingest-file` and the file reader. Update the Dockerfile, the Compose file,
   the `eval/` scripts, the monitoring configuration, the tests that load files
   and the user docs in the same change.

Step 5 breaks existing scripts, so step 5 should land before a tagged release.
Step 4 can land after step 5 if the endpoint is late.

The data directory needs care in step 2. Today, the server treats a view
directory that contains any file as a restart. After a restart, the server skips
the first time window of data, even when the user declares when the data starts
(`--stream-start-ms`). The saved plan must therefore live beside the view
directory, not inside the directory: `data_dir/plan/` and `data_dir/views/`.
`data_dir` defaults to `asapdb-data` in the working directory. To keep existing
views, an operator moves the contents of the old view directory (`asap-views` by
default) to `data_dir/views/` before the first start.

## Decisions

A maintainer has chosen each option below.

- **Chosen: one executable.** One executable is simpler to build, install and
  keep consistent. A separate small client, without the planner and the engine,
  was postponed because it only saves download size. The client can be split off
  later without changing any subcommand.
- **Chosen: no file loading.** `import` and `--ingest-file` are removed because
  their purpose was unclear and the need is low. Keeping either was rejected
  until a user needs one.
- **Chosen: `serve` can plan.** First use needs one command fewer. Requiring a
  plan file was rejected; users who want a reviewed, fixed plan can still set
  `plan`.
- **Chosen: the port opens before planning.** Users can then tell a planning
  server from a stopped one. Opening the port after planning is simpler, but was
  rejected because `status` would report `unreachable` while the server plans.
- **Chosen: collector views stay in `plan`.** A separate `collector-views`
  command was rejected because the collector views file is an output of
  planning.
- **Chosen: `check` is a separate command.** `asapdb --help` then lists
  validation as its own task. `serve --check` would do the same work.
- **Chosen: `serve` only warns about an unreachable database.** The server can
  still answer planned queries. Refusing to start, as the legacy ASAPQuery
  engine did, would tie the server's start to another system.
- **Chosen: tuning settings use `--set`.** One flag per setting would keep
  `serve --help` as long as today.
- **Chosen: old names get no aliases.** Aliases would keep two sets of names in
  the docs and tests.
- **Chosen: `plan` accepts `asapdb.yaml`.** Accepting only a workload was
  rejected because the preview could then differ from the server's plan.
- **Chosen: `/api/v1/import` is fixed in a separate change.** AsapDB accepts
  compressed Remote Write data on the path, while VictoriaMetrics accepts [JSON
  lines](https://docs.victoriametrics.com/victoriametrics/single-server-victoriametrics/).
  A user who follows the VictoriaMetrics docs gets an error.

## Open questions

- **What is the format of a batch file?** A separate issue will decide.
- **What are the details of the data-plane settings?** The configuration file
  section still needs each setting's type, default and meaning.

## Appendix: server flags to configuration keys

A `--no-...` flag becomes a key with the opposite meaning, whose default is
`true`. The 11 `--ingest-...` flags that load a file (`--ingest-file` through
`--ingest-batch-size`) have no key, because file loading is removed.

**Top level**

| Flag today | Key |
|---|---|
| `--plan` | `plan` |
| `--workload` | `workload` |
| `--collector-views` | `collector_views` |
| `--shutdown-timeout-seconds` | `shutdown_timeout_seconds` |

**`log`** (new)

| Today | Key |
|---|---|
| `RUST_LOG` | `level` |

**`planning`** (new for the server; flags of `asapdb-cli plan` today)

| Flag today | Key |
|---|---|
| `--sql-tables` | `sql_tables` |
| `--deployment-capabilities` | `deployment_capabilities` |
| `--cost-inputs` | `cost_inputs` |
| `--measured-operation-costs` | `measured_operation_costs` |
| `--ignore-accuracy-guarantees` | `ignore_accuracy_guarantees` |

**`listen`**

| Flag today | Key |
|---|---|
| `--listen` | `http` |
| `--otlp-grpc-listen` | `otlp_grpc` |

**`forward`**

| Flag today | Key |
|---|---|
| `--no-forward` | `enabled` |
| `--prometheus-url` | `prometheus_url` |
| `--forward-timeout-seconds` | `timeout_seconds` |
| `--clickhouse-url` | `clickhouse_url` |
| `--clickhouse-database` | `clickhouse_database` |
| `--raw-store-url` | `raw_store_url` |
| `--raw-forward-queue-bytes` | `raw_store_queue_bytes` |
| `--raw-forward-concurrency` | `raw_store_concurrency` |

**`ingest`**

| Flag today | Key |
|---|---|
| `--allowed-lateness-ms` | `allowed_lateness_ms` |
| `--max-future-ms` | `max_future_ms` |
| `--stream-start-ms` | `stream_start_ms` |
| `--max-queued-samples` | `max_queued_samples` |
| `--max-precompute-backlog` | `max_precompute_backlog` |
| `--otlp-promote-resource-attributes` | `otlp_promote_resource_attributes` |

`asapdb plan` keeps `--otlp-promote-resource-attributes`, which it writes into
the collector views file.

**`storage`**

| Flag today | Key |
|---|---|
| `--view-dir` | `data_dir` |
| `--no-view-persistence` | `persist_views` |
| `--view-retention-margin-ms` | `view_retention_margin_ms` |
| `--view-sync-interval-ms` | `view_sync_interval_ms` |
| `--view-cache-max-bytes` | `view_cache_max_bytes` |
| `--view-cache-idle-ms` | `view_cache_idle_ms` |
| `--view-segment-ms` | `view_segment_ms` |
| `--view-read` | `view_read` |
| `--max-persist-backlog-bytes` | `max_persist_backlog_bytes` |

`data_dir` replaces `--view-dir` with the parent directory: views move to
`data_dir/views/`.

**`query`**

| Flag today | Key |
|---|---|
| `--no-result-cache` | `result_cache` |
| `--result-cache-bytes` | `result_cache_bytes` |
| `--no-shared-results` | `shared_results` |
| `--query-time-results-retention-ms` | `query_time_results_retention_ms` |
| `--query-time-results-max-bytes` | `query_time_results_max_bytes` |

**`precompute`**

| Flag today | Key |
|---|---|
| `--precompute-mode` | `mode` |
| `--precompute-memory-budget-bytes` | `memory_budget_bytes` |
| `--push-batch-samples` | `push_batch_samples` |
| `--push-batch-max-ms` | `push_batch_max_ms` |

**`threads`** (`asapdb explain` uses the same names)

| Flag today | Key |
|---|---|
| `--ingest-threads` | `ingest` |
| `--precompute-threads` | `precompute` |
| `--query-threads` | `query` |
| `--persist-threads` | `persist` |

**`limits`**

| Flag today | Key |
|---|---|
| `--run-memory-limit-bytes` | `run_memory_bytes` |
