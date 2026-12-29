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

The end state has four main changes:

- **One command:** users always type `asapdb <subcommand>`.
- **Two executables behind the command:** a small client for machines that only
  talk to a server, and a full install for machines that plan or serve.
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

The planner is a large dependency. The planner links the DataFusion SQL engine
and the HiGHS optimization solver, neither of which a user needs to send a
query.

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
- **Client:** the small `asapdb` executable.
- **Full install:** the client plus the `asapdb-server` executable.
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
- **Dashboard and query authors** may only have the client, and need to query a
  server and see whether the server is running.
- **Developers and researchers** need reproducible plans and every tuning
  setting.

The design succeeds when:

- A new user gets from a workload to an answered query with the two commands in
  the TLDR.
- The client builds without the planner and the engine.
- `asapdb check` finds every error in a configuration that can be found without
  writing files or contacting other servers.
- Each setting has one key in the configuration file. Commands that share a
  setting use the same name.

## Ideal state

### Commands

| Command | Purpose | Needs |
|---|---|---|
| `asapdb serve` | Run a server | full install |
| `asapdb check` | Validate a configuration | full install |
| `asapdb plan` | Plan a workload | full install |
| `asapdb explain` | Show how a plan runs | full install |
| `asapdb status` | Report a server's state | client |
| `asapdb query` | Send a query | client |
| `asapdb import` | Send a file's samples | client |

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
```

The summary lists the views the server would keep, how each query would be
answered, the predicted cost, and the facts about the data that the planner had
to assume.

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

The first line gives one of three states. Each state has its own exit code, so a
script can use `status` without parsing the text:

| State | Exit code | Meaning |
|---|---|---|
| `running` | 0 | Accepts data and queries |
| `not ready` | 3 | Answers HTTP, engine stopped |
| `unreachable` | 4 | No HTTP answer |

Any other failure, such as an answer from a server that is not AsapDB, exits
with code 1. A usage error exits with code 2. `query` and `import` exit with
code 0 on success, and with code 1 or 2 in the same two cases.

For a reachable server, `status` also prints the plan's id and queries, the
watermark, and how many samples were accepted or dropped.

#### `asapdb query`: send a query

```sh
asapdb query 'sum by (job) (rate(http_requests_total[1m]))'
asapdb query 'sum by (job) (rate(http_requests_total[1m]))' \
  --start 100 --end 120 --step 10
asapdb query 'SELECT ...' --language sql
```

`query` prints a table, or the server's response body with `--format json`.
`query` also reports whether the plan answered the query, the server forwarded
the query to another database, or the server refused the query.

#### `asapdb import`: send a file's samples

```sh
asapdb import data.csv --metric cpu_usage --value-col value \
  --label-cols host,region --timestamp-col ts
```

`import` reads a CSV or JSON-lines file on the user's machine, turns each row
into one sample, and sends the samples to a running server over Remote Write.
`import` then reports what the server did with the samples. A file name of `-`
reads standard input.

`import` is meant for demos, tests and small backfills. Continuous data should
arrive through Remote Write or OpenTelemetry (OTLP). A server keeps only the
metrics its plan reads and may drop old samples, so `import` cannot load
arbitrary history.

A server can import a file when it starts:

```sh
asapdb serve asapdb.yaml --import-file data.csv
```

`--import-file` runs the same code as `asapdb import` once the server accepts
requests. The `import` section of the configuration file names the columns. The
startup import differs from `asapdb import` in three ways:

- **Address:** the server sends to its own HTTP port, over the loopback address
  when the server listens on all addresses.
- **Retries:** the server retries for as long as its engine is busy, while
  `asapdb import` gives up after a minute.
- **Errors:** a file that cannot be read to its end stops the server, as today.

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
`--prometheus-url`, `--no-forward`, `--data-dir` and `--import-file`. Every
other setting is reachable through `--set`, which takes the setting's name in
the file:

```sh
asapdb serve asapdb.yaml --set threads.ingest=8 \
  --set 'import.label_cols=[host, region]'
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

If planning fails, the server exits with the planner's error. The server never
falls back to an older plan, because an older plan may not answer the new
queries.

A deployment with a collector must use a saved plan, because the collector and
the server must run the same plan. A configuration that sets `collector_views`
without `plan` is an error.

### Two executables behind one command

```text
client machine          server machine
--------------          -------------------------------------------
asapdb                  asapdb ----- replaces itself with ----> asapdb-server
  query                   (same client)                           serve
  status                                                          check
  import                                                          plan
                                                                  explain
```

`asapdb` handles `query`, `status` and `import` itself. For the other
subcommands, `asapdb` looks for `asapdb-server` in its own directory and then on
`PATH`. `asapdb` replaces its own process with `asapdb-server` (Unix `exec`) and
passes the arguments on. Signals and exit codes therefore reach and come from
the server directly, and process monitoring sees `asapdb-server`.

`asapdb` also passes its version, and `asapdb-server` refuses to run for a
client of another version. Without the full install, `asapdb serve` fails with a
message that names the missing `asapdb-server` executable. `asapdb --help` lists
all seven subcommands and marks the ones that need the full install.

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

- **The CLI is not a small client.** `asapdb-cli` links the planner and the
  engine. `plan`, `parallelism` and `check` need them. `import` pulls in both as
  well: its flags are defined in the server's crate, and its file reader and
  Remote Write encoder live in crates that depend on the engine.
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
- **Two code paths load files.** The server's `--ingest-file` and `asapdb-cli
  import` share a file reader, but the server hands rows directly to its engine
  while `import` sends Remote Write requests.

The server's HTTP endpoints already provide everything that `query`, `status`
and `import` need.

## Path to the ideal state

Each step can be merged separately. Steps 1 to 5 only add to the current
executables, and step 6 switches users to the new command.

1. **Extract a client library.** Move the code of `query`, `status` and `import`
   into a library crate. Move the file flags, the file reader and the Remote
   Write encoder into crates that do not depend on the engine. Extend the
   crate-dependency test (`asap-integration-tests/tests/crate_graph.rs`) to
   reject a dependency from the client library on the planner or the engine.
2. **Add the configuration file.** Define one Rust type for the file, and build
   today's `ServerArgs` from the type. Test that `check` and `serve` reject the
   same invalid files with the same message. Add `log.level`, `check --connect`
   and the startup warning.
3. **Plan at startup.** Accept a workload without a plan, then save and reuse
   the plan. Test a restart with an unchanged workload, a restart with a changed
   workload, and a planning failure.
4. **Unify file loading.** Add `--import-file`, which calls the client library's
   import against the server's own address. Test the three differences listed
   under `asapdb import`.
5. **Improve the output.** Print the plan summary, and add the three `status`
   states and their exit codes.
6. **Switch the executables.** Add the `asapdb` client. Move `serve`, `check`,
   `plan` and `explain` under `asapdb-server`. Remove `asapdb-cli`, the old
   server flags and the server's direct file-loading path. Update the
   Dockerfile, the Compose file, the `eval/` scripts, the monitoring
   configuration and the user docs in the same change.

Step 6 breaks existing scripts, so step 6 should land before a tagged release.

The data directory needs care in step 3. Today, the server treats a view
directory that contains any file as a restart. After a restart, the server skips
the first time window of data, even when the user declares when the data starts
(`--stream-start-ms`). The saved plan must therefore live beside the view
directory, not inside the directory: `data_dir/plan/` and `data_dir/views/`.
`data_dir` defaults to `asapdb-data` in the working directory. To keep existing
views, an operator moves the contents of the old view directory (`asap-views` by
default) to `data_dir/views/` before the first start.

## Decisions

A maintainer has chosen the options marked "Chosen". The options marked
"Proposed" still need a maintainer's decision.

- **Chosen: two executables behind one command.** Some users will install only
  the client. One executable for everything, as ClickHouse ships, was rejected
  because every client would then carry the planner and the server.
- **Chosen: `serve` can plan.** First use needs one command fewer. Requiring a
  plan file was rejected; users who want a reviewed, fixed plan can still set
  `plan`.
- **Chosen: `plan` needs the full install.** Planning from a client-only machine
  was rejected because the planner would make the client large.
- **Chosen: collector views stay in `plan`.** A separate `collector-views`
  command was rejected because the collector views file is an output of
  planning.
- **Proposed: `--import-file` sends requests to the server's own address.** The
  server and `asapdb import` then share one implementation. Keeping the direct
  path into the engine would avoid the cost of encoding and decoding requests,
  but would keep two implementations.
- **Proposed: `check` is a separate command.** `asapdb --help` then lists
  validation as its own task. `serve --check` would do the same work.
- **Proposed: `serve` only warns about an unreachable database.** The server can
  still answer planned queries. Refusing to start, as the legacy ASAPQuery
  engine did, would tie the server's start to another system.
- **Proposed: tuning settings use `--set`.** One flag per setting would keep
  `serve --help` as long as today.
- **Proposed: both executables must have the same version.** A mismatched pair
  could disagree about flags. Allowing a mismatch would let users upgrade the
  two separately.
- **Proposed: old names get no aliases.** Aliases would keep two sets of names
  in the docs and tests.

## Open questions

1. **Should the server open its port before planning finishes?** Opening the
   port after planning is simpler, but `status` reports `unreachable` while the
   server plans. Opening the port first needs a fourth state, `planning`, and
   senders would get errors until planning ends. Recommendation: open the port
   after planning, and measure planning time on real workloads.
2. **Should a restart import `--import-file` again?** The server does not keep
   raw samples across a restart, so the server may not recognize a sample that a
   stored view already counts. Recommendation: test the current behavior in step
   4, then decide whether to skip a file that was already imported.
3. **Should `plan` accept `asapdb.yaml`?** `plan` would then use the same
   `planning` settings as `serve`, so the preview would match the server's plan.
   Recommendation: yes, in step 3.
4. **Should the server's `/api/v1/import` endpoint change?** AsapDB accepts
   compressed Remote Write data on `/api/v1/import`, while VictoriaMetrics
   accepts [JSON
   lines](https://docs.victoriametrics.com/victoriametrics/single-server-victoriametrics/)
   on the same path. A user who follows the VictoriaMetrics docs gets an error.
   Recommendation: fix the endpoint in a separate change, because `asapdb
   import` uses `/api/v1/write`.

## Appendix: server flags to configuration keys

A `--no-...` flag becomes a key with the opposite meaning, whose default is
`true`.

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

**`import`** (`asapdb import` uses the same names as flags, such as
`--value-col`)

| Flag today | Key |
|---|---|
| `--ingest-file` | `file` |
| `--ingest-file-advance-watermark` | `advance_watermark` |
| `--ingest-format` | `format` |
| `--ingest-metric-name` | `metric` |
| `--ingest-value-col` | `value_col` |
| `--ingest-label-cols` | `label_cols` |
| `--ingest-timestamp-col` | `timestamp_col` |
| `--ingest-timestamp-unit` | `timestamp_unit` |
| `--ingest-start-ts-ms` | `start_ts_ms` |
| `--ingest-ts-step-ms` | `ts_step_ms` |
| `--ingest-batch-size` | `batch_size` |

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
