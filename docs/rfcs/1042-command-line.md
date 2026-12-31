---
status: accepted
area: cli
tracking_issue: 1054
---

# AsapDB command line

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
asapdb query --query-string 'sum by (job) (rate(http_requests_total[1m]))'
```

The end state has three main changes:

- **One command:** users always type `asapdb <subcommand>`. One executable,
  `asapdb`, replaces `asapdb-server` and `asapdb-cli`.
- **One configuration file:** `asapdb.yaml` holds the deployment settings, which
  are flags today. The workload or plan is passed separately, so one
  configuration file works for many workloads.
- **Planning at startup:** `asapdb serve` accepts a workload and plans the
  workload itself. A plan file becomes optional.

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
- **Existing database:** the database a user already runs, such as Prometheus,
  when AsapDB is placed in front of it.
- **Data directory:** the directory where the server keeps its files.
- **Remote Write:** the HTTP protocol Prometheus uses to send samples.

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

The commands read three kinds of file. Each kind has its own flag, which means
the same in every command:

| File | Flag | Describes | Written by |
|---|---|---|---|
| `workload.json` | `--workload` | What to answer quickly | User |
| `plan.json` | `--plan` | How to answer it | Planner |
| `asapdb.yaml` | `--config` | How to deploy AsapDB | Operator |

| Command | `--workload` | `--plan` | `--config` |
|---|---|---|---|
| `serve` | one of the two | one of the two | optional |
| `check` | optional | optional | optional |
| `plan` | required, except with `--from-plan` or `--calibrate` | no | optional |
| `explain` | no | required | optional |

`status` and `query` read none of these files.

#### `asapdb serve`: run a server

```sh
asapdb serve --workload workload.json              # default settings
asapdb serve --workload workload.json --config asapdb.yaml
asapdb serve --plan plan.json --config asapdb.yaml

# A flag overrides the configuration file:
asapdb serve --workload workload.json --config asapdb.yaml \
  --listen 127.0.0.1:9000

# A collector computes some of the plan's views:
asapdb serve --plan plan.json --collector-views views.json --config asapdb.yaml
```

`--collector-views` names the collector views file that `asapdb plan` wrote with
the plan. The server refuses a file made for another plan, as today.

#### `asapdb check`: validate a configuration

```sh
asapdb check --config asapdb.yaml
asapdb check --workload workload.json
asapdb check --plan plan.json --config asapdb.yaml
```

`check` accepts the same flags as `serve`, but needs only one of the three
files. `--workload` and `--plan` together are an error, as in `serve`. `check`
only tests whether the given files can be parsed and are valid. `check` does not
plan, start the engine or contact another server, so `serve` can still fail
after `check` succeeds, for example when planning fails.

`check` exits with code 0 when it finds no error. Otherwise, `check` prints the
error and exits with code 1.

#### `asapdb plan`: plan a workload and see the result

```sh
asapdb plan --workload workload.json                 # print a summary
asapdb plan --workload workload.json -o plan.json    # also save the plan

# Plan one workload for two deployments:
asapdb plan --workload workload.json --config small.yaml -o small-plan.json
asapdb plan --workload workload.json --config large.yaml -o large-plan.json
```

The summary lists the views the server would keep, how each query would be
answered, the predicted cost, and the facts about the data that the planner had
to assume.

With `--config`, `plan` uses the file's `planning` settings, so the summary
matches the plan that `serve` would make from the same two files.

`plan` keeps today's options for planning inputs and for the JSON cost report
(`--cost-report`). `plan` also writes the collector views file, because the file is
part of the plan's output:

```sh
asapdb plan --workload workload.json -o plan.json \
  --collector-capabilities caps.json --collector-views views.json

# From a plan saved earlier:
asapdb plan --from-plan plan.json \
  --collector-capabilities caps.json --collector-views views.json
```

`plan --cost-inputs` takes a JSON file with what the planner compares plans by:
the cost model, the speed of the machine, and the measured cost of each executor
operator (the field `measured_operation_costs`). A field left out takes the
planner's default. `plan --calibrate` generates a file with the measured costs:

```sh
# Run the executor's operators, measure their costs, and write them:
asapdb plan --calibrate costs.json

# Plan a workload with the measured costs:
asapdb plan --workload workload.json --cost-inputs costs.json -o plan.json
```

For example, the file says how much CPU time a scan needs per row, how much a
merge needs per stored state, and how much memory one state takes.
`--calibrate` takes no workload and makes no plan.

Calibration is optional: without `--cost-inputs`, the planner uses built-in costs
that were measured on a reference machine. On another machine, the operators'
costs can change by different amounts, and then another plan can be the cheapest.
The quickstart therefore does not need this step, but the user guide must
describe it. [#1170](https://github.com/ProjectASAP/AsapDB/issues/1170) tracks
the work.

#### `asapdb explain`: show how a plan runs

```sh
asapdb explain --plan plan.json
asapdb explain --plan plan.json --config asapdb.yaml
asapdb explain --plan plan.json --format html -o plan.html
```

`explain` shows which threads run each part of a saved plan, and when. `explain`
keeps today's four output formats and the `--cores` option. Thread counts come
from the `threads` settings in `--config`, or from `--set`, as in `serve`. `explain` no longer accepts a workload; the user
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
| `not ready` | 3 | Answers HTTP, still loading the plan and the stored views, or engine stopped |
| `unreachable` | 4 | No HTTP answer |

`planning` is a state because planning a workload can take a few minutes. A
server is in the `planning` state only when `serve` gets a workload and plans it
at startup. A server that gets a plan file, made earlier with `asapdb plan`,
skips the state. The state has nothing to do with queries outside the workload.

Any other failure, such as an answer from a server that is not AsapDB, exits
with code 1. A usage error exits with code 2.

For a reachable server, `status` also prints the plan's id and queries, the
watermark, and how many samples were accepted or dropped.

#### `asapdb query`: send one query or a batch

```sh
asapdb query --query-string 'sum by (job) (rate(http_requests_total[1m]))'
asapdb query --query-string 'sum by (job) (rate(http_requests_total[1m]))' \
  --start 100 --end 120 --step 10
asapdb query --query-string 'SELECT ...' --language sql
```

`query` prints a table, or the server's response body with `--format json`.
`query` also reports whether the plan answered the query, the server forwarded
the query to another database, or the server refused the query. If the other
database does not answer, nobody answered: `query` prints the error and exits
with code 1.

Each call takes either `--query-string` or `--query-file`. Passing both, or
neither, is a usage error.

A batch is a file of queries sent to the server in one request:

```sh
asapdb query --query-file <batch query file>
```

`query` prints one result per query, in the file's order, and reports for each
result who answered the query. Queries that arrive together can share work,
which separate requests cannot.

[#1047](https://github.com/ProjectASAP/AsapDB/issues/1047) will define the batch
file format and the server endpoint for batches.

`query` exits with code 0 when every query succeeds, with code 1 when any query
fails, and with code 2 on a usage error.

### Configuration file

`--config` names one YAML file. The file holds only deployment settings, never
the workload or the plan. A typical file sets the address, where data comes from,
the database AsapDB sits in front of, and the data directory:

```yaml
listen:
  http: 0.0.0.0:8088
data_sources:
  - type: prometheus_remote_write
existing_database:
  type: prometheus
  url: http://prometheus:9090
  ingest_through: existing_database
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
- A flag overrides the file.

Two common settings have their own flags: `--listen` and `--data-dir`. Every
other setting is reachable through `--set`, which takes the setting's name in the
file:

```sh
asapdb serve --workload workload.json --config asapdb.yaml \
  --set threads.ingest=8 \
  --set existing_database.url=http://prometheus:9090
```

`--set` reads the value as YAML.

The [appendix](#appendix-server-flags-to-configuration-keys) lists every
setting.

#### Which settings belong in the file

Who has enough information to choose a value decides where the setting goes:

| Kind | Who chooses the value | Where it is | Examples |
|---|---|---|---|
| Basic | Only the user can | The file, and the quickstart | Addresses, the data directory, `data_sources`, `existing_database` |
| Resources and trade-offs | AsapDB chooses a default, and the user can change it | The file, and an "Advanced" section of the docs | Threads, memory limits, how late a sample may arrive, how often files are synced to disk |
| Internal | Developers | Only the code, where tests and benchmarks can change it | Batch sizes, the time one view file covers |

One question separates the last two kinds: **can one sentence tell a user when to
change the setting?**

- `storage.view_cache_max_bytes`: yes. "Lower it when the machine runs out of
  memory; queries then get slower." It belongs in the file.
- The number of samples grouped before they are added to views: no. Only a
  benchmark can find a good value. It stays in the code.

The docs give that sentence, with the cost of the change, for every advanced
setting. Developers choose the internal values with benchmarks. If the best value
depends on the machine or the workload, AsapDB should choose it automatically.

#### `data_sources`: where data comes from

`data_sources` lists one or more sources. The server accepts data only from the
listed sources, and answers 404 on the path of another one. The default is
`prometheus_remote_write` alone. Each type may be listed once.

| Type | Data arrives through |
|---|---|
| `prometheus_remote_write` | `POST /api/v1/write` |
| `victoriametrics_remote_write` | `POST /api/v1/import` |
| `otlp` | `POST /v1/metrics`, optionally gRPC |
| `file` | A CSV or JSON-lines file |

Some types have more settings:

```yaml
data_sources:
  - type: otlp
    grpc_listen: 0.0.0.0:4317
    promote_resource_attributes: [host.name, region]
  - type: file
    path: data.csv
    format: csv
    metric: cpu_usage
    value_column: value
    label_columns: [host, region]
    timestamp_column: ts
```

The server reads a `file` source once, at startup, after the plan is ready. The
server answers queries while it reads the file. A row that does not parse stops
the server, as today.

A collector sends its views over OTLP. Passing `--collector-views` without
an `otlp` source is therefore an error, which `check` also reports.

A `clickhouse_http` source, which would accept ClickHouse inserts, is future work
([#1049](https://github.com/ProjectASAP/AsapDB/issues/1049)).

#### `existing_database`: the database AsapDB sits in front of

`existing_database` selects the deployment mode:

- **Standalone**, without it: AsapDB is the only database, and the server refuses
  the queries the plan does not answer.
- **Drop-in**, with it: AsapDB sends those queries to the existing database.

```yaml
existing_database:
  type: victoriametrics
  url: http://victoriametrics:8428
  ingest_through: asapdb
```

`ingest_through` says which database your data sources send samples to:

| `ingest_through` | Path of the samples | Example |
|---|---|---|
| `asapdb` | data sources → AsapDB → existing database | An agent writes to AsapDB, which writes every sample on to VictoriaMetrics |
| `existing_database` | data sources → existing database → AsapDB | Prometheus scrapes its targets and sends AsapDB a copy with `remote_write` |

`ingest_through` has no default, because AsapDB cannot detect the path. A wrong
guess would leave samples out of the existing database, or write them twice. If
the setting is missing, `check` and `serve` fail and explain both values.

| Type | Queries | `ingest_through: asapdb` |
|---|---|---|
| `prometheus` | PromQL | not supported yet |
| `victoriametrics` | PromQL | supported, with `prometheus_remote_write` as the only data source |
| `clickhouse` | SQL | not supported yet |

An unsupported combination is an error. So is a type whose query language is not
the workload's: that database could not answer any of the workload's queries. One
database is enough because all queries in a workload share one language.

For `prometheus` and `victoriametrics`, AsapDB also passes on every request it
does not serve itself, such as `/api/v1/labels`, which Grafana needs. The one
exception is a path on which the database would take samples that bypass AsapDB.
The server answers 404 on the path of a data source that `data_sources` does not
list, and on the other names that Prometheus and VictoriaMetrics have for it. With
`ingest_through: asapdb`, it also does so for the write formats of VictoriaMetrics
that AsapDB does not read, such as CSV.

Each type also takes `timeout_seconds`, and `clickhouse` takes `database`. With
`ingest_through: asapdb`, two more settings limit the samples waiting to be
written: `write_queue_max_bytes` and `max_concurrent_writes`. At startup, `serve` logs
a warning if the database does not answer, but still starts, because a database
that is down may come back.

### Planning at startup

`serve` takes either `--workload` or `--plan`. Given a workload, the server plans
the workload. Given a plan, the server uses the plan as it is. Passing both, or
neither, is an error. A plan already contains the workload's
queries, so a workload next to a plan adds nothing, and the plan could be stale
or made for another workload.

A plan file also records which metrics the workload declares as never negative,
such as counters. The server refuses negative samples of those metrics, because
the plan's accuracy guarantees rely on the declaration
([#1050](https://github.com/ProjectASAP/AsapDB/issues/1050)).

The server saves the plan it makes in `data_dir`, by default `asapdb-data` in the
current directory. A restart reuses the saved
plan if the workload, the `planning` settings, `query.result_cache` and the AsapDB
version, including its git commit, are unchanged. `query.result_cache` counts
because the planner keeps less history when final answers are cached. Otherwise,
the server plans again. A build with uncommitted changes, or one that does
not know its commit, always plans again: its version does not say which code it
contains. Reuse matters because the server
discards its stored views when the plan changes.

The server opens its port before it plans. Until the plan is ready, `status`
reports `planning`, and the server refuses data and queries with HTTP status
503. Prometheus keeps the refused samples and sends them again.

[#1048](https://github.com/ProjectASAP/AsapDB/issues/1048) tracks the code
changes.

If planning fails, the server exits with the planner's error. The server never
falls back to an older plan, because an older plan may not answer the new
queries.

## Decisions

A maintainer has chosen each option below.

- **Chosen: one executable.** One executable is simpler to build, install and
  keep consistent. A separate small client, without the planner and the engine,
  was postponed because it only saves download size. The client can be split off
  later without changing any subcommand.
- **Chosen: a file is a data source.** `type: file` replaces `--ingest-file`, so
  every source is configured the same way. `asapdb-cli import` is removed because
  its purpose was unclear.
- **Chosen: only listed data sources are accepted.** The configuration file then
  shows exactly where data can come from. Accepting every HTTP source, as today,
  was rejected because `data_sources` would not show what the server accepts.
- **Chosen: one setting describes the existing database.** `query_fallback` for
  queries and `--raw-store-url` for samples were rejected because they could name
  two databases, and then only one of them would get the queries.
- **Chosen: `ingest_through` names the database that gets the samples first.** A
  setting such as `forward_samples: true` was rejected because it describes what
  AsapDB does, and not how the user's system is connected. A separate drop-in
  command or flag was rejected because it could contradict the file.
- **Chosen: forwarding is off by default.** The legacy ASAPQuery engine had the
  same default. Today's default forwards to `localhost:9090`, which the user may
  not run.
- **Chosen: `serve` can plan.** First use needs one command fewer. Requiring a
  plan file was rejected; users who want a reviewed, fixed plan can still
  pass `--plan`.
- **Chosen: a restart reuses the saved plan.** Planning again on every start was
  rejected because a different plan would discard the stored views.
- **Chosen: the configuration file does not name the workload or the plan.** One
  file can then serve many workloads, and one workload can be planned for many
  deployments. Optional `workload` and `plan` keys were rejected because a flag
  and the file could then name different workloads.
- **Chosen: `--collector-views` is a flag, not a configuration key.** The file
  belongs to one plan, so a configuration that named it would work with only that
  plan.
- **Chosen: each input file has its own flag.** `asapdb plan workload.json` and
  `asapdb plan asapdb.yaml` were rejected because one argument would then stand
  for two kinds of file.
- **Chosen: passing both a workload and a plan is an error.** Using the plan when
  both are passed was rejected because the server could then run a stale or
  incorrect plan for the workload.
- **Chosen: the port opens before planning.** Users can then tell a planning
  server from a stopped one. Opening the port after planning is simpler, but was
  rejected because `status` would report `unreachable` while the server plans.
- **Chosen: collector views stay in `plan`.** A separate `collector-views`
  command was rejected because the collector views file is an output of
  planning.
- **Chosen: `check` is a separate command.** `asapdb --help` then lists
  validation as its own task. `serve --check` would do the same work.
- **Chosen: `check` does not plan.** `check` then stays fast and needs no other
  server. To test planning, the user runs `asapdb plan`.
- **Chosen: `serve` only warns about an unreachable database.** The server can
  still answer planned queries. Refusing to start, as the legacy ASAPQuery
  engine did, would tie the server's start to another system.
- **Chosen: some keys get clearer names than their flags.** The name says whether
  a setting is a limit, and in which unit. For example, `result_cache_bytes`
  becomes `result_cache_max_bytes`, and `value_col` becomes `value_column`, as in
  the file that `sql_tables` names. Renaming later would break users' files.
- **Chosen: internal settings stay out of the file.** An `internal` section was
  rejected because users would come to depend on it, and the values could then no
  longer change freely. Hidden environment variables were rejected because nobody
  could see that one was in effect.
- **Chosen: tuning settings use `--set`.** One flag per setting would keep
  `serve --help` as long as today.
- **Chosen: no positional arguments.** Every input has a named flag, so a command
  shows what each value is. `asapdb query '<query>'` was rejected for this
  reason, although it is shorter to type.
- **Chosen: calibration is `asapdb plan --calibrate <file>`.** Its only result is
  an input of `asapdb plan`, so a separate `asapdb calibrate` command was
  rejected.
- **Chosen: old names get no aliases.** Aliases would keep two sets of names in
  the docs and tests.
- **Chosen: `plan` accepts `--config`.** Accepting only a workload was rejected
  because the preview could then differ from the server's plan.
- **Chosen: `/api/v1/import` is fixed in a separate change.** AsapDB accepts
  compressed Remote Write data on the path, while VictoriaMetrics accepts [JSON
  lines](https://docs.victoriametrics.com/victoriametrics/single-server-victoriametrics/).
  A user who follows the VictoriaMetrics docs gets an error.

## Open questions

- **Should AsapDB pass write and delete requests on to the existing database?**
  It does for now, as today's forward mode does.
  [#1301](https://github.com/ProjectASAP/AsapDB/issues/1301) will decide.
- **What is the format of a batch query file?**
  [#1047](https://github.com/ProjectASAP/AsapDB/issues/1047) will decide.
- **Where does AsapDB itself store raw samples?** `existing_database` settles how
  AsapDB uses an external store.
  [#1051](https://github.com/ProjectASAP/AsapDB/issues/1051) will decide the
  rest.

## Future improvements

- **`asapdb-client`:** a small executable with only `query` and `status`, for
  machines that talk to a server but never plan or serve.
- **`asapdb backfill`:** a command that loads historical data from a file into a
  running server. The server may drop old samples today, so the server must
  first learn to accept them.
- **`clickhouse_http` data source:** ClickHouse inserts as a way to send data
  ([#1049](https://github.com/ProjectASAP/AsapDB/issues/1049)).

## Appendix: server flags to configuration keys

The [CLI reference](../cli-reference/index.md) gives the default and meaning of
each flag. The CLI reference must be updated to describe the configuration keys
when the configuration file is implemented.

A `--no-...` flag becomes a key with the opposite meaning, whose default is
`true`. These flags have no key:

- `--workload`, `--plan` and `--collector-views`: they stay flags of `asapdb serve`.
- `--no-forward`: leaving out `existing_database` has the same effect.
- `--measured-operation-costs`: the `cost_inputs` file already has a field for the
  measured costs. `asapdb plan` drops this flag too.
- The flags below, which are
  [internal settings](#which-settings-belong-in-the-file). The server keeps
  today's defaults.

| Removed flag | What it sets |
|---|---|
| `--no-label-pushdown` | Read every series and filter by label later, for comparison |
| `--no-shared-results` | Compute a result that several queries share once per query, for comparison |
| `--view-read` | The system call that reads view files |
| `--view-segment-ms` | How much time one view file covers |
| `--push-batch-samples`, `--push-batch-max-ms` | How many samples are grouped before they are added to views |
| `--query-time-results-retention-ms` | How long shared query results are kept; `shared_results_max_bytes` still limits their memory |
| `--ingest-batch-size` | Rows of a file handed to the engine at once |
| `--max-persist-backlog-bytes` | Nothing: windows waiting to be written beyond it are only counted in a metric |

**Top level**

| Flag today | Key |
|---|---|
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
| `--ignore-accuracy-guarantees` | `ignore_accuracy_guarantees` |

**`listen`**

| Flag today | Key |
|---|---|
| `--listen` | `http` |

**`data_sources`, `type: otlp`**

| Flag today | Key |
|---|---|
| `--otlp-grpc-listen` | `grpc_listen` |
| `--otlp-promote-resource-attributes` | `promote_resource_attributes` |

`asapdb plan` keeps `--otlp-promote-resource-attributes`, which it writes into
the collector views file.

**`data_sources`, `type: file`**

| Flag today | Key |
|---|---|
| `--ingest-file` | `path` |
| `--ingest-file-advance-watermark` | `close_windows_at_end_of_file` |
| `--ingest-format` | `format` |
| `--ingest-metric-name` | `metric` |
| `--ingest-value-col` | `value_column` |
| `--ingest-label-cols` | `label_columns` |
| `--ingest-timestamp-col` | `timestamp_column` |
| `--ingest-timestamp-unit` | `timestamp_unit` |
| `--ingest-start-ts-ms` | `first_row_time_ms` |
| `--ingest-ts-step-ms` | `time_between_rows_ms` |

**`existing_database`**

| Flag today | Key |
|---|---|
| `--prometheus-url` | `url` |
| `--clickhouse-url` | `url` |
| `--clickhouse-database` | `database` |
| `--forward-timeout-seconds` | `timeout_seconds` |
| `--raw-store-url` | `url`, with `ingest_through: asapdb` |
| `--raw-forward-queue-bytes` | `write_queue_max_bytes` |
| `--raw-forward-concurrency` | `max_concurrent_writes` |

**`ingest`**

| Flag today | Key |
|---|---|
| `--allowed-lateness-ms` | `allowed_lateness_ms` |
| `--max-future-ms` | `max_future_ms` |
| `--stream-start-ms` | `first_sample_timestamp_ms` |
| `--max-queued-samples` | `max_queued_samples_per_thread` |
| `--max-precompute-backlog` | `max_queued_windows` |

**`storage`**

| Flag today | Key |
|---|---|
| `--view-dir` | `data_dir` |
| `--no-view-persistence` | `persist_views` |
| `--view-retention-margin-ms` | `extra_retention_ms` |
| `--view-sync-interval-ms` | `view_sync_interval_ms` |
| `--view-cache-max-bytes` | `view_cache_max_bytes` |
| `--view-cache-idle-ms` | `view_cache_retention_period_ms` |

`data_dir` replaces `--view-dir` with the parent directory: views move to
`data_dir/views/`.

**`query`**

| Flag today | Key |
|---|---|
| `--no-result-cache` | `result_cache` |
| `--result-cache-bytes` | `result_cache_max_bytes` |
| `--query-time-results-max-bytes` | `shared_results_max_bytes` |

**`precompute`**

| Flag today | Key |
|---|---|
| `--precompute-mode` | `mode` |
| `--precompute-memory-budget-bytes` | `max_memory_bytes` |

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
| `--run-memory-limit-bytes` | `max_memory_bytes_per_run` |
