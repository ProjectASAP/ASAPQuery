# CLI Reference

Every command and flag of `asapdb`.

| Command | Purpose |
|---|---|
| [`asapdb serve`](#asapdb-serve) | Run a server |
| [`asapdb check`](#asapdb-check) | Check that files and settings are valid |
| [`asapdb plan`](#asapdb-plan) | Plan a workload |
| [`asapdb explain`](#asapdb-explain) | Show which threads run each part of a plan, and when |
| [`asapdb status`](#asapdb-status) | Show the state of a server |
| [`asapdb query`](#asapdb-query) | Send one query to a server |

The settings of a server are in the
[configuration file reference](configuration.md). The
[glossary](../user-guide/concepts/glossary.md) explains the terms used below: view,
window, series, watermark, collector, raw samples, accuracy target and existing
database.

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
asapdb serve (--workload <WORKLOAD> | --plan <PLAN>) [OPTIONS]
```

Runs a server. It takes in samples, computes the views of its plan, and answers
queries from them. Given a workload, the server
[plans it at startup](../user-guide/operate/configuration.md#planning-at-startup):
until the plan is ready, writes and queries get 503. If planning fails, the
server prints the reason and exits with code 1. The server prints nothing but
its log; `asapdb status` shows how it is doing.
The routes are listed in the [API reference](../api-reference/index.md), and
the settings in the [configuration file reference](configuration.md).

```sh
asapdb serve --workload workload.json
asapdb serve --plan plan.json --config asapdb.yaml --set threads.ingest=8
```

<!-- generated:start asapdb serve -->
### Input

| Flag | Default | Description |
|---|---|---|
| `--workload <WORKLOAD>` |  | The workload file (JSON): the queries that AsapDB must answer, and what you know about the data |
| `--plan <PLAN>` |  | A plan file that `asapdb plan --out` wrote. `serve` uses it as it is and does not plan |
| `--collector-views <COLLECTOR_VIEWS>` |  | The file that `asapdb plan --collector-views` wrote. It says which views of the plan the collector computes and sends over OTLP, so the server needs an `otlp` data source. The server computes all other views itself and needs samples for them: send it those of each metric for which the file says `true` under `backend_reads_raw`. The file fits only the plan it was written for. With `--plan`, `serve` and `check` compare it with that plan. With `--workload`, only `serve` can compare it, once it has planned, and it stops if the plan is another one |

### Settings

| Flag | Default | Description |
|---|---|---|
| `--config <CONFIG>` |  | The configuration file (YAML). A setting that the file leaves out takes its default |
| `--set <KEY=VALUE>` |  | Set one setting. This overrides the configuration file. The name is the one in the file, for example `threads.ingest=8`, and the value is read as YAML. The name can also be a whole group, such as `existing_database`: the value then replaces the group, and settings that it leaves out take their defaults. You can give this flag several times |
| `--listen <ADDRESS>` |  | The address and port of the server (the setting `listen.http`) |
| `--data-dir <DIRECTORY>` |  | The directory in which the server keeps its files (the setting `storage.data_dir`) |

<!-- generated:end -->

## `asapdb check`

```text
asapdb check [--workload <WORKLOAD> | --plan <PLAN>] [--config <CONFIG>] [OPTIONS]
```

Checks that a configuration, a workload or a plan can be read and is valid,
without starting a server. It needs at least one of the three files. It exits
with code 0 when it finds no error; otherwise it prints the error and exits
with code 1.

`check` does not plan, open the data directory, read a `file` data source, or contact
another server, so `serve` can still fail, for example when planning fails.

```sh
asapdb check --workload workload.json --config asapdb.yaml
```

<!-- generated:start asapdb check -->
### Input

| Flag | Default | Description |
|---|---|---|
| `--workload <WORKLOAD>` |  | The workload file (JSON): the queries that AsapDB must answer, and what you know about the data |
| `--plan <PLAN>` |  | A plan file that `asapdb plan --out` wrote. `serve` uses it as it is and does not plan |
| `--collector-views <COLLECTOR_VIEWS>` |  | The file that `asapdb plan --collector-views` wrote. It says which views of the plan the collector computes and sends over OTLP, so the server needs an `otlp` data source. The server computes all other views itself and needs samples for them: send it those of each metric for which the file says `true` under `backend_reads_raw`. The file fits only the plan it was written for. With `--plan`, `serve` and `check` compare it with that plan. With `--workload`, only `serve` can compare it, once it has planned, and it stops if the plan is another one |

### Settings

| Flag | Default | Description |
|---|---|---|
| `--config <CONFIG>` |  | The configuration file (YAML). A setting that the file leaves out takes its default |
| `--set <KEY=VALUE>` |  | Set one setting. This overrides the configuration file. The name is the one in the file, for example `threads.ingest=8`, and the value is read as YAML. The name can also be a whole group, such as `existing_database`: the value then replaces the group, and settings that it leaves out take their defaults. You can give this flag several times |
| `--listen <ADDRESS>` |  | The address and port of the server (the setting `listen.http`) |
| `--data-dir <DIRECTORY>` |  | The directory in which the server keeps its files (the setting `storage.data_dir`) |

<!-- generated:end -->

## `asapdb plan`

```text
asapdb plan --workload <WORKLOAD> [-o <PLAN>] [OPTIONS]
asapdb plan --from-plan <PLAN> --collector-capabilities <CAPS> --collector-views <OUT>
```

Plans a [workload](../api-reference/formats/workload-file.md) and prints a
summary: the views the server would keep, how it would answer each query,
the predicted cost, and the facts about the data that the workload does not
give, such as the size of the values, with what the planner took instead. Add
such a fact to the workload if you know it; the plan can then fit better. The
cost is a number for comparing plans, not a bill or a measured time
([Cost](../user-guide/concepts/cost.md)). `-o` also writes the [plan](../api-reference/formats/plan-file.md),
which `asapdb serve --plan` runs. It fails when no plan meets the
workload's requirements.

With `--collector-capabilities`, it also writes which views of the plan the
collector computes, for `asapdb serve --collector-views` and for the collector.
With `--from-plan`, nothing is planned: the command only writes that file, for a
plan saved earlier.

```sh
# Print the summary only.
asapdb plan --workload docs/examples/planner-layering-example1.json

# Also save the plan and the cost report.
asapdb plan --workload docs/examples/planner-layering-example1.json \
  -o plan.json --cost-report cost.json

# Write the collector views of a plan saved earlier.
asapdb plan --from-plan plan.json \
  --collector-capabilities caps.json --collector-views views.json
```

<!-- generated:start asapdb plan -->
### Inputs

| Flag | Default | Description |
|---|---|---|
| `--workload <WORKLOAD>` |  | The workload file (JSON): the queries that AsapDB must answer, and what you know about the data |
| `--from-plan <FROM_PLAN>` |  | Do not plan anything. Instead, read this plan file, which `asapdb plan --out` wrote, and write only the part of the plan that the collector computes |

### Collector

| Flag | Default | Description |
|---|---|---|
| `--collector-capabilities <COLLECTOR_CAPABILITIES>` |  | A file that says which views the collector can compute. `asap-collector --print-capabilities` writes it |
| `--collector-views <COLLECTOR_VIEWS>` |  | Where to write the file that says which views the collector computes. Give this file to the collector and to `asapdb serve`, whose flag `--collector-views` reads it |
| `--otlp-promote-resource-attributes <OTLP_PROMOTE_RESOURCE_ATTRIBUTES>` |  | An OpenTelemetry sender describes itself with resource attributes, such as `service.name` or `k8s.namespace.name`. The attributes that you list here, separated by commas, become labels of every series, as with the setting `promote_resource_attributes` of an `otlp` data source, which `plan` does not read. `plan` writes the list to the `--collector-views` file, so that the collector and the server use the same labels |

### Settings

| Flag | Default | Description |
|---|---|---|
| `--config <CONFIG>` |  | The configuration file (YAML). A setting that the file leaves out takes its default |
| `--set <KEY=VALUE>` |  | Set one setting. This overrides the configuration file. The name is the one in the file, for example `threads.ingest=8`, and the value is read as YAML. The name can also be a whole group, such as `existing_database`: the value then replaces the group, and settings that it leaves out take their defaults. You can give this flag several times |
| `--deployment-capabilities <FILE>` |  | Limit what the planner may choose. This file says whether it may use raw samples, and which kinds of sketches, which are small summaries that give approximate answers (the setting `planning.deployment_capabilities`) |
| `--cost-inputs <FILE>` |  | A file with the numbers by which the planner compares plans: the price of CPU work, memory and disk, the speed of the machine, and the measured time of each operation (the setting `planning.cost_inputs`) |
| `--ignore-accuracy-guarantees` | off | Take the cheapest plan, even if it is not proven to meet the accuracy targets (the setting `planning.ignore_accuracy_guarantees`) |
| `--sql-tables <FILE>` |  | A file with the tables that the SQL queries read. A workload with SQL queries needs it (the setting `planning.sql_tables`) |

### Outputs

| Flag | Default | Description |
|---|---|---|
| `-o, --out <OUT>` |  | Where to write the plan. `asapdb serve --plan` reads this file |
| `--cost-report <COST_REPORT>` |  | Where to write the predicted cost of the plan (JSON): its CPU, memory and disk, for each step and each query |

<!-- generated:end -->

## `asapdb explain`

```text
asapdb explain --plan <PLAN> [OPTIONS]
```

Shows which threads run each part of a saved plan, and when. AsapDB splits a
plan into tasks. Several tasks can run at the same time, and one task can be
split into copies that each work on a part of the data. Use it before you change
the `threads` settings or choose a machine: it shows what can run at the same time
and what has to wait.

The HTML page opens without a network. Its Timeline tab shows what each thread
does while a few windows pass, where a thread waits for another, and which views
each query reads. It shows the order of the work, not measured times. Its Tasks
tab shows the steps of each task. The same is available as text
(`--format timeline-text` and `--format text`) and as JSON.

```sh
asapdb explain --plan plan.json
asapdb explain --plan plan.json --cores 16 --format json
asapdb explain --plan plan.json --format html -o plan.html
```

<!-- generated:start asapdb explain -->
### Input

| Flag | Default | Description |
|---|---|---|
| `--plan <PLAN>` | required | The plan file that `asapdb plan --out` wrote |

### Settings

| Flag | Default | Description |
|---|---|---|
| `--cores <CORES>` |  | How many CPU cores the server has. The default numbers of threads depend on it. Default: the cores of this machine |
| `--config <CONFIG>` |  | The configuration file (YAML). A setting that the file leaves out takes its default |
| `--set <KEY=VALUE>` |  | Set one setting. This overrides the configuration file. The name is the one in the file, for example `threads.ingest=8`, and the value is read as YAML. The name can also be a whole group, such as `existing_database`: the value then replaces the group, and settings that it leaves out take their defaults. You can give this flag several times |

### Output

| Flag | Default | Description |
|---|---|---|
| `--format <text\|timeline-text\|json\|html>` | `text` | What to print. Values: `text`: The tasks and their steps, as text; `timeline-text`: A timeline as text: what each thread does while a few windows pass. It shows the order of the work, not measured times; `json`: All of it as JSON (`asapdb-parallelism/v1`); `html`: The tasks and the timeline as one HTML page, which opens without a network. |
| `-o, --out <OUT>` |  | The file to write to. Default: standard output |

<!-- generated:end -->

## `asapdb status`

```text
asapdb status [--server <URL>]
```

The first line says the state of the server. Each state has its own exit code:

| State | Exit code | Meaning |
|---|---|---|
| `running` | 0 | The server accepts samples and queries |
| `planning` | 5 | The server is making its plan |
| `not ready` | 3 | The server is loading its plan and the stored views. If it stays in this state, or enters it after `running`, a part of the server has failed: see its log |
| `unreachable` | 4 | No server answers at this URL |

Any other failure, such as an answer from a server that is not AsapDB,
exits with code 1. When the server has its plan, `status` also prints:

- the plan's id and its queries;
- `watermark`: the time up to which AsapDB expects no more samples;
- `windows waiting`: how many ended windows wait until their views are computed;
- `samples received`: how many samples the server received since it started, by
  what happened to them, for example how many arrived too late;
- `stored raw samples`: how many samples the server holds because the plan reads
  them directly.

```sh
asapdb status
asapdb status --server http://10.0.0.5:8088 --timeout 5
```

<!-- generated:start asapdb status -->
### Server

| Flag | Default | Description |
|---|---|---|
| `--server <SERVER>` | `http://localhost:8088` | The URL of the server |
| `--timeout <TIMEOUT>` | `30` | How long, in seconds, one request to the server may take. Connecting may take at most 5 of them |

<!-- generated:end -->

## `asapdb query`

```text
asapdb query --query-string <QUERY> [--time <T> | --start <S> --end <E> --step <D>] [OPTIONS]
```

Sends one query to a running server and prints its answer. PromQL goes to
`/api/v1/query` (an instant query, at `--time`) or `/api/v1/query_range`
(a range query); SQL goes to `/clickhouse/query`. The answer prints as a
table: for PromQL, one column per label, then `time` and `value` (`(no series)`
when there is none); for SQL, the columns of the query, without their names.
`--format json` prints the body of the server's response instead.
Who answered goes to standard error: the plan, the existing
database, or nobody when the server refused the query. When the answer is for an
earlier time than you asked for
([why](../api-reference/index.md#the-time-of-an-answer)), a second line names that
time. It exits with code 1, and the server's reason, when the query fails.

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
| `--query-string <QUERY_STRING>` | required | The text of the query |
| `--language <promql\|sql>` | `promql` | The language of the query. Values: `promql`: PromQL; `sql`: ClickHouse SQL. |
| `--time <TIME>` |  | PromQL: the time to answer the query for (Unix time in seconds, or RFC 3339). AsapDB answers for the last time at or before it that is ready. Default: now, by the server's clock |
| `--start <START>` |  | PromQL: the first time of a range (Unix time in seconds, or RFC 3339) |
| `--end <END>` |  | PromQL: the last time of a range (Unix time in seconds, or RFC 3339) |
| `--step <STEP>` |  | PromQL: the time between two points of a range, in seconds or as a duration such as `15s` |

### Output

| Flag | Default | Description |
|---|---|---|
| `--format <table\|json>` | `table` | How to print the answer. Values: `table`: A table. For PromQL, it has one column per label, then `time` and `value`. For SQL, it has the columns of the query, without their names; `json`: The body of the server's response, unchanged. For SQL, this is not JSON but text with tabs between the columns. |

### Server

| Flag | Default | Description |
|---|---|---|
| `--server <SERVER>` | `http://localhost:8088` | The URL of the server |
| `--timeout <TIMEOUT>` | `30` | How long, in seconds, one request to the server may take. Connecting may take at most 5 of them |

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
