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

The settings of a server are in the
[configuration file reference](configuration.md).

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

Runs a server: it ingests samples, keeps the plan's views, and answers
queries. Given a workload, the server
[plans it at startup](../user-guide/operate/configuration.md#planning-at-startup).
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
| `--workload <WORKLOAD>` |  | The workload file (JSON): the queries to answer and what is known about the data |
| `--plan <PLAN>` |  | The plan file (`asapdb plan --out`), used as it is |
| `--collector-views <COLLECTOR_VIEWS>` |  | The collector-views file `asapdb plan --collector-views` wrote for the plan: its views are built by the collector, whose states arrive over OTLP; every other view is built here, from raw samples. Needs an `otlp` data source. The metrics the file marks as read raw here must be written here too, on any data source |

### Settings

| Flag | Default | Description |
|---|---|---|
| `--config <CONFIG>` |  | The configuration file (YAML); a setting it leaves out takes its default |
| `--set <KEY=VALUE>` |  | Set one setting, named as in the configuration file, over the file: `threads.ingest=8`. The value is read as YAML. Repeatable |
| `--listen <ADDRESS>` |  | The address of every HTTP route (`listen.http`) |
| `--data-dir <DIRECTORY>` |  | The directory the server keeps its files in (`storage.data_dir`) |

### Raw store

| Flag | Default | Description |
|---|---|---|
| `--raw-store-url <RAW_STORE_URL>` |  | Forward mode: also deliver every accepted Remote Write request to this raw store (a VictoriaMetrics single-node base URL), which answers every query the plan does not, in place of `query_fallback`, and every other API path. Needs `prometheus_remote_write` to be the only data source |
| `--raw-forward-queue-bytes <RAW_FORWARD_QUEUE_BYTES>` | `268435456` | Forward mode: bytes of Remote Write bodies queued or in flight to the raw store beyond which writes are refused with 503 |
| `--raw-forward-concurrency <RAW_FORWARD_CONCURRENCY>` | `4` | Forward mode: Remote Write requests delivered to the raw store at once |

<!-- generated:end -->

## `asapdb check`

```text
asapdb check [--workload <WORKLOAD> | --plan <PLAN>] [--config <CONFIG>] [OPTIONS]
```

Checks that the files and settings `asapdb serve` would start from can be
parsed and are valid. It needs at least one of the three files. It exits
with code 0 when it finds no error; otherwise it prints the error and exits
with code 1.

`check` does not plan, open the data directory or a `file` source, or contact
another server, so `serve` can still fail, for example when planning fails.

```sh
asapdb check --workload workload.json --config asapdb.yaml
```

<!-- generated:start asapdb check -->
### Input

| Flag | Default | Description |
|---|---|---|
| `--workload <WORKLOAD>` |  | The workload file (JSON): the queries to answer and what is known about the data |
| `--plan <PLAN>` |  | The plan file (`asapdb plan --out`), used as it is |
| `--collector-views <COLLECTOR_VIEWS>` |  | The collector-views file `asapdb plan --collector-views` wrote for the plan: its views are built by the collector, whose states arrive over OTLP; every other view is built here, from raw samples. Needs an `otlp` data source. The metrics the file marks as read raw here must be written here too, on any data source |

### Settings

| Flag | Default | Description |
|---|---|---|
| `--config <CONFIG>` |  | The configuration file (YAML); a setting it leaves out takes its default |
| `--set <KEY=VALUE>` |  | Set one setting, named as in the configuration file, over the file: `threads.ingest=8`. The value is read as YAML. Repeatable |
| `--listen <ADDRESS>` |  | The address of every HTTP route (`listen.http`) |
| `--data-dir <DIRECTORY>` |  | The directory the server keeps its files in (`storage.data_dir`) |

### Raw store

| Flag | Default | Description |
|---|---|---|
| `--raw-store-url <RAW_STORE_URL>` |  | Forward mode: also deliver every accepted Remote Write request to this raw store (a VictoriaMetrics single-node base URL), which answers every query the plan does not, in place of `query_fallback`, and every other API path. Needs `prometheus_remote_write` to be the only data source |
| `--raw-forward-queue-bytes <RAW_FORWARD_QUEUE_BYTES>` | `268435456` | Forward mode: bytes of Remote Write bodies queued or in flight to the raw store beyond which writes are refused with 503 |
| `--raw-forward-concurrency <RAW_FORWARD_CONCURRENCY>` | `4` | Forward mode: Remote Write requests delivered to the raw store at once |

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
| `--workload <WORKLOAD>` |  | The workload file (JSON): the queries to answer and what is known about the data |
| `--from-plan <FROM_PLAN>` |  | A plan this command wrote before, in place of planning `--workload`: only its collector views are written |

### Collector

| Flag | Default | Description |
|---|---|---|
| `--collector-capabilities <COLLECTOR_CAPABILITIES>` |  | What the collector runs (`asap-collector --print-capabilities`): the views it can build in place of the data plane |
| `--collector-views <COLLECTOR_VIEWS>` |  | Where to write the collector-views file the collector and the data plane (`--collector-views`) load |
| `--otlp-promote-resource-attributes <OTLP_PROMOTE_RESOURCE_ATTRIBUTES>` |  | OTLP resource attributes, by their OTLP names, that are labels of every series of their resource (comma-separated), as Prometheus' `otlp.promote_resource_attributes`: written to the collector-views file, which the collector and the data plane's OTLP path both read. Without it, a resource gives only `job` (from `service.namespace` and `service.name`) and `instance` (from `service.instance.id`) |

### Settings

| Flag | Default | Description |
|---|---|---|
| `--config <CONFIG>` |  | The configuration file (YAML); a setting it leaves out takes its default |
| `--set <KEY=VALUE>` |  | Set one setting, named as in the configuration file, over the file: `threads.ingest=8`. The value is read as YAML. Repeatable |
| `--deployment-capabilities <FILE>` |  | The deployment capabilities (`planning.deployment_capabilities`) |
| `--cost-inputs <FILE>` |  | The cost inputs (`planning.cost_inputs`) |
| `--measured-operation-costs <FILE>` |  | The measured cost of each operation (`planning.measured_operation_costs`) |
| `--ignore-accuracy-guarantees` | off | Compare plans on cost alone (`planning.ignore_accuracy_guarantees`) |
| `--sql-tables <FILE>` |  | The tables a SQL workload reads (`planning.sql_tables`) |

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

### Settings

| Flag | Default | Description |
|---|---|---|
| `--cores <CORES>` |  | The cores the server's default thread counts are taken from (default: this host's) |
| `--config <CONFIG>` |  | The configuration file (YAML); a setting it leaves out takes its default |
| `--set <KEY=VALUE>` |  | Set one setting, named as in the configuration file, over the file: `threads.ingest=8`. The value is read as YAML. Repeatable |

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
| `not ready` | 3 | Answers HTTP, still loading the plan and the stored views, or engine stopped |
| `unreachable` | 4 | No HTTP answer |

Any other failure, such as an answer from a server that is not AsapDB,
exits with code 1. For a server that has installed its plan, it also prints the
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
