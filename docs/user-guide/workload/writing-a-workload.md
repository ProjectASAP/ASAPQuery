# Writing a workload

How to write the workload file for your own queries.

A workload file lists the queries AsapDB should answer fast, how often
each is asked, how accurate each answer must be, and what is known about
your data ([Workload](../concepts/workload.md)). Every field is listed in
the [workload file format](../../api-reference/formats/workload-file.md);
this page walks through writing one.

<details class="tip" markdown>
<summary>Using a coding agent (Claude Code, Codex, OpenCode)? Paste this prompt; it drafts the workload from your dashboards and rule files into a new directory.</summary>

A coding agent can draft the file from your Grafana dashboards and
Prometheus rule files. Start it in your AsapDB checkout, give it this
prompt, and add the paths of your files.

Before you do, know what it does:

- A hosted coding agent sends the files it reads, your dashboards and
  rules among them, to its model provider. Use one your organization
  allows for these files.
- It writes its files into a new directory, `./asapdb-workload/`, and the
  prompt tells it never to overwrite an existing file.
- If `asapdb-cli` is not built, building it (`cargo build`) downloads Rust
  crates from crates.io; the prompt tells the agent to ask you first.

<!-- include: docs/_includes/prompts/write-a-workload.txt -->
```text
You are helping me write an AsapDB workload file: the queries AsapDB should
answer fast, how accurate each answer must be, and what is known about the
data. Work in the AsapDB repository checkout I am in.

Rules:
- Write only into a new directory, ./asapdb-workload/, and never overwrite
  a file that already exists. Do not change my dashboard or rule files.
- Do not upload, post or publish my files, queries or metric names
  anywhere.
- Run only these commands: commands that read my files, `asapdb-cli plan`
  and `asapdb-cli check` as written below, and, if `asapdb-cli` is not on
  my PATH, `cargo build --release -p asapdb-cli`, which builds it as
  target/release/asapdb-cli. That build downloads Rust crates from
  crates.io; tell me before you run it. Ask me before running anything
  else.

Steps:
1. Read the Grafana dashboard JSON files and Prometheus alerting and
   recording rule files I name. Collect every PromQL expression, written
   out exactly as it is sent. Rank the queries by how often they run: a
   rule's evaluation interval, a panel's refresh interval, and how many
   dashboards repeat the query. Show me the top queries and ask which to
   keep. Check each against docs/user-guide/workload/supported-queries.md
   and tell me which patterns it does not list.
2. Replace dashboard variables, because AsapDB answers a query only when
   its text matches exactly:
   - a variable of mine such as `$service`: ask me which values I use,
     and write one query per value;
   - Grafana's built-in `$__rate_interval` and `$__interval`, which change
     with the panel's zoom: ask me the window to plan for, and suggest at
     least four times the scrape interval, such as `[1m]` for a 15 s
     scrape interval;
   - Grafana's built-in `$__range`, the panel's time range: ask me the
     range I usually look at, and write it out, such as `[1h]`.
3. For each query I keep, ask me briefly how accurate its answer must be:
   exact, or within an error such as "within 1 % of the true value" or
   "within 1 % of the true rank" for a quantile. Read
   docs/user-guide/accuracy-and-cost.md for what each choice means and how
   to write it.
4. For each metric the queries read, ask me what you cannot infer, and
   suggest a value for each: its type (counter, gauge, histogram or
   summary, as the exporter's `# TYPE` says), whether its values can be
   negative, the range of its values (for latencies, for example, 0.001 s
   to 10 s), its rough number of series, and its scrape interval.
5. Write ./asapdb-workload/workload.json in the format of
   docs/api-reference/formats/workload-file.md, following
   docs/user-guide/workload/writing-a-workload.md: one entry per query
   with its refresh interval as `demand`, its accuracy as
   `requirements.accuracy`, and, for a Grafana time-series panel, its time
   range and step as `range_evaluation`; and one `data_workload.sources`
   entry per metric.
6. Validate it, and fix what the commands report:

       asapdb-cli plan --workload asapdb-workload/workload.json --out asapdb-workload/plan.json --report asapdb-workload/report.json
       asapdb-cli check --plan asapdb-workload/plan.json --workload asapdb-workload/workload.json

   Success is `asapdb-cli plan` printing
   `wrote asapdb-workload/plan.json (N queries, M nodes)` with N the
   number of queries, and `asapdb-cli check` printing
   `ok: the server starts with plan ...` followed by every query.
7. Show me a summary of the chosen plan from asapdb-workload/report.json:
   the predicted memory (`predicted_usage.average_memory_bytes` and
   `predicted_usage.peak_memory_bytes`), the predicted cost
   (`cost_per_second`), and every `assumed data fact:` line
   `asapdb-cli plan` printed, so I can correct a wrong guess.
```
<!-- end include -->

The agent asks you about accuracy and about your metrics; the guide below
explains the same choices, so you can check its answers. CI checks
that every `asapdb-cli` command, flag and file the prompt names exists.

</details>

## A minimal workload

One dashboard panel, asked every 30 s, answered exactly:

<!-- include: docs/examples/user-guide/minimal-workload.json -->
```json
{
  "query_workload": {
    "language": "promql",
    "repeating_queries": [
      {
        "query": "sum by (job) (rate(http_requests_total[5m]))",
        "demand": {"fixed_interval_at": {"interval": 30000, "evaluation_phase": 0}},
        "requirements": {"accuracy": {"max_error": 0.0, "failure_probability": 0.0}},
        "predictability": {"predictable": {"known_at": null}}
      }
    ]
  },
  "data_workload": {
    "arrival": {"ingesting": {"rows_per_second": 1000.0}},
    "sources": {
      "http_requests_total": {"series_count": 15000, "sample_interval": 15000,
                              "metric_type": "counter"}
    }
  }
}
```
<!-- end include -->

Plan it and check that the server starts with the plan:

```sh
asapdb-cli plan --workload minimal-workload.json --out plan.json --report report.json
asapdb-cli check --plan plan.json --workload minimal-workload.json
```

`asapdb-cli plan` prints `wrote plan.json (1 queries, …)`, and
`asapdb-cli check` prints `ok: the server starts with plan …` followed by
the plan's queries.

## The queries

`query_workload` holds the queries.

- **`language`**: `"promql"`, or `{"sql": "clickhouse_sql"}` for
  ClickHouse SQL. A SQL workload also needs the tables it reads:
  `asapdb-cli plan --sql-tables tables.json`
  ([ClickHouse](../connectors/clickhouse.md)).
- **`repeating_queries`**: the queries asked again and again, such as
  dashboard panels and alerting rules. Each entry has:
    - **`query`**: the text exactly as it will be sent. AsapDB answers a
      query only when its text matches one of these exactly, so a
      dashboard variable must be written out, one query per value
      ([Limits in v1](v1-limits.md)).
    - **`demand`**: how often it is asked, in milliseconds.
      `{"fixed_interval_at": {"interval": 30000, "evaluation_phase": 0}}`
      is every 30 s: use the panel's refresh interval or the rule's
      evaluation interval.
    - **`requirements`**: its `accuracy` target
      ([Accuracy and cost](../accuracy-and-cost.md)), and optionally
      `max_latency_ms`, the longest one answer may take. An exact answer is
      `{"max_error": 0.0, "failure_probability": 0.0}`; a SQL query may
      also set `exact_bounds`
      ([SQL window boundaries](supported-queries.md#sql-window-boundaries)).
    - **`predictability`**: `{"predictable": {"known_at": null}}` for a
      query you know in advance, which is every query of a dashboard or a
      rule file.
    - **`range_evaluation`** (optional): for a dashboard panel that asks
      for a time range, the range and step, such as
      `{"step_ms": 60000, "span_ms": 3600000}` (the last hour at 1 min
      steps).
- **`query_batch`**: queries asked a fixed number of times, such as
  reports.

Which query patterns AsapDB plans, and which can be approximate, is in
[Supported queries](supported-queries.md).

## The source facts

`data_workload` says how data arrives (`arrival`, required) and what is
known about each metric (`sources`, keyed by metric name, or by table name
for SQL). AsapDB plans before any data arrives, so it uses these facts as
written and never reads them from your data:

- **`metric_type`**: `counter`, `gauge`, `histogram`, `native_histogram` or
  `summary`, as the exporter's `# TYPE` line says. It is never guessed
  from the metric's name.
- **`column_signs`**: whether values can be negative, such as
  `{"value": "non_negative"}` for a latency. A counter is non-negative by
  definition; any other metric's sign is unknown unless you declare it.
  A relative error bound on a quantile holds only over values of one sign,
  so without the sign AsapDB cannot use a sketch for a relative-error
  quantile, and answers it exactly, at a higher cost.
- **`column_magnitudes`**: the range of the values' sizes, such as
  `{"value": {"min_abs": 0.001, "max_abs": 10.0}}` for latencies between
  1 ms and 10 s. It sizes a DDSketch; without it, AsapDB assumes values
  from 1 to 1,000,000,000 and prints that as an `assumed data fact:` line.
- **`series_count`**: roughly how many series the metric has, as an upper
  bound. With **`sample_interval`** (how often each series is sampled, in
  ms) it tells AsapDB how much data a query reads, which decides whether
  a sketch is cheaper than the exact answer.
- **`distinct_values_per_label`**: how many values each label has, such as
  `{"job": 20}`, which sizes a `by (job)` or `GROUP BY job`. Counts must be
  upper bounds; a count that is too small makes plans look cheaper than
  they are.

The [workload file format](../../api-reference/formats/workload-file.md#how-the-planner-uses-the-facts)
lists the other facts and how each is used.

## A fuller example

Three panels of a web service's dashboard: request rate by job (exact),
p99 latency within 1 % relative error, answered within 500 ms, and the
5xx rate over the last hour as a range panel (exact):

<!-- include: docs/examples/user-guide/web-service-workload.json -->
```json
{
  "query_workload": {
    "language": "promql",
    "repeating_queries": [
      {
        "query": "sum by (job) (rate(http_requests_total[5m]))",
        "demand": {"fixed_interval_at": {"interval": 30000, "evaluation_phase": 0}},
        "requirements": {"accuracy": {"max_error": 0.0, "failure_probability": 0.0}},
        "predictability": {"predictable": {"known_at": null}}
      },
      {
        "query": "quantile_over_time(0.99, request_latency_seconds[5m])",
        "demand": {"fixed_interval_at": {"interval": 30000, "evaluation_phase": 0}},
        "requirements": {"accuracy": {"max_error": 0.01, "failure_probability": 0.001,
                                      "accuracy_metric": "relative"},
                         "max_latency_ms": 500.0},
        "predictability": {"predictable": {"known_at": null}}
      },
      {
        "query": "sum(rate(http_requests_total{code=~\"5..\"}[5m]))",
        "demand": {"fixed_interval_at": {"interval": 60000, "evaluation_phase": 0}},
        "requirements": {"accuracy": {"max_error": 0.0, "failure_probability": 0.0}},
        "predictability": {"predictable": {"known_at": null}},
        "range_evaluation": {"step_ms": 60000, "span_ms": 3600000}
      }
    ]
  },
  "data_workload": {
    "arrival": {"ingesting": {"rows_per_second": 11000.0}},
    "sources": {
      "http_requests_total": {"series_count": 15000, "sample_interval": 15000,
                              "metric_type": "counter",
                              "distinct_values_per_label": {"job": 20, "code": 10}},
      "request_latency_seconds": {"series_count": 1000, "sample_interval": 100,
                                  "metric_type": "gauge",
                                  "column_signs": {"value": "non_negative"},
                                  "column_magnitudes": {"value": {"min_abs": 0.001,
                                                                  "max_abs": 10.0}}}
    }
  }
}
```
<!-- end include -->

`request_latency_seconds` is sampled every 100 ms, so its 5 min window
holds many samples per series, and it declares
`"column_signs": {"value": "non_negative"}`: its p99 is answered from a
DDSketch. Remove that line and plan again:
the p99 is answered exactly from the raw samples.

CI plans both example files and checks them with `asapdb-cli check`
(`bins/asapdb-cli/tests/user_guide.rs`).

## Validate it

1. **`asapdb-cli plan --workload workload.json --out plan.json --report report.json`**
   parses the file, plans it, and checks that the server can run the
   plan. On success it prints `wrote plan.json (N queries, M nodes)`, after
   one `assumed data fact:` line per fact it had to assume: declare the real
   value of each if you know it. `report.json` holds the
   plan's predicted memory and cost.
2. **`asapdb-cli check --plan plan.json --workload workload.json`** runs
   the server's startup with the plan, without starting a server, and
   prints `ok: the server starts with plan …` with the plan's queries.
   Pass the server's other flags too to check the exact command line you
   will deploy ([CLI reference](../../cli-reference/index.md#asapdb-cli-check)).

## Common mistakes

Each error below is what `asapdb-cli plan` (or `check`) prints; CI checks
that each mistake still fails with this message.

| Mistake | The error says | Fix |
|---|---|---|
| A misspelled field, such as `metric_typ` | ``unknown field `metric_typ`, expected one of`` the valid fields | Use a field name from the [format](../../api-reference/formats/workload-file.md) |
| A required field left out, such as `predictability` | ``missing field `predictability` `` | Add it |
| A value in the wrong case, such as `"Counter"` | ``unknown variant `Counter`, expected one of `counter`, `gauge`, `histogram`, `native_histogram`, `summary` `` | Values are lower case |
| A duration written as text, such as `"30s"` | `invalid type: string "30s", expected u32` | Times are numbers of milliseconds: `30000` |
| An unknown error metric, such as `"percent"` | ``unknown variant `percent`, expected one of `absolute`, `absolute_stream_l1`, `absolute_stream_l2`, `relative`, `rank` `` | A relative error of 1 % is `"accuracy_metric": "relative"` with `"max_error": 0.01` |
| A Grafana variable left in a query, such as `[$__rate_interval]` | `PromQL parse error: unexpected character inside brackets: '$'` | Write the window out, such as `[1m]` |
| A SQL workload planned without its tables | `table 'datafusion.public.http_requests' not found` | Pass `--sql-tables tables.json` |
| `asapdb-cli check` with another workload than the plan's | `the workload is not the one the plan was planned from` | Plan the workload again, or pass the one the plan came from |

Two mistakes plan without an error:

- **A dashboard variable in a label value**, such as
  `{service="$service"}`, plans as the literal text `$service`. No query
  your dashboard sends matches it, so every one is forwarded. Write one
  query per value.
- **A missing sign** on a metric whose quantile has a relative-error
  target makes the answer exact and the plan more expensive (see
  [the source facts](#the-source-facts)).
