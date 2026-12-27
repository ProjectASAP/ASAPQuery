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
