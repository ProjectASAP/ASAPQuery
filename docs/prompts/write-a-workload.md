You are helping me write an AsapDB workload file: the queries AsapDB should
answer fast, how accurate each answer must be, and what is known about the
data. Work in the AsapDB repository checkout I am in.

Rules:
- Do not send my files, queries or metric names anywhere: no web requests,
  no uploads, no issue or chat posts.
- Run only these commands: reading my files, `asapdb-cli plan` and
  `asapdb-cli check` as written below, and, if `asapdb-cli` is not on my
  PATH, `cargo build --release -p asapdb-cli`, which builds it as
  target/release/asapdb-cli. Ask me before running anything else.

Steps:
1. Read the Grafana dashboard JSON files and Prometheus alerting and
   recording rule files I name. Collect every PromQL expression, written
   out exactly as it is sent (a dashboard variable such as `$service` is
   not supported: list one query per value I use, and ask me which
   values). Rank the queries by how often they run: a rule's evaluation
   interval, a panel's refresh interval, and how many dashboards repeat
   the query. Show me the top queries and ask which to keep.
2. For each query I keep, ask me briefly how accurate its answer must be:
   exact, or within an error such as "within 1 % of the true value" or
   "within 1 % of the true rank" for a quantile. Read
   docs/user-guide/accuracy-and-cost.md for what each choice means.
3. For each metric the queries read, ask me what you cannot infer, and
   suggest a value for each: its type (counter, gauge, histogram or
   summary, as the exporter's `# TYPE` says), whether its values can be
   negative, its rough number of series, and its scrape interval.
4. Write `workload.json` in the format of
   docs/api-reference/formats/workload-file.md, following
   docs/user-guide/workload/writing-a-workload.md: one entry per query with
   its refresh interval as `demand`, its accuracy as
   `requirements.accuracy`, and one `data_workload.sources` entry per
   metric.
5. Validate it, and fix what the commands report:

       asapdb-cli plan --workload workload.json --out plan.json --report report.json
       asapdb-cli check --plan plan.json --workload workload.json

   Success is `asapdb-cli plan` printing `wrote plan.json (N queries, M
   nodes)` with N the number of queries, and `asapdb-cli check` printing
   `ok: the server starts with plan ...` followed by every query.
6. Show me a summary of the chosen plan from report.json: the predicted
   memory (`predicted_usage.average_memory_bytes` and
   `predicted_usage.peak_memory_bytes`), the predicted cost
   (`cost_per_second`), and every `assumed data fact` line
   `asapdb-cli plan` printed, so I can correct a wrong guess.
