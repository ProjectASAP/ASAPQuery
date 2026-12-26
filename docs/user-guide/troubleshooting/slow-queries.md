# Slow queries

A planned query is no faster than your database, or slower than its latency bound.

## Check who answered

Look at the `x-asap-execution` header of the response:

- `forwarded` without `x-asap-forward-reason`: the query text is not one of
  the workload's queries. The text must match exactly; dashboard variables
  change it ([Limits in v1](../workload/v1-limits.md)).
- `forwarded` with `x-asap-forward-reason`: the query is planned, but its
  window is not stored yet (right after start, or older than the plan
  keeps) or the run failed. The reason says which.
- `plan`: AsapDB answered. Check `asap_phase_cpu_seconds_total{phase="query"}`
  on `/metrics` for its cost.

## Change the configuration

- A query that is always forwarded must be in the workload, written
  exactly as it is sent: add it and plan again
  ([Writing a workload](../workload/writing-a-workload.md)).
- A query answered by the plan but slow: check its predicted latency in
  `asapdb-cli plan --report report.json` (per query, and
  `exceeded_latency_targets` when the plan misses a `max_latency_ms`).
  Set a `max_latency_ms` in the workload if it has none, and plan again.
- Answers forwarded right after start: they come from the plan once its
  first windows close ([Quickstart](../getting-started/quickstart.md#run-a-query)).

## File an issue

If none of this helps, open an issue at
<https://github.com/ProjectASAP/ASAPQuery/issues> with this repro bundle:

- the workload file and the plan file (`plan.json`), and
  `asapdb-cli plan --report report.json` for the same workload;
- the server's full command line (`asapdb-cli check` with the same flags
  checks it offline);
- the output of `asapdb-cli status` and a copy of `/metrics`;
- the query, the time range, and the response with its headers
  (`curl -sG -i …`);
- for wrong answers, the answer you expected and where it came from.

For contributors: [Bad plan choice](../../developer-guide/debugging/bad-plan-choice.md) and [Profiling](../../developer-guide/performance/profiling.md).
