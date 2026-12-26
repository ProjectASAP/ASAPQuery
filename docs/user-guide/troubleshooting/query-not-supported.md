# Query not supported

A query is refused, always forwarded, or the workload does not plan.

## What you see

- **`asapdb-cli plan` fails on the workload.** The error names the query
  and why: a function or pattern AsapDB does not plan yet, a missing source
  fact (for example a sample interval), or an accuracy target no plan can
  meet. See [Supported queries](../workload/supported-queries.md) and
  [Limits in v1](../workload/v1-limits.md).
- **A query gets `x-asap-execution: forwarded` without
  `x-asap-forward-reason`.** Its text is not one of the workload's
  queries. The text must match exactly; dashboard variables change it.
- **A query is refused with `--no-forward`.** The server answers only the
  workload's queries and says why it refused this one.

## Change the configuration

- Add the query to the workload, written exactly as it is sent, and plan
  again.
- Loosen an accuracy target that no plan can meet.
- Add the source fact the error names
  ([workload file format](../../api-reference/formats/workload-file.md)).
- Run in drop-in mode so unsupported queries are answered by your database
  ([Two ways to run](../two-ways-to-run.md)).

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

For contributors: [Support a query pattern](../../developer-guide/howtos/support-a-query-pattern.md).
