# Answer error too large

An answer is further from the true value than its accuracy target allows.

## Is the answer meant to be exact?

Only when the workload's accuracy target for that query is exact
(`max_error: 0.0`). Otherwise it is within the target, with the target's
failure probability ([Accuracy targets](../concepts/accuracy-targets.md)).
A forwarded answer is the other database's.

## Change the configuration

- Tighten the query's accuracy target (`max_error`, `failure_probability`,
  `accuracy_metric`) and plan again
  ([Accuracy targets](../concepts/accuracy-targets.md)); `max_error: 0.0`
  makes it exact.
- Check the source facts in the workload: a wrong `metric_type`,
  `column_signs` or `series_count` can make the planner pick a summary
  whose error bound does not hold for your data.
- An answer outside its target on facts that are right is a bug: file an
  issue (below).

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

For contributors: [Error above target](../../developer-guide/debugging/error-above-target.md).
