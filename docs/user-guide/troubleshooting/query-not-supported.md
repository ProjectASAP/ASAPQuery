# Query not supported

A query is refused, always forwarded, or the workload does not plan.

## What you see

- **`asapdb plan` fails on the workload.** The error names the query
  and why: a function or pattern AsapDB does not plan yet, a missing source
  fact (for example a sample interval), or an accuracy target no plan can
  meet. See [Limits in v1](../workload/v1-limits.md).
- **A query gets `x-asap-execution: forwarded` without
  `x-asap-forward-reason`.** Its text is not one of the workload's
  queries. The text must match exactly; dashboard variables change it.
- **A query is refused.** Without an `existing_database`, the server answers
  only the workload's queries and says why it refused this one. When the time is
  the problem, the message starts with "AsapDB prepares this query every …" and
  says which step works, or the newest time with all samples
  ([Which time an answer is for](../query.md#which-time-an-answer-is-for)).

## Change the configuration

- Add the query to the workload, written exactly as it is sent, and plan
  again.
- Loosen an accuracy target that no plan can meet.
- Add the source fact the error names
  ([workload file format](../../api-reference/formats/workload-file.md)).
- Run in drop-in mode so unsupported queries are answered by your database
  ([Two ways to run](../two-ways-to-run.md)).

## File an issue

If none of this helps, open an issue with the [repro bundle](index.md#repro-bundle).

For contributors: [Extend ASAP-aware mapping](../../developer-guide/howtos/extend-the-mapping.md).
