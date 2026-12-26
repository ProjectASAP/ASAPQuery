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

If none of this helps, open an issue with the [repro bundle](index.md#repro-bundle).

For contributors: [Error above target](../../developer-guide/debugging/error-above-target.md).
