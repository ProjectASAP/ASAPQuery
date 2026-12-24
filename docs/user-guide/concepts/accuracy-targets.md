# Accuracy targets

How much error each answer may have, and how you set it.

## Absolute, relative and rank error

Each query in the workload has an accuracy target: a maximum error
(`max_error`, ε) that may be exceeded with at most a failure probability
(`failure_probability`, δ, optional). The metric the error is measured in,
`accuracy_metric`, is optional too: without it, a guarantee in any metric
that keeps the error within ε is accepted. With it, one of:

- **`absolute`:** the answer is within ε of the true value, in the value's
  own units.
- **`absolute_stream_l1`, `absolute_stream_l2`:** within ε times the L1 or
  L2 norm of the input stream (as count sketches bound their error).
- **`relative`:** within ε times the true value, for example within 1 % of
  a latency quantile.
- **`rank`:** for a quantile, the returned value's rank is within ε·n of
  the requested rank. This says nothing about how far the value is from
  the true quantile value.

`accuracy_scope` says what the target covers:

- `whole_result` (the default): every value of one evaluation's result is
  within ε at once.
- `per_value`: each output value is within ε, separately.
- `{"groups_with_record_share_at_least": 0.05}`: every group (result row)
  holding at least that share of the records the query aggregates in one
  evaluation is within ε at once; smaller groups are not covered.

## Setting a target per query

The target is the `requirements.accuracy` of each query in the workload:

```json
"requirements": {"accuracy": {"max_error": 0.01, "failure_probability": 0.001,
                              "accuracy_metric": "relative",
                              "accuracy_scope": "whole_result"}}
```

The planner picks summaries whose error bound meets it; a looser target
allows smaller, cheaper summaries.

## Exact queries

`max_error: 0.0` with `failure_probability: 0.0` asks for an exact answer.
The plan then keeps exact aggregates or raw samples for that query.
`asapdb-cli plan --ignore-accuracy-guarantees` drops every target and compares
plans on cost alone.
