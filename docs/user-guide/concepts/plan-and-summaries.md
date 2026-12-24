# Plan and summaries

What AsapDB keeps so it can answer fast, and how one summary serves many queries.

## Summaries

A summary (a sketch, such as KLL, DDSketch, Count-Min or HyperLogLog) is a
small, fixed-size state that is updated as samples arrive and answers one
kind of question within a known error: a quantile, a count, the top keys,
the number of distinct values. A summary of a 10 s window can be merged
with its neighbours to answer a 1 min window without reading the samples
again.

## The plan

`asapdb-cli` asks ASAPPlanner for a plan: which summaries and exact
aggregates to keep for each window (materialized views), how long to keep
each one, which raw samples to keep, and how each query is answered from
them. The planner picks the cheapest plan that meets every query's accuracy
target. The server runs that plan as given: it updates the views as data
arrives and answers each query by reading them.

## Sharing

One summary can answer several queries. In Example 1, both queries read
one-minute windows of `http_requests_total`; the plan computes that
input once per evaluation and both queries read it. Wider windows are
built from narrower ones, so a 5 min and a 1 h query can share the same
10 s summaries.

```text
 samples ──> 10 s windows (view) ──merge──> 1 min windows ──> query A: sum by (job) (rate(...[1m]))
                                                  └─────────> query B: topk by (job) (10, ...)
```

`asapdb-cli plan --report report.json` writes the plan's predicted cost per
node and per query, and `asapdb-cli parallelism` shows how the server runs
it.
