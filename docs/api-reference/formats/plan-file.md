# Plan file

The JSON file a plan is written to and installed from: what it contains and how it is versioned.

## Plan format

A plan is ASAPPlanner's `InstallablePlan`, written as JSON by
`asapdb plan --out` (or `asap_planner --plan-file`) and read by
`asapdb serve --plan` (or `InstallablePlan::from_json`):

| Field | Holds |
|---|---|
| `wire_version` | The plan format version of the planner that wrote it |
| `dag` | The selected `PhysicalASAPDAG`: `nodes` (each with its operator, output state, timing, lifetime and schema), `edges`, `roots` (one per query) and `scalar_roots`. Each materialized view and query-time `Scan` carries its `retention_ms`. |
| `query_texts` | One per workload query, in workload order: query `i` is answered by `dag.roots[i]` |
| `evaluation_intervals_ms` | One per query: the time between two evaluations the plan prepares, at the multiples of it; `null` for a query without a fixed interval. The server [moves a requested time back](../index.md#the-time-of-an-answer) to one of them. |
| `free_variables` | The free variables the queries read; left out when there are none |
| `metric_signs` | The metrics the plan scans whose values have one sign, each with its `sign` and `declared_by_workload` (`false` for the `_sum` and `_count` of a histogram or summary, whose sign the planner assumes); the server [checks its samples against it](../index.md#sign-checks) |

From the plan the server reads its materialized views
(`materialized_views()`), the views refreshed at ingestion grouped by
window (`ingestion_refresh_groups()`), and how far back each metric's raw
samples are read (`raw_data_retention()`). The executor compiles the DAG
as is. How the server installs it is in [Architecture](../../developer-guide/architecture/data-plane.md#install).

## Example plan for a two-query workload

Planning the bundled
[Example 1](https://github.com/ProjectASAP/AsapDB/blob/main/docs/examples/planner-layering-example1.json) gives a DAG
of 8 nodes, trimmed here:

```json
{
  "wire_version": 21,
  "dag": {
    "nodes": [
      {"id": 0,
       "payload": {"NonASAP": {"Scan": {"source": {"TimeSeries": {"metric": "http_requests_total"}}, "...": "..."}}},
       "output_state": {"timing": "query_time", "primitive": "Raw"},
       "lifetime": "None",
       "...": "..."},
      "... 7 more nodes ..."
    ],
    "edges": ["..."],
    "roots": [5, 7],
    "scalar_roots": []
  },
  "query_texts": [
    "sum by (job) (rate(http_requests_total[1m]))",
    "topk by (job) (10, sum_over_time(http_requests_total[1m]))"
  ],
  "evaluation_intervals_ms": [10000, 10000],
  "metric_signs": [
    {"metric": "http_requests_total", "sign": "non_negative", "declared_by_workload": true}
  ]
}
```

`asapdb explain --plan plan.json` prints the same plan as the
engines run it, and `asapdb plan --cost-report report.json` writes its predicted
cost per node and per query.

## How the interface is versioned

The plan types live in the planner's `asap-types`
(`crates/core/planner/asap-types`), a workspace crate; `asapdb plan` and
`asapdb serve` are one executable. `wire_version` is ASAPPlanner's
`INSTALLABLE_PLAN_WIRE_VERSION`: a plan file of another version is refused
when it is read, so a plan must be written again after a planner change
that changes the format. View files on disk carry the executor's state
format version the same way, and files of another version are set aside.
