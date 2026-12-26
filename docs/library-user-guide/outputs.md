# Outputs

What planning returns: the plan file a runtime installs, and the report beside it.

`plan_installable` returns an `InstallablePlan` (the plan) and a
`SelectedPlanReport` (its predicted cost, not part of the plan file).
`asapdb-cli plan --out` and `asap_planner --plan-file` write the same plan
as JSON. Its fields are in the [plan file format](../api-reference/formats/plan-file.md).

## The plan

| Call | Purpose |
| --- | --- |
| `InstallablePlan::from_json(text)` | Read a plan file: its `wire_version` first, so a file of another format is refused (`InstallablePlanError::UnsupportedWireVersion`); does not validate it |
| `.validate()` | Check what a runtime relies on: the DAG's validity, one query text per root, each free variable's readers, and each view's and query-time scan's retention covering how far back it is read |
| `.materialized_views()` | Each materialized view: its node, refresh mode, coverage, inputs and retention |
| `.ingestion_refresh_groups()` | The views refreshed at ingestion, by refresh group, each group after the groups it reads: a runtime refreshes each group in one ingestion run per window |
| `.raw_data_retention()` | How far back each raw-data source is kept for query-time scans |
| `InstallablePlan::of_dag(dag, query_texts, …)` | Build a plan from a selected DAG, as `plan_installable` does |
| `PhysicalASAPDAG::materialized_views()` and `.raw_data_retention()` (`asap_types::plan::materialized_view`) | What a runtime keeps for an installed DAG, derived from the DAG and the `retention_ms` installation sets: each materialized view (refresh mode, coverage, inputs, `retention()`: the node's `retention_ms` back from the newest evaluation, or, for a view refreshed once over an absolute window, until the plan is removed; its JSON then has `retention_ms: null`) and how far back each raw-data source is kept for query-time scans (each query-time `Scan`'s `retention_ms`) |

Choose the export matching your intended handoff: an untimed semantic DAG is not
interchangeable with a versioned execution contract. Preserve
cost/guarantee evidence needed downstream instead of exporting only a bare DAG.

## The report

`SelectedPlanReport` holds the plan's `cost_per_second` (`None` under
cost model 3, which has no prices), its `predicted_usage` (per node by phase and
per query), the `assumed_data_facts` the plan relied on because the
workload did not declare them, the `exceeded_latency_targets`, the
`accuracy_notes` of queries whose lowering leaves rows outside the accuracy
target, and, under cost model 3's lowest mean latency, the
`optimality_gap`. Costs are model predictions, not measured times or a bill.
`asapdb-cli plan --report` writes it as JSON.

## Versions and compatibility

- `wire_version` is `INSTALLABLE_PLAN_WIRE_VERSION` (re-exported by
  `asap_planner`) of the planner that wrote the plan. A runtime built
  against another version refuses the file when it reads it, so plan again
  after upgrading the planner across a format change.
- Build the runtime (`asap-executor`) and the planner from the same tag:
  the executor compiles the DAG as is.

TODO:

- State which planner changes bump `wire_version`, once the release
  process records it ([Releases](../developer-guide/releases.md)).
