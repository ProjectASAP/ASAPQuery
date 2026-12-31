# Deployment capabilities file

What a deployment can run, which the planner plans for.

The smallest file sets the two retention fields:

```json
{"raw_data_retained": true, "query_time_results_retained": false}
```

| Field | Default | Meaning |
| --- | --- | --- |
| `supported_summaries` | every summary type (`asap_planner` and `plan_installable`: those the Planner's executor builds) | The summary types the deployment builds, each with the statistics it reads |
| `raw_data_retained` | `true` | The deployment keeps raw samples, so a query may read them at query time |
| `query_time_results_retained` | `false` | The deployment keeps results computed at query time across evaluations |
| `final_query_results_cached` | `false` | The deployment caches each range request's per-step answers, so a request evaluates only the steps newer than its previous one |
| `counter_semantics` | both `true` | Whether counter resets are handled and rates extrapolated |
| `state_not_mergeable_across_windows` | none | Summary families whose state is built and finalized within one evaluation |
| `excluded_candidates` | none | Rules that exclude parts of a plan the deployment cannot run |


A `DeploymentCapabilities` JSON object, read by `asap_planner
--deployment-capabilities` and by the library (`DeploymentCapabilities`,
re-exported by `asap_planner`); an omitted field keeps its default.
`asapdb plan --deployment-capabilities` and the setting
`planning.deployment_capabilities` read it too. There, an omitted field keeps the
server's own value; `final_query_results_cached` then follows `query.result_cache`.

`supported_summaries` lists the sketch summary types the deployment builds,
each with the statistics it reads from them, e.g.
`[{"summary_type": "KLL", "readouts": ["Quantile"]}]`. Without the file, or
when the file leaves it out, the planner uses the summary types the
Planner's executor builds. To plan for a runtime that builds every summary
type, pass the ready-to-use
[`every-summary-family.json`](https://github.com/ProjectASAP/AsapDB/blob/main/tools/planner/dag-viewer/deployment-capabilities/every-summary-family.json),
which lists each one with every statistic it answers.

Besides
`supported_summaries`, `raw_data_retained` and
`query_time_results_retained`, three fields say what the executor cannot
do or what the caller rules out:

```json
{
  "counter_semantics": {"reset_handling": true, "extrapolation": false},
  "state_not_mergeable_across_windows": [{"exact": "Counter"}, {"sketch": "KLL"}],
  "excluded_candidates": [
    {"timing": "query_time", "operator": "Scan"},
    {"summary_family": {"sketch": "KLL"}, "sketch_parameter_range": {"kll_k": {"at_most": 1403}}},
    {"timing": "query_time", "aggregate_measure": "rate"}
  ]
}
```

- `counter_semantics` (default: both `true`): without `extrapolation`, no
  `rate`, `increase` or `delta` and no `Counter` state is planned;
  without `reset_handling`, no `rate`, `increase`, `irate` or `resets`
  and no `Counter` or `IRate` state. One `Counter` state answers both
  `rate` and `increase`; the earlier names `Rate` and `Increase` are
  refused.
- `state_not_mergeable_across_windows` (default none): for each family
  listed, no tumbling-window chain and no state kept across evaluations;
  its state is built and finalized within one evaluation.
- `excluded_candidates` (default none): each entry is a
  `CandidateExclusion` that rules out every physical candidate matching all
  the fields it sets: `timing`, `kept_across_evaluations`, `operator`,
  `per_entity_reduction`, `aggregate_measure` (an `Aggregate` measure's
  JSON `kind`, e.g. `"rate"` or `"i_rate"`), `summary_family`,
  `sketch_parameter_range` and `readout` (`{"summary_type": "KLL",
  "statistic": "Quantile"}`, matching every operator that reads that
  statistic from that sketch's state, a per-binding readout included).
  `aggregate_measure` matches the `Aggregate`
  only: to rule out the counter state as well, add `{"summary_family":
  {"exact": "Counter"}}`. An entry that sets no field, or whose fields match
  no operator in common, is refused.

Stage 2 prints each candidate a capability rules out as
`ExcludedByDeployment(<source>)`, e.g.
`ExcludedByDeployment(counter_not_extrapolated)`, or
`ExcludedByDeployment(excluded_candidates[0])` for the first entry of
`excluded_candidates`. When no plan is left, Stage 3 names those sources.
