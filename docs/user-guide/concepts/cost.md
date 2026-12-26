# Cost

How AsapDB chooses between plans that all meet your accuracy targets.

Many plans can answer a workload within its accuracy targets: exact
aggregates or sketches, built as samples arrive or when the query comes,
kept for longer or shorter. AsapDB picks the one its cost model predicts is
cheapest.

- **What a cost is.** A prediction of what the plan uses per second: CPU,
  bytes scanned, memory and disk, times a price per unit. It is a model,
  not a measured time or a cloud bill; read it as a ranking of plans.
- **Where to see it.** `asapdb-cli plan --report report.json` writes the
  selected plan's predicted cost and resource usage, per node and per
  query. The [Plan Viewer](../plan-viewer.md) draws the selected plan with
  each step's predicted cost.
- **Changing the prices.** `asapdb-cli plan --cost-inputs <file>` sets the
  cost model and its prices; without it, built-in illustrative prices are
  used. Ready-to-use files are in `tools/planner/dag-viewer/cost-inputs/`
  in the repository.

!!! note "Partial page"
    This page is not complete yet.
