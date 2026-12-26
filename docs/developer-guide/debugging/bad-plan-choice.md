# Bad plan choice

The planner picks a plan that is slower or costlier than another valid one.

1. Plan the workload with `asap_planner --run-until stage3` and read
   Stage 3's output: the selected plan, its cost per node, and the
   candidates Stage 3 pruned. With `--format json`, the Plan Viewer's Memo
   panel shows every candidate, pruned ones included
   ([Inspect plans](../../library-user-guide/inspect-plans.md)).
2. If the better plan is missing, find the stage that dropped it: the
   pruned candidates and their reasons are listed per stage
   (`--verbose` for every one).
3. If the better plan is there but costed higher, the cost model is off:
   compare the predicted cost with a measurement. `asap_planner
   --price-plan <plan.json> --report-file <report.json>` costs a given plan
   for the workload, so the two plans can be compared directly.

!!! note "Skeleton"
    This page is an outline.

TODO:

- Calibrating the cost model with measured operation costs
  (`tools/planner/calibration_gate/`).
- The search-space pruning rules and how to switch one off
  (`--search-space-pruning`).
