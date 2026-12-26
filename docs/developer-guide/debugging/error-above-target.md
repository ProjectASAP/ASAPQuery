# Error above target

An approximate answer is further off than its accuracy target allows.

1. Check the workload's source facts first: a wrong `metric_type`,
   `column_signs` or `series_count` changes which error bounds the planner
   may rely on ([workload file](../../api-reference/formats/workload-file.md)).
2. Find which summary answers the query: `asap_planner --run-until stage3`
   prints the selected plan and each query's accepted accuracy
   ([Inspect plans](../../library-user-guide/inspect-plans.md)).
3. Compare that accepted accuracy with the guarantee the summary actually
   has: [accuracy implementation companion](../planner/end-to-end-accuracy-guarantees.md).

!!! note "Skeleton"
    This page is an outline.

TODO:

- How to measure the observed error of one query against the exact plan.
- Where each summary's error bound is implemented and tested (`asap-accuracy`).
- When a failure is expected (the failure probability) and when it is a bug.
