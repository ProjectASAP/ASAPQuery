# Wrong answers

Isolate a wrong answer to the plan, the executor or the data plane.

Start from the user's repro bundle
([Wrong or missing results](../../user-guide/troubleshooting/wrong-or-missing-results.md#file-an-issue)):
the workload, the plan file, the server's command line and the query.

1. **Is it the approximation?** Set every query's accuracy target in the
   workload to exact (`"max_error": 0.0`) and plan again with
   `asapdb-cli plan`. If the exact plan answers correctly, the error comes
   from a summary: continue with [Error above target](error-above-target.md).
2. **Is it the plan or the data plane?** The Planner's executor
   (`asap-executor`) is the reference: it runs the same plan over every raw
   sample. `asap-integration-tests/tests/planner_executor_parity.rs` drives a
   server and compares its answers with the executor's. Add the workload to
   `asap-integration-tests/tests/workloads/` and run
   `cargo test -p asap-integration-tests --test planner_executor_parity`.
   A difference is a data-plane bug (ingest, windows, storage or the query
   engine); agreement on a wrong answer points at the plan or the executor.
3. **Is it the plan?** Inspect the plan with `asap_planner --run-until stage3`
   ([Inspect plans](../../library-user-guide/inspect-plans.md)) and compare
   each query's subtree with what the query means.

!!! note "Skeleton"
    The steps above are an outline; the parts below are still to write.

TODO:

- A worked example from a fixed bug, step by step.
- How to run the executor alone over a CSV of samples.
- Which parity test names files picked up from `tests/workloads/`.
