# Add a workload to the tests or benchmarks

Add a workload that the tests or benchmarks plan and run. Writing a workload for your own deployment is in the [user guide](../../user-guide/workload/writing-a-workload.md).

Where to put it:

| Purpose | Folder |
|---|---|
| End-to-end data-plane tests, including the planner–executor parity test | `asap-integration-tests/tests/workloads/` |
| A golden `asap_planner` output | a case directory under `crates/core/planner/asap-planner-cli/tests/goldens/` |
| A workload the Plan Viewer lists | `tools/planner/dag-viewer/workloads/` |
| Comparisons with other systems | `eval/workloads/` |

Every workload uses the [workload file format](../../api-reference/formats/workload-file.md).
Private workloads, and anything derived from them, never go into the
repository.

!!! note "Skeleton"
    The parts below are still to write.

TODO:

- Which tests pick up a new file in `asap-integration-tests/tests/workloads/` automatically.
- How to add a golden case (`case.toml`) and generate its `expected.json` with `UPDATE_SNAPSHOTS=1`.
