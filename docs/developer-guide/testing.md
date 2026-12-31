# Testing

Which test catches what, and how to update a snapshot after an intended change.

| Kind | Where | Catches | Run |
|---|---|---|---|
| Unit tests | each crate's `src/` and `tests/` | A function or type breaking its own contract | `cargo test -p <package>` |
| Plan snapshots | `crates/core/planner/asap-planner-cli/tests/sketch_plan_snapshots/` and `tests/corpus_snapshots/` (test `corpus_snapshots`) | A change in the plan selected for a sketch workload (per PR) or a corpus query (nightly), even at equal cost | `cargo test --release -p asap-planner-cli --test corpus_snapshots -- --ignored` |
| Golden cases | `crates/core/planner/asap-planner-cli/tests/goldens/` (test `goldens`) | A change in `asap_planner --format json` output for a hand-written case | `cargo test --release -p asap-planner-cli --test goldens` |
| Planner–executor parity | `asap-integration-tests/tests/planner_executor_parity.rs` | The data plane answering differently from the Planner's executor run over every raw sample | `cargo test -p asap-integration-tests --test planner_executor_parity` |
| End-to-end data plane | `asap-integration-tests/tests/` | Ingest, install, query and forwarding behavior through a real server router | `cargo test -p asap-integration-tests` |
| Query corpora | `crates/core/planner/asap-frontend-promql/tests/lowering_corpora/`, `asap-devtools` `analyze_corpora` | A frontend failing to lower, or lowering differently, real-world queries | `cargo test -p asap-frontend-promql`; [Run and inspect a query](planner/run-a-query.md) |
| Metamorphic fuzz | `asap-devtools` `planner_fuzz` | Missed reuse and cost relations that should hold between related workloads | see `crates/core/planner/asap-devtools/src/planner_fuzz/README.md` |
| Crate graph | `asap-integration-tests/tests/crate_graph.rs` | A dependency edge or folder name breaking the [crate graph rules](architecture/crate-graph.md) | `cargo test -p asap-integration-tests --test crate_graph` |
| Public API | `public-api.txt` next to the `Cargo.toml` of each data-plane library crate and of three planner crates (`asap-planner`, `asap-types`, `asap-executor`) | An unintended change to a crate's public API | `scripts/public-api.sh` |
| CLI reference | `bins/asapdb/src/cli_docs.rs`, `crates/core/asap-data-plane-server/src/settings/reference.rs` | The [CLI reference](../cli-reference/index.md) disagreeing with the executable's flags, or the [configuration file reference](../cli-reference/configuration.md) with the settings | `cargo test -p asapdb -p asap-data-plane-server cli_reference` |
| Docs | `scripts/ci/check_docs.py` | A broken relative link, a quoted example that drifted from its file, an undocumented `asap_planner` flag | `python3 scripts/ci/check_docs.py` |
| Tool callers | `scripts/ci/check_tool_callers.py` | A file under `tools/` or `scripts/` that no workflow, doc, code or other script names | `python3 scripts/ci/check_tool_callers.py` |
| Library example | `asap-examples/examples/plan_a_workload.rs` | The [library guide](../library-user-guide/plan-a-workload.md) example no longer compiling or running | `cargo run -p asap-examples --example plan_a_workload` |

## Update after an intended change

- Plan snapshots and golden cases: rerun the test with `UPDATE_SNAPSHOTS=1`
  and commit the rewritten files; the PR says which queries changed and why
  ([Planner snapshots](planner/planner-snapshots.md)). `STRICT_SNAPSHOTS=1`
  checks what CI checks.
- Public API: `scripts/public-api.sh --update`.
- CLI reference: `UPDATE_CLI_REFERENCE=1 cargo test -p asapdb -p asap-data-plane-server cli_reference`.
- A quoted example: edit the file under `asap-examples/examples/`, then copy
  it into the page between its `<!-- include: … -->` markers.

Where each check runs in CI is in [Build and test](build-and-test.md#what-ci-runs).
