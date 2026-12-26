# Add a summary

Add a new sketch, from its algorithm to the data plane storing its state.

A summary touches these places, in this order. Each step builds on the one
before it.

1. **The algorithm: `asap_sketchlib`.** The sketch itself (update, merge,
   readouts) and its capability row live in the `asap_sketchlib`
   repository, which the workspace pins by git revision (`Cargo.toml`,
   `[workspace.dependencies]`). Add it there first, then move the pin.
2. **The executor's kernel: `asap-executor`.** Wrap the sketch in a kernel
   under `crates/core/planner/asap-executor/src/summary_kernels/` (one file
   per family, next to `datasketches_kll.rs`, `dd_sketch.rs`, `hll_sketch.rs`, …) and add its entry
   to the factory, `summary_kernels/factory/mod.rs`
   (`create_planner_accumulator`).
3. **The capability table: `asap-types`.** Add the `SketchAlgorithm`
   variant. Its row in `crates/core/planner/asap-types/src/summary_type/capability.rs`
   is read unchanged from `asap_sketchlib`'s `SketchAlgorithm::capability`:
   which statistics one state answers and the error of each readout from a
   merged state.
4. **What the executor declares and checks.** List the family and the
   readouts the executor evaluates in
   `crates/core/planner/asap-executor/src/supported_summaries/mod.rs`
   (`EVALUATED_READOUTS` in `capability/mod.rs`), which is what a deployment
   declares as `DeploymentCapabilities::supported_summaries`. The checks in
   `asap-executor/src/capability/mod.rs` (`validate_summary_kernel`,
   `validate_sketch_evaluation`) must accept it.
5. **Planner sizing and cost.** Size the sketch from an accuracy target in
   `crates/core/planner/asap-accuracy/src/guarantee/` (one module per
   family, e.g. `kll/`), and give its state size to the cost model in
   `crates/core/planner/asap-cost/src/node/state_bytes/`.
6. **Data-plane storage: `asap-storage-engine`.** Views of the new state are
   kept and persisted by `crates/core/data-plane/asap-storage-engine/`: a
   compact on-disk encoding, if the executor's view layout is too large, goes
   in `state_codec.rs` (and its kind in `segment.rs`).
7. **Tests.** A factory test (`summary_kernels/factory/tests.rs`), a
   capability test (`capability/tests.rs`), the guarantee's tests in
   `asap-accuracy`, a storage round trip if you added an encoding, and a
   sketch plan snapshot or golden case that selects the new summary
   ([Testing](../testing.md)).

To plan for a runtime that builds the new family but is not the Planner's
executor, list it in the deployment capabilities file
([format](../../api-reference/formats/deployment-capabilities.md)).
