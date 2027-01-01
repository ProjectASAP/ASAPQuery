# Build and test

Build from source, run the tests CI runs, and check correctness and speed.

## Toolchain and build

Rust stable, plus a C/C++ toolchain with `cmake` and `libclang`. The
planner library is part of the workspace, in `crates/core/planner/`.

```sh
cargo build --workspace --locked
```

## Unit tests

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
ulimit -n 65536   # the end-to-end tests open more files than the common default of 1024
cargo test --workspace --locked
```

Run one crate's tests with `-p <package>`, for example
`cargo test -p asap-storage-engine`. The executables' tests also check that the
[CLI reference](../cli-reference/index.md) matches their flags;
`UPDATE_CLI_REFERENCE=1 cargo test -p asapdb -p asap-data-plane-server cli_reference`
rewrites its option tables.

Each library crate's public API is snapshot in `public-api.txt`:

```sh
scripts/public-api.sh --install   # the pinned nightly and cargo-public-api
scripts/public-api.sh             # check every snapshot
scripts/public-api.sh --update    # rewrite them after an API change
```

The planner's own checks, which CI runs in a job of their own (the
`asap_planner` binary must be built first, for example by the planner's
tests):

```sh
python3 -m pip install py-mini-racer==0.6.0
(cd tools/planner/dag-viewer && python3 -m unittest test_viewer test_server)
(cd tools/planner/calibration_gate && python3 -m unittest test_calibration_gate)
(cd tools/planner/clickhouse && python3 -m unittest test_extract_functions)
node --test tools/planner/dag-viewer/stages.test.mjs tools/planner/dag-viewer/memo.test.mjs
bash scripts/ci/verify_planner_external_consumer.sh   # a crate outside the workspace uses the planner by git tag
python3 scripts/ci/verify_metricsql_vendored_baseline.py
```

The Docker image's build context must keep every workspace source file
(CI's data-plane job checks it):

```sh
python3 scripts/ci/check_docker_context.py
```

The planner's plan snapshots (`crates/core/planner/asap-planner-cli/tests/corpus_snapshots/`)
record the plan selected for each query. A PR that changes them says under
**Verification** which queries changed and why, and a person confirms the why.

## Correctness against exact answers

`asap-integration-tests/` plans workloads with the planner, installs them into
a server built from its router, drives it over its protocols, and compares
its answers with the Planner's executor run over every raw sample
(`planner_executor_parity`, among others). The crate-graph test
(`crate_graph`) checks the [dependency rules](architecture/crate-graph.md).

## PromQL compliance

There is no PromQL compliance suite in this repository yet. PromQL
semantics come from the planner's executor (`asap-executor`), which the
planner's own tests cover.

## Benchmarks and profiling

See [Benchmarks](performance/benchmarks.md) and [Profiling](performance/profiling.md).

## What CI runs

On every pull request (`.github/workflows/mvp-ci.yml`): `cargo fmt`,
`cargo check`, `cargo clippy` with warnings denied, `cargo test`, the
eval harness's Python unit tests, the docs check
(`python3 scripts/ci/check_docs.py`), the tool callers check
(`python3 scripts/ci/check_tool_callers.py`) and the library guide's example
(`cargo run -p asap-examples --example plan_a_workload`). Which test
catches what is in [Testing](testing.md). The Public API workflow checks the
`public-api.txt` snapshots on every non-draft pull request. The Docker images
workflow builds the images when a pull request changes how they are built
([Releases](releases.md#docker-images)).
