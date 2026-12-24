# Build and test

Build from source, run the tests CI runs, and check correctness and speed.

## Toolchain and build

Rust stable, plus a C/C++ toolchain with `cmake` and `libclang`. The
ASAPPlanner crates are git dependencies pinned in `Cargo.toml`.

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
`cargo test -p storage-engine`. The executables' tests also check that the
[CLI reference](../cli-reference/index.md) matches their flags;
`UPDATE_CLI_REFERENCE=1 cargo test -p asapdb-server -p asapdb-cli --bins cli_reference`
rewrites its option tables.

Each library crate's public API is snapshot in `public-api.txt`:

```sh
scripts/public-api.sh --install   # the pinned nightly and cargo-public-api
scripts/public-api.sh             # check every snapshot
scripts/public-api.sh --update    # rewrite them after an API change
```

## Correctness against exact answers

`integration-tests/` plans workloads with the planner, installs them into
a server built from its router, drives it over its protocols, and compares
its answers with the Planner's executor run over every raw sample
(`planner_executor_parity`, among others). The crate-graph test
(`crate_graph`) checks the [dependency rules](repo-layout.md#dependency-rules).

## PromQL compliance

There is no PromQL compliance suite in this repository yet. PromQL
semantics come from ASAPPlanner's executor, which ASAPPlanner tests.

## Benchmarks before and after a change

`crates/benchmarks/micro/` holds micro benchmarks, built as examples of
`data-plane-server`:

```sh
cargo run --release -p data-plane-server --example ingest_bench -- 10000 300
```

`crates/benchmarks/scripts/profile.sh` records a flamegraph of a running
server. Comparisons with other systems are in
[eval/](https://github.com/ProjectASAP/ASAPQuery-backend/blob/main/eval/README.md).

## What CI runs

On every pull request (`.github/workflows/mvp-ci.yml`): `cargo fmt`,
`cargo check`, `cargo clippy` with warnings denied, `cargo test`, and the
eval harness's Python unit tests. The Public API workflow checks the
`public-api.txt` snapshots on every non-draft pull request.
