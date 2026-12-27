# Crate graph

Which workspace crate may depend on which, as the `crate_graph` test enforces.

## The rules

`asap-integration-tests/tests/crate_graph.rs` checks every `[dependencies]` and
`[dev-dependencies]` edge from `cargo metadata` against these rules, and the
naming rules in [Repository layout](../repo-layout.md#names). A new crate fails the test until it has a role.

## Inside the planner

| Role | Crates | May depend on (workspace) |
|---|---|---|
| Types | `asap-types` | nothing |
| Memo | `asap-memo` | `asap-types` (its tests: no stage crate, model or facade) |
| Shared models | `asap-accuracy`, `asap-cost` | `asap-types`, `asap-memo` |
| Frontend helpers | `asap-frontend-common`, `asap-sql-function-catalog`, `metricsql_common` | `asap-types`, other helpers |
| Stages | `asap-frontend-promql`, `asap-frontend-sql`, `asap-frontend-sil`, `asap-frontend-metricsql`, `asap-stage1-pass1-per-computation-candidates`, `asap-stage1-pass2-reuse-candidates`, `asap-stage2-physical-optimization`, `asap-stage3-plan-selection`, `asap-source-pushdown`, `asap-parallelism` | the types, the memo (not the frontends), shared models and helpers; never another stage |
| Executor | `asap-executor` | `asap-types`; never `asap-memo`, in tests either |
| Facade | `asap-planner` | every planner crate but the CLI, devtools and integration tests |
| CLI | `asap-planner-cli` | every planner crate but devtools and integration tests |
| Unrestricted | `asap-devtools`, `asap-planner-integration-tests` | every planner crate; nothing depends on them |

`asap-types` is the contract the executor, the data plane and the collector
read; `asap-memo` is the planner's internal working state, so only planner
crates (not the executor) depend on it. It is its own crate because stage
crates never depend on each other, and one stage's output is the next one's
input.

A stage crate's tests (`[dev-dependencies]`) never use another stage crate
or the facade, and no crate's tests use `asap-devtools` or
`asap-planner-integration-tests` (but each other's). Planner crates may use
`asap_sketchlib`, no other pinned external crate.

**The planner stays a standalone library**: no crate under
`crates/core/planner/` depends on a crate outside it, in tests either.
`scripts/ci/verify_planner_external_consumer.sh` uses `asap-planner` and
`asap-types` by git tag from a crate outside the workspace, and plans a
workload through the facade; it also uses `asap-collector-contract` (the
collector repository pins all three by git).

## Data plane to planner

Every data-plane crate may depend on `asap-types` and `asap-executor`
(`asap-collector-contract` on `asap-types` only). Only
`asap-data-plane-server`, the binaries, `asap-integration-tests` and `asap-examples` depend
on the facade `asap-planner`; the engines and the storage engine use it in
tests only. No data-plane crate depends on any other planner crate.

## Inside the data plane

| Role | Crates | May depend on (workspace) | Pinned external crates |
|---|---|---|---|
| Leaves | `asap-installed-plan`, `asap-self-instrumentation`, `asap-collector-contract` | no data-plane crate (`asap-collector-contract`: of the planner, `asap-types` only) | none |
| Ingestion adapters | `asap-ingest-*` | `asap-installed-plan`, `asap-ingest-engine`, `asap-self-instrumentation`, `asap-ingest-prometheus-remote-write`; `asap-ingest-otlp` also `asap-collector-contract` | none |
| Query adapters | `asap-query-*` | `asap-installed-plan`, `asap-query-engine` | none |
| Storage engine | `asap-storage-engine` | `asap-installed-plan`, `asap-self-instrumentation` | none |
| Engines | `asap-ingest-engine`, `asap-query-engine` | `asap-installed-plan`, `asap-self-instrumentation`, `asap-storage-engine`; `asap-ingest-engine` also `asap-collector-contract`; never each other, never an adapter | none |
| Data plane server | `asap-data-plane-server` | every library crate | none |
| Binaries | `asapdb-server`, `asapdb-cli` | every library crate; never a binary | any |
| Integration tests | `asap-integration-tests` | every library crate; never a binary | any |
| Examples | `asap-examples` | everything but the binaries | any |

In `[dev-dependencies]`, any crate may use any pinned crate. Only the
crates above that list it use `asap-collector-contract`, the binaries,
the integration tests and the examples aside. Nothing depends on a binary; only the binaries,
the integration tests and the examples depend on `asap-data-plane-server`; and
none depends on `asap-integration-tests` or `asap-examples`.

`asap-data-plane-server` is named owner first (the data plane, as a server) and
sits in `crates/core/`, not in `crates/core/data-plane/`,
which groups the three engines and the plan they install: it depends on the adapters, which an
engine may not.

The test's `EXCEPTIONS` list holds the forbidden edges the workspace still
has, and fails when one is no longer needed. It has one:
`asap-storage-engine` → `asap_sketchlib`.

