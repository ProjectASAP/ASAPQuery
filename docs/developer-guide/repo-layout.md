# Repository layout

What each folder of the repository holds, how packages are named, and which
crate may depend on which. Why the backend is split this way is in
[architecture.md](architecture/data-plane.md).

## Folder tree

```text
ASAPQuery/
├── Cargo.toml                         # workspace
├── bins/                              # binary crates; nothing depends on them
│   ├── asapdb-server/                 # the server: runs asap-data-plane-server's startup, binds and serves
│   └── asapdb-cli/                    # the command line: plan, parallelism, check; query, import, status
├── crates/
│   ├── adapters/
│   │   ├── asap-ingest-file/
│   │   ├── asap-ingest-otlp/
│   │   ├── asap-ingest-prometheus-remote-write/
│   │   ├── asap-ingest-victoriametrics-remote-write/
│   │   ├── asap-query-clickhouse-http/
│   │   └── asap-query-prometheus-http/
│   ├── core/
│   │   ├── planner/                   # the planner library: one crate per folder (below), and calibration/
│   │   ├── asap-data-plane-server/    # the server's flags, startup, planning, install and routes
│   │   └── data-plane/
│   │       ├── asap-collector-contract/  # the collector <-> data plane wire contract
│   │       ├── asap-ingest-engine/
│   │       ├── asap-installed-plan/
│   │       ├── asap-query-engine/
│   │       └── asap-storage-engine/
│   ├── asap-self-instrumentation/
│   └── benchmarks/                    # not a crate: micro/ and scripts/
├── asap-integration-tests/
├── asap-examples/
├── eval/
├── deployment/
├── tools/
│   └── planner/                       # the planner's manual developer tools (DAG viewer, calibration gate, …)
├── scripts/
│   └── ci/                            # CI check scripts
└── docs/
```

## What each folder holds

| Path | Holds |
|---|---|
| `bins/asapdb-server/` | The server's `main`: parses `ServerArgs`, runs the startup, binds `--listen` (and `--otlp-grpc-listen`), serves, shuts down |
| `bins/asapdb-cli/` | The command line: `plan` (workload → plan file, collector views file), `parallelism` (a plan's parallelism as text, JSON or HTML), `check` (the server's startup, offline); `query`, `import`, `status` (HTTP to a running server) |
| `crates/core/asap-data-plane-server/` | The data plane as a server, short of binding its ports: the server's flags (`ServerArgs`), the startup they drive (`startup`), wiring of storage, engines and adapters, plan install (`PlanInstaller`), status, readiness, event-time barrier and `/metrics` routes (`DataPlane`, `router`); planning a workload with the planner for this data plane and the plan file (`planning`), the collector-views file (`collector_views_file`) |
| `crates/core/planner/` | The planner library, one crate per folder: the facade `asap-planner`; `asap-types` (plan IR and plan types); `asap-executor` (the runtime the data plane executes plans with); the frontends `asap-frontend-*`, `asap-sql-function-catalog` and the vendored `metricsql_common` and `metricsql_parser` (not a workspace member); the stages `asap-stage0-memo`, `asap-stage1-pass1-per-computation-candidates`, `asap-stage1-pass2-reuse-candidates`, `asap-stage2-physical-optimization`, `asap-stage3-plan-selection`; the phases after Stage 3 `asap-source-pushdown` (which nodes a source such as the collector computes before ingest) and `asap-parallelism` (how the engines parallelize the plan, and its viewer); the models `asap-accuracy`, `asap-cost`; `asap-planner-cli` (the `asap_planner` command line), `asap-devtools`, `asap-planner-integration-tests`; and `calibration/` (measured cost files, not a crate). See [docs/planner/](https://github.com/ProjectASAP/ASAPQuery/blob/main/docs/planner/README.md) |
| `crates/core/data-plane/asap-ingest-engine/` | Ingest shards, ingest coordinator, precompute pool and committer, declared-sign check, back-pressure, raw-store forwarding; the ingest boundary (`SampleBuilder`) |
| `crates/core/data-plane/asap-query-engine/` | `QueryEngine`: matches a query to the plan, runs it on the query workers, says whether to forward; SQL window matching, result cache; the query boundary (`QueryRequest`, `QueryResult`, `FallbackClient`) |
| `crates/core/data-plane/asap-storage-engine/` | Raw samples and views: memory tier, window cache, segments, persistence, persist threads |
| `crates/core/data-plane/asap-installed-plan/` | The plan both engines install: `InstalledPlan` (the plan, its `PlanId` and its `ParallelismPlan`), `InstallError` |
| `crates/core/data-plane/asap-collector-contract/` | The collector ↔ data plane wire contract, which the collector repository builds against: `collector-views.json` (`CollectorViewsFile`, built by `CollectorViewsFile::new`), the state-sequence frame, the view metadata and state keys, the exact-state header, `ViewMatchKey`, and the OTLP → Prometheus label rules with their golden table |
| `crates/asap-self-instrumentation/` | The backend's measurements of itself and their `/metrics` text |
| `crates/adapters/asap-ingest-prometheus-remote-write/` | Remote Write v1, `POST /api/v1/write`, raw-store tee; its protobuf reader, series cache and replies serve the other ingest adapters |
| `crates/adapters/asap-ingest-victoriametrics-remote-write/` | VictoriaMetrics Remote Write (zstd), `POST /api/v1/import` |
| `crates/adapters/asap-ingest-otlp/` | OTLP metrics over HTTP (`POST /v1/metrics`) and gRPC (`MetricsService`) |
| `crates/adapters/asap-ingest-file/` | CSV and JSON-lines files at startup (`--ingest-file`) |
| `crates/adapters/asap-query-prometheus-http/` | Prometheus HTTP API (`/api/v1/query`, `/api/v1/query_range`) and its fallback client |
| `crates/adapters/asap-query-clickhouse-http/` | ClickHouse HTTP routes (`/clickhouse/query`, `/clickhouse/ping`) and their fallback client |
| `crates/benchmarks/` | Micro benchmarks (`micro/`, built as examples of `asap-data-plane-server`) and profiling scripts (`scripts/`) |
| `asap-integration-tests/` | End-to-end tests, their workloads, and the crate-graph check |
| `asap-examples/` | Runnable examples (`cargo run -p asap-examples --example <name>`), such as `remote_write_load` |
| `eval/` | Comparisons with other systems and the live demo; see [eval/README.md](https://github.com/ProjectASAP/ASAPQuery/blob/main/eval/README.md) |
| `deployment/` | Docker image, Compose file, and `monitoring/` (Prometheus, exporters, Grafana) |
| `tools/planner/` | The planner's manual developer tools: `dag-viewer/`, `calibration_gate/`, `planner-bench/`, `clickhouse/`, `metrics_observability/` |
| `scripts/` | `public-api.sh`, and `ci/`: the CI check scripts (planner external-consumer build, vendored MetricsQL parser baseline) |
| `docs/` | Product docs: `user-guide/`, `cli-reference/`, `api-reference/`, `developer-guide/` (this page); `design/` records; `examples/` workloads; `planner/` (the planner's docs, moved as they were) |

## Names

- Each leaf folder is one crate. A package is named exactly after its
  folder: `crates/core/data-plane/asap-ingest-engine` is package
  `asap-ingest-engine`, written `asap_ingest_engine::` in code; `crates/adapters/asap-ingest-otlp`
  is `asap-ingest-otlp`; `crates/core/planner/asap-types` is `asap-types`.
- The grouping folders `bins/`, `crates/`, `crates/adapters/`,
  `crates/core/`, `crates/core/data-plane/` and `crates/core/planner/` hold
  only crates and grouping folders, no package of their own. The exceptions,
  `crates/benchmarks/` and `crates/core/planner/calibration/` (not crates),
  are listed in the crate-graph test's `GROUPING_FOLDER_EXCEPTIONS`, which
  only shrinks.
- A crate is under `crates/core/planner/` exactly when it is a planner crate.

## Dependency rules

`asap-integration-tests/tests/crate_graph.rs` checks every `[dependencies]` and
`[dev-dependencies]` edge from `cargo metadata` against these rules, and the
naming rules above. A new crate fails the test until it has a role.

### Inside the planner

| Role | Crates | May depend on (workspace) |
|---|---|---|
| Types | `asap-types` | nothing |
| Shared models | `asap-accuracy`, `asap-cost` | `asap-types` |
| Frontend helpers | `asap-frontend-common`, `asap-sql-function-catalog`, `metricsql_common` | `asap-types`, other helpers |
| Stages | `asap-frontend-promql`, `asap-frontend-sql`, `asap-frontend-sil`, `asap-frontend-metricsql`, `asap-stage0-memo`, `asap-stage1-pass1-per-computation-candidates`, `asap-stage1-pass2-reuse-candidates`, `asap-stage2-physical-optimization`, `asap-stage3-plan-selection`, `asap-source-pushdown`, `asap-parallelism` | the types, shared models and helpers; never another stage |
| Executor | `asap-executor` | `asap-types` |
| Facade | `asap-planner` | every planner crate but the CLI, devtools and integration tests |
| CLI | `asap-planner-cli` | every planner crate but devtools and integration tests |
| Unrestricted | `asap-devtools`, `asap-planner-integration-tests` | every planner crate; nothing depends on them |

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

### Data plane to planner

Every data-plane crate may depend on `asap-types` and `asap-executor`
(`asap-collector-contract` on `asap-types` only). Only
`asap-data-plane-server`, the binaries, `asap-integration-tests` and `asap-examples` depend
on the facade `asap-planner`; the engines and the storage engine use it in
tests only. No data-plane crate depends on any other planner crate.

### Inside the data plane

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

## `crates/benchmarks/` versus `eval/`

- `crates/benchmarks/` measures the backend alone and guards against
  regressions. It runs often and needs only this repository.
- `eval/` compares the backend with other systems. It installs other
  systems, runs long and writes large results, which stay out of git
  (`eval/.gitignore`). Private workloads and anything derived from them
  never go into `eval/`.
