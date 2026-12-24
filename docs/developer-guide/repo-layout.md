# Repository layout

What each folder of the repository holds, how packages are named, and which
crate may depend on which. Why the backend is split this way is in
[architecture.md](architecture.md).

## Folder tree

```text
ASAPQuery-backend/
├── Cargo.toml                    # workspace
├── bins/
│   ├── asapdb-server/            # the server
│   └── asapdb-cli/               # the command line: plan a workload, show a plan's parallelism
├── crates/
│   ├── adapters/
│   │   ├── ingest-file/
│   │   ├── ingest-otlp/
│   │   ├── ingest-prometheus-remote-write/
│   │   ├── ingest-victoriametrics-remote-write/
│   │   ├── query-clickhouse-http/
│   │   └── query-prometheus-http/
│   ├── core/
│   │   ├── planner/
│   │   └── data-plane/
│   │       ├── ingest-engine/
│   │       ├── query-engine/
│   │       └── storage-engine/
│   ├── common/
│   ├── self-instrumentation/
│   └── benchmarks/               # not a crate: micro/ and scripts/
├── integration-tests/
├── examples/
├── eval/
├── deployment/
├── scripts/
└── docs/
```

## What each folder holds

| Path | Holds |
|---|---|
| `bins/asapdb-server/` | The server: flags, wiring of storage, engines and adapters, plan install (`PlanInstaller`), status, readiness, event-time barrier and `/metrics` routes |
| `bins/asapdb-cli/` | The command line: workload → plan file, collector views file, a plan's parallelism as text, JSON or HTML |
| `crates/core/planner/` | Calls `asap-planner` on a workload with this backend's deployment inputs; decides a plan's parallelism (`plan_parallelism`) |
| `crates/core/data-plane/ingest-engine/` | Ingest shards, ingest coordinator, precompute pool and committer, declared-sign check, back-pressure, raw-store forwarding; the ingest boundary (`SampleBuilder`) |
| `crates/core/data-plane/query-engine/` | `QueryEngine`: matches a query to the plan, runs it on the query workers, says whether to forward; SQL window matching, result cache; the query boundary (`QueryRequest`, `QueryResult`, `FallbackClient`) |
| `crates/core/data-plane/storage-engine/` | Raw samples and views: memory tier, window cache, segments, persistence, persist threads |
| `crates/common/` | Types no single crate owns: `InstalledPlan`, `PlanId`, `InstallError`, `ParallelismPlan` |
| `crates/self-instrumentation/` | The backend's measurements of itself and their `/metrics` text |
| `crates/adapters/ingest-prometheus-remote-write/` | Remote Write v1, `POST /api/v1/write`, raw-store tee; its protobuf reader, series cache and replies serve the other ingest adapters |
| `crates/adapters/ingest-victoriametrics-remote-write/` | VictoriaMetrics Remote Write (zstd), `POST /api/v1/import` |
| `crates/adapters/ingest-otlp/` | OTLP metrics over HTTP (`POST /v1/metrics`) and gRPC (`MetricsService`) |
| `crates/adapters/ingest-file/` | CSV and JSON-lines files at startup (`--ingest-file`) |
| `crates/adapters/query-prometheus-http/` | Prometheus HTTP API (`/api/v1/query`, `/api/v1/query_range`) and its fallback client |
| `crates/adapters/query-clickhouse-http/` | ClickHouse HTTP routes (`/clickhouse/query`, `/clickhouse/ping`) and their fallback client |
| `crates/benchmarks/` | Micro benchmarks (`micro/`, built as examples of `asapdb-server`) and profiling scripts (`scripts/`) |
| `integration-tests/` | End-to-end tests, their workloads, and the crate-graph check |
| `examples/` | Runnable examples (`cargo run -p examples --example <name>`), such as `remote_write_load` |
| `eval/` | Comparisons with other systems and the live demo; see [eval/README.md](https://github.com/ProjectASAP/ASAPQuery-backend/blob/main/eval/README.md) |
| `deployment/` | Docker image, Compose file, and `monitoring/` (Prometheus, exporters, Grafana) |
| `scripts/` | CI, `public-api.sh`, and the Planner dependency updater |
| `docs/` | Product docs: `user-guide/`, `cli-reference/`, `api-reference/`, `developer-guide/` (this page); `design/` records; `examples/` workloads |

## Names

- Each leaf folder is one crate. A package is named exactly after its
  folder, hyphenated: `crates/core/data-plane/ingest-engine` is package
  `ingest-engine`, written `ingest_engine::` in code; `crates/adapters/ingest-otlp`
  is `ingest-otlp`.
- The grouping folders `bins/`, `crates/`, `crates/adapters/`,
  `crates/core/` and `crates/core/data-plane/` hold only crates, no package
  of their own. `crates/benchmarks/` is not a crate.

## Dependency rules

`integration-tests/tests/crate_graph.rs` checks every `[dependencies]` and
`[dev-dependencies]` edge from `cargo metadata` against these rules, and the
two naming rules above. A new crate fails the test until it has a role.

| Role | Crates | May depend on (workspace) | Pinned external crates |
|---|---|---|---|
| Leaves | `common`, `self-instrumentation` | nothing | `common`: `asap-types`; `self-instrumentation`: none |
| Ingestion adapters | `ingest-*` | `common`, `ingest-engine`, `self-instrumentation`, `ingest-prometheus-remote-write` | `ingest-otlp`: `asap-collector-otlp`; others none |
| Query adapters | `query-*` | `common`, `query-engine` | none |
| Storage engine | `storage-engine` | `common`, `self-instrumentation` | `asap-executor` |
| Engines | `ingest-engine`, `query-engine` | `common`, `self-instrumentation`, `storage-engine`; never each other, never an adapter | `asap-executor`; `ingest-engine` also `asap-collector-contract` |
| Planner integration | `planner` | `common` | `asap-planner`, `asap-types`, `asap-collector-contract` |
| Binaries | `asapdb-server`, `asapdb-cli` | everything | any |
| Integration tests | `integration-tests` | everything | any |
| Examples | `examples` | everything but the binaries | any |

In `[dev-dependencies]`, the engines may also use `planner`, and any crate
may use any pinned crate. No crate but `integration-tests` depends on a
binary, and none depends on `integration-tests` or `examples`.

The test's `EXCEPTIONS` list holds the forbidden edges the workspace still
has, and fails when one is no longer needed. It has one:
`storage-engine` → `asap_sketchlib`.

## `crates/benchmarks/` versus `eval/`

- `crates/benchmarks/` measures the backend alone and guards against
  regressions. It runs often and needs only this repository.
- `eval/` compares the backend with other systems. It installs other
  systems, runs long and writes large results, which stay out of git
  (`eval/.gitignore`). Private workloads and anything derived from them
  never go into `eval/`.
