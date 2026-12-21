//! The workspace crate graph follows the dependency rules in
//! docs/design/repo-layout.md.
//!
//! The test reads `cargo metadata --format-version 1 --no-deps` and checks
//! every `[dependencies]` and `[dev-dependencies]` edge of a workspace crate:
//! an edge to another workspace crate against [`rule_violated`], and an edge
//! to a pinned ASAPPlanner crate ([`PLANNER_CRATES`]) against
//! [`planner_crates_allowed`]. Build-dependencies are not checked. Each
//! workspace crate has a role ([`role_of`]):
//!
//! - **leaves**: `common` (boundary types) and `internal_metrics` (the data
//!   plane's measurements of itself) depend on no workspace crate;
//! - **ingestion adapters** (role `ingestion_adapter`) depend on `common` and on
//!   `prometheus_remote_write` (the shared sample decoding);
//! - **query adapters** (role `query_adapter`) depend on `common`;
//! - the **storage engine** (`storage`) depends on `common` and `internal_metrics`;
//! - the **engines** (the ingest engine `precompute` and the query
//!   engine `query`) depend on `common`, `internal_metrics` and `storage`,
//!   never on each other or on an adapter. Each depends on
//!   `internal_metrics` directly, not through `storage`; an edge to `storage`
//!   comes from real store reads or writes;
//! - the **planner integration** (`control_plane`) depends on `common`;
//! - **data_plane** (the server: routes and wiring) may depend on every
//!   crate;
//! - in tests, the engines and `data_plane` may also depend on
//!   `control_plane` to plan their workloads, and on any pinned ASAPPlanner
//!   crate; no crate depends on `data_plane`.
//!
//! The edges the rules forbid but the workspace has today are listed, each
//! with its reason and the step that removes it, in [`EXCEPTIONS`], and the
//! crates to delete in [`CRATES_TO_DELETE`]. A new workspace crate fails the
//! test until it gets a role, and an entry of either list the workspace no
//! longer needs fails it too, so both lists only shrink.

use serde_json::Value;

/// What a workspace crate is, for the dependency rules.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Role {
    /// `common`, a leaf: the boundary types between adapters and engines.
    Common,
    /// `internal_metrics`, a leaf: the data plane's measurements of itself.
    InternalMetrics,
    /// `ingestion_adapter`: a protocol under `adapters/ingestion-adapter`.
    IngestionAdapter,
    /// `query_adapter`: a protocol under `adapters/query-adapter`.
    QueryAdapter,
    /// `storage`, the storage engine: raw data and materialized-view windows.
    Storage,
    /// The ingest engine and the query engine, over the store.
    Engine,
    /// `control_plane`: asks ASAPPlanner for the plan.
    Planner,
    /// `data_plane`: the server binary, its routes and the wiring.
    DataPlane,
}

/// The role of workspace crate `name`; `None` for a crate not classified yet.
fn role_of(name: &str) -> Option<Role> {
    Some(match name {
        "common" => Role::Common,
        "internal_metrics" => Role::InternalMetrics,
        "prometheus_remote_write" | "victoriametrics_remote_write" | "otlp" | "file_ingest" => {
            Role::IngestionAdapter
        }
        "prometheus_http" | "clickhouse_http" => Role::QueryAdapter,
        "storage" => Role::Storage,
        "precompute" | "query" => Role::Engine,
        "control_plane" => Role::Planner,
        "data_plane" => Role::DataPlane,
        _ => return None,
    })
}

/// The rule an edge from workspace crate `from` to workspace crate `to`
/// breaks, or `None` when the edge is allowed. `dev` is true for a
/// `[dev-dependencies]` edge.
fn rule_violated(from: (&str, Role), to: (&str, Role), dev: bool) -> Option<&'static str> {
    use Role::*;
    match (from.1, to.1) {
        (_, DataPlane) => Some("no crate depends on data_plane"),
        (DataPlane, _) => None,
        (Engine, Planner) if dev => None,
        (_, Planner) => Some("only the tests of the engines and data_plane use control_plane"),
        (Common | InternalMetrics, _) => {
            Some("common and internal_metrics are leaves: no workspace dependency")
        }
        (IngestionAdapter, Common) => None,
        (IngestionAdapter, IngestionAdapter) if to.0 == "prometheus_remote_write" => None,
        (IngestionAdapter, _) => {
            Some("an ingestion adapter depends only on common and prometheus_remote_write")
        }
        (QueryAdapter, Common) => None,
        (QueryAdapter, _) => Some("a query adapter depends only on common"),
        (Storage, Common | InternalMetrics) => None,
        (Storage, _) => Some("storage depends only on common and internal_metrics"),
        (Engine, Engine) => Some("the two engines never depend on each other"),
        (Engine, Common | InternalMetrics | Storage) => None,
        (Engine, _) => Some("an engine depends only on common, internal_metrics and storage"),
        (Planner, Common) => None,
        (Planner, _) => Some("control_plane depends only on common"),
    }
}

/// The crates the backend pins from ASAPPlanner and the collector repository.
const PLANNER_CRATES: &[&str] = &[
    "asap-planner",
    "asap-executor",
    "asap-types",
    "asap_sketchlib",
    "asap-collector-contract",
];

/// The pinned crates workspace crate `name` (of `role`) may use in
/// `[dependencies]`; tests may use any.
fn planner_crates_allowed(name: &str, role: Role) -> &'static [&'static str] {
    match role {
        // Boundary types name the plan's IR types at most.
        Role::Common => &["asap-types"],
        Role::InternalMetrics | Role::IngestionAdapter | Role::QueryAdapter => &[],
        // The store implements the executor's `DataStore`.
        Role::Storage => &["asap-executor"],
        // The ingest engine also ingests the collector's view states.
        Role::Engine if name == "precompute" => &["asap-executor", "asap-collector-contract"],
        Role::Engine => &["asap-executor"],
        // Plans the workload and writes the collector's views file.
        Role::Planner => &["asap-planner", "asap-types", "asap-collector-contract"],
        Role::DataPlane => PLANNER_CRATES,
    }
}

/// A `[dependencies]` edge the rules forbid that the workspace keeps for now:
/// (from, to).
type Exception = (&'static str, &'static str);

/// The forbidden edges the workspace has today, each with its reason and the
/// step that removes it (the table in docs/design/repo-layout.md).
const EXCEPTIONS: &[Exception] = &[
    // `common` re-exports planner types, and `InstalledPlan` holds
    // `InstallablePlan`, so every adapter compiles ASAPPlanner through it.
    // Removed by A1: common keeps only boundary types, with
    // `InstallablePlan` from asap-types.
    ("common", "asap-planner"),
    // The collector view-state types (`ViewStateBatch`) live in `common`.
    // Removed by A1: they move to the ingest engine's collector module.
    ("common", "asap-collector-contract"),
    // The OTLP adapter decodes collector-built view states inside OTLP
    // requests. Removed by A3: view-key and state decoding move to the
    // ingest engine's collector module; the adapter hands over raw payloads.
    ("otlp", "asap-collector-contract"),
    // The planner integration uses the collector view-key format from the
    // OTLP adapter. Removed by A3.
    ("control_plane", "otlp"),
    // The store encodes sketch states itself, naming executor kernels and
    // sketch types. Removed by A6: ASAPPlanner encodes and decodes each
    // state type, and the store keeps bytes.
    ("storage", "asap_sketchlib"),
];

/// Workspace crates outside v1 scope, each with the step that deletes it.
const CRATES_TO_DELETE: &[&str] = &[
    // Elasticsearch routes; Elasticsearch DSL is out of v1. Deleted by C8.
    "elastic_http",
];

/// One message per edge of `metadata` (the JSON of
/// `cargo metadata --format-version 1 --no-deps`) that breaks a rule and is
/// not in `exceptions`, one per unclassified crate not in `to_delete`, then
/// one per entry of `exceptions` or `to_delete` the workspace no longer has.
fn crate_graph_violations(
    metadata: &Value,
    exceptions: &[Exception],
    to_delete: &[&str],
) -> Vec<String> {
    let packages = metadata["packages"]
        .as_array()
        .expect("cargo metadata lists `packages`");
    let names: Vec<&str> = packages
        .iter()
        .map(|p| p["name"].as_str().expect("package `name`"))
        .collect();
    let mut violations = Vec::new();
    let mut exception_used = vec![false; exceptions.len()];
    for package in packages {
        let from = package["name"].as_str().expect("package `name`");
        let Some(from_role) = role_of(from) else {
            if !to_delete.contains(&from) {
                violations.push(format!(
                    "workspace crate `{from}` has no role: add it to `role_of` in \
                     crates/data-plane/tests/crate_graph.rs"
                ));
            }
            continue;
        };
        for dependency in package["dependencies"].as_array().into_iter().flatten() {
            let to = dependency["name"].as_str().expect("dependency `name`");
            // `kind` is null for `[dependencies]`, "dev" or "build" otherwise.
            let dev = match dependency["kind"].as_str() {
                None => false,
                Some("dev") => true,
                Some(_) => continue,
            };
            let rule = if names.contains(&to) {
                if to == from {
                    continue;
                }
                let Some(to_role) = role_of(to) else {
                    // Reported once, as its own package above.
                    continue;
                };
                rule_violated((from, from_role), (to, to_role), dev)
            } else if PLANNER_CRATES.contains(&to) && !dev {
                (!planner_crates_allowed(from, from_role).contains(&to))
                    .then_some("only the crates that need a pinned ASAPPlanner crate use it")
            } else {
                continue;
            };
            let Some(rule) = rule else {
                continue;
            };
            let excepted = (!dev)
                .then(|| exceptions.iter().position(|e| *e == (from, to)))
                .flatten();
            match excepted {
                Some(i) => exception_used[i] = true,
                None => {
                    let section = if dev {
                        "[dev-dependencies]"
                    } else {
                        "[dependencies]"
                    };
                    violations.push(format!("forbidden {section} edge {from} -> {to}: {rule}"));
                }
            }
        }
    }
    for ((from, to), used) in exceptions.iter().zip(exception_used) {
        if !used {
            violations.push(format!(
                "exception {from} -> {to} is no longer needed: delete it from EXCEPTIONS"
            ));
        }
    }
    for name in to_delete {
        if !names.contains(name) {
            violations.push(format!(
                "crate `{name}` is gone: delete it from CRATES_TO_DELETE"
            ));
        }
    }
    violations
}

#[test]
fn workspace_crate_graph_follows_the_dependency_rules() {
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_string());
    let output = std::process::Command::new(cargo)
        .args([
            "metadata",
            "--format-version",
            "1",
            "--no-deps",
            "--manifest-path",
        ])
        .arg(concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml"))
        .output()
        .expect("cargo metadata runs");
    assert!(
        output.status.success(),
        "cargo metadata failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let metadata: Value = serde_json::from_slice(&output.stdout).expect("cargo metadata is JSON");
    let violations = crate_graph_violations(&metadata, EXCEPTIONS, CRATES_TO_DELETE);
    assert!(violations.is_empty(), "{}", violations.join("\n"));
}

/// A package of synthetic `cargo metadata` JSON with `[dependencies]` on
/// `deps` and `[dev-dependencies]` on `dev_deps`.
fn package(name: &str, deps: &[&str], dev_deps: &[&str]) -> Value {
    let normal = deps
        .iter()
        .map(|d| serde_json::json!({"name": d, "kind": null}));
    let dev = dev_deps
        .iter()
        .map(|d| serde_json::json!({"name": d, "kind": "dev"}));
    serde_json::json!({"name": name, "dependencies": normal.chain(dev).collect::<Vec<_>>()})
}

#[test]
fn checker_rejects_an_engine_on_the_other_engine_and_an_adapter_on_storage() {
    let metadata = serde_json::json!({"packages": [
        package("common", &[], &[]),
        package("storage", &["common"], &[]),
        package("query", &["storage"], &[]),
        // Forbidden: the ingest engine on the query engine.
        package("precompute", &["storage", "query"], &[]),
        // Forbidden: a query adapter on storage.
        package("prometheus_http", &["common", "storage"], &[]),
    ]});
    assert_eq!(
        crate_graph_violations(&metadata, &[], &[]),
        vec![
            "forbidden [dependencies] edge precompute -> query: \
             the two engines never depend on each other"
                .to_string(),
            "forbidden [dependencies] edge prometheus_http -> storage: \
             a query adapter depends only on common"
                .to_string(),
        ]
    );
}

#[test]
fn checker_allows_ingestion_adapters_only_the_shared_decoding() {
    let metadata = serde_json::json!({"packages": [
        package("common", &[], &[]),
        package("prometheus_remote_write", &[], &[]),
        package("victoriametrics_remote_write", &["prometheus_remote_write"], &[]),
        // Forbidden: an ingestion adapter on another adapter's own code.
        package("file_ingest", &["victoriametrics_remote_write"], &[]),
    ]});
    assert_eq!(
        crate_graph_violations(&metadata, &[], &[]),
        vec![
            "forbidden [dependencies] edge file_ingest -> victoriametrics_remote_write: \
             an ingestion adapter depends only on common and prometheus_remote_write"
                .to_string(),
        ]
    );
}

#[test]
fn checker_lets_tests_plan_through_control_plane_and_use_any_planner_crate() {
    let metadata = serde_json::json!({"packages": [
        // Allowed: common on asap-types; external crates are not checked.
        package("common", &["asap-types", "serde"], &[]),
        package("control_plane", &["common", "asap-planner"], &[]),
        // Allowed: engine and data_plane tests plan through control_plane
        // and use any pinned crate.
        package("query", &["common"], &["control_plane", "asap_sketchlib"]),
        package("data_plane", &["common", "asap-planner"], &["control_plane"]),
        // Forbidden: a query adapter compiling ASAPPlanner, and its tests on
        // control_plane.
        package("clickhouse_http", &["common", "asap-planner"], &["control_plane"]),
    ]});
    assert_eq!(
        crate_graph_violations(&metadata, &[], &[]),
        vec![
            "forbidden [dependencies] edge clickhouse_http -> asap-planner: \
             only the crates that need a pinned ASAPPlanner crate use it"
                .to_string(),
            "forbidden [dev-dependencies] edge clickhouse_http -> control_plane: \
             only the tests of the engines and data_plane use control_plane"
                .to_string(),
        ]
    );
}

#[test]
fn checker_rejects_an_unclassified_crate_and_stale_list_entries() {
    let metadata = serde_json::json!({"packages": [
        package("common", &["asap-planner"], &[]),
        package("new_crate", &[], &[]),
    ]});
    let exceptions = [("common", "asap-planner"), ("storage", "asap_sketchlib")];
    assert_eq!(
        crate_graph_violations(&metadata, &exceptions, &["elastic_http"]),
        vec![
            "workspace crate `new_crate` has no role: add it to `role_of` in \
             crates/data-plane/tests/crate_graph.rs"
                .to_string(),
            "exception storage -> asap_sketchlib is no longer needed: delete it from EXCEPTIONS"
                .to_string(),
            "crate `elastic_http` is gone: delete it from CRATES_TO_DELETE".to_string(),
        ]
    );
}
