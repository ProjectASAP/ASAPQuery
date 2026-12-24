//! The workspace crate graph follows the dependency rules in
//! docs/design/repo-layout.md.
//!
//! The test reads `cargo metadata --format-version 1 --no-deps` and checks
//! every `[dependencies]` and `[dev-dependencies]` edge of a workspace crate:
//! an edge to another workspace crate against [`rule_violated`], and an edge
//! to a pinned external crate ([`PINNED_CRATES`]) against
//! [`pinned_crates_allowed`]. Build-dependencies are not checked. Each
//! workspace crate has a role ([`role_of`]):
//!
//! - **leaves**: `common` (the types with no single owner) and
//!   `self_instrumentation` (the data plane's measurements of itself) depend
//!   on no workspace crate;
//! - **ingestion adapters** (role `ingestion_adapter`) depend on `common`,
//!   on `ingest_engine` (the ingest boundary, and the installed engine their
//!   routes hand requests to), on `self_instrumentation` (their decode time)
//!   and on `prometheus_remote_write` (the shared protobuf wire decoding and
//!   Remote Write replies);
//! - **query adapters** (role `query_adapter`) depend on `common` and on
//!   `query_engine` (the query boundary, and the engine their routes answer
//!   through);
//! - the **storage engine** (`storage_engine`) depends on `common` and `self_instrumentation`;
//! - the **engines** (the ingest engine `ingest_engine` and the query
//!   engine `query_engine`) depend on `common`, `self_instrumentation` and `storage_engine`,
//!   never on each other or on an adapter. Each depends on
//!   `self_instrumentation` directly, not through `storage_engine`; an edge to `storage_engine`
//!   comes from real store reads or writes;
//! - the **planner integration** (`planner`) depends on `common`;
//! - **asapdb_server** (`bins/asapdb-server`: the server's wiring and its
//!   own routes) and **integration_tests** (the end-to-end tests) may depend
//!   on every crate;
//! - in tests, the engines and `asapdb_server` may also depend on
//!   `planner` to plan their workloads, and on any pinned external crate;
//!   no crate but `integration_tests` depends on `asapdb_server`, no crate
//!   on `integration_tests`, and no other crate on an adapter (an ingestion
//!   adapter on `prometheus_remote_write` aside).
//!
//! The edges the rules forbid but the workspace has today are listed, each
//! with its reason and the step that removes it, in [`EXCEPTIONS`]. A new
//! workspace crate fails the test until it gets a role, and an exception
//! the workspace no longer needs fails it too, so the list only shrinks.

use serde_json::Value;

/// What a workspace crate is, for the dependency rules.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Role {
    /// `common`, a leaf: the types with no single owner.
    Common,
    /// `self_instrumentation`, a leaf: the data plane's measurements of itself.
    SelfInstrumentation,
    /// `ingestion_adapter`: a protocol under `adapters/ingestion-adapter`.
    IngestionAdapter,
    /// `query_adapter`: a protocol under `adapters/query-adapter`.
    QueryAdapter,
    /// `storage_engine`, the storage engine: raw data and materialized-view windows.
    StorageEngine,
    /// The ingest engine and the query engine, over the store.
    Engine,
    /// `planner`: asks ASAPPlanner for the plan.
    Planner,
    /// `asapdb_server`: the server binary, its own routes and the wiring.
    Server,
    /// `integration_tests`: the end-to-end tests.
    IntegrationTests,
}

/// The role of workspace crate `name`; `None` for a crate not classified yet.
fn role_of(name: &str) -> Option<Role> {
    Some(match name {
        "common" => Role::Common,
        "self_instrumentation" => Role::SelfInstrumentation,
        "prometheus_remote_write" | "victoriametrics_remote_write" | "otlp" | "file_ingest" => {
            Role::IngestionAdapter
        }
        "prometheus_http" | "clickhouse_http" => Role::QueryAdapter,
        "storage_engine" => Role::StorageEngine,
        "ingest_engine" | "query_engine" => Role::Engine,
        "planner" => Role::Planner,
        "asapdb_server" => Role::Server,
        "integration_tests" => Role::IntegrationTests,
        _ => return None,
    })
}

/// The rule an edge from workspace crate `from` to workspace crate `to`
/// breaks, or `None` when the edge is allowed. `dev` is true for a
/// `[dev-dependencies]` edge.
fn rule_violated(from: (&str, Role), to: (&str, Role), dev: bool) -> Option<&'static str> {
    use Role::*;
    match (from.1, to.1) {
        (IntegrationTests, _) => None,
        (_, IntegrationTests) => Some("no crate depends on integration_tests"),
        (_, Server) => Some("no crate but integration_tests depends on asapdb_server"),
        (Server, _) => None,
        (Engine, Planner) if dev => None,
        (_, Planner) => Some("only the tests of the engines and asapdb_server use planner"),
        (Common | SelfInstrumentation, _) => {
            Some("common and self_instrumentation are leaves: no workspace dependency")
        }
        (IngestionAdapter, Common | SelfInstrumentation) => None,
        (IngestionAdapter, Engine) if to.0 == "ingest_engine" => None,
        (IngestionAdapter, IngestionAdapter) if to.0 == "prometheus_remote_write" => None,
        (IngestionAdapter, _) => Some(
            "an ingestion adapter depends only on common, ingest_engine, \
             self_instrumentation and prometheus_remote_write (its wire decoding and replies)",
        ),
        (QueryAdapter, Common) => None,
        (QueryAdapter, Engine) if to.0 == "query_engine" => None,
        (QueryAdapter, _) => Some("a query adapter depends only on common and query_engine"),
        (StorageEngine, Common | SelfInstrumentation) => None,
        (StorageEngine, _) => {
            Some("storage_engine depends only on common and self_instrumentation")
        }
        (Engine, Engine) => Some("the two engines never depend on each other"),
        (Engine, Common | SelfInstrumentation | StorageEngine) => None,
        (Engine, _) => {
            Some("an engine depends only on common, self_instrumentation and storage_engine")
        }
        (Planner, Common) => None,
        (Planner, _) => Some("planner depends only on common"),
    }
}

/// The external crates the backend pins: ASAPPlanner's and the collector repository's.
const PINNED_CRATES: &[&str] = &[
    "asap-planner",
    "asap-executor",
    "asap-types",
    "asap_sketchlib",
    "asap-collector-contract",
    "asap-collector-otlp",
];

/// The pinned crates workspace crate `name` (of `role`) may use in
/// `[dependencies]`; tests may use any.
fn pinned_crates_allowed(name: &str, role: Role) -> &'static [&'static str] {
    match role {
        // Boundary types name the plan's IR types at most.
        Role::Common => &["asap-types"],
        Role::SelfInstrumentation | Role::QueryAdapter => &[],
        // The OTLP adapter labels points by the rules it shares with the
        // collector and finds view metrics by the shared key names; those
        // carry no planner types.
        Role::IngestionAdapter if name == "otlp" => &["asap-collector-otlp"],
        Role::IngestionAdapter => &[],
        // The store implements the executor's `DataStore`.
        Role::StorageEngine => &["asap-executor"],
        // The ingest engine also ingests the collector's view states.
        Role::Engine if name == "ingest_engine" => &["asap-executor", "asap-collector-contract"],
        Role::Engine => &["asap-executor"],
        // Plans the workload and writes the collector's views file.
        Role::Planner => &["asap-planner", "asap-types", "asap-collector-contract"],
        Role::Server | Role::IntegrationTests => PINNED_CRATES,
    }
}

/// A `[dependencies]` edge the rules forbid that the workspace keeps for now:
/// (from, to).
type Exception = (&'static str, &'static str);

/// The forbidden edges the workspace has today, each with its reason and the
/// step that removes it (the table in docs/design/repo-layout.md).
const EXCEPTIONS: &[Exception] = &[
    // The store encodes sketch states itself, naming executor kernels and
    // sketch types. Removed by A6: ASAPPlanner encodes and decodes each
    // state type, and the store keeps bytes.
    ("storage_engine", "asap_sketchlib"),
];

/// One message per edge of `metadata` (the JSON of
/// `cargo metadata --format-version 1 --no-deps`) that breaks a rule and is
/// not in `exceptions`, one per unclassified crate, then one per entry of
/// `exceptions` the workspace no longer has.
fn crate_graph_violations(metadata: &Value, exceptions: &[Exception]) -> Vec<String> {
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
            violations.push(format!(
                "workspace crate `{from}` has no role: add it to `role_of` in \
                 integration-tests/tests/crate_graph.rs"
            ));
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
            } else if PINNED_CRATES.contains(&to) && !dev {
                (!pinned_crates_allowed(from, from_role).contains(&to))
                    .then_some("only the crates that need a pinned external crate use it")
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
    violations
}

/// The workspace's `cargo metadata --format-version 1 --no-deps`.
fn workspace_metadata() -> Value {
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
    serde_json::from_slice(&output.stdout).expect("cargo metadata is JSON")
}

#[test]
fn workspace_crate_graph_follows_the_dependency_rules() {
    let violations = crate_graph_violations(&workspace_metadata(), EXCEPTIONS);
    assert!(violations.is_empty(), "{}", violations.join("\n"));
}

/// One message per package of `metadata` whose name is not its directory's
/// name with `-` as `_` (`crates/data-plane/ingest-engine` is
/// `ingest_engine`), so a package is found by its folder and the other way
/// round.
fn package_name_violations(metadata: &Value) -> Vec<String> {
    let packages = metadata["packages"]
        .as_array()
        .expect("cargo metadata lists `packages`");
    packages
        .iter()
        .filter_map(|package| {
            let name = package["name"].as_str().expect("package `name`");
            let manifest = package["manifest_path"]
                .as_str()
                .expect("package `manifest_path`");
            let directory = std::path::Path::new(manifest)
                .parent()
                .and_then(|directory| directory.file_name())
                .and_then(|directory| directory.to_str())
                .expect("a manifest is in a named directory");
            let expected = directory.replace('-', "_");
            (name != expected).then(|| {
                format!("package `{name}` is in directory `{directory}`: name it `{expected}`")
            })
        })
        .collect()
}

#[test]
fn package_names_are_their_directory_names() {
    let violations = package_name_violations(&workspace_metadata());
    assert!(violations.is_empty(), "{}", violations.join("\n"));
}

#[test]
fn checker_rejects_a_package_named_unlike_its_directory() {
    let metadata = serde_json::json!({"packages": [
        {"name": "some_engine", "manifest_path": "/w/crates/data-plane/some-engine/Cargo.toml"},
        {"name": "old_name", "manifest_path": "/w/crates/data-plane/some-engine/Cargo.toml"},
    ]});
    assert_eq!(
        package_name_violations(&metadata),
        vec!["package `old_name` is in directory `some-engine`: name it `some_engine`".to_string()]
    );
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
        package("storage_engine", &["common"], &[]),
        package("query_engine", &["storage_engine"], &[]),
        // Forbidden: the ingest engine on the query engine.
        package("ingest_engine", &["storage_engine", "query_engine"], &[]),
        // Allowed: a query adapter on the query engine. Forbidden: on
        // storage_engine.
        package("prometheus_http", &["common", "query_engine", "storage_engine"], &[]),
    ]});
    assert_eq!(
        crate_graph_violations(&metadata, &[]),
        vec![
            "forbidden [dependencies] edge ingest_engine -> query_engine: \
             the two engines never depend on each other"
                .to_string(),
            "forbidden [dependencies] edge prometheus_http -> storage_engine: \
             a query adapter depends only on common and query_engine"
                .to_string(),
        ]
    );
}

#[test]
fn checker_allows_ingestion_adapters_their_engine_and_the_shared_decoding() {
    let metadata = serde_json::json!({"packages": [
        package("common", &[], &[]),
        package("ingest_engine", &["common"], &[]),
        package("query_engine", &["common"], &[]),
        package("prometheus_remote_write", &["ingest_engine"], &[]),
        package(
            "victoriametrics_remote_write",
            &["ingest_engine", "prometheus_remote_write"],
            &[],
        ),
        // Forbidden: an ingestion adapter on another adapter's own code, and
        // on the query engine.
        package("file_ingest", &["victoriametrics_remote_write", "query_engine"], &[]),
    ]});
    assert_eq!(
        crate_graph_violations(&metadata, &[]),
        vec![
            "forbidden [dependencies] edge file_ingest -> victoriametrics_remote_write: \
             an ingestion adapter depends only on common, ingest_engine, \
             self_instrumentation and prometheus_remote_write (its wire decoding and replies)"
                .to_string(),
            "forbidden [dependencies] edge file_ingest -> query_engine: \
             an ingestion adapter depends only on common, ingest_engine, \
             self_instrumentation and prometheus_remote_write (its wire decoding and replies)"
                .to_string(),
        ]
    );
}

#[test]
fn checker_lets_tests_plan_through_planner_and_use_any_planner_crate() {
    let metadata = serde_json::json!({"packages": [
        // Allowed: common on asap-types; external crates are not checked.
        package("common", &["asap-types", "serde"], &[]),
        package("planner", &["common", "asap-planner"], &[]),
        // Allowed: engine and asapdb_server tests plan through planner
        // and use any pinned crate.
        package("query_engine", &["common"], &["planner", "asap_sketchlib"]),
        package("asapdb_server", &["common", "asap-planner"], &["planner"]),
        // Forbidden: a query adapter compiling ASAPPlanner, and its tests on
        // planner.
        package("clickhouse_http", &["common", "asap-planner"], &["planner"]),
    ]});
    assert_eq!(
        crate_graph_violations(&metadata, &[]),
        vec![
            "forbidden [dependencies] edge clickhouse_http -> asap-planner: \
             only the crates that need a pinned external crate use it"
                .to_string(),
            "forbidden [dev-dependencies] edge clickhouse_http -> planner: \
             only the tests of the engines and asapdb_server use planner"
                .to_string(),
        ]
    );
}

#[test]
fn checker_rejects_an_unclassified_crate_and_a_stale_exception() {
    let metadata = serde_json::json!({"packages": [
        package("common", &["asap-planner"], &[]),
        package("new_crate", &[], &[]),
    ]});
    let exceptions = [
        ("common", "asap-planner"),
        ("storage_engine", "asap_sketchlib"),
    ];
    assert_eq!(
        crate_graph_violations(&metadata, &exceptions),
        vec![
            "workspace crate `new_crate` has no role: add it to `role_of` in \
             integration-tests/tests/crate_graph.rs"
                .to_string(),
            "exception storage_engine -> asap_sketchlib is no longer needed: delete it from EXCEPTIONS"
                .to_string(),
        ]
    );
}

#[test]
fn checker_lets_only_the_integration_tests_depend_on_the_server() {
    let metadata = serde_json::json!({"packages": [
        package("common", &[], &[]),
        package("query_engine", &["common"], &[]),
        package("prometheus_http", &["common", "query_engine"], &[]),
        // Allowed: the server on everything, the integration tests on the
        // server and every crate.
        package("asapdb_server", &["common", "query_engine", "prometheus_http"], &[]),
        package("integration_tests", &[], &["asapdb_server", "prometheus_http", "planner"]),
        package("planner", &["common"], &[]),
        // Forbidden: an adapter on the server.
        package("clickhouse_http", &["query_engine", "asapdb_server"], &[]),
    ]});
    assert_eq!(
        crate_graph_violations(&metadata, &[]),
        vec![
            "forbidden [dependencies] edge clickhouse_http -> asapdb_server: \
             no crate but integration_tests depends on asapdb_server"
                .to_string(),
        ]
    );
}
