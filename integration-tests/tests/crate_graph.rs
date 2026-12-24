//! The workspace crate graph follows the dependency rules listed in
//! docs/developer-guide/repo-layout.md (why the backend is split this way:
//! docs/developer-guide/architecture.md), and the folders follow the layout.
//!
//! The test reads `cargo metadata --format-version 1 --no-deps` and checks
//! every `[dependencies]` and `[dev-dependencies]` edge of a workspace crate:
//! an edge to another workspace crate against [`rule_violated`], and an edge
//! to a pinned external crate ([`PINNED_CRATES`]) against
//! [`pinned_crates_allowed`]. Build-dependencies are not checked. Each
//! workspace crate has a role ([`role_of`]):
//!
//! - **leaves**: `common` (the types with no single owner) and
//!   `self-instrumentation` (the data plane's measurements of itself) depend
//!   on no workspace crate;
//! - **ingestion adapters** (role `ingestion_adapter`, `crates/adapters/ingest-*`)
//!   depend on `common`, on `ingest-engine` (the ingest boundary, and the
//!   installed engine their routes hand requests to), on
//!   `self-instrumentation` (their decode time) and on
//!   `ingest-prometheus-remote-write` (the shared protobuf wire decoding and
//!   Remote Write replies);
//! - **query adapters** (role `query_adapter`, `crates/adapters/query-*`)
//!   depend on `common` and on `query-engine` (the query boundary, and the
//!   engine their routes answer through);
//! - the **storage engine** (`storage-engine`) depends on `common` and
//!   `self-instrumentation`;
//! - the **engines** (the ingest engine `ingest-engine` and the query
//!   engine `query-engine`) depend on `common`, `self-instrumentation` and
//!   `storage-engine`, never on each other or on an adapter. Each depends on
//!   `self-instrumentation` directly, not through `storage-engine`; an edge
//!   to `storage-engine` comes from real store reads or writes;
//! - the **planner integration** (`planner`) depends on `common`;
//! - the **data plane server** (`data-plane-server`: the server's flags,
//!   startup, install and routes, short of binding its ports) depends on
//!   every library crate: `common`, `self-instrumentation`, the engines, the
//!   adapters and `planner`;
//! - the **binaries** (`bins/*`: `asapdb-server`, which binds and serves,
//!   and `asapdb-cli`, the backend's command line), the **integration
//!   tests** (`integration-tests`) and the **examples** (`examples`) may
//!   depend on every library crate, `data-plane-server` included;
//! - in tests, the engines may also depend on `planner` to plan their
//!   workloads, and any crate on any pinned external crate; nothing depends
//!   on a binary, no crate on `integration-tests` or `examples`, only the
//!   binaries, the integration tests and the examples on
//!   `data-plane-server`, and no other crate on an adapter (an ingestion
//!   adapter on `ingest-prometheus-remote-write` aside).
//!
//! The edges the rules forbid but the workspace has today are listed, each
//! with its reason and the step that removes it, in [`EXCEPTIONS`]. A new
//! workspace crate fails the test until it gets a role, and an exception
//! the workspace no longer needs fails it too, so the list only shrinks.
//!
//! The layout checks: a package is named exactly after its folder
//! ([`package_name_violations`]), and the grouping folders
//! ([`GROUPING_FOLDERS`]) hold only crates, no package of their own
//! ([`grouping_folder_violations`]).

use serde_json::Value;

/// What a workspace crate is, for the dependency rules.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Role {
    /// `common`, a leaf: the types with no single owner.
    Common,
    /// `self-instrumentation`, a leaf: the data plane's measurements of itself.
    SelfInstrumentation,
    /// `ingestion_adapter`: a protocol in `crates/adapters/ingest-*`.
    IngestionAdapter,
    /// `query_adapter`: a protocol in `crates/adapters/query-*`.
    QueryAdapter,
    /// `storage-engine`, the storage engine: raw data and materialized-view windows.
    StorageEngine,
    /// The ingest engine and the query engine, over the store.
    Engine,
    /// `planner`: asks ASAPPlanner for the plan.
    Planner,
    /// `data-plane-server`: the server's flags, startup, install and
    /// routes, which both binaries build on.
    DataPlaneServer,
    /// A binary crate in `bins/`: `asapdb-server` (binds and serves) and
    /// `asapdb-cli` (the backend's command line).
    Bin,
    /// `integration-tests`: the end-to-end tests.
    IntegrationTests,
    /// `examples`: runnable examples.
    Examples,
}

/// The role of workspace crate `name`; `None` for a crate not classified yet.
fn role_of(name: &str) -> Option<Role> {
    Some(match name {
        "common" => Role::Common,
        "self-instrumentation" => Role::SelfInstrumentation,
        "ingest-prometheus-remote-write"
        | "ingest-victoriametrics-remote-write"
        | "ingest-otlp"
        | "ingest-file" => Role::IngestionAdapter,
        "query-prometheus-http" | "query-clickhouse-http" => Role::QueryAdapter,
        "storage-engine" => Role::StorageEngine,
        "ingest-engine" | "query-engine" => Role::Engine,
        "planner" => Role::Planner,
        "data-plane-server" => Role::DataPlaneServer,
        "asapdb-server" | "asapdb-cli" => Role::Bin,
        "integration-tests" => Role::IntegrationTests,
        "examples" => Role::Examples,
        _ => return None,
    })
}

/// The rule an edge from workspace crate `from` to workspace crate `to`
/// breaks, or `None` when the edge is allowed. `dev` is true for a
/// `[dev-dependencies]` edge.
fn rule_violated(from: (&str, Role), to: (&str, Role), dev: bool) -> Option<&'static str> {
    use Role::*;
    match (from.1, to.1) {
        (_, Bin) => Some("nothing depends on a binary crate (bins/)"),
        (IntegrationTests, _) => None,
        (_, IntegrationTests) => Some("no crate depends on integration-tests"),
        (_, Examples) => Some("no crate depends on examples"),
        (Bin | Examples, _) => None,
        (_, DataPlaneServer) => Some(
            "only the binaries, the integration tests and the examples use data-plane-server",
        ),
        (DataPlaneServer, _) => None,
        (Engine, Planner) if dev => None,
        (_, Planner) => Some("only the binaries, data-plane-server and the tests of the engines use planner"),
        (Common | SelfInstrumentation, _) => {
            Some("common and self-instrumentation are leaves: no workspace dependency")
        }
        (IngestionAdapter, Common | SelfInstrumentation) => None,
        (IngestionAdapter, Engine) if to.0 == "ingest-engine" => None,
        (IngestionAdapter, IngestionAdapter) if to.0 == "ingest-prometheus-remote-write" => None,
        (IngestionAdapter, _) => Some(
            "an ingestion adapter depends only on common, ingest-engine, \
             self-instrumentation and ingest-prometheus-remote-write (its wire decoding and replies)",
        ),
        (QueryAdapter, Common) => None,
        (QueryAdapter, Engine) if to.0 == "query-engine" => None,
        (QueryAdapter, _) => Some("a query adapter depends only on common and query-engine"),
        (StorageEngine, Common | SelfInstrumentation) => None,
        (StorageEngine, _) => {
            Some("storage-engine depends only on common and self-instrumentation")
        }
        (Engine, Engine) => Some("the two engines never depend on each other"),
        (Engine, Common | SelfInstrumentation | StorageEngine) => None,
        (Engine, _) => {
            Some("an engine depends only on common, self-instrumentation and storage-engine")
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
        Role::IngestionAdapter if name == "ingest-otlp" => &["asap-collector-otlp"],
        Role::IngestionAdapter => &[],
        // The store implements the executor's `DataStore`.
        Role::StorageEngine => &["asap-executor"],
        // The ingest engine also ingests the collector's view states.
        Role::Engine if name == "ingest-engine" => &["asap-executor", "asap-collector-contract"],
        Role::Engine => &["asap-executor"],
        // Plans the workload and writes the collector's views file.
        Role::Planner => &["asap-planner", "asap-types", "asap-collector-contract"],
        // The plan file and the workload it reads, and the collector-views
        // file.
        Role::DataPlaneServer => &["asap-executor", "asap-collector-contract"],
        Role::Bin | Role::IntegrationTests | Role::Examples => PINNED_CRATES,
    }
}

/// A `[dependencies]` edge the rules forbid that the workspace keeps for now:
/// (from, to).
type Exception = (&'static str, &'static str);

/// The forbidden edges the workspace has today, each with its reason and the
/// step that removes it (also listed in docs/developer-guide/repo-layout.md).
const EXCEPTIONS: &[Exception] = &[
    // The store encodes sketch states itself, naming executor kernels and
    // sketch types. Removed by A6: ASAPPlanner encodes and decodes each
    // state type, and the store keeps bytes.
    ("storage-engine", "asap_sketchlib"),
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

/// One message per package of `metadata` whose name is not exactly its
/// folder's name (`crates/core/data-plane/ingest-engine` is
/// `ingest-engine`), so a package is found by its folder and the other way
/// round.
fn package_name_violations(metadata: &Value) -> Vec<String> {
    packages(metadata)
        .filter_map(|(name, directory)| {
            let folder = directory
                .file_name()
                .and_then(|folder| folder.to_str())
                .expect("a manifest is in a named folder");
            (name != folder)
                .then(|| format!("package `{name}` is in folder `{folder}`: name it `{folder}`"))
        })
        .collect()
}

/// The folders that only group crates: none holds a package of its own.
const GROUPING_FOLDERS: &[&str] = &[
    "bins",
    "crates",
    "crates/adapters",
    "crates/core",
    "crates/core/data-plane",
];

/// One message per package of `metadata` whose manifest is directly in a
/// grouping folder ([`GROUPING_FOLDERS`], relative to the workspace root).
fn grouping_folder_violations(metadata: &Value) -> Vec<String> {
    let root = std::path::Path::new(
        metadata["workspace_root"]
            .as_str()
            .expect("cargo metadata names `workspace_root`"),
    );
    packages(metadata)
        .filter_map(|(name, directory)| {
            let folder = directory.strip_prefix(root).ok()?.to_str()?;
            GROUPING_FOLDERS.contains(&folder).then(|| {
                format!(
                    "package `{name}` is the grouping folder `{folder}`: \
                     move it into a folder named after it"
                )
            })
        })
        .collect()
}

/// Each package of `metadata` with the folder of its manifest.
fn packages(metadata: &Value) -> impl Iterator<Item = (&str, &std::path::Path)> {
    metadata["packages"]
        .as_array()
        .expect("cargo metadata lists `packages`")
        .iter()
        .map(|package| {
            let name = package["name"].as_str().expect("package `name`");
            let manifest = package["manifest_path"]
                .as_str()
                .expect("package `manifest_path`");
            let directory = std::path::Path::new(manifest)
                .parent()
                .expect("a manifest is in a folder");
            (name, directory)
        })
}

#[test]
fn package_names_are_their_folder_names() {
    let violations = package_name_violations(&workspace_metadata());
    assert!(violations.is_empty(), "{}", violations.join("\n"));
}

#[test]
fn grouping_folders_hold_no_package() {
    let violations = grouping_folder_violations(&workspace_metadata());
    assert!(violations.is_empty(), "{}", violations.join("\n"));
}

#[test]
fn checker_rejects_a_package_named_unlike_its_folder() {
    let metadata = serde_json::json!({"packages": [
        {"name": "some-engine", "manifest_path": "/w/crates/core/data-plane/some-engine/Cargo.toml"},
        // Forbidden: the old underscore spelling, and a dropped group prefix.
        {"name": "some_engine", "manifest_path": "/w/crates/core/data-plane/some-engine/Cargo.toml"},
        {"name": "otlp", "manifest_path": "/w/crates/adapters/ingest-otlp/Cargo.toml"},
    ]});
    assert_eq!(
        package_name_violations(&metadata),
        vec![
            "package `some_engine` is in folder `some-engine`: name it `some-engine`".to_string(),
            "package `otlp` is in folder `ingest-otlp`: name it `ingest-otlp`".to_string(),
        ]
    );
}

#[test]
fn checker_rejects_a_package_in_a_grouping_folder() {
    let metadata = serde_json::json!({"workspace_root": "/w", "packages": [
        {"name": "ingest-engine", "manifest_path": "/w/crates/core/data-plane/ingest-engine/Cargo.toml"},
        {"name": "data-plane", "manifest_path": "/w/crates/core/data-plane/Cargo.toml"},
    ]});
    assert_eq!(
        grouping_folder_violations(&metadata),
        vec![
            "package `data-plane` is the grouping folder `crates/core/data-plane`: \
             move it into a folder named after it"
                .to_string()
        ]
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
        package("storage-engine", &["common"], &[]),
        package("query-engine", &["storage-engine"], &[]),
        // Forbidden: the ingest engine on the query engine.
        package("ingest-engine", &["storage-engine", "query-engine"], &[]),
        // Allowed: a query adapter on the query engine. Forbidden: on
        // storage-engine.
        package("query-prometheus-http", &["common", "query-engine", "storage-engine"], &[]),
    ]});
    assert_eq!(
        crate_graph_violations(&metadata, &[]),
        vec![
            "forbidden [dependencies] edge ingest-engine -> query-engine: \
             the two engines never depend on each other"
                .to_string(),
            "forbidden [dependencies] edge query-prometheus-http -> storage-engine: \
             a query adapter depends only on common and query-engine"
                .to_string(),
        ]
    );
}

#[test]
fn checker_allows_ingestion_adapters_their_engine_and_the_shared_decoding() {
    let metadata = serde_json::json!({"packages": [
        package("common", &[], &[]),
        package("ingest-engine", &["common"], &[]),
        package("query-engine", &["common"], &[]),
        package("ingest-prometheus-remote-write", &["ingest-engine"], &[]),
        package(
            "ingest-victoriametrics-remote-write",
            &["ingest-engine", "ingest-prometheus-remote-write"],
            &[],
        ),
        // Forbidden: an ingestion adapter on another adapter's own code, and
        // on the query engine.
        package("ingest-file", &["ingest-victoriametrics-remote-write", "query-engine"], &[]),
    ]});
    assert_eq!(
        crate_graph_violations(&metadata, &[]),
        vec![
            "forbidden [dependencies] edge ingest-file -> ingest-victoriametrics-remote-write: \
             an ingestion adapter depends only on common, ingest-engine, \
             self-instrumentation and ingest-prometheus-remote-write (its wire decoding and replies)"
                .to_string(),
            "forbidden [dependencies] edge ingest-file -> query-engine: \
             an ingestion adapter depends only on common, ingest-engine, \
             self-instrumentation and ingest-prometheus-remote-write (its wire decoding and replies)"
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
        // Allowed: engine tests plan through planner and use any pinned
        // crate; the server library uses planner.
        package("query-engine", &["common"], &["planner", "asap_sketchlib"]),
        package("data-plane-server", &["common", "asap-executor"], &["planner"]),
        // Forbidden: a query adapter compiling ASAPPlanner, and its tests on
        // planner.
        package("query-clickhouse-http", &["common", "asap-planner"], &["planner"]),
    ]});
    assert_eq!(
        crate_graph_violations(&metadata, &[]),
        vec![
            "forbidden [dependencies] edge query-clickhouse-http -> asap-planner: \
             only the crates that need a pinned external crate use it"
                .to_string(),
            "forbidden [dev-dependencies] edge query-clickhouse-http -> planner: \
             only the binaries, data-plane-server and the tests of the engines use planner"
                .to_string(),
        ]
    );
}

#[test]
fn checker_rejects_an_unclassified_crate_and_a_stale_exception() {
    let metadata = serde_json::json!({"packages": [
        package("common", &["asap-planner"], &[]),
        package("new-crate", &[], &[]),
    ]});
    let exceptions = [
        ("common", "asap-planner"),
        ("storage-engine", "asap_sketchlib"),
    ];
    assert_eq!(
        crate_graph_violations(&metadata, &exceptions),
        vec![
            "workspace crate `new-crate` has no role: add it to `role_of` in \
             integration-tests/tests/crate_graph.rs"
                .to_string(),
            "exception storage-engine -> asap_sketchlib is no longer needed: delete it from EXCEPTIONS"
                .to_string(),
        ]
    );
}

#[test]
fn checker_lets_nothing_depend_on_a_binary_and_only_the_top_on_the_server_library() {
    let metadata = serde_json::json!({"packages": [
        package("common", &[], &[]),
        package("query-engine", &["common"], &[]),
        package("query-prometheus-http", &["common", "query-engine"], &[]),
        package("planner", &["common"], &[]),
        // Allowed: the server library on every library crate; the binaries,
        // the integration tests and the examples on it.
        package(
            "data-plane-server",
            &["common", "query-engine", "query-prometheus-http", "planner"],
            &[],
        ),
        package("asapdb-server", &["data-plane-server"], &[]),
        // Forbidden: one binary on the other.
        package("asapdb-cli", &["planner", "data-plane-server", "asapdb-server"], &[]),
        // Forbidden: the integration tests on a binary.
        package(
            "integration-tests",
            &[],
            &["data-plane-server", "asapdb-server", "query-prometheus-http", "planner"],
        ),
        package("examples", &["common", "data-plane-server"], &[]),
        // Forbidden: an adapter on a binary, on the server library and on
        // the examples.
        package(
            "query-clickhouse-http",
            &["query-engine", "asapdb-cli", "data-plane-server", "examples"],
            &[],
        ),
    ]});
    assert_eq!(
        crate_graph_violations(&metadata, &[]),
        vec![
            "forbidden [dependencies] edge asapdb-cli -> asapdb-server: \
             nothing depends on a binary crate (bins/)"
                .to_string(),
            "forbidden [dev-dependencies] edge integration-tests -> asapdb-server: \
             nothing depends on a binary crate (bins/)"
                .to_string(),
            "forbidden [dependencies] edge query-clickhouse-http -> asapdb-cli: \
             nothing depends on a binary crate (bins/)"
                .to_string(),
            "forbidden [dependencies] edge query-clickhouse-http -> data-plane-server: \
             only the binaries, the integration tests and the examples use data-plane-server"
                .to_string(),
            "forbidden [dependencies] edge query-clickhouse-http -> examples: \
             no crate depends on examples"
                .to_string(),
        ]
    );
}
