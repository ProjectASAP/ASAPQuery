//! The workspace crate graph follows the dependency rules listed in
//! docs/developer-guide/architecture/crate-graph.md (why the data plane is
//! split this way: docs/developer-guide/architecture/data-plane.md), and the
//! folders follow the layout. One test for the whole workspace: the planner library
//! (`crates/core/planner/`) and the data plane.
//!
//! The test reads `cargo metadata --format-version 1 --no-deps` and checks
//! every `[dependencies]` and `[dev-dependencies]` edge of a workspace crate:
//! an edge to another workspace crate against [`rule_violated`], and an edge
//! to a pinned external crate ([`PINNED_CRATES`]) against
//! [`pinned_crates_allowed`]. Build-dependencies are not checked. Each
//! workspace crate has a role ([`role_of`]).
//!
//! **Inside the planner** ([`planner_rule_violated`], ASAPPlanner's rules,
//! with the facade now allowed every planner crate but the CLI, devtools and
//! the integration tests, and dev-dependencies on devtools and the
//! integration tests checked too):
//!
//! - **stage crates** (the frontends, Stage 0's memo, Stage 1's Pass 1 and
//!   Pass 2, Stage 2's physical optimization, Stage 3's plan selection, and
//!   the phases after it, `asap-source-pushdown` and `asap-parallelism`)
//!   never depend on each other, and their tests never call another stage
//!   crate or the facade; they may depend on the shared crates;
//! - **asap-accuracy** and **asap-cost** depend only on asap-types;
//! - **asap-types** depends on no workspace crate;
//! - the **frontend helpers** (`asap-frontend-common`,
//!   `asap-sql-function-catalog`, `metricsql_common`) depend only on
//!   asap-types and each other;
//! - the **executor** (`asap-executor`) depends only on asap-types;
//! - the **facade** (`asap-planner`) may depend on every planner crate but
//!   the CLI, devtools and the planner's integration tests;
//! - the **CLI** (`asap-planner-cli`) may depend on every planner crate but
//!   devtools and the integration tests;
//! - **asap-devtools** and **asap-planner-integration-tests** may depend on
//!   any planner crate, and nothing depends on them, in tests either (but
//!   each other).
//!
//! **The planner stays a standalone library**: no crate under
//! `crates/core/planner/` depends on a crate outside it, in tests either
//! (scripts/ci/verify_planner_external_consumer.sh uses `asap-planner` and
//! `asap-types` by git tag from outside the workspace).
//!
//! **Only planner crates use the stage types** ([`stage_type_use_violations`]):
//! `asap_types::stages` is the planner's internal working state (the memo
//! and its candidates), so no source file of the executor or of a crate
//! outside the planner names it; they read the plan contract
//! (`asap_types::plan`).
//!
//! **Data plane → planner** ([`data_plane_to_planner_rule_violated`]): every
//! data-plane crate may depend on `asap-types` and `asap-executor`
//! (`asap-installed-plan` and the collector contract on `asap-types` only);
//! only
//! `asap-data-plane-server`, the binaries, the integration tests and the examples
//! on the facade, and the engines and the storage engine in tests only; no
//! data-plane crate on any other planner crate.
//!
//! **Inside the data plane** ([`data_plane_rule_violated`], unchanged from
//! ASAPQuery-backend):
//!
//! - **leaves**: `asap-installed-plan` (the plan the engines install: the
//!   planner's plan, its id and its parallelism plan; it depends only on
//!   `asap-types`) and `asap-self-instrumentation` (the data plane's
//!   measurements of itself) depend on no data-plane crate;
//! - the **collector contract** (`asap-collector-contract`: the collector ↔
//!   data plane wire format, which the collector repository builds against)
//!   is a leaf too, and of the planner depends on `asap-types` only, so the
//!   collector builds it with no other crate of this repository (outside
//!   the workspace it uses only [`COLLECTOR_CONTRACT_EXTERNAL_CRATES`]); only
//!   `asap-ingest-otlp`, `asap-ingest-engine`, the data plane server, the
//!   binaries, the integration tests and the examples depend on it;
//! - **ingestion adapters** (role `ingestion_adapter`, `crates/adapters/asap-ingest-*`)
//!   depend on `asap-ingest-engine` (the ingest boundary, and the
//!   installed engine their routes hand requests to), on
//!   `asap-self-instrumentation` (their decode time) and on
//!   `asap-ingest-prometheus-remote-write` (the shared protobuf wire decoding and
//!   Remote Write replies);
//! - **query adapters** (role `query_adapter`, `crates/adapters/asap-query-*`)
//!   depend on `asap-query-engine` (the query boundary, and the engine their
//!   routes answer through);
//! - the **storage engine** (`asap-storage-engine`) depends on
//!   `asap-self-instrumentation`;
//! - the **engines** (the ingest engine `asap-ingest-engine` and the query
//!   engine `asap-query-engine`) depend on `asap-installed-plan`,
//!   `asap-self-instrumentation` and `asap-storage-engine`, never on each
//!   other or on an adapter. Each depends on
//!   `asap-self-instrumentation` directly, not through `asap-storage-engine`; an edge
//!   to `asap-storage-engine` comes from real store reads or writes;
//! - the **data plane server** (`asap-data-plane-server`: the server's flags,
//!   startup, install and routes, short of binding its ports) depends on
//!   every library crate: `asap-installed-plan`, `asap-self-instrumentation`, the
//!   engines and the adapters;
//! - the **binaries** (`bins/*`: `asapdb-server`, which binds and serves,
//!   and `asapdb-cli`, the data plane's command line), the **integration
//!   tests** (`asap-integration-tests`) and the **examples** (`asap-examples`) may
//!   depend on every library crate, `asap-data-plane-server` included;
//! - in tests, any crate may depend on any pinned external crate; nothing
//!   depends on a binary, no crate on `asap-integration-tests` or `asap-examples`,
//!   only the binaries, the integration tests and the examples on
//!   `asap-data-plane-server`, and no other crate on an adapter (an ingestion
//!   adapter on `asap-ingest-prometheus-remote-write` aside).
//!
//! The `[dependencies]` edges the rules forbid but the workspace has today
//! are listed, each with its reason and the step that removes it, in
//! [`EXCEPTIONS`]; no `[dev-dependencies]` edge is excepted. A new workspace
//! crate fails the test until it gets a role, and an exception the workspace
//! no longer needs fails it too, so the list only shrinks.
//!
//! The layout checks: a package is named exactly after its folder
//! ([`package_name_violations`]), the grouping folders ([`GROUPING_FOLDERS`])
//! hold no package of their own ([`grouping_folder_violations`]) and nothing
//! but crates and grouping folders, apart from the folders listed in
//! [`GROUPING_FOLDER_EXCEPTIONS`] ([`grouping_folder_entry_violations`]),
//! and a crate is under `crates/core/planner/` exactly when its role is a
//! planner role ([`planner_folder_violations`]).

use serde_json::Value;

/// What a workspace crate is, for the dependency rules.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Role {
    // The planner library, crates/core/planner/.
    /// `asap-types`: the shared IR, plan and stage-boundary types.
    PlannerTypes,
    /// `asap-accuracy`, `asap-cost`: the shared accuracy and cost models.
    PlannerSharedModel,
    /// Helper crates of the frontends that are no stage themselves.
    PlannerFrontendHelper,
    /// A stage crate: a frontend, Stage 0 (memo), Stage 1 (Pass 1 or Pass 2),
    /// Stage 2 (physical optimization), Stage 3 (plan selection) or a phase
    /// after it (the source phase, the parallelism phase).
    PlannerStage,
    /// `asap-planner`: the facade; orchestrates the stages and owns the
    /// public API.
    PlannerFacade,
    /// `asap-executor`: the runtime the data plane executes plans with.
    PlannerRuntime,
    /// `asap-planner-cli`: the `asap_planner` command line over the facade.
    PlannerCli,
    /// `asap-devtools`, `asap-planner-integration-tests`: any planner crate.
    PlannerUnrestricted,

    // The data plane.
    /// `asap-installed-plan`, a leaf over `asap-types`: the plan the engines install.
    InstalledPlan,
    /// `asap-self-instrumentation`, a leaf: the data plane's measurements of itself.
    SelfInstrumentation,
    /// `asap-collector-contract`, a leaf: the collector <-> data plane wire
    /// format, over asap-types only.
    CollectorContract,
    /// `ingestion_adapter`: a protocol in `crates/adapters/asap-ingest-*`.
    IngestionAdapter,
    /// `query_adapter`: a protocol in `crates/adapters/asap-query-*`.
    QueryAdapter,
    /// `asap-storage-engine`, the storage engine: raw data and materialized-view windows.
    StorageEngine,
    /// The ingest engine and the query engine, over the store.
    Engine,
    /// `asap-data-plane-server`: the server's flags, startup, install and
    /// routes, which both binaries build on.
    DataPlaneServer,
    /// A binary crate in `bins/`: `asapdb-server` (binds and serves) and
    /// `asapdb-cli` (the data plane's command line).
    Bin,
    /// `asap-integration-tests`: the end-to-end tests.
    IntegrationTests,
    /// `asap-examples`: runnable examples.
    Examples,
}

impl Role {
    /// A crate of the planner library, under `crates/core/planner/`.
    fn is_planner(self) -> bool {
        use Role::*;
        matches!(
            self,
            PlannerTypes
                | PlannerSharedModel
                | PlannerFrontendHelper
                | PlannerStage
                | PlannerFacade
                | PlannerRuntime
                | PlannerCli
                | PlannerUnrestricted
        )
    }
}

/// The role of workspace crate `name`; `None` for a crate not classified yet.
fn role_of(name: &str) -> Option<Role> {
    Some(match name {
        "asap-types" => Role::PlannerTypes,
        "asap-accuracy" | "asap-cost" => Role::PlannerSharedModel,
        "asap-frontend-common" | "asap-sql-function-catalog" | "metricsql_common" => {
            Role::PlannerFrontendHelper
        }
        "asap-frontend-promql"
        | "asap-frontend-sql"
        | "asap-frontend-sil"
        | "asap-frontend-metricsql"
        | "asap-stage0-memo"
        | "asap-stage1-pass1-per-computation-candidates"
        | "asap-stage1-pass2-reuse-candidates"
        | "asap-stage2-physical-optimization"
        | "asap-stage3-plan-selection"
        | "asap-source-pushdown"
        | "asap-parallelism" => Role::PlannerStage,
        "asap-planner" => Role::PlannerFacade,
        "asap-executor" => Role::PlannerRuntime,
        "asap-planner-cli" => Role::PlannerCli,
        "asap-devtools" | "asap-planner-integration-tests" => Role::PlannerUnrestricted,
        "asap-installed-plan" => Role::InstalledPlan,
        "asap-self-instrumentation" => Role::SelfInstrumentation,
        "asap-collector-contract" => Role::CollectorContract,
        "asap-ingest-prometheus-remote-write"
        | "asap-ingest-victoriametrics-remote-write"
        | "asap-ingest-otlp"
        | "asap-ingest-file" => Role::IngestionAdapter,
        "asap-query-prometheus-http" | "asap-query-clickhouse-http" => Role::QueryAdapter,
        "asap-storage-engine" => Role::StorageEngine,
        "asap-ingest-engine" | "asap-query-engine" => Role::Engine,
        "asap-data-plane-server" => Role::DataPlaneServer,
        "asapdb-server" | "asapdb-cli" => Role::Bin,
        "asap-integration-tests" => Role::IntegrationTests,
        "asap-examples" => Role::Examples,
        _ => return None,
    })
}

/// The rule an edge from workspace crate `from` to workspace crate `to`
/// breaks, or `None` when the edge is allowed. `dev` is true for a
/// `[dev-dependencies]` edge.
fn rule_violated(from: (&str, Role), to: (&str, Role), dev: bool) -> Option<&'static str> {
    match (from.1.is_planner(), to.1.is_planner()) {
        (true, true) => planner_rule_violated(from.1, to.1, dev),
        (true, false) => Some(
            "the planner stays a standalone library: no crate under crates/core/planner \
             depends on a crate outside it",
        ),
        (false, true) => data_plane_to_planner_rule_violated(from.1, to.1, dev),
        (false, false) => data_plane_rule_violated(from, to),
    }
}

/// The rule an edge between two planner crates breaks. Of the
/// `[dev-dependencies]` edges, those from a stage crate and those to
/// asap-devtools or asap-planner-integration-tests are checked.
fn planner_rule_violated(from: Role, to: Role, dev: bool) -> Option<&'static str> {
    use Role::*;
    if dev {
        return match (from, to) {
            (PlannerUnrestricted, _) => None,
            (_, PlannerUnrestricted) => Some(
                "no crate depends on asap-devtools or asap-planner-integration-tests, \
                 in tests either",
            ),
            (PlannerStage, PlannerStage | PlannerFacade) => Some(
                "a stage crate's tests never call another stage crate, directly or through \
                 the facade",
            ),
            _ => None,
        };
    }
    match (from, to) {
        (PlannerUnrestricted, _) => None,
        (_, PlannerUnrestricted) => {
            Some("no crate depends on asap-devtools or asap-planner-integration-tests")
        }
        (PlannerCli, _) => None,
        (_, PlannerCli) => {
            Some("only asap-devtools and asap-planner-integration-tests depend on the CLI")
        }
        (PlannerTypes, _) => Some("asap-types depends on no workspace crate"),
        (PlannerSharedModel, PlannerTypes) => None,
        (PlannerSharedModel, _) => Some("asap-accuracy and asap-cost depend only on asap-types"),
        (PlannerFrontendHelper, PlannerTypes | PlannerFrontendHelper) => None,
        (PlannerFrontendHelper, _) => {
            Some("a frontend helper crate depends only on asap-types and other helpers")
        }
        (PlannerStage, PlannerStage) => Some("stage crates never depend on each other"),
        (PlannerStage, PlannerTypes | PlannerSharedModel | PlannerFrontendHelper) => None,
        (PlannerStage, _) => Some("a stage crate depends only on the shared crates"),
        (PlannerFacade, _) => None,
        (PlannerRuntime, PlannerTypes) => None,
        (PlannerRuntime, _) => Some("asap-executor depends only on asap-types"),
        _ => unreachable!("planner_rule_violated is called for planner crates only"),
    }
}

/// The rule an edge from a data-plane crate to a planner crate breaks.
fn data_plane_to_planner_rule_violated(from: Role, to: Role, dev: bool) -> Option<&'static str> {
    use Role::*;
    match (from, to) {
        (InstalledPlan, PlannerTypes) => None,
        (InstalledPlan, _) => Some("asap-installed-plan depends only on asap-types"),
        (CollectorContract, PlannerTypes) => None,
        (CollectorContract, _) => Some(
            "asap-collector-contract depends only on asap-types, so the collector builds it \
             without the rest of the planner",
        ),
        (_, PlannerTypes | PlannerRuntime) => None,
        (DataPlaneServer | Bin | IntegrationTests | Examples, PlannerFacade) => None,
        (Engine | StorageEngine, PlannerFacade) if dev => None,
        (_, PlannerFacade) => Some(
            "only asap-data-plane-server, the binaries, the integration tests and the examples \
             use the planner facade (asap-planner); the engines and the storage engine in \
             tests only",
        ),
        (_, _) => Some(
            "a data-plane crate reaches the planner only through asap-types, asap-executor \
             and the facade (asap-planner), never a stage or another planner crate",
        ),
    }
}

/// The ingest adapter whose wire decoding and replies the other ingest
/// adapters may use.
const REMOTE_WRITE_ADAPTER: &str = "asap-ingest-prometheus-remote-write";

/// The rule an edge between two data-plane crates breaks.
fn data_plane_rule_violated(from: (&str, Role), to: (&str, Role)) -> Option<&'static str> {
    use Role::*;
    match (from.1, to.1) {
        (_, Bin) => Some("nothing depends on a binary crate (bins/)"),
        (IntegrationTests, _) => None,
        (_, IntegrationTests) => Some("no crate depends on asap-integration-tests"),
        (_, Examples) => Some("no crate depends on asap-examples"),
        (Bin | Examples, _) => None,
        (_, DataPlaneServer) => Some(
            "only the binaries, the integration tests and the examples use asap-data-plane-server",
        ),
        (DataPlaneServer, _) => None,
        (InstalledPlan | SelfInstrumentation | CollectorContract, _) => Some(
            "asap-installed-plan, asap-self-instrumentation and asap-collector-contract are \
             leaves: no data-plane dependency",
        ),
        // The OTLP adapter labels points by the rules it shares with the
        // collector and finds view metrics by the shared key names; the
        // ingest engine ingests the collector's view states.
        (IngestionAdapter, CollectorContract) if from.0 == "asap-ingest-otlp" => None,
        (Engine, CollectorContract) if from.0 == "asap-ingest-engine" => None,
        (_, CollectorContract) => Some(
            "only asap-ingest-otlp, asap-ingest-engine, asap-data-plane-server, the binaries, \
             the integration tests and the examples use asap-collector-contract",
        ),
        (IngestionAdapter, SelfInstrumentation) => None,
        (IngestionAdapter, Engine) if to.0 == "asap-ingest-engine" => None,
        (IngestionAdapter, IngestionAdapter) if to.0 == REMOTE_WRITE_ADAPTER => None,
        (IngestionAdapter, _) => Some(
            "an ingestion adapter depends only on asap-ingest-engine, \
             asap-self-instrumentation and asap-ingest-prometheus-remote-write (its wire \
             decoding and replies)",
        ),
        (QueryAdapter, Engine) if to.0 == "asap-query-engine" => None,
        (QueryAdapter, _) => Some("a query adapter depends only on asap-query-engine"),
        (StorageEngine, SelfInstrumentation) => None,
        (StorageEngine, _) => Some("asap-storage-engine depends only on asap-self-instrumentation"),
        (Engine, Engine) => Some("the two engines never depend on each other"),
        (Engine, InstalledPlan | SelfInstrumentation | StorageEngine) => None,
        (Engine, _) => Some(
            "an engine depends only on asap-installed-plan, asap-self-instrumentation and \
             asap-storage-engine",
        ),
        _ => unreachable!("data_plane_rule_violated is called for data-plane crates only"),
    }
}

/// The external crates the workspace pins by git revision: the sketch
/// library.
const PINNED_CRATES: &[&str] = &["asap_sketchlib"];

/// The pinned crates a workspace crate of `role` may use in
/// `[dependencies]`; tests may use any.
fn pinned_crates_allowed(role: Role) -> &'static [&'static str] {
    match role {
        // The executor's kernels and the planner's sketch models.
        role if role.is_planner() => &["asap_sketchlib"],
        Role::Bin | Role::IntegrationTests | Role::Examples => PINNED_CRATES,
        _ => &[],
    }
}

/// A `[dependencies]` edge the rules forbid that the workspace keeps for now:
/// (from, to).
type Exception = (&'static str, &'static str);

/// The forbidden edges the workspace has today, each with its reason and the
/// step that removes it (also listed in docs/developer-guide/architecture/crate-graph.md).
const EXCEPTIONS: &[Exception] = &[
    // The store encodes sketch states itself, naming executor kernels and
    // sketch types. Removed by A6: the planner encodes and decodes each
    // state type, and the store keeps bytes.
    ("asap-storage-engine", "asap_sketchlib"),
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
                 asap-integration-tests/tests/crate_graph.rs"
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
                (!pinned_crates_allowed(from_role).contains(&to))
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

/// The external crates `asap-collector-contract` may use in
/// `[dependencies]`: the collector repository builds it by git, so each one
/// is a dependency the collector takes on.
const COLLECTOR_CONTRACT_EXTERNAL_CRATES: &[&str] = &["serde", "serde_json"];

/// One message per `[dependencies]` edge of `asap-collector-contract` in
/// `metadata` to a crate outside the workspace that is not in
/// [`COLLECTOR_CONTRACT_EXTERNAL_CRATES`].
fn collector_contract_external_violations(metadata: &Value) -> Vec<String> {
    let packages = metadata["packages"]
        .as_array()
        .expect("cargo metadata lists `packages`");
    let names: Vec<&str> = packages
        .iter()
        .map(|p| p["name"].as_str().expect("package `name`"))
        .collect();
    packages
        .iter()
        .filter(|p| p["name"] == "asap-collector-contract")
        .flat_map(|p| p["dependencies"].as_array().into_iter().flatten())
        .filter(|d| d["kind"].is_null())
        .filter_map(|d| d["name"].as_str())
        .filter(|to| !names.contains(to) && !COLLECTOR_CONTRACT_EXTERNAL_CRATES.contains(to))
        .map(|to| {
            format!(
                "forbidden [dependencies] edge asap-collector-contract -> {to}: \
                 the contract uses only serde and serde_json outside the workspace"
            )
        })
        .collect()
}

#[test]
fn the_collector_contract_uses_only_its_allowed_external_crates() {
    let violations = collector_contract_external_violations(&workspace_metadata());
    assert!(violations.is_empty(), "{}", violations.join("\n"));
}

#[test]
fn checker_rejects_an_external_crate_of_the_collector_contract() {
    let metadata = serde_json::json!({"packages": [
        package("asap-types", &[], &[]),
        // Allowed: asap-types, serde, serde_json, and anything in tests.
        // Forbidden: another external crate.
        package(
            "asap-collector-contract",
            &["asap-types", "serde", "serde_json", "anyhow"],
            &["tempfile"],
        ),
    ]});
    assert_eq!(
        collector_contract_external_violations(&metadata),
        vec![
            "forbidden [dependencies] edge asap-collector-contract -> anyhow: \
             the contract uses only serde and serde_json outside the workspace"
                .to_string()
        ]
    );
}

/// One message per package of `metadata` whose name is not exactly its
/// folder's name (`crates/core/data-plane/asap-ingest-engine` is
/// `asap-ingest-engine`), so a package is found by its folder and the other way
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
    "crates/core/planner",
];

/// The folders directly in a grouping folder that are neither a crate nor a
/// grouping folder. The list only shrinks: an entry that is gone, or has
/// become a crate, fails the test.
const GROUPING_FOLDER_EXCEPTIONS: &[&str] = &[
    // Micro benchmarks and profiling scripts, built as examples of
    // asap-data-plane-server.
    "crates/benchmarks",
    // The planner's measured cost files; moves out with the tools cleanup
    // (#957).
    "crates/core/planner/calibration",
];

/// One message per entry directly in a grouping folder that is neither a
/// folder holding a `Cargo.toml` (a crate, a workspace member or not), nor
/// a grouping folder, nor in `exceptions`; then one per exception that is no
/// longer such an entry. `tracked` lists the repository's git-tracked files
/// (relative paths), so files a checkout does not track do not count.
fn grouping_folder_entry_violations(tracked: &[&str], exceptions: &[&str]) -> Vec<String> {
    let mut violations = Vec::new();
    let mut exception_used = vec![false; exceptions.len()];
    for grouping in GROUPING_FOLDERS {
        let prefix = format!("{grouping}/");
        // Each entry directly in the folder, and whether it is a folder.
        let mut entries = std::collections::BTreeMap::<&str, bool>::new();
        for path in tracked {
            if let Some(rest) = path.strip_prefix(&prefix) {
                match rest.split_once('/') {
                    Some((name, _)) => {
                        entries.insert(name, true);
                    }
                    None => {
                        entries.entry(rest).or_insert(false);
                    }
                }
            }
        }
        for (name, is_folder) in entries {
            let relative = format!("{grouping}/{name}");
            let manifest = format!("{relative}/Cargo.toml");
            if is_folder
                && (tracked.contains(&manifest.as_str())
                    || GROUPING_FOLDERS.contains(&relative.as_str()))
            {
                continue;
            }
            match exceptions.iter().position(|e| *e == relative) {
                Some(i) => exception_used[i] = true,
                None => violations.push(format!(
                    "`{relative}` is in the grouping folder `{grouping}` but is not a crate: \
                     move it into a crate"
                )),
            }
        }
    }
    for (exception, used) in exceptions.iter().zip(exception_used) {
        if !used {
            violations.push(format!(
                "exception `{exception}` is no longer needed: delete it from \
                 GROUPING_FOLDER_EXCEPTIONS"
            ));
        }
    }
    violations
}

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

/// The folder that holds the planner library's crates.
const PLANNER_FOLDER: &str = "crates/core/planner";

/// One message per package of `metadata` that is under [`PLANNER_FOLDER`]
/// without a planner role, or has a planner role outside it, so the
/// standalone-library rule follows the folder.
fn planner_folder_violations(metadata: &Value) -> Vec<String> {
    let root = std::path::Path::new(
        metadata["workspace_root"]
            .as_str()
            .expect("cargo metadata names `workspace_root`"),
    );
    packages(metadata)
        .filter_map(|(name, directory)| {
            let in_folder = directory
                .strip_prefix(root)
                .is_ok_and(|relative| relative.starts_with(PLANNER_FOLDER));
            let planner_role = role_of(name).is_some_and(Role::is_planner);
            match (in_folder, planner_role) {
                (true, false) => Some(format!(
                    "package `{name}` is under {PLANNER_FOLDER} without a planner role"
                )),
                (false, true) => Some(format!(
                    "package `{name}` has a planner role but is not under {PLANNER_FOLDER}"
                )),
                _ => None,
            }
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

/// The repository root: this crate's parent folder.
fn repository_root() -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("asap-integration-tests is in the repository root")
        .to_path_buf()
}

/// The repository's git-tracked files, relative to its root.
fn tracked_files() -> Vec<String> {
    let output = std::process::Command::new("git")
        .args(["ls-files", "-z"])
        .current_dir(repository_root())
        .output()
        .expect("git ls-files runs");
    assert!(output.status.success(), "git ls-files failed");
    String::from_utf8(output.stdout)
        .expect("paths are UTF-8")
        .split('\0')
        .filter(|path| !path.is_empty())
        .map(str::to_string)
        .collect()
}

/// The grouping folders hold only crates and grouping folders, apart from
/// the listed exceptions.
#[test]
fn grouping_folders_hold_only_crates() {
    let tracked = tracked_files();
    let tracked: Vec<&str> = tracked.iter().map(String::as_str).collect();
    let violations = grouping_folder_entry_violations(&tracked, GROUPING_FOLDER_EXCEPTIONS);
    assert!(violations.is_empty(), "{}", violations.join("\n"));
}

/// The checker reports a file and a non-crate folder in a grouping folder,
/// and an exception that is no longer needed.
#[test]
fn checker_rejects_a_non_crate_in_a_grouping_folder_and_a_stale_exception() {
    let tracked = [
        "crates/core/planner/asap-types/Cargo.toml",
        "crates/core/planner/asap-types/src/lib.rs",
        "crates/core/planner/notes/plan.md",
        "crates/core/planner/README.md",
        "crates/benchmarks/micro/ingest_bench.rs",
    ];
    assert_eq!(
        grouping_folder_entry_violations(
            &tracked,
            &["crates/benchmarks", "crates/core/planner/calibration"]
        ),
        vec![
            "`crates/core/planner/README.md` is in the grouping folder `crates/core/planner` \
             but is not a crate: move it into a crate"
                .to_string(),
            "`crates/core/planner/notes` is in the grouping folder `crates/core/planner` \
             but is not a crate: move it into a crate"
                .to_string(),
            "exception `crates/core/planner/calibration` is no longer needed: delete it from \
             GROUPING_FOLDER_EXCEPTIONS"
                .to_string(),
        ]
    );
}

/// Cargo.lock resolves nothing from the ASAPPlanner or the ASAPCollector
/// repository: the planner and the collector contract are built from this
/// workspace, so there is one `asap-types`.
#[test]
fn lock_resolves_nothing_from_the_planner_or_collector_repositories() {
    let lock =
        std::fs::read_to_string(repository_root().join("Cargo.lock")).expect("reads Cargo.lock");
    let other_repositories: Vec<&str> = lock
        .lines()
        .filter(|line| {
            line.starts_with("source = ")
                && (line.contains("ProjectASAP/ASAPPlanner")
                    || line.contains("ProjectASAP/ASAPCollector"))
        })
        .collect();
    assert!(
        other_repositories.is_empty(),
        "Cargo.lock resolves from another ASAP repository: {other_repositories:?}"
    );
}

#[test]
fn planner_crates_are_exactly_those_under_the_planner_folder() {
    let violations = planner_folder_violations(&workspace_metadata());
    assert!(violations.is_empty(), "{}", violations.join("\n"));
}

#[test]
fn checker_rejects_a_planner_crate_outside_the_planner_folder() {
    let metadata = serde_json::json!({"workspace_root": "/w", "packages": [
        {"name": "asap-types", "manifest_path": "/w/crates/core/planner/asap-types/Cargo.toml"},
        // Forbidden: a planner crate outside the folder, a data-plane crate in it.
        {"name": "asap-cost", "manifest_path": "/w/crates/asap-cost/Cargo.toml"},
        {"name": "asap-installed-plan",
         "manifest_path": "/w/crates/core/planner/asap-installed-plan/Cargo.toml"},
    ]});
    assert_eq!(
        planner_folder_violations(&metadata),
        vec![
            "package `asap-cost` has a planner role but is not under crates/core/planner"
                .to_string(),
            "package `asap-installed-plan` is under crates/core/planner without a planner role"
                .to_string(),
        ]
    );
}

/// Planning reads its inputs only from its arguments: no planning stage or
/// the facade reads the process environment, so what a deployment
/// excludes travels in `DeploymentCapabilities` and cannot come back as an
/// environment-variable hook patched into a stage (such as a variable
/// naming candidates Stage 3 must not select). Every `.rs` file under the
/// stage crates', the shared types' and the facade's `src`.
#[test]
fn planning_crates_read_no_environment_variables() {
    let planner = concat!(env!("CARGO_MANIFEST_DIR"), "/../crates/core/planner");
    let mut pending: Vec<std::path::PathBuf> = [
        "asap-types",
        "asap-stage0-memo",
        "asap-stage1-pass1-per-computation-candidates",
        "asap-stage1-pass2-reuse-candidates",
        "asap-stage2-physical-optimization",
        "asap-stage3-plan-selection",
        "asap-source-pushdown",
        "asap-parallelism",
        "asap-planner",
    ]
    .iter()
    .map(|name| std::path::Path::new(planner).join(name).join("src"))
    .collect();
    let mut readers = Vec::new();
    while let Some(path) = pending.pop() {
        for entry in std::fs::read_dir(&path).expect("reads the source directory") {
            let path = entry.expect("reads an entry").path();
            if path.is_dir() {
                pending.push(path);
            } else if path.extension().is_some_and(|extension| extension == "rs") {
                let text = std::fs::read_to_string(&path).expect("reads a source file");
                // `env::var` also finds `env::var_os`.
                if text.contains("env::var") {
                    readers.push(format!("{}: env::var", path.display()));
                }
            }
        }
    }
    assert!(readers.is_empty(), "{}", readers.join("\n"));
}

/// Whether `text` names the planner's stage types module (`stages`, in
/// `asap_types::stages`) as a path segment: `stages` next to a `::`, such as
/// `asap_types::stages::Memo`, `planner_types::stages::Lifetime` or
/// `stages::Memo` after `use asap_types::{plan, stages}`. `planning_stages`
/// and the word in prose are not.
fn names_stage_types(text: &str) -> bool {
    let is_identifier = |c: char| c.is_alphanumeric() || c == '_';
    text.match_indices("stages").any(|(start, word)| {
        let (before, after) = (&text[..start], &text[start + word.len()..]);
        let separated = !before.chars().next_back().is_some_and(is_identifier)
            && !after.chars().next().is_some_and(is_identifier);
        separated && (before.ends_with("::") || after.starts_with("::"))
    })
}

/// The workspace crates that may use the stage types (`asap_types::stages`):
/// the planner's internal working state, which only planning reads. Every
/// planner crate but the executor, which runs plans and reads only the plan
/// contract (`asap_types::plan`).
fn may_use_stage_types(role: Role) -> bool {
    role.is_planner() && role != Role::PlannerRuntime
}

/// One message per tracked `.rs` file in `files` (repository-relative path,
/// text) of a crate of `metadata` that may not use the stage types
/// ([`may_use_stage_types`]) and names them ([`names_stage_types`]).
fn stage_type_use_violations(metadata: &Value, files: &[(String, String)]) -> Vec<String> {
    let root = std::path::Path::new(
        metadata["workspace_root"]
            .as_str()
            .expect("cargo metadata has `workspace_root`"),
    );
    let mut violations = Vec::new();
    for (name, directory) in packages(metadata) {
        if role_of(name).is_none_or(may_use_stage_types) {
            continue;
        }
        let folder = directory
            .strip_prefix(root)
            .expect("a workspace crate is under the workspace root");
        for (path, text) in files {
            if std::path::Path::new(path).starts_with(folder) && names_stage_types(text) {
                violations.push(format!(
                    "`{path}` in crate `{name}` uses the planner's stage types \
                     (asap_types::stages): only planner crates do; use the plan contract \
                     (asap_types::plan)"
                ));
            }
        }
    }
    violations
}

/// No crate outside the planner, and not the executor, uses the stage types:
/// the executor, the data plane and the collector contract read the plan
/// contract only (`Lifetime`, `StorageMedium`, `ValueSign`, … are in
/// `asap_types::plan`). Every tracked `.rs` file of those crates but this
/// one, whose checker tests name the stage types.
#[test]
fn only_planner_crates_use_the_stage_types() {
    let root = repository_root();
    let files: Vec<(String, String)> = tracked_files()
        .into_iter()
        .filter(|path| {
            path.ends_with(".rs") && path != "asap-integration-tests/tests/crate_graph.rs"
        })
        .map(|path| {
            let text = std::fs::read_to_string(root.join(&path)).expect("reads a source file");
            (path, text)
        })
        .collect();
    let violations = stage_type_use_violations(&workspace_metadata(), &files);
    assert!(violations.is_empty(), "{}", violations.join("\n"));
}

/// The checker reports the executor and a data-plane crate naming the stage
/// types, and lets a stage crate name them.
#[test]
fn checker_rejects_stage_types_outside_the_planner() {
    let metadata = serde_json::json!({"workspace_root": "/w", "packages": [
        {"name": "asap-executor", "manifest_path": "/w/crates/core/planner/asap-executor/Cargo.toml"},
        {"name": "asap-query-engine",
         "manifest_path": "/w/crates/core/data-plane/asap-query-engine/Cargo.toml"},
        {"name": "asap-stage3-plan-selection",
         "manifest_path": "/w/crates/core/planner/asap-stage3-plan-selection/Cargo.toml"},
    ]});
    let file = |path: &str, text: &str| (path.to_string(), text.to_string());
    let files = [
        // Forbidden: the executor and an engine naming the stage types.
        file(
            "crates/core/planner/asap-executor/src/plan/mod.rs",
            "use planner_types::stages::Lifetime;",
        ),
        file(
            "crates/core/data-plane/asap-query-engine/src/engine.rs",
            "use asap_types::{plan, stages};\nfn f(_: stages::Memo) {}",
        ),
        // Allowed: the plan contract, a name ending in `stages`, prose, and a stage crate.
        file(
            "crates/core/planner/asap-executor/src/runtime/mod.rs",
            "use planner_types::plan::Lifetime; // the planning stages\nuse x::planning_stages::f;",
        ),
        file(
            "crates/core/planner/asap-stage3-plan-selection/src/lib.rs",
            "use asap_types::stages::Memo;",
        ),
    ];
    assert_eq!(
        stage_type_use_violations(&metadata, &files),
        vec![
            "`crates/core/planner/asap-executor/src/plan/mod.rs` in crate `asap-executor` uses \
             the planner's stage types (asap_types::stages): only planner crates do; use the \
             plan contract (asap_types::plan)"
                .to_string(),
            "`crates/core/data-plane/asap-query-engine/src/engine.rs` in crate \
             `asap-query-engine` uses the planner's stage types (asap_types::stages): only \
             planner crates do; use the plan contract (asap_types::plan)"
                .to_string(),
        ]
    );
}

#[test]
fn checker_rejects_a_package_named_unlike_its_folder() {
    let metadata = serde_json::json!({"packages": [
        {"name": "some-engine",
         "manifest_path": "/w/crates/core/data-plane/some-engine/Cargo.toml"},
        // Forbidden: the old underscore spelling, and a dropped group prefix.
        {"name": "some_engine",
         "manifest_path": "/w/crates/core/data-plane/some-engine/Cargo.toml"},
        {"name": "otlp", "manifest_path": "/w/crates/adapters/asap-ingest-otlp/Cargo.toml"},
    ]});
    assert_eq!(
        package_name_violations(&metadata),
        vec![
            "package `some_engine` is in folder `some-engine`: name it `some-engine`".to_string(),
            "package `otlp` is in folder `asap-ingest-otlp`: name it `asap-ingest-otlp`"
                .to_string(),
        ]
    );
}

#[test]
fn checker_rejects_a_package_in_a_grouping_folder() {
    let metadata = serde_json::json!({"workspace_root": "/w", "packages": [
        {"name": "asap-ingest-engine",
         "manifest_path": "/w/crates/core/data-plane/asap-ingest-engine/Cargo.toml"},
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
        package("asap-installed-plan", &[], &[]),
        package("asap-storage-engine", &[], &[]),
        package("asap-query-engine", &["asap-storage-engine"], &[]),
        // Forbidden: the ingest engine on the query engine.
        package("asap-ingest-engine", &["asap-storage-engine", "asap-query-engine"], &[]),
        // Allowed: a query adapter on the query engine. Forbidden: on
        // asap-storage-engine.
        package(
            "asap-query-prometheus-http",
            &["asap-query-engine", "asap-storage-engine"],
            &[],
        ),
    ]});
    assert_eq!(
        crate_graph_violations(&metadata, &[]),
        vec![
            "forbidden [dependencies] edge asap-ingest-engine -> asap-query-engine: \
             the two engines never depend on each other"
                .to_string(),
            "forbidden [dependencies] edge asap-query-prometheus-http -> asap-storage-engine: \
             a query adapter depends only on asap-query-engine"
                .to_string(),
        ]
    );
}

#[test]
fn checker_allows_ingestion_adapters_their_engine_and_the_shared_decoding() {
    let metadata = serde_json::json!({"packages": [
        package("asap-installed-plan", &[], &[]),
        package("asap-ingest-engine", &["asap-installed-plan"], &[]),
        package("asap-query-engine", &["asap-installed-plan"], &[]),
        package("asap-ingest-prometheus-remote-write", &["asap-ingest-engine"], &[]),
        package(
            "asap-ingest-victoriametrics-remote-write",
            &["asap-ingest-engine", "asap-ingest-prometheus-remote-write"],
            &[],
        ),
        // Forbidden: an ingestion adapter on another adapter's own code, and
        // on the query engine.
        package(
            "asap-ingest-file",
            &["asap-ingest-victoriametrics-remote-write", "asap-query-engine"],
            &[],
        ),
    ]});
    assert_eq!(
        crate_graph_violations(&metadata, &[]),
        vec![
            "forbidden [dependencies] edge asap-ingest-file -> \
             asap-ingest-victoriametrics-remote-write: \
             an ingestion adapter depends only on asap-ingest-engine, \
             asap-self-instrumentation and asap-ingest-prometheus-remote-write (its wire \
             decoding and replies)"
                .to_string(),
            "forbidden [dependencies] edge asap-ingest-file -> asap-query-engine: \
             an ingestion adapter depends only on asap-ingest-engine, \
             asap-self-instrumentation and asap-ingest-prometheus-remote-write (its wire \
             decoding and replies)"
                .to_string(),
        ]
    );
}

#[test]
fn checker_lets_data_plane_crates_reach_the_planner_through_types_executor_and_facade() {
    let metadata = serde_json::json!({"packages": [
        package("asap-types", &[], &[]),
        package("asap-executor", &["asap-types"], &[]),
        package("asap-stage0-memo", &["asap-types"], &[]),
        package("asap-planner", &["asap-types", "asap-executor", "asap-stage0-memo"], &[]),
        // Allowed: asap-installed-plan on asap-types; external crates are not checked.
        package("asap-installed-plan", &["asap-types", "serde"], &[]),
        // Allowed: engine tests plan through the facade and use any pinned
        // crate; the server library uses the facade.
        package(
            "asap-query-engine",
            &["asap-installed-plan", "asap-executor"],
            &["asap-planner", "asap_sketchlib"],
        ),
        package(
            "asap-data-plane-server",
            &["asap-installed-plan", "asap-executor", "asap-planner"],
            &[],
        ),
        // Forbidden: a query adapter on the facade, on a stage crate, and its
        // tests on a stage crate.
        package(
            "asap-query-clickhouse-http",
            &["asap-planner", "asap-stage0-memo"],
            &["asap-stage0-memo"],
        ),
    ]});
    assert_eq!(
        crate_graph_violations(&metadata, &[]),
        vec![
            "forbidden [dependencies] edge asap-query-clickhouse-http -> asap-planner: \
             only asap-data-plane-server, the binaries, the integration tests and the examples \
             use the planner facade (asap-planner); the engines and the storage engine in \
             tests only"
                .to_string(),
            "forbidden [dependencies] edge asap-query-clickhouse-http -> asap-stage0-memo: \
             a data-plane crate reaches the planner only through asap-types, asap-executor \
             and the facade (asap-planner), never a stage or another planner crate"
                .to_string(),
            "forbidden [dev-dependencies] edge asap-query-clickhouse-http -> asap-stage0-memo: \
             a data-plane crate reaches the planner only through asap-types, asap-executor \
             and the facade (asap-planner), never a stage or another planner crate"
                .to_string(),
        ]
    );
}

#[test]
fn checker_keeps_the_collector_contract_on_asap_types_only() {
    let metadata = serde_json::json!({"packages": [
        package("asap-types", &[], &[]),
        package("asap-executor", &["asap-types"], &[]),
        package("asap-installed-plan", &["asap-types"], &[]),
        // Forbidden: the contract on the executor and on a data-plane crate.
        package(
            "asap-collector-contract",
            &["asap-types", "asap-executor", "asap-installed-plan"],
            &[],
        ),
        // Allowed: the OTLP adapter, the ingest engine and the server.
        package("asap-ingest-otlp", &["asap-collector-contract"], &[]),
        package("asap-ingest-engine", &["asap-collector-contract"], &[]),
        package("asap-data-plane-server", &["asap-collector-contract"], &[]),
        // Forbidden: another adapter and the query engine, in tests too.
        package("asap-ingest-file", &["asap-collector-contract"], &[]),
        package("asap-query-engine", &[], &["asap-collector-contract"]),
    ]});
    assert_eq!(
        crate_graph_violations(&metadata, &[]),
        vec![
            "forbidden [dependencies] edge asap-collector-contract -> asap-executor: \
             asap-collector-contract depends only on asap-types, so the collector builds it \
             without the rest of the planner"
                .to_string(),
            "forbidden [dependencies] edge asap-collector-contract -> asap-installed-plan: \
             asap-installed-plan, asap-self-instrumentation and asap-collector-contract are \
             leaves: no data-plane dependency"
                .to_string(),
            "forbidden [dependencies] edge asap-ingest-file -> asap-collector-contract: \
             only asap-ingest-otlp, asap-ingest-engine, asap-data-plane-server, the binaries, \
             the integration tests and the examples use asap-collector-contract"
                .to_string(),
            "forbidden [dev-dependencies] edge asap-query-engine -> asap-collector-contract: \
             only asap-ingest-otlp, asap-ingest-engine, asap-data-plane-server, the binaries, \
             the integration tests and the examples use asap-collector-contract"
                .to_string(),
        ]
    );
}

#[test]
fn checker_keeps_the_planner_a_standalone_library() {
    let metadata = serde_json::json!({"packages": [
        package("asap-installed-plan", &[], &[]),
        package("asap-types", &[], &[]),
        package("asap-collector-contract", &["asap-types"], &[]),
        // Forbidden: a planner crate on a data-plane crate, in tests too, and
        // on the collector contract.
        package(
            "asap-executor",
            &["asap-types", "asap-installed-plan", "asap-collector-contract"],
            &[],
        ),
        package("asap-devtools", &["asap-types", "asap_sketchlib"], &["asap-installed-plan"]),
    ]});
    assert_eq!(
        crate_graph_violations(&metadata, &[]),
        vec![
            "forbidden [dependencies] edge asap-executor -> asap-installed-plan: \
             the planner stays a standalone library: no crate under crates/core/planner \
             depends on a crate outside it"
                .to_string(),
            "forbidden [dependencies] edge asap-executor -> asap-collector-contract: \
             the planner stays a standalone library: no crate under crates/core/planner \
             depends on a crate outside it"
                .to_string(),
            "forbidden [dev-dependencies] edge asap-devtools -> asap-installed-plan: \
             the planner stays a standalone library: no crate under crates/core/planner \
             depends on a crate outside it"
                .to_string(),
        ]
    );
}

#[test]
fn checker_rejects_an_edge_between_stage_crates() {
    let metadata = serde_json::json!({"packages": [
        package("asap-types", &[], &[]),
        package("asap-cost", &["asap-types"], &[]),
        package("asap-stage2-physical-optimization", &["asap-types"], &[]),
        // Forbidden: Stage 3 on Stage 2.
        package(
            "asap-stage3-plan-selection",
            &["asap-cost", "asap-stage2-physical-optimization"],
            &[],
        ),
    ]});
    assert_eq!(
        crate_graph_violations(&metadata, &[]),
        vec![
            "forbidden [dependencies] edge asap-stage3-plan-selection -> \
             asap-stage2-physical-optimization: stage crates never depend on each other"
                .to_string()
        ]
    );
}

#[test]
fn checker_ignores_external_crates_and_non_stage_planner_dev_dependencies() {
    let metadata = serde_json::json!({"packages": [
        package("asap-types", &["serde"], &[]),
        package("asap-stage1-pass1-per-computation-candidates", &["asap-types"], &[]),
        package(
            "asap-executor",
            &["asap-types"],
            &["asap-stage1-pass1-per-computation-candidates"],
        ),
        // Allowed: the facade on the executor.
        package("asap-planner", &["asap-types", "asap-executor"], &[]),
    ]});
    assert!(crate_graph_violations(&metadata, &[]).is_empty());
}

#[test]
fn checker_rejects_a_dev_dependency_between_stage_crates_on_the_facade_or_on_devtools() {
    let metadata = serde_json::json!({"packages": [
        package("asap-types", &[], &[]),
        package("asap-planner", &["asap-types"], &[]),
        package("asap-stage0-memo", &["asap-types"], &[]),
        // Forbidden: Pass 1's tests call Stage 0; the PromQL frontend's tests
        // plan through the facade.
        package(
            "asap-stage1-pass1-per-computation-candidates",
            &["asap-types"],
            &["asap-stage0-memo"],
        ),
        package("asap-frontend-promql", &["asap-types"], &["asap-planner"]),
        // Allowed: the planner's integration tests on devtools. Forbidden:
        // the cost model's tests on devtools.
        package("asap-devtools", &["asap-types"], &[]),
        package("asap-planner-integration-tests", &[], &["asap-devtools"]),
        package("asap-cost", &["asap-types"], &["asap-devtools"]),
    ]});
    assert_eq!(
        crate_graph_violations(&metadata, &[]),
        vec![
            "forbidden [dev-dependencies] edge asap-stage1-pass1-per-computation-candidates -> \
             asap-stage0-memo: a stage crate's tests never call another stage crate, \
             directly or through the facade"
                .to_string(),
            "forbidden [dev-dependencies] edge asap-frontend-promql -> asap-planner: \
             a stage crate's tests never call another stage crate, directly or through \
             the facade"
                .to_string(),
            "forbidden [dev-dependencies] edge asap-cost -> asap-devtools: \
             no crate depends on asap-devtools or asap-planner-integration-tests, \
             in tests either"
                .to_string(),
        ]
    );
}

/// asap-devtools and asap-planner-integration-tests may use each other in
/// tests, though no other crate may use either.
#[test]
fn checker_lets_devtools_and_the_planner_integration_tests_use_each_other_in_tests() {
    let metadata = serde_json::json!({"packages": [
        package("asap-types", &[], &[]),
        package("asap-devtools", &["asap-types"], &["asap-planner-integration-tests"]),
        package("asap-planner-integration-tests", &["asap-types"], &["asap-devtools"]),
    ]});
    assert!(crate_graph_violations(&metadata, &[]).is_empty());
}

#[test]
fn checker_rejects_shared_model_edges_and_the_cli_under_the_facade() {
    let metadata = serde_json::json!({"packages": [
        package("asap-types", &[], &[]),
        package("asap-stage1-pass1-per-computation-candidates", &["asap-types"], &[]),
        package("asap-accuracy", &["asap-stage1-pass1-per-computation-candidates"], &[]),
        // Allowed: the CLI over the facade, devtools over the CLI.
        package("asap-planner-cli", &["asap-planner"], &[]),
        package("asap-devtools", &["asap-planner-cli"], &[]),
        // Forbidden: the facade on the CLI.
        package("asap-planner", &["asap-planner-cli"], &[]),
    ]});
    assert_eq!(
        crate_graph_violations(&metadata, &[]),
        vec![
            "forbidden [dependencies] edge asap-accuracy -> \
             asap-stage1-pass1-per-computation-candidates: \
             asap-accuracy and asap-cost depend only on asap-types"
                .to_string(),
            "forbidden [dependencies] edge asap-planner -> asap-planner-cli: \
             only asap-devtools and asap-planner-integration-tests depend on the CLI"
                .to_string(),
        ]
    );
}

#[test]
fn checker_rejects_an_unclassified_crate_and_a_stale_exception() {
    let metadata = serde_json::json!({"packages": [
        package("asap-installed-plan", &["asap_sketchlib"], &[]),
        package("new-crate", &[], &[]),
    ]});
    let exceptions = [
        ("asap-installed-plan", "asap_sketchlib"),
        ("asap-storage-engine", "asap_sketchlib"),
    ];
    assert_eq!(
        crate_graph_violations(&metadata, &exceptions),
        vec![
            "workspace crate `new-crate` has no role: add it to `role_of` in \
             asap-integration-tests/tests/crate_graph.rs"
                .to_string(),
            "exception asap-storage-engine -> asap_sketchlib is no longer needed: \
             delete it from EXCEPTIONS"
                .to_string(),
        ]
    );
}

#[test]
fn checker_lets_nothing_depend_on_a_binary_and_only_the_top_on_the_server_library() {
    let metadata = serde_json::json!({"packages": [
        package("asap-installed-plan", &[], &[]),
        package("asap-query-engine", &["asap-installed-plan"], &[]),
        package("asap-query-prometheus-http", &["asap-query-engine"], &[]),
        // Allowed: the server library on every library crate; the binaries,
        // the integration tests and the examples on it.
        package(
            "asap-data-plane-server",
            &[
                "asap-installed-plan",
                "asap-query-engine",
                "asap-query-prometheus-http",
            ],
            &[],
        ),
        package("asapdb-server", &["asap-data-plane-server"], &[]),
        // Forbidden: one binary on the other.
        package(
            "asapdb-cli",
            &["asap-data-plane-server", "asapdb-server"],
            &[],
        ),
        // Forbidden: the integration tests on a binary.
        package(
            "asap-integration-tests",
            &[],
            &[
                "asap-data-plane-server",
                "asapdb-server",
                "asap-query-prometheus-http",
            ],
        ),
        package("asap-examples", &["asap-installed-plan", "asap-data-plane-server"], &[]),
        // Forbidden: an adapter on a binary, on the server library and on
        // the examples.
        package(
            "asap-query-clickhouse-http",
            &["asap-query-engine", "asapdb-cli", "asap-data-plane-server", "asap-examples"],
            &[],
        ),
    ]});
    assert_eq!(
        crate_graph_violations(&metadata, &[]),
        vec![
            "forbidden [dependencies] edge asapdb-cli -> asapdb-server: \
             nothing depends on a binary crate (bins/)"
                .to_string(),
            "forbidden [dev-dependencies] edge asap-integration-tests -> asapdb-server: \
             nothing depends on a binary crate (bins/)"
                .to_string(),
            "forbidden [dependencies] edge asap-query-clickhouse-http -> asapdb-cli: \
             nothing depends on a binary crate (bins/)"
                .to_string(),
            "forbidden [dependencies] edge asap-query-clickhouse-http -> asap-data-plane-server: \
             only the binaries, the integration tests and the examples use asap-data-plane-server"
                .to_string(),
            "forbidden [dependencies] edge asap-query-clickhouse-http -> asap-examples: \
             no crate depends on asap-examples"
                .to_string(),
        ]
    );
}

#[test]
fn checker_keeps_asap_installed_plan_on_asap_types_only() {
    let metadata = serde_json::json!({"packages": [
        package("asap-types", &[], &[]),
        package("asap-executor", &["asap-types"], &[]),
        package("asap-self-instrumentation", &[], &[]),
        // Allowed: asap-types. Forbidden: the executor (which every other
        // data-plane crate may use) and a data-plane crate.
        package(
            "asap-installed-plan",
            &["asap-types", "asap-executor", "asap-self-instrumentation"],
            &[],
        ),
    ]});
    assert_eq!(
        crate_graph_violations(&metadata, &[]),
        vec![
            "forbidden [dependencies] edge asap-installed-plan -> asap-executor: \
             asap-installed-plan depends only on asap-types"
                .to_string(),
            "forbidden [dependencies] edge asap-installed-plan -> asap-self-instrumentation: \
             asap-installed-plan, asap-self-instrumentation and asap-collector-contract are \
             leaves: no data-plane dependency"
                .to_string(),
        ]
    );
}
