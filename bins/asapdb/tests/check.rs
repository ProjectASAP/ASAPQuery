//! `asapdb check`: valid settings and files exit 0; anything that cannot be
//! parsed or is not valid exits 1 with the reason, and nothing is written.

use std::path::Path;

use serde_json::Value;

mod common;
use common::{arg, exits_with, plan_file, repo};

/// A quantile, whose DDSketch view the collector can build.
const WORKLOAD: &str = "asap-integration-tests/tests/workloads/sketch-plan-quantile-single.json";
const COLLECTOR_CAPABILITIES: &str =
    "asap-integration-tests/tests/data/collector-capabilities.json";
const WITH_OTLP: [&str; 2] = ["--set", "data_sources=[{type: otlp}]"];

/// Checks `args`, which must be refused with `expected`.
fn refused(args: &[&str], expected: &str) {
    let (_, stderr) = exits_with(1, &[&["check"], args].concat());
    assert!(
        stderr.contains(expected),
        "{args:?}: no {expected:?} in {stderr}"
    );
}

/// `views.json` beside `plan`, its collector views.
fn collector_views(plan: &Path) -> std::path::PathBuf {
    let views = plan.with_file_name("views.json");
    let args = [
        "plan",
        "--from-plan",
        arg(plan),
        "--collector-capabilities",
        arg(&repo(COLLECTOR_CAPABILITIES)),
        "--collector-views",
        arg(&views),
    ]
    .map(str::to_owned);
    exits_with(0, &args.iter().map(String::as_str).collect::<Vec<_>>());
    views
}

/// The JSON file at `path`, changed by `edit` and written back.
fn edit_json(path: &Path, edit: impl FnOnce(&mut Value)) {
    let mut value: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    edit(&mut value);
    std::fs::write(path, serde_json::to_string_pretty(&value).unwrap()).unwrap();
}

/// A configuration alone, a workload alone, and a plan with its collector
/// views are each enough, and `check` contacts no database and writes
/// nothing: a database that is down is no error.
#[test]
fn valid_files_are_accepted() {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("asapdb.yaml");
    let data = dir.path().join("data");
    std::fs::write(
        &config,
        "storage: {data_dir: data}\n\
         query_fallback: {type: prometheus, url: 'http://127.0.0.1:1'}\n\
         data_sources:\n\
         - {type: file, path: rows.csv, metric: m, value_col: v, timestamp_col: ts}\n",
    )
    .unwrap();
    let workload = repo(WORKLOAD);
    exits_with(0, &["check", "--config", arg(&config)]);
    exits_with(0, &["check", "--workload", arg(&workload)]);
    let plan = plan_file(dir.path(), &workload);
    let views = collector_views(&plan);
    let args = [
        "check",
        "--plan",
        arg(&plan),
        "--collector-views",
        arg(&views),
    ];
    exits_with(0, &[&args[..], &WITH_OTLP].concat());
    assert!(!data.exists());
}

/// Wrong settings are refused, naming the key, wherever they come from.
#[test]
fn wrong_settings_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("asapdb.yaml");
    for (text, expected) in [
        ("threads: {ingests: 1}", "threads: unknown field `ingests`"),
        ("threads: {ingest: many}", "threads.ingest: invalid type"),
        ("log: {level: loud}", "log.level: unknown variant `loud`"),
        ("data_sources: []", "data_sources: list at least one source"),
        ("query_fallback: {type: prometheus}", "missing field `url`"),
        ("listen: {http: nowhere}", "listen.http: \"nowhere\""),
        ("planning: {cost_inputs: missing.json}", "missing.json"),
        ("threads: [", "asapdb.yaml"),
    ] {
        std::fs::write(&config, text).unwrap();
        refused(&["--config", arg(&config)], expected);
    }
    std::fs::write(&config, "").unwrap();
    let config = ["--config", arg(&config)];
    for (set, expected) in [
        ("threads.ingests=1", "--set threads.ingests"),
        ("log.level=loud", "unknown variant `loud`"),
    ] {
        refused(&[&config[..], &["--set", set]].concat(), expected);
    }
    refused(
        &[&config[..], &["--listen", "nowhere"]].concat(),
        "listen.http",
    );
    // The raw store gets Remote Write requests only.
    let raw_store = ["--raw-store-url", "http://127.0.0.1:1"];
    exits_with(0, &[&["check"], &config[..], &raw_store].concat());
    refused(
        &[&config[..], &raw_store, &WITH_OTLP].concat(),
        "the only data source",
    );
}

/// A workload and a plan that parse but are not valid are refused, and
/// so is a plan file of an earlier format, which carries no signs.
#[test]
fn an_invalid_workload_or_plan_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let workload = dir.path().join("workload.json");
    std::fs::write(&workload, "{}").unwrap();
    refused(&["--workload", arg(&workload)], "workload.json");

    let plan = plan_file(dir.path(), &repo(WORKLOAD));
    edit_json(&plan, |plan| {
        plan["query_texts"]
            .as_array_mut()
            .unwrap()
            .push("up".into());
    });
    refused(
        &["--plan", arg(&plan)],
        "query texts do not match the DAG's 1 roots",
    );
    edit_json(&plan, |plan| plan["wire_version"] = 19.into());
    refused(&["--plan", arg(&plan)], "19");
}

/// Collector views need an `otlp` source and are of the plan given.
#[test]
fn collector_views_that_do_not_fit_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let plan = plan_file(dir.path(), &repo(WORKLOAD));
    let views = collector_views(&plan);
    let args = ["--plan", arg(&plan), "--collector-views", arg(&views)];
    refused(&args, "needs an `otlp` data source");
    edit_json(&views, |file| file["plan_id"] = "an earlier plan".into());
    refused(
        &[&args[..], &WITH_OTLP].concat(),
        "of another plan: it names plan an earlier plan",
    );
}
