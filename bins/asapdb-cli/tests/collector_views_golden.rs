//! `asapdb-cli plan --emit-collector-views` writes the same
//! `collector-views.json`, byte for byte, as the golden file
//! `tests/data/collector-views.json`: the parallelism viewer's example
//! workload planned with this backend's default deployment inputs, then
//! its collector views written for the collector capabilities the tests
//! use, with one promoted resource attribute. The file is a format the
//! collector and the data plane both load, so a change to it shows here.
//!
//! `UPDATE_COLLECTOR_VIEWS_GOLDEN=1` rewrites the golden file instead of
//! comparing.

use std::path::{Path, PathBuf};
use std::process::Command;

/// The parallelism viewer's example workload: two PromQL queries over a
/// gauge and a counter.
const WORKLOAD: &str =
    "crates/core/planner/asap-planner-integration-tests/tests/deployment_phases/data/parallelism-example.json";
/// The collector capabilities the tests use.
const COLLECTOR_CAPABILITIES: &str =
    "crates/core/planner/asap-planner-integration-tests/tests/deployment_phases/data/source-capabilities.json";

/// `relative`, a path in the repository.
fn repo(relative: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(relative)
}

/// Runs `asapdb-cli` with `args` and asserts that it succeeds.
fn cli(args: &[&str]) {
    let output = Command::new(env!("CARGO_BIN_EXE_asapdb-cli"))
        .args(args)
        .output()
        .expect("asapdb-cli runs");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn collector_views_file_matches_the_golden_file() {
    let dir = std::env::temp_dir().join(format!(
        "asapdb-cli-collector-views-golden-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let plan = dir.join("plan.json");
    let views = dir.join("collector-views.json");
    cli(&[
        "plan",
        "--workload",
        repo(WORKLOAD).to_str().unwrap(),
        "--out",
        plan.to_str().unwrap(),
    ]);
    cli(&[
        "plan",
        "--plan",
        plan.to_str().unwrap(),
        "--collector-capabilities",
        repo(COLLECTOR_CAPABILITIES).to_str().unwrap(),
        "--emit-collector-views",
        views.to_str().unwrap(),
        "--otlp-promote-resource-attributes",
        "deployment.environment",
    ]);
    let written = std::fs::read_to_string(&views).unwrap();
    let golden = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/data/collector-views.json");
    std::fs::remove_dir_all(&dir).unwrap();
    if std::env::var_os("UPDATE_COLLECTOR_VIEWS_GOLDEN").is_some() {
        std::fs::write(&golden, written).unwrap();
        return;
    }
    let expected = std::fs::read_to_string(&golden).unwrap();
    assert!(
        written == expected,
        "the collector-views file differs from {}; rerun with \
         UPDATE_COLLECTOR_VIEWS_GOLDEN=1 if the change is intended\n{written}",
        golden.display()
    );
}
