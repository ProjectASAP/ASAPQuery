//! How an installable plan file is read back: a file of an older wire
//! version is refused for its version.

use asap_planner::{InstallablePlan, InstallablePlanError, INSTALLABLE_PLAN_WIRE_VERSION};

use serde_json::Value;

/// A plan file of wire version 10 (assembled from the parts of a plan
/// written before views were derived from the DAG: the versioned DAG envelope, `queries`,
/// `stored_outputs`, `query_time_raw_windows`, `selection`; its DAG nodes
/// carry today's node fields, e.g. `lifetime`) is refused for its version,
/// not for a missing field; its DAG with today's version reads back.
#[test]
fn a_plan_file_of_an_older_wire_version_is_refused_by_version() {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/materialized_view_fixtures/plan_wire_version_10.json");
    let old = std::fs::read_to_string(path).unwrap();
    assert!(matches!(
        InstallablePlan::from_json(&old),
        Err(InstallablePlanError::UnsupportedWireVersion(None))
    ));
    let mut other: Value = serde_json::from_str(&old).unwrap();
    other["wire_version"] = serde_json::json!(INSTALLABLE_PLAN_WIRE_VERSION - 1);
    assert_eq!(
        InstallablePlan::from_json(&other.to_string())
            .unwrap_err()
            .to_string(),
        format!(
            "unsupported installable plan wire version {} (expected {INSTALLABLE_PLAN_WIRE_VERSION}): plan the workload again with this version",
            INSTALLABLE_PLAN_WIRE_VERSION - 1
        )
    );
    other["wire_version"] = serde_json::json!(INSTALLABLE_PLAN_WIRE_VERSION + 1);
    assert!(matches!(
        InstallablePlan::from_json(&other.to_string()),
        Err(InstallablePlanError::UnsupportedWireVersion(Some(v))) if v == INSTALLABLE_PLAN_WIRE_VERSION + 1
    ));
    let current = InstallablePlan {
        wire_version: INSTALLABLE_PLAN_WIRE_VERSION,
        dag: serde_json::from_value(
            serde_json::from_str::<Value>(&old).unwrap()["dag"]["dag"].clone(),
        )
        .unwrap(),
        query_texts: vec!["a".into(), "b".into()],
        evaluation_intervals_ms: vec![Some(10_000), None],
        free_variables: vec![],
        metric_signs: vec![],
    };
    let read = InstallablePlan::from_json(&serde_json::to_string(&current).unwrap()).unwrap();
    assert_eq!(read, current);
}

/// The plan id of the DAG in a committed plan file, written by another
/// process: a deployment that keyed states by `(plan_id, node_id)` finds
/// them again only while this stays the same.
#[test]
fn the_plan_id_of_a_committed_plan_file_is_pinned() {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/materialized_view_fixtures/plan_wire_version_10.json");
    let file: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let dag: asap_types::plan::physical_asap_dag::PhysicalASAPDAG =
        serde_json::from_value(file["dag"]["dag"].clone()).unwrap();
    assert_eq!(dag.plan_id(), PINNED_PLAN_ID);
}

/// `the_plan_id_of_a_committed_plan_file_is_pinned`'s plan id.
const PINNED_PLAN_ID: &str = "90231c1c36f2b1660ed23d24725d635f";
