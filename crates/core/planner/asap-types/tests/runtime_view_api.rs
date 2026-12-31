//! What a runtime needs from a plan's views without going through their
//! JSON: a view kept longer than the plan's retention, and a view slot for a
//! query-time `OneEvaluation` result several query runs share.
use asap_types::plan::materialized_view::{
    MaterializedView, MaterializedViewRefresh, ViewRetention, STATE_FORMAT_VERSION,
};

/// A view as a plan file writes it, kept `retention_ms` back (`null`: until
/// the plan is removed).
fn view_kept(retention_ms: Option<u64>) -> MaterializedView {
    serde_json::from_value(serde_json::json!({
        "node_id": 3,
        "plan_id": "p",
        "view_state_key": {"definition_id": "d", "state_format_version": STATE_FORMAT_VERSION,
            "window": null, "logical_properties": {"parameters": null}},
        "refresh": "at_ingestion",
        "coverage": {"definition_id": "d", "selection": []},
        "inputs": {"materialized_views": []},
        "retention_ms": retention_ms,
    }))
    .unwrap()
}

/// Extending a view's retention adds the margin (saturating) and changes
/// nothing else; a view kept until the plan is removed stays so.
#[test]
fn extending_a_views_retention_adds_the_margin() {
    let extended = |retention_ms| view_kept(retention_ms).with_retention_extended_by(60_000);
    assert_eq!(extended(Some(300_000)), view_kept(Some(360_000)));
    assert_eq!(extended(Some(u64::MAX - 1)), view_kept(Some(u64::MAX)));
    assert_eq!(extended(None), view_kept(None));
}

/// The slot of a query-time `OneEvaluation` node is refreshed on first
/// read, kept for its one evaluation only, reads no view, and has a state
/// key naming only that node.
#[test]
fn a_one_evaluation_result_slot_names_only_its_node() {
    let slot = MaterializedView::one_evaluation_result("p", 7);
    assert_eq!(slot.node_id, 7);
    assert_eq!(slot.plan_id(), "p");
    assert_eq!(slot.refresh(), MaterializedViewRefresh::OnFirstRead);
    assert_eq!(
        slot.retention(),
        ViewRetention::BackFromNewestEvaluationMs(0)
    );
    assert!(slot.inputs.materialized_views.is_empty());
    let key = slot.view_state_key();
    assert_eq!(key.state_format_version, STATE_FORMAT_VERSION);
    assert_eq!(key.window, None);
    assert_eq!(key.logical_properties.parameters(), None);
    assert_eq!(slot.coverage().definition_id(), key.definition_id);
    assert!(slot.coverage().selection().is_empty());

    let other = MaterializedView::one_evaluation_result("p", 8);
    assert_ne!(other.view_state_key(), slot.view_state_key());
}
