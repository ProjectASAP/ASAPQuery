//! How a collector view state is marked in OTLP: its view identity and
//! collector instance id are the Metric's metadata, its bytes a data point
//! attribute.

/// Metric metadata: `PhysicalASAPDAG::plan_id()` of the installed plan
/// (string).
pub const PLAN_ID: &str = "asap.plan_id";
/// Metric metadata: the view's node id in that plan (int).
pub const NODE_ID: &str = "asap.node_id";
/// Metric metadata: the planner's `ViewStateKey` of the view, as JSON
/// (string); with [`VIEW_SELECTION`], the view's match key
/// (`asap_collector_contract::view_match::ViewMatchKey`).
pub const VIEW_STATE_KEY: &str = "asap.view_state_key";
/// Metric metadata: the view's selection (`ViewCoverage::selection`, a list
/// of `SelectionBox`), as JSON (string); with [`VIEW_STATE_KEY`], the view's
/// match key (`asap_collector_contract::view_match::ViewMatchKey`).
pub const VIEW_SELECTION: &str = "asap.view_selection";
/// Metric metadata: the sending collector instance's id, a random number
/// drawn at its start, as decimal text (string). A state's sequence number
/// is in the frame around its bytes (`asap_collector_contract::state_sequence::frame_sequence`).
pub const COLLECTOR_INSTANCE_ID: &str = "asap.collector_instance_id";
/// Data point attribute: a state's bytes; for a collector view state, its
/// bytes behind its sequence frame.
pub const STATE_ATTRIBUTE: &str = "asap.state";
/// A view's metric is named `<source metric>.asap_view.<node id>`
/// ([`view_metric_name`]); names containing it are reserved.
pub const VIEW_NAME_INFIX: &str = ".asap_view.";

/// The metric name of view `node_id`'s states over `source_metric`.
pub fn view_metric_name(source_metric: &str, node_id: u64) -> String {
    format!("{source_metric}{VIEW_NAME_INFIX}{node_id}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn view_metric_name_is_source_infix_node() {
        assert_eq!(view_metric_name("data", 7), "data.asap_view.7");
    }
}
