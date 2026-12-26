//! The wire contract between the ASAP collector and the data plane that
//! ingests its collector view states, in one place for both sides:
//!
//! - [`metadata`]: the metric metadata and attribute keys of a view state,
//!   and its metric name `<source metric>.asap_view.<node id>`.
//! - [`state_sequence`]: the sequence frame in front of a state's bytes.
//! - [`exact_state`]: the `[version][kind]` header of an exact
//!   accumulator's state.
//! - [`view_match`]: the key a receiver matches a view state to an
//!   installed view by, and the rule that no two views of a plan share one.
//! - [`views_file`]: `collector-views.json`, the collector sub-DAG of an
//!   installed plan, and its views by match key.
//! - [`prometheus_labels`]: a series' Prometheus labels from its OTLP
//!   attributes, with the golden table both sides test.
//!
//! Planner concepts stay `asap-types` types (what a collector declares it
//! can run is `asap_types::deployment_capabilities::source`); this crate
//! holds only what is specific to the collector.

pub mod exact_state;
pub mod metadata;
pub mod prometheus_labels;
pub mod state_sequence;
pub mod view_match;
pub mod views_file;
