//! The wire contract between the ASAP collector and the backend that
//! ingests its collector view states, in one place for both sides:
//!
//! - [`metadata`]: the metric metadata and attribute keys of a view state,
//!   and its metric name `<source metric>.asap_view.<node id>`
//!   (from `asap-collector-otlp`).
//! - [`state_sequence`]: the sequence frame in front of a state's bytes.
//! - [`exact_state`]: the `[version][kind]` header of an exact
//!   accumulator's state.
//! - [`view_match`]: the key a receiver matches a view state to an
//!   installed view by, and the rule that no two views of a plan share one.
//! - [`views_file`]: `collector-views.json`, the collector sub-DAG of an
//!   installed plan, and its views by match key.
//! - [`capabilities`]: what `asap-collector --print-capabilities` prints,
//!   and the checks a reader of it applies.
//! - [`prometheus_labels`]: a series' Prometheus labels from its OTLP
//!   attributes, with the golden table both sides test (from
//!   `asap-collector-otlp`).
//!
//! Planner concepts stay `asap-types` types; this crate holds only what is
//! specific to the collector.

pub mod capabilities;
pub mod exact_state;
pub mod state_sequence;
pub mod view_match;
pub mod views_file;

// In their own crate, which has no planner types, so a receiver that only
// labels the collector's OTLP and routes its view states needs no more.
pub use asap_collector_otlp::{metadata, prometheus_labels};
