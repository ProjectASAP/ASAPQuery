//! The wire contract between the ASAP collector and the backend that
//! ingests its collector view states, in one place for both sides:
//!
//! - [`metadata`]: the metric metadata and attribute keys of a view state,
//!   and its metric name `<source metric>.asap_view.<node id>`.
//! - [`state_sequence`]: the sequence frame in front of a state's bytes.
//! - [`exact_state`]: the `[version][kind]` header of an exact
//!   accumulator's state.
//! - [`views_file`]: `collector-views.json`, the collector sub-DAG of an
//!   installed plan.
//! - [`capabilities`]: what `asap-collector --print-capabilities` prints.
//! - [`prometheus_labels`]: a series' Prometheus labels from its OTLP
//!   attributes, with the golden table both sides test.
//!
//! Planner concepts stay `asap-types` types; this crate holds only what is
//! specific to the collector.

pub mod capabilities;
pub mod exact_state;
pub mod metadata;
pub mod prometheus_labels;
pub mod state_sequence;
pub mod views_file;

pub use capabilities::CollectorCapabilities;
pub use state_sequence::StateSequence;
pub use views_file::CollectorViewsFile;
