//! The data plane's ingest side: routing samples to the plan's raw data and
//! closing windows ([`ingestion`]), building views by push pipelines
//! ([`push`]), taking in the views a collector builds ([`collector`]), and
//! the threads that run them ([`engine`]). Samples are checked against the
//! signs the data workload declares ([`declared_signs`]) before they are
//! queued, and in forward mode accepted Remote Write bodies are delivered
//! to a raw store too ([`raw_forward`]).

pub mod collector;
pub mod declared_signs;
pub mod engine;
pub mod ingestion;
pub mod push;
pub mod raw_forward;
mod sample_builder;
mod sample_times;

pub use collector::{CollectorPointSeries, CollectorStatePoint, CollectorViewMetric};
pub use sample_builder::{InterningSampleBuilder, SampleBuilder};
// The time bound a sample's time stays within, re-exported so an ingestion
// adapter needs only this crate.
pub use storage_engine::MAX_TIME_MS;
// The sample and series types `InterningSampleBuilder` builds, re-exported
// so an ingestion adapter needs only this crate.
pub use storage_engine::series_ids::Series;
pub use storage_engine::store::RawSample;
