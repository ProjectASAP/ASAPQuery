//! The data plane's ingest side: routing samples to the plan's raw data and
//! closing windows ([`ingestion`]), building views by push pipelines
//! ([`push`]), taking in the views a collector builds ([`collector`]), and
//! the threads that run them ([`engine`]).

pub mod collector;
pub mod engine;
pub mod ingestion;
pub mod push;
mod sample_builder;
mod sample_times;

pub use collector::{CollectorPointSeries, CollectorStatePoint, CollectorViewMetric};
pub use sample_builder::SampleBuilder;
// The time bound a sample's time stays within, re-exported so an ingestion
// adapter needs only this crate.
pub use storage_engine::MAX_TIME_MS;
