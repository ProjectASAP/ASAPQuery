//! The data plane's ingest side: routing samples to the plan's raw data and
//! closing windows, building views by push pipelines, taking in the views a
//! collector builds, and the threads that run them ([`IngestEngine`],
//! [`InstalledPrecompute`]). Samples are checked against the signs the
//! data workload declares ([`data_workload_of_plan`]) before they are
//! queued, and in forward mode accepted Remote Write bodies are delivered
//! to a raw store too ([`RawForwarder`] handles, whose `raw-forward`
//! thread [`RawForwardThread`] owns).
//!
//! This file is the crate's public API; every module is private.

#![warn(unreachable_pub)]

mod collector;
mod declared_signs;
mod engine;
mod ingestion;
mod push;
mod raw_forward;
mod sample_builder;
mod sample_times;
#[cfg(test)]
mod test_planning;

// The engine, its options, the installed plan's threads (their owner and
// their handle) and its errors.
pub use engine::{
    EngineThreads, IngestEngine, IngestError, IngestOptions, InstalledPrecompute, SlowRefresh,
};
pub use ingestion::{IngestionOptions, IngestionStats, RawMetrics, WallClock};
pub use push::MorselBatching;
// The ingest boundary the ingestion adapters build: samples and the
// collector's view metrics.
pub use collector::{
    CollectorPointSeries, CollectorStateIngestReport, CollectorStatePoint, CollectorViewMetric,
    CollectorViewOptions, ViewIdentityError,
};
pub use sample_builder::{InterningSampleBuilder, SampleBuilder};
// The signs the data workload declares, checked at ingest.
pub use declared_signs::{data_workload_of_plan, SignViolations};
// Forward mode: delivering accepted Remote Write bodies to a raw store.
pub use raw_forward::{RawForwardOptions, RawForwardThread, RawForwarder, Reservation};
// The time bound a sample's time stays within, re-exported so an ingestion
// adapter needs only this crate.
pub use asap_storage_engine::MAX_TIME_MS;
// The sample and series types `InterningSampleBuilder` builds, re-exported
// so an ingestion adapter needs only this crate.
pub use asap_storage_engine::{RawSample, Series};

/// For the micro benchmarks only (feature `test-support`): a request's view
/// metrics read into view states, before they are checked (the collector
/// state decode micro benchmark times it).
#[cfg(feature = "test-support")]
pub mod test_support {
    pub use crate::collector::{
        view_states_of, CollectorSeriesStates, CollectorViewStates, ViewStateBatch, WindowState,
    };
}
