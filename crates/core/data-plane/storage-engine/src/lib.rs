//! The data plane's stores: the raw samples the plan's `Scan`s read and the
//! materialized views its precompute writes ([`RunStore`], [`ViewStore`]),
//! the views' window cache and memory budget, their on-disk segments and
//! persistence (and the `persist-N` threads that write them,
//! [`PersistPool`]), the state codecs, and the process-wide series
//! interner.
//!
//! This file is the crate's public API; every module is private.

#![warn(unreachable_pub)]

mod memory_budget;
mod persist;
mod persist_pool;
mod segment;
mod series_ids;
mod state_codec;
mod store;
mod window_cache;
mod xor_chunk;

pub use memory_budget::{
    default_view_cache_budget, own_cgroup, read_cgroup, serve_view_cache, CgroupMemory,
};
pub use persist::{note_started, plan_hash, Asapv1Decoder, ViewFiles, Written, DEFAULT_SEGMENT_MS};
pub use persist_pool::{PersistBacklog, PersistOptions, PersistPool};
pub use segment::{with_view_layout_states, ViewRead, WindowLocation};
pub use series_ids::{by_identity, intern_pairs, result_labels, Labels, Series};
pub use store::{
    column_kind, kept_ms, millis, scanned_metrics, stored_metric, window_end, ColumnKind,
    CompressedPanes, PanesToCompress, PartitionReads, PublishedStore, RawData, RawReads, RawSample,
    RawShards, RunStore, SeriesPartition, ViewRowsByView, ViewStore, ViewTier, WindowSlot,
};
pub use window_cache::{CacheStats, WindowCache, WindowKey};

/// The largest time, in milliseconds either side of the epoch, the data
/// plane takes a sample at or answers a query at; beyond it a sample is
/// dropped and a query refused, as Prometheus refuses a time it cannot
/// represent. Leaves room for any window offset in the store's windows.
pub const MAX_TIME_MS: i64 = i64::MAX / 4;

/// Milliseconds since the Unix epoch.
pub fn wall_clock_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}
