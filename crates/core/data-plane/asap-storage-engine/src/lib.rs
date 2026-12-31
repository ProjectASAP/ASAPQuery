//! The data plane's stores: the raw samples the plan's `Scan`s read and the
//! materialized views its precompute writes, the views' window cache and
//! memory budget, their on-disk segments and persistence, the state
//! codecs, and the process-wide series interner.
//!
//! [`open`] returns the stores' three handles: the raw data's writer
//! ([`RawWriter`]) and the views' writer ([`ViewWriter`]), which the ingest
//! engine holds, and the snapshots query runs read ([`Snapshots`]; a
//! [`Snapshot`] implements the executor's `DataStore`). Persistence, the
//! window cache's thread and the file layout stay behind them.
//!
//! This file is the crate's public API; every module is private.

#![warn(unreachable_pub)]

mod durable_files;
mod label_selection;
mod memory_budget;
mod open;
mod persist;
mod persist_pool;
mod segment;
mod series_ids;
mod state_codec;
mod store;
mod window_cache;
mod xor_chunk;

// The handles: open, the two writers, the snapshots, and the config.
pub use open::{
    open, PersistedViews, RawWriter, Snapshots, StorageConfig, ViewPersistence, ViewWriter,
};
pub use store::Snapshot;
// The process-wide series interner, the sample record, and time helpers
// both engines use.
pub use series_ids::{by_identity, intern_pairs, result_labels, Labels, Series};
pub use store::{kept_ms, millis, window_end, RawSample};
// Config the binary builds: the persist threads, the cold tier and its
// window cache budget (from the cgroup), how cold windows are read, the
// plan hash that names the view files.
pub use memory_budget::{default_view_cache_budget, own_cgroup, read_cgroup, CgroupMemory};
pub use persist::{plan_hash, DEFAULT_SEGMENT_MS};
// Files the server writes beside the views: the plan and the collector views.
pub use durable_files::{create_dir_durably, write_durably};
pub use persist_pool::{PersistBacklog, PersistOptions, PersistPool};
pub use segment::ViewRead;
pub use store::ViewTier;
pub use window_cache::{CacheStats, WindowCache};
// Named by exported signatures: a cached window's key
// (`WindowCache::insert`).
pub use window_cache::WindowKey;
// The raw data and view stores the ingest engine still builds itself
// (each ingest shard's raw data, the committer's views, the panes
// compressed off the shards) until the writers take samples and windows
// (the target API's `RawWriter::append`, `ViewWriter::commit`); the query
// engine reads views and shares converted raw chunks through them.
pub use store::{
    CompressedPanes, PanesToCompress, PartitionReads, RawData, RawReads, RawShards,
    SeriesPartition, ViewRowsByView, ViewStore, WindowSlot,
};
// How a plan's sources and collector states map onto the stores.
pub use persist::Asapv1Decoder;
pub use segment::with_view_layout_states;
pub use store::{column_kind, scanned_metrics, stored_metric, ColumnKind};

/// For this crate's tests and the micro benchmarks only (feature
/// `test-support`): the view files below the handles, where a window is
/// stored in them, and the view store calls that build a store over them
/// (each the crate-private method of the same name).
#[cfg(feature = "test-support")]
pub mod test_support {
    use std::sync::Arc;

    use asap_executor::planner::plan::materialized_view::MaterializedView;
    use asap_executor::values::SchemaRef;
    use asap_executor::Error;

    pub use crate::persist::{ViewFiles, Written};
    pub use crate::segment::WindowLocation;
    use crate::{ViewStore, ViewTier, WindowSlot};

    /// `ViewStore`'s calls over view files.
    pub trait ViewStoreTesting: Sized {
        /// An empty store whose windows, once written, are read through
        /// `tier`.
        fn tiered(tier: Arc<ViewTier>) -> Self;
        /// Adds `view`'s window covering `time_range_ms` already written at
        /// `location`, read back as `schema`.
        fn append_stored(
            &mut self,
            view: &MaterializedView,
            time_range_ms: (i64, i64),
            location: WindowLocation,
            schema: SchemaRef,
        ) -> Result<(), Error>;
    }

    impl ViewStoreTesting for ViewStore {
        fn tiered(tier: Arc<ViewTier>) -> Self {
            ViewStore::tiered(tier)
        }

        fn append_stored(
            &mut self,
            view: &MaterializedView,
            time_range_ms: (i64, i64),
            location: WindowLocation,
            schema: SchemaRef,
        ) -> Result<(), Error> {
            ViewStore::append_stored(self, view, time_range_ms, location, schema)
        }
    }

    /// `WindowSlot`'s call once its window is written.
    pub trait WindowSlotTesting {
        /// The window was written at `location`.
        fn stored(&self, location: WindowLocation);
    }

    impl WindowSlotTesting for WindowSlot {
        fn stored(&self, location: WindowLocation) {
            WindowSlot::stored(self, location)
        }
    }
}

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
