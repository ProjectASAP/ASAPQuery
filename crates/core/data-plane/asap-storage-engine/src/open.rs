//! The stores' handles: [`open`] returns the raw data's writer
//! ([`RawWriter`]), the views' writer ([`ViewWriter`]) and what runs read
//! ([`Snapshots`]). The ingest engine holds the two writers, the query
//! engine the snapshots; the persistence, window cache and layout behind
//! them stay inside this crate.

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use asap_executor::planner::plan::materialized_view::MaterializedView;
use asap_executor::values::SchemaRef;
use asap_self_instrumentation::Metrics;

use crate::memory_budget::serve_view_cache;
use crate::persist::{note_started, ViewFiles};
use crate::persist_pool::{PersistBacklog, PersistOptions, PersistPool};
use crate::store::{PublishedStore, RawShards, Snapshot, ViewStore, ViewTier};

/// How the stores are kept.
#[derive(Clone, Default)]
pub struct StorageConfig {
    /// Where and how the views are persisted; `None`: in memory only.
    pub persisted_views: Option<PersistedViews>,
}

/// Where the views are persisted, when they are: the view files'
/// directory, what names them, how they are synced and rolled, the
/// persist threads, and the cold tier windows are read back through.
#[derive(Clone)]
pub struct PersistedViews {
    pub dir: PathBuf,
    /// The installed plan file's hash ([`crate::plan_hash`]): files of
    /// another plan are set aside, not loaded.
    pub plan_hash: u64,
    pub sync_interval: std::time::Duration,
    pub segment_ms: i64,
    pub persist: PersistOptions,
    pub tier: Arc<ViewTier>,
}

/// Opens the stores `config` describes, with nothing published yet: the
/// raw data's writer, the views' writer, and the snapshots runs read.
/// Nothing is read or written on disk until the views are opened
/// ([`ViewWriter::open_views`]).
pub fn open(config: StorageConfig) -> (RawWriter, ViewWriter, Snapshots) {
    let published = Arc::new(PublishedStore::new());
    (
        RawWriter {
            published: published.clone(),
        },
        ViewWriter {
            published: published.clone(),
            persisted: config.persisted_views,
            opened: Arc::default(),
        },
        Snapshots { published },
    )
}

/// Publishes the raw data: the ingest coordinator's handle.
#[derive(Clone)]
pub struct RawWriter {
    published: Arc<PublishedStore>,
}

impl RawWriter {
    /// Makes `raw_data`, complete through `watermark_ms`, what new runs
    /// read. `late_from_ms` is the time of the oldest sample `raw_data` took
    /// in, since the last call, at or before the watermark of that call:
    /// results cached at or after it are stale
    /// ([`crate::Snapshot::changed_since`]).
    pub fn publish(
        &self,
        raw_data: RawShards,
        watermark_ms: Option<i64>,
        late_from_ms: Option<i64>,
    ) {
        self.published
            .publish_raw_data(raw_data, watermark_ms, late_from_ms);
    }
}

/// Opens the views' stored windows and publishes the views: the ingest
/// engine's handle.
#[derive(Clone)]
pub struct ViewWriter {
    published: Arc<PublishedStore>,
    persisted: Option<PersistedViews>,
    /// Set by the first [`Self::open_views`], shared by the clones: the
    /// view directory is opened once.
    opened: Arc<AtomicBool>,
}

impl ViewWriter {
    /// The view store `groups` (each refresh group's views with their
    /// output schemas) start from, its first window starting after
    /// `stream_start_ms`. With persisted views, the start is noted in the
    /// view directory, and the windows of this plan stored in its files
    /// are indexed (not decoded: the first reads decode what they read),
    /// those marked incomplete before the restart staying so; the returned
    /// [`ViewPersistence`] starts the threads that write new windows. The
    /// views are opened once: a second call, by this writer or a clone, is
    /// refused.
    pub fn open_views(
        &self,
        groups: &[Vec<(MaterializedView, SchemaRef)>],
        stream_start_ms: Option<i64>,
    ) -> std::io::Result<(ViewStore, Option<ViewPersistence>)> {
        if self.opened.swap(true, Ordering::SeqCst) {
            return Err(std::io::Error::other(
                "the views of this storage are already open",
            ));
        }
        let Some(persisted) = self.persisted.clone() else {
            return Ok((
                ViewStore::default().with_stream_start(stream_start_ms),
                None,
            ));
        };
        let mut views =
            ViewStore::tiered(persisted.tier.clone()).with_stream_start(stream_start_ms);
        let dir = &persisted.dir;
        let restarted = note_started(dir).map_err(|error| {
            std::io::Error::new(
                error.kind(),
                format!(
                    "noting the start in view directory {}: {error}",
                    dir.display()
                ),
            )
        })?;
        let mut files = ViewFiles::open(dir, persisted.plan_hash, persisted.sync_interval)?
            .with_segment_ms(persisted.segment_ms);
        let mut index = files.index(groups)?;
        let mut loaded = 0;
        for (view, schema) in groups.iter().flatten() {
            for (range, location) in index.remove(&view.node_id).unwrap_or_default() {
                if views
                    .append_stored(view, range, location, schema.clone())
                    .is_ok()
                {
                    loaded += 1;
                }
            }
        }
        let incomplete = files.take_incomplete();
        for &(view, end_ms) in &incomplete {
            views.mark_incomplete(view, end_ms);
        }
        tracing::info!(dir = %dir.display(), windows = loaded, incomplete = incomplete.len(), "indexed persisted views");
        Ok((
            views,
            Some(ViewPersistence {
                files,
                restarted,
                windows_loaded: loaded,
                persist: persisted.persist,
                tier: persisted.tier,
            }),
        ))
    }

    /// Makes `views` what new runs read.
    pub fn publish(&self, views: Arc<ViewStore>) {
        self.published.publish_views(views);
    }

    /// The views last published.
    pub fn published(&self) -> Arc<ViewStore> {
        self.published.views()
    }
}

/// The opened view files, until their persist threads start
/// ([`Self::start`]).
pub struct ViewPersistence {
    files: ViewFiles,
    restarted: bool,
    windows_loaded: u64,
    persist: PersistOptions,
    tier: Arc<ViewTier>,
}

impl ViewPersistence {
    /// Whether the view directory says the data plane ran there before.
    pub fn restarted(&self) -> bool {
        self.restarted
    }

    /// Records in `metrics` what the open found (the stored windows
    /// indexed, the files set aside, the files' bytes), then starts the
    /// `persist-N` threads, counting their queue in `backlog`, and the
    /// `view-cache` thread, which keeps the window cache within its budget
    /// while `running`.
    pub fn start(
        self,
        backlog: Arc<PersistBacklog>,
        metrics: Arc<Metrics>,
        running: Arc<AtomicBool>,
    ) -> std::io::Result<PersistPool> {
        metrics
            .view_windows_loaded
            .store(self.windows_loaded, Ordering::Relaxed);
        metrics
            .view_files_set_aside
            .store(self.files.set_aside(), Ordering::Relaxed);
        metrics
            .view_file_bytes
            .store(self.files.bytes(), Ordering::Relaxed);
        let pool = PersistPool::spawn(self.files, self.persist, backlog, metrics)?;
        let (tier, budget) = (self.tier.clone(), self.tier.cache.max_bytes());
        std::thread::Builder::new()
            .name("view-cache".into())
            .spawn(move || serve_view_cache(tier, budget, running))?;
        Ok(pool)
    }
}

/// What runs read: the query engine's handle.
#[derive(Clone)]
pub struct Snapshots {
    published: Arc<PublishedStore>,
}

impl Snapshots {
    /// What runs starting now read: the raw data and views as last
    /// published, and the watermark then.
    pub fn current(&self) -> Snapshot {
        self.published.snapshot()
    }
}
