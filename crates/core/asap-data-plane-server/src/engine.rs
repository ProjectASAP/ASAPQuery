//! The engine: the ingest and query engines, wired to one published
//! store, with the plan file installed into them
//! ([`crate::installer::PlanInstaller`]); the adapters' routes run through
//! their handles ([`EngineHandle::ingest`], [`EngineHandle::query_engine`]).

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use asap_executor::planner::plan::installable_plan::InstallablePlan;
use asap_executor::planner::plan::physical_asap_dag::PhysicalASAPNodeId;
use asap_ingest_engine::CollectorViewOptions;
use asap_ingest_engine::{
    IngestEngine, IngestError, IngestOptions, InstalledPrecompute, SlowRefresh,
};
use asap_ingest_engine::{IngestionOptions, IngestionStats, WallClock};
use asap_planner::ParallelismInputs;
use asap_query_engine::{
    InstalledQueries, QueryEngine, QueryOptions, QueryRunError, QueryTimeResults,
};
use asap_self_instrumentation::{
    Gauges, IngestionCounts, QueryMetrics, QueryTimeResultCounts, ResultCacheCounts, ViewTierGauges,
};
use asap_storage_engine::{
    plan_hash, PersistOptions, PersistedViews, StorageConfig, ViewRead, ViewTier, WindowCache,
};

use crate::installer::PlanInstaller;

/// Whether the views of a closed refresh window may be built as samples
/// arrive (docs/design/parallel-precompute.md): the setting
/// `precompute.mode`, an input of the parallelism plan
/// ([`ParallelismInputs::build_as_samples_arrive`]). A server's settings
/// default to `Push`, the faster for a running server. The library
/// default stays `Window`: it is the reference every test of building as
/// samples arrive compares against, so tests and other callers get it
/// unless they ask for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "lowercase")]
pub enum PrecomputeMode {
    /// Every task is built when its window closes, from the raw samples the
    /// shards buffered for it.
    #[default]
    Window,
    /// A task the parallelism plan allows is built as samples arrive: each
    /// ingest shard folds its samples into its own copy of the window's
    /// run; at close the copies are joined and committed. The other tasks
    /// are built when their window closes.
    Push,
}

/// The server's default thread pools on a host with `cores` cores, used
/// for the `threads` settings left out (and by `asapdb explain`): a quarter
/// of the cores (at least 1) for ingest, a quarter (1 to 4) for precompute and
/// for persistence, one query thread per core. 16 cores: 4, 4, 4 and 16.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ServerThreads {
    /// Ingest shard threads (`threads.ingest`).
    pub ingest: u32,
    /// Threads building tasks when their window closes (`threads.precompute`).
    pub precompute: u32,
    /// Query worker threads (`threads.query`).
    pub query: u32,
    /// Threads writing the view files (`threads.persist`).
    pub persist: u32,
}

impl ServerThreads {
    /// The defaults on `cores` cores (0 is taken as 1).
    pub fn defaults_for_cores(cores: u32) -> Self {
        let cores = cores.max(1);
        Self {
            ingest: (cores / 4).max(1),
            precompute: (cores / 4).clamp(1, 4),
            query: cores,
            persist: (cores / 4).clamp(1, 4),
        }
    }
}

/// How the engine ingests samples and runs queries.
#[derive(Debug, Clone, PartialEq)]
pub struct EngineOptions {
    /// Lateness, future bound and first-window checks of ingestion.
    pub ingestion: IngestionOptions,
    /// Samples queued for the ingest thread, not yet ingested, beyond which
    /// Remote Write is refused with 503 so senders retry.
    pub max_queued_samples: u64,
    /// Refresh windows closed and not yet refreshed beyond which the
    /// ingest thread waits for the precompute thread.
    pub max_precompute_backlog: usize,
    /// Ingest shard threads: each routes and appends the samples of the
    /// series hashed to it, into its own raw data.
    pub ingest_threads: usize,
    /// Threads computing closed refresh windows at once. With 1 the
    /// committer computes each window itself, one at a time, in the order
    /// they closed.
    pub precompute_threads: usize,
    /// For tests: refresh windows whose computation waits this long first,
    /// as a slow run would.
    #[doc(hidden)]
    pub slow_refreshes: Vec<SlowRefresh>,
    /// For tests: fail a window whose run reads views of another group
    /// not yet committed through its end, or whose inputs change while it
    /// runs.
    #[doc(hidden)]
    pub check_task_inputs: bool,
    /// For tests: how long every ingest shard but the first waits before
    /// running each batch, so the first runs ahead of the others.
    #[doc(hidden)]
    pub shard_delay_ms: u64,
    /// Persist threads, each writing the view files of every
    /// `persist_threads`-th refresh group.
    pub persist_threads: usize,
    /// Bytes of refreshed windows queued for the persist threads beyond
    /// which further windows are counted (`asap_view_persist_over_bound_total`);
    /// the precompute thread never waits for the disk.
    pub max_persist_backlog_bytes: u64,
    /// For tests: how long a persist thread waits before writing each
    /// window, as a slow disk would.
    #[doc(hidden)]
    pub persist_delay_ms: u64,
    /// The most bytes one ingestion or query run may hold
    /// (`asap_executor::runtime::Limits::max_bytes`).
    pub run_memory_limit_bytes: usize,
    /// Query worker threads: the most queries run at once. Each run may
    /// hold `run_memory_limit_bytes`, so queries may hold up to this many
    /// times that.
    pub query_threads: usize,
    /// Compute each query-time `OneEvaluation` node several queries read
    /// once per evaluation time, as the plan says; `false` computes it in
    /// every query's run (for comparison).
    pub share_one_evaluation_results: bool,
    /// Raw reads of query and ingestion runs return only the series a
    /// `Scan`'s label predicates select; `false` reads every series in the
    /// time range (for comparison). The answers are the same: the executor
    /// applies every predicate either way.
    pub label_pushdown: bool,
    /// The most bytes of query-time results kept; the oldest are dropped
    /// first.
    pub query_time_results_max_bytes: usize,
    /// Keep each planned query's final answer at each evaluation time
    /// ([`asap_query_engine::ResultCache`]), so a range request recomputes only the
    /// steps not answered before.
    pub result_cache: bool,
    /// The most bytes of answers the result cache keeps; the least
    /// recently used are dropped first.
    pub result_cache_max_bytes: usize,
    /// Where the materialized views are persisted and loaded from at
    /// startup ([`asap_storage_engine::PersistedViews`]); `None`: kept in memory
    /// only.
    pub view_dir: Option<std::path::PathBuf>,
    /// How often the view files are synced to disk: a refreshed window is
    /// durable within this long. 0 syncs after every window.
    pub view_sync_interval_ms: u64,
    /// Bytes of decoded view windows the window cache may hold
    /// (docs/design/tiered-view-storage.md); the other windows are read
    /// from the view files. `None`: derived from the cgroup's
    /// `memory.max`, or no budget without a limit.
    pub view_cache_max_bytes: Option<u64>,
    /// A cached window not read for this long leaves the cache. `None`:
    /// a minute (`DEFAULT_VIEW_CACHE_RETENTION_PERIOD_MS`), or for a view twice the newest
    /// interval between evaluations of the slowest query reading it, when
    /// that is longer and at most 30 min, so a window stays until that
    /// query's next read; `Some(0)`: never (every window stays decoded, as before
    /// tiering).
    pub view_cache_retention_period_ms: Option<u64>,
    /// Each refresh group's view file rolls to a new segment every this
    /// many milliseconds of windows.
    pub view_segment_ms: i64,
    /// How cold windows are read: mapped sealed segments, or `pread`.
    pub view_read: ViewRead,
    /// For tests: each cold view window's decode waits this long first.
    #[doc(hidden)]
    pub cold_decode_delay_ms: u64,
    /// For tests: these views' windows are never written to the view files
    /// (as a state with no byte encoding or a write error), so they stay
    /// in the heap.
    #[doc(hidden)]
    pub unpersistable_views: Vec<PhysicalASAPNodeId>,
    /// Whether tasks may be built as samples arrive (an input of the
    /// parallelism plan).
    pub precompute_mode: PrecomputeMode,
    /// For tasks built as samples arrive: how each shard coalesces samples
    /// into morsels before folding them.
    pub push_batching: asap_ingest_engine::MorselBatching,
    /// For tasks built as samples arrive: bytes of open-window state all
    /// shards may hold together. Over it, nothing waits: while some group has an older window open
    /// (whose seal will free memory) the state is kept; otherwise a shard
    /// fails its largest open window. `None`: no limit.
    pub precompute_memory_budget_bytes: Option<u64>,
    /// For tests, a task built as samples arrive: the combine of the window
    /// ending at this time (ms) panics.
    #[doc(hidden)]
    pub panic_in_combine_of_window_end_ms: Option<i64>,
    /// For tests: the wall clock ingestion reads, set by the test.
    #[doc(hidden)]
    pub clock: WallClock,
    /// The plan's views a collector builds: their states arrive on
    /// `/v1/metrics`, and the precompute engine does not build them.
    pub collector: CollectorViewOptions,
}

/// What names the view files of `plan_json` installed with `collector`'s
/// views built by a collector, for the stream starting at
/// `stream_start_ms`: the plan file's hash, with the collector views mixed
/// in when there are any (they change the refresh groups the files are
/// laid out by), and the declared stream start (a directory reused for
/// another stream sets the earlier stream's files aside and starts fresh).
fn views_plan_hash(
    plan_json: &str,
    collector: &CollectorViewOptions,
    stream_start_ms: Option<i64>,
) -> u64 {
    let mut named = plan_json.to_string();
    if !collector.views.is_empty() {
        let views: Vec<String> = collector.views.iter().map(ToString::to_string).collect();
        named.push_str(&format!("\ncollector views: {}", views.join(",")));
    }
    if let Some(stream_start_ms) = stream_start_ms {
        named.push_str(&format!("\nstream start: {stream_start_ms}"));
    }
    plan_hash(named.as_bytes())
}

/// The default `view_cache_retention_period_ms` of a view no query has been seen to
/// repeat for more slowly: a minute, four 15 s dashboard refreshes (the
/// plan does not carry its queries' intervals).
pub(crate) const DEFAULT_VIEW_CACHE_RETENTION_PERIOD_MS: u64 = 60_000;

impl Default for EngineOptions {
    fn default() -> Self {
        // The pool sizes `asapdb explain` assumes without `threads` settings.
        let cores = std::thread::available_parallelism().map_or(1, |cores| cores.get());
        let pools = ServerThreads::defaults_for_cores(u32::try_from(cores).unwrap_or(u32::MAX));
        Self {
            ingestion: IngestionOptions::default(),
            // Two Remote Write requests of the default sample limit.
            max_queued_samples: 2_000_000,
            max_precompute_backlog: 256,
            ingest_threads: pools.ingest as usize,
            shard_delay_ms: 0,
            precompute_threads: pools.precompute as usize,
            slow_refreshes: Vec::new(),
            check_task_inputs: false,
            persist_threads: pools.persist as usize,
            max_persist_backlog_bytes: 256 << 20,
            persist_delay_ms: 0,
            run_memory_limit_bytes: 4 << 30,
            query_threads: pools.query as usize,
            share_one_evaluation_results: true,
            label_pushdown: true,
            query_time_results_max_bytes: 1 << 30,
            result_cache: true,
            result_cache_max_bytes: 256 << 20,
            view_dir: None,
            // VictoriaMetrics' default -inmemoryDataFlushInterval (v1.155.0).
            view_sync_interval_ms: 5_000,
            view_cache_max_bytes: None,
            view_cache_retention_period_ms: None,
            view_segment_ms: asap_storage_engine::DEFAULT_SEGMENT_MS,
            view_read: ViewRead::Mmap,
            cold_decode_delay_ms: 0,
            unpersistable_views: Vec::new(),
            precompute_mode: PrecomputeMode::Window,
            precompute_memory_budget_bytes: None,
            push_batching: asap_ingest_engine::MorselBatching::default(),
            panic_in_combine_of_window_end_ms: None,
            clock: WallClock::default(),
            collector: CollectorViewOptions::default(),
        }
    }
}

/// The installed engines' handles.
#[derive(Clone)]
pub struct EngineHandle {
    /// The installed plan's id (its DAG's hash).
    plan_id: String,
    precompute: InstalledPrecompute,
    query: InstalledQueries,
    query_engine: Arc<QueryEngine>,
    /// The views' cold tier, when they are persisted.
    view_tier: Option<Arc<ViewTier>>,
}

impl EngineHandle {
    /// For tests: makes the ingest coordinator wait `delay`, after every
    /// shard answered a flush, before it closes windows and publishes the
    /// routing ([`asap_ingest_engine::InstalledPrecompute::set_routing_delay_after_flush`]).
    #[cfg(feature = "test-support")]
    pub fn set_routing_delay_after_flush(&self, delay: std::time::Duration) {
        self.precompute.set_routing_delay_after_flush(delay);
    }

    /// Starts the engine for the plan file `plan_json`, read, checked and
    /// compiled once, and returns the plan's queries. Fails if the plan is
    /// invalid, or the engine cannot run one of its queries and no existing
    /// database would answer it.
    pub fn spawn(
        plan_json: String,
        options: EngineOptions,
        has_existing_database: bool,
    ) -> anyhow::Result<(Self, Vec<String>)> {
        let plan = InstallablePlan::from_json(&plan_json)?;
        let query_texts = plan.query_texts.clone();
        let plan_id = plan.dag.plan_id().to_string();
        let view_tier = options
            .view_dir
            .is_some()
            .then(|| Arc::new(view_tier(&options)));
        let persisted = options
            .view_dir
            .clone()
            .zip(view_tier.clone())
            .map(|(dir, tier)| PersistedViews {
                dir,
                plan_hash: views_plan_hash(
                    &plan_json,
                    &options.collector,
                    options.ingestion.stream_start_ms,
                ),
                sync_interval: std::time::Duration::from_millis(options.view_sync_interval_ms),
                segment_ms: options.view_segment_ms,
                persist: PersistOptions {
                    threads: options.persist_threads,
                    max_backlog_bytes: options.max_persist_backlog_bytes,
                    delay: std::time::Duration::from_millis(options.persist_delay_ms),
                    unpersistable_views: options.unpersistable_views.iter().copied().collect(),
                },
                tier,
            });
        let (raw_writer, view_writer, snapshots) = asap_storage_engine::open(StorageConfig {
            persisted_views: persisted,
        });
        let precompute = Arc::new(IngestEngine::new(options.ingest(), raw_writer, view_writer));
        let query_engine = Arc::new(QueryEngine::new(
            options.query(has_existing_database),
            snapshots,
        ));
        PlanInstaller::new(
            precompute.clone(),
            query_engine.clone(),
            options.parallelism_inputs(),
        )
        .install(plan)?;
        let handle = Self {
            plan_id,
            precompute: precompute.installed().expect("installed").clone(),
            query: query_engine.installed().expect("installed").clone(),
            query_engine,
            view_tier,
        };
        Ok((handle, query_texts))
    }

    /// The installed plan's id (its DAG's hash).
    pub fn plan_id(&self) -> &str {
        &self.plan_id
    }

    /// Ingestion's watermark (ms), the one `asap_watermark_lag_seconds`
    /// measures; `None` before ingestion has one.
    pub fn watermark_ms(&self) -> Option<i64> {
        let watermark_ms = self
            .precompute
            .metrics()
            .watermark_ms
            .load(Ordering::Relaxed);
        (watermark_ms != i64::MIN).then_some(watermark_ms)
    }

    /// The installed ingest engine, which the ingestion adapters' routes
    /// hand requests to.
    pub fn ingest(&self) -> &InstalledPrecompute {
        &self.precompute
    }

    /// The query engine, which the query adapters' routes answer through.
    pub fn query_engine(&self) -> &Arc<QueryEngine> {
        &self.query_engine
    }

    /// For tests: the newest published store, what a query starting now
    /// reads.
    #[doc(hidden)]
    pub fn snapshot(&self) -> Arc<asap_query_engine::Snapshot> {
        self.query.snapshot()
    }

    /// For tests: the views' cold tier, when they are persisted.
    #[doc(hidden)]
    pub fn view_tier(&self) -> Option<&ViewTier> {
        self.view_tier.as_deref()
    }

    /// For benchmarks: each planned query's measurements, by query text.
    #[doc(hidden)]
    pub fn query_metrics(&self) -> &[(String, QueryMetrics)] {
        self.query.compiled().metrics()
    }

    /// How many query-time `OneEvaluation` nodes several queries share.
    pub fn shared_nodes(&self) -> usize {
        self.query.compiled().shared_nodes().len()
    }

    /// For tests: the `query-N` workers the query engine runs.
    #[doc(hidden)]
    pub fn query_workers(&self) -> usize {
        self.query.workers()
    }

    /// For tests: the most steps of one range request the query engine
    /// runs at once.
    #[doc(hidden)]
    pub fn range_steps_in_flight(&self) -> usize {
        self.query.range_steps_in_flight()
    }

    /// The query-time partition of the view store.
    pub fn query_time_results(&self) -> &QueryTimeResults<QueryRunError> {
        self.query.compiled().query_time_results()
    }

    /// The engine's measurements and counters in the Prometheus text
    /// format ([`asap_self_instrumentation::render_metrics`]).
    pub fn render_metrics(&self) -> String {
        let persist_backlog = self.precompute.persist_backlog();
        let compiled = self.query.compiled();
        let stats = self.stats();
        let results = compiled.query_time_results();
        asap_self_instrumentation::render_metrics(
            self.precompute.metrics(),
            &Gauges {
                ingestion: IngestionCounts {
                    samples_accepted: stats.samples_accepted,
                    samples_dropped_late: stats.samples_dropped_late,
                    samples_duplicate: stats.samples_duplicate,
                    samples_dropped_future: stats.samples_dropped_future,
                    samples_unrouted: stats.samples_unrouted,
                    samples_merged_late: stats.samples_merged_late,
                    windows_refreshed: stats.windows_refreshed,
                    windows_failed: stats.windows_failed,
                    windows_skipped_first: stats.windows_skipped_first,
                    windows_skipped_expired: stats.windows_skipped_expired,
                    windows_already_stored: stats.windows_already_stored,
                    windows_closed_by_wall_clock: stats.windows_closed_by_wall_clock,
                },
                samples_queued: self.queued_samples(),
                precompute_backlog: self.precompute_backlog(),
                persist_backlog: persist_backlog.windows(),
                persist_backlog_bytes: persist_backlog.bytes(),
                view_bytes: self.precompute.view_bytes(),
                now_ms: asap_storage_engine::wall_clock_ms(),
                queries: compiled.metrics(),
                query_raw_reads: compiled.raw_read_counts(),
                query_time_results: QueryTimeResultCounts {
                    bytes: results.bytes(),
                    results: results.len() as u64,
                    computes: results.computes(),
                    hits: results.hits(),
                },
                result_cache: compiled.result_cache().map(|cache| ResultCacheCounts {
                    bytes: cache.bytes() as u64,
                    entries: cache.len() as u64,
                    hits: cache.hits(),
                    misses: cache.misses(),
                    evictions: cache.evictions(),
                }),
                view_tier: self.view_tier.as_deref().map(|tier| {
                    let cache = tier.cache.stats();
                    let load = |value: &AtomicU64| value.load(Ordering::Relaxed);
                    ViewTierGauges {
                        decode: &tier.decode,
                        cache_bytes: cache.bytes,
                        cache_entries: cache.entries,
                        cache_hits: cache.hits,
                        cache_misses: cache.misses,
                        cache_evictions: cache.evictions,
                        pending_bytes: load(&tier.pending_bytes),
                        pinned_bytes: load(&tier.pinned_bytes),
                        cold_reads: load(&tier.cold_reads),
                        cold_read_bytes: load(&tier.cold_read_bytes),
                    }
                }),
            },
        )
    }

    /// Whether the ingest and precompute threads are still running.
    pub fn is_running(&self) -> bool {
        self.precompute.is_running()
    }

    /// Samples queued and not yet ingested.
    pub fn queued_samples(&self) -> u64 {
        self.precompute.queued_samples()
    }

    /// Refresh windows closed and not yet refreshed.
    pub fn precompute_backlog(&self) -> u64 {
        self.precompute.precompute_backlog()
    }

    /// The ingestion counters.
    pub fn stats(&self) -> IngestionStats {
        self.precompute.stats()
    }

    /// Queues an event-time barrier and waits for it; see
    /// [`InstalledPrecompute::advance_watermark`].
    pub async fn advance_watermark(&self, barrier_ms: i64) -> Result<i64, IngestError> {
        self.precompute.advance_watermark(barrier_ms).await
    }

    /// Stops ingestion: writes are refused from now on; see
    /// [`InstalledPrecompute::stop`].
    pub fn stop(&self) {
        self.precompute.stop()
    }

    /// Refreshed windows queued for the persist threads and not yet
    /// written.
    pub fn persist_backlog_windows(&self) -> u64 {
        self.precompute.persist_backlog().windows()
    }

    /// Waits up to `timeout`, after [`Self::stop`], for every committed
    /// window to be written and synced; see
    /// [`InstalledPrecompute::wait_stopped`].
    pub fn wait_stopped(&self, timeout: std::time::Duration) -> bool {
        self.precompute.wait_stopped(timeout)
    }

    /// For tests: marks the engine's threads exited, as a panic would; see
    /// [`InstalledPrecompute::mark_exited`].
    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    pub fn mark_exited(&self) {
        self.precompute.mark_exited()
    }

    /// For tests: no refresh finishes while the guard is held.
    #[doc(hidden)]
    pub fn hold_precompute(&self) -> std::sync::MutexGuard<'_, ()> {
        self.precompute.hold_precompute()
    }
}

impl EngineOptions {
    /// The options of the ingest engine.
    pub(crate) fn ingest(&self) -> IngestOptions {
        IngestOptions {
            ingestion: self.ingestion.clone(),
            run_memory_limit_bytes: self.run_memory_limit_bytes,
            max_queued_samples: self.max_queued_samples,
            max_precompute_backlog: self.max_precompute_backlog,
            slow_refreshes: self.slow_refreshes.clone(),
            check_task_inputs: self.check_task_inputs,
            shard_delay_ms: self.shard_delay_ms,
            push_batching: self.push_batching,
            precompute_memory_budget_bytes: self.precompute_memory_budget_bytes,
            panic_in_combine_of_window_end_ms: self.panic_in_combine_of_window_end_ms,
            clock: self.clock.clone(),
            collector: self.collector.clone(),
            label_pushdown: self.label_pushdown,
        }
    }

    /// What the planner's parallelism phase decides the parallelism plan
    /// for, from the settings and the collector-views file: the thread counts,
    /// whether tasks may be built as samples arrive, the views the collector
    /// builds (the source's views), and whether query-time nodes are shared.
    pub(crate) fn parallelism_inputs(&self) -> ParallelismInputs {
        let threads = |threads: usize| u32::try_from(threads.max(1)).unwrap_or(u32::MAX);
        ParallelismInputs {
            ingest_shards: threads(self.ingest_threads),
            close_time_workers: threads(self.precompute_threads),
            build_as_samples_arrive: self.precompute_mode == PrecomputeMode::Push,
            source_views: self.collector.views.clone(),
            query_workers: threads(self.query_threads),
            share_one_evaluation_results: self.share_one_evaluation_results,
        }
    }

    /// The options of the query engine, with an existing database beside it
    /// or not.
    pub(crate) fn query(&self, has_existing_database: bool) -> QueryOptions {
        // A window that a collector builds waits for its state instead.
        let collector_wait_ms = if self.collector.views.is_empty() {
            0
        } else {
            self.collector.close_wait_ms
        };
        QueryOptions {
            run_memory_limit_bytes: self.run_memory_limit_bytes,
            query_time_results_max_bytes: self.query_time_results_max_bytes,
            result_cache: self.result_cache,
            result_cache_max_bytes: self.result_cache_max_bytes,
            view_retention_margin_ms: self.ingestion.view_retention_margin_ms,
            has_existing_database,
            label_pushdown: self.label_pushdown,
            max_answer_delay_ms: self
                .ingestion
                .allowed_lateness_ms
                .max(collector_wait_ms)
                .saturating_add(SAMPLE_DELAY_ALLOWANCE_MS),
        }
    }
}

/// How long the newest sample may be behind the clock before the queries
/// count the data as too old ([`QueryOptions::max_answer_delay_ms`]): the
/// minute between two scrapes at Prometheus' default interval, and half a
/// minute to deliver them. Only plans that scan raw samples need it, since the
/// windows of views also close by the clock.
const SAMPLE_DELAY_ALLOWANCE_MS: u64 = 90_000;

/// The cold tier of a data plane persisting its views: the window cache
/// with its budget (the option, else from the cgroup's `memory.max`, else
/// none) and idle time.
fn view_tier(options: &EngineOptions) -> ViewTier {
    let cgroup = asap_storage_engine::own_cgroup()
        .and_then(|dir| asap_storage_engine::read_cgroup(&dir).ok());
    let other_pools = (options.result_cache_max_bytes + options.query_time_results_max_bytes)
        as u64
        + options.max_persist_backlog_bytes;
    let budget = options.view_cache_max_bytes.or_else(|| {
        cgroup
            .as_ref()
            .and_then(|cgroup| asap_storage_engine::default_view_cache_budget(cgroup, other_pools))
    });
    let retention_period_ms = options
        .view_cache_retention_period_ms
        .unwrap_or(DEFAULT_VIEW_CACHE_RETENTION_PERIOD_MS);
    tracing::info!(?budget, retention_period_ms, "view window cache");
    let cache = WindowCache::new(
        budget,
        (retention_period_ms > 0).then(|| std::time::Duration::from_millis(retention_period_ms)),
    );
    ViewTier::new(
        match options.view_cache_retention_period_ms {
            None => cache.idle_from_readers(),
            Some(_) => cache,
        },
        options.view_read,
        std::time::Duration::from_millis(options.cold_decode_delay_ms),
    )
}

#[cfg(test)]
mod server_threads_tests {
    use super::ServerThreads;

    /// The server's default pools on 1, 2, 4, 16 and 64 cores: (ingest,
    /// precompute, query, persist). The only source of the
    /// server's defaults, so pinned here.
    #[test]
    fn defaults_for_cores_are_the_servers_pool_sizes() {
        for (cores, pools) in [
            (1, (1, 1, 1, 1)),
            (2, (1, 1, 2, 1)),
            (4, (1, 1, 4, 1)),
            (16, (4, 4, 16, 4)),
            (64, (16, 4, 64, 4)),
        ] {
            let threads = ServerThreads::defaults_for_cores(cores);
            assert_eq!(
                (
                    threads.ingest,
                    threads.precompute,
                    threads.query,
                    threads.persist
                ),
                pools,
                "{cores} cores"
            );
        }
    }
}

#[cfg(test)]
mod query_engine_tests {
    use asap_executor::planner::ir::{NonASAPOp, Operator, Predicate, ScalarExpr};

    use asap_query_engine::{Fallback, NotAnswered, QueryLanguage, QueryRequest, QueryResult};

    use super::{EngineHandle, EngineOptions};
    use crate::planning::test_support::one_query_plan;
    use crate::test_support;

    const QUERY: &str = "sum_over_time(data[10s])";

    /// An engine with `plan` installed and samples through 30 s committed.
    async fn engine(
        plan: &asap_executor::planner::plan::installable_plan::InstallablePlan,
    ) -> EngineHandle {
        engine_with(plan, test_support::options()).await
    }

    async fn engine_with(
        plan: &asap_executor::planner::plan::installable_plan::InstallablePlan,
        options: EngineOptions,
    ) -> EngineHandle {
        let plan_json = serde_json::to_string(plan).unwrap();
        let (engine, _) = EngineHandle::spawn(plan_json, options, true).unwrap();
        engine
            .ingest()
            .try_ingest(test_support::samples(30_000, 1.0))
            .unwrap();
        engine.advance_watermark(30_000).await.unwrap();
        engine
    }

    /// A planned query is answered from its views, and its text is matched
    /// trimmed; another text is unmatched, and forwarded without a reason.
    #[tokio::test]
    async fn answers_a_planned_query_and_leaves_others_unmatched() {
        let engine = engine(&one_query_plan(QUERY, false)).await;
        let query_engine = engine.query_engine();
        let answer = query_engine.instant(&format!(" {QUERY} "), 30_000).await;
        let Ok((30_000, answer)) = answer else {
            panic!("not answered at 30 s: {answer:?}");
        };
        let values: Vec<f64> = answer.iter().map(|sample| sample.value).collect();
        assert_eq!(values, [10.0]);
        let unmatched = query_engine.instant("up", 30_000).await;
        assert_eq!(unmatched, Err(NotAnswered::Unmatched));
        assert_eq!(
            Fallback::new(NotAnswered::Unmatched, "up", true),
            Fallback::Forward { reason: None }
        );
    }

    /// A planned query at a time whose window is not stored, here from before
    /// the first sample with no stream start declared, is not ready; a range
    /// with such a step is not ready either.
    #[tokio::test]
    async fn a_window_that_is_not_stored_is_not_ready() {
        let mut options = test_support::options();
        options.ingestion.stream_start_ms = None;
        let engine = engine_with(&one_query_plan(QUERY, false), options).await;
        let query_engine = engine.query_engine();
        let outcome = query_engine.instant(QUERY, -60_000).await;
        let Err(reason @ NotAnswered::NotReady(_)) = outcome else {
            panic!("expected not ready, got {outcome:?}");
        };
        let NotAnswered::NotReady(why) = reason.clone() else {
            unreachable!();
        };
        assert!(
            why.contains("every 10 s")
                && why.ends_with(
                    "is 30; a time whose whole window is in the data that is kept can be answered"
                ),
            "{why}"
        );
        assert_eq!(
            Fallback::new(reason, QUERY, true),
            Fallback::Forward { reason: Some(why) }
        );
        let range = query_engine.range(QUERY, -60_000, 30_000, 10_000).await;
        assert!(matches!(range, Err(NotAnswered::NotReady(_))));
    }

    /// `QUERY`'s plan, raw data kept so its runs read the `Scan`, with a
    /// predicate on a column the `Scan` does not have: a query the engine
    /// cannot run.
    fn unexecutable_plan() -> asap_executor::planner::plan::installable_plan::InstallablePlan {
        let mut plan = one_query_plan(QUERY, true);
        let scan = plan
            .dag
            .nodes
            .iter_mut()
            .find(|n| matches!(n.payload, Operator::NonASAP(NonASAPOp::Scan { .. })))
            .unwrap();
        let Operator::NonASAP(NonASAPOp::Scan { predicates, .. }) = &mut scan.payload else {
            unreachable!();
        };
        predicates.push(Predicate(ScalarExpr::Column(99)));
        plan
    }

    /// A planned query whose run does not compile is an engine error:
    /// forwarded with the error, or refused with it when it cannot be
    /// forwarded.
    #[tokio::test]
    async fn a_query_the_engine_cannot_run_is_an_engine_error() {
        let engine = engine(&unexecutable_plan()).await;
        let query_engine = engine.query_engine();
        let outcome = query_engine.instant(QUERY, 30_000).await;
        let Err(reason @ NotAnswered::EngineError(_)) = outcome else {
            panic!("expected an engine error, got {outcome:?}");
        };
        let Fallback::Refuse { reason: message } = Fallback::new(reason, QUERY, false) else {
            panic!("not refused");
        };
        assert!(
            message.starts_with("the data plane cannot run this query"),
            "{message}"
        );
    }

    /// Without an existing database, a plan with a query the engine cannot run is
    /// refused before the ingest engine starts: its view directory gets no
    /// start marker and no other plan's segment is set aside.
    #[test]
    fn a_refused_plan_leaves_the_view_directory_untouched() {
        let dir =
            std::env::temp_dir().join(format!("data-plane-refused-plan-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        // A segment of another plan, which an ingest engine's start would
        // set aside as `*.stale`.
        let segment = dir.join("group-0/retention-60000/1000.seg");
        std::fs::create_dir_all(segment.parent().unwrap()).unwrap();
        std::fs::write(&segment, b"another plan").unwrap();
        let options = super::EngineOptions {
            view_dir: Some(dir.clone()),
            ..test_support::options()
        };
        let plan_json = serde_json::to_string(&unexecutable_plan()).unwrap();
        let refused = EngineHandle::spawn(plan_json, options, false);
        assert!(refused.is_err());
        assert!(!dir.join("started").exists());
        assert_eq!(std::fs::read(&segment).unwrap(), b"another plan");
        assert_eq!(
            std::fs::read_dir(segment.parent().unwrap())
                .unwrap()
                .count(),
            1
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// Through `QueryEngine::answer`, a planned PromQL query is answered as
    /// an instant vector with the values the Prometheus path gives, and is
    /// not ready where that path is not; the same text in ClickHouse SQL is
    /// unmatched.
    #[tokio::test]
    async fn answers_a_query_request_by_language() {
        let engine = engine(&one_query_plan(QUERY, false)).await;
        let query_engine = engine.query_engine();
        let request = |language, time_ms| QueryRequest {
            language,
            query: QUERY.into(),
            eval: asap_query_engine::QueryEval::Instant { time_ms },
        };
        let Ok(QueryResult::Vector(vector)) = query_engine
            .answer(&request(QueryLanguage::PromQL, 30_000))
            .await
        else {
            panic!("not answered");
        };
        let values: Vec<f64> = vector.series.iter().map(|series| series.value).collect();
        assert_eq!((vector.timestamp_ms, values), (30_000, vec![10.0]));
        assert!(matches!(
            query_engine
                .answer(&request(QueryLanguage::PromQL, 60_000))
                .await,
            Err(NotAnswered::NotReady(_))
        ));
        let sql = QueryLanguage::SQL(asap_query_engine::SqlDialect::ClickhouseSQL);
        assert_eq!(
            query_engine.answer(&request(sql, 30_000)).await,
            Err(NotAnswered::Unmatched)
        );
    }
}
