//! The precompute engine: the installed plan's ingestion, compiled once
//! when it is installed, and the threads that execute it:
//!
//! - `ingest-N` shards each route the samples of the series hashed to them
//!   (Remote Write is decoded on the HTTP side) and append them to their
//!   own copy of the raw data, and seal and evict it when told;
//! - the `ingest` coordinator keeps the watermark over the shards, closes
//!   the windows it passes, publishes the raw data and hands each closed
//!   refresh window, with the raw data as it was when the window closed,
//!   to the precompute pool;
//! - the precompute pool: `precompute-N` workers compute closed windows in
//!   parallel (a group starts a window only after the windows of the
//!   groups it reads are committed, [`RefreshTaskGraph`]), and the
//!   `precompute` committer appends each group's windows' rows in window
//!   order to its copy of the views and publishes them, then queues them
//!   for the `persist-N` threads ([`asap_storage_engine::PersistPool`]).
//!
//! A collector view's states ([`crate::collector`]) are checked and
//! decoded on the HTTP side, staged by the ingest coordinator, and handed to
//! the committer as a computed window when the view's window closes.
//!
//! Windows closed and not yet refreshed (the precompute backlog) are
//! bounded by `max_precompute_backlog`: when it is full, the ingest
//! coordinator waits, the shards' queues fill and Remote Write gets 503
//! (`max_queued_samples`). In push mode the shards seal a pass's closed
//! windows in runs of that many (pushed or not), each run once the one
//! before is queued, so the partials they send ahead of the committer
//! stay bounded however many windows one watermark closes.
//!
//! Each thread records the thread CPU and wall time of its phases in
//! [`Metrics`], exported on `/metrics`.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{channel, sync_channel, Receiver, Sender, SyncSender};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, RwLock};
use std::time::Instant;

use asap_executor::planner::plan::parallelism_plan::{
    BuildTiming, DataParallelism, IngestParallelism,
};
use asap_executor::planner::plan::physical_asap_dag::PhysicalASAPNodeId;
use asap_executor::planner::workload::DataWorkload;
use asap_executor::runtime::Limits;
use asap_executor::Batch;
use asap_installed_plan::{InstallError, InstalledPlan};
use asap_self_instrumentation::{Metrics, PushMetrics, Timer};
use asap_storage_engine::{
    CompressedPanes, PanesToCompress, PersistBacklog, PersistPool, RawData, RawSample, RawShards,
    RawWriter, Series, SeriesPartition, ViewStore, ViewWriter, WindowSlot,
};
use tokio::sync::oneshot;

use crate::collector::{
    outcome, view_states_of, ArrivedState, CheckedStates, CollectorStateIngestReport,
    CollectorViewMetric, CollectorViewOptions, CollectorViews, StagedState, Staging,
    ViewIdentityError,
};
use crate::declared_signs::{DeclaredSigns, SignCheck, SignViolations};
use crate::ingestion::{
    ClockReading, ClosedWindow, Computed, Ingestion, IngestionOptions, IngestionStats, Precompute,
    RefreshTaskGraph, Refreshed, Routing, WallClock,
};
use crate::push::{Partial, PushGroup, PushShard};
use crate::sample_times::SampleTimes;

/// For tests: the windows of refresh group `group` (any group if
/// `None`) ending at `end_ms` (any end if `None`) wait `delay_ms` before
/// they are computed; of a window split by series, only part `part` (every
/// part if `None`). With `per_series`, the delay is a run's over every
/// series, and a run over a part of the series waits that share of it, as
/// work proportional to the samples read would.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SlowRefresh {
    pub group: Option<usize>,
    pub end_ms: Option<i64>,
    pub part: Option<u32>,
    pub delay_ms: u64,
    pub per_series: bool,
}

impl SlowRefresh {
    /// Whether it delays `window` (any part of it).
    fn matches(&self, window: ClosedWindow) -> bool {
        self.group.is_none_or(|g| g == window.group)
            && self.end_ms.is_none_or(|e| e == window.end_ms)
    }
}

/// What the ingest coordinator does next.
enum Command {
    /// A shard routed and appended a batch, or sealed and evicted.
    Report(ShardReport),
    /// The shard numbered here has run every message sent to it before a
    /// flush.
    /// With the shard's raw data as of then: what windows closing behind
    /// the flush read.
    Flushed(usize, Arc<RawData>),
    AdvanceWatermark {
        barrier_ms: i64,
        reply: oneshot::Sender<i64>,
    },
    /// Collector states to stage, checked and decoded.
    CollectorStates(CollectorRequest),
    Stop,
}

/// One collector request's checked states ([`CollectorViews::check`]), and
/// where to answer what staging did and when their windows are committed.
struct CollectorRequest {
    /// The states to stage.
    arrived: Vec<ArrivedState>,
    /// Windows the request's rejected states leave without a series: marked
    /// incomplete.
    incomplete_windows: BTreeSet<ClosedWindow>,
    /// Gets what staging did.
    reply: oneshot::Sender<CollectorStateIngestReport>,
    /// Answers once the windows the states close are committed.
    committed: oneshot::Sender<i64>,
}

/// What one ingest pass's collector requests staged.
struct StagedRequests {
    /// Per closed window still kept, the states that merge into it late.
    late: BTreeMap<ClosedWindow, Vec<StagedState>>,
    /// The windows to mark incomplete: for good, or for a held record.
    incomplete: Vec<ClosedWindow>,
    /// Per window, how many requests repaired it: each takes back one mark
    /// for a held record.
    repairs: BTreeMap<ClosedWindow, u32>,
    /// Where to answer once the requests' windows are committed.
    committed: Vec<oneshot::Sender<i64>>,
}

/// Stages one ingest pass's collector `requests` in order, answering each
/// with what staging did, and returns what the pass then merges, marks
/// and answers.
fn stage_requests(
    requests: impl IntoIterator<Item = CollectorRequest>,
    staging: &mut Staging,
    ingestion: &mut Ingestion,
    clock: &WallClock,
    metrics: &Metrics,
) -> StagedRequests {
    let mut staged = StagedRequests {
        late: BTreeMap::new(),
        incomplete: Vec::new(),
        repairs: BTreeMap::new(),
        committed: Vec::new(),
    };
    for request in requests {
        let outcome = staging.stage(request.arrived, ingestion, clock.read(), metrics);
        staged.incomplete.extend(
            staging.mark_incomplete(
                request
                    .incomplete_windows
                    .into_iter()
                    .chain(outcome.incomplete),
                ingestion,
                metrics,
            ),
        );
        staged.incomplete.extend(outcome.marked_missing_base);
        for window in outcome.repaired {
            *staged.repairs.entry(window).or_default() += 1;
        }
        let _ = request.reply.send(outcome.report);
        for (window, states) in outcome.late {
            staged.late.entry(window).or_default().extend(states);
        }
        staged.committed.push(request.committed);
    }
    staged
}

/// A shard's state after its last message.
struct ShardReport {
    shard: usize,
    /// The newest sample the shard holds.
    newest_ms: Option<i64>,
    /// Each metric's first sample, while a group waits for one.
    first_seen: Vec<(Arc<str>, i64)>,
    /// Samples of the batch reported, counted out of the queues when the
    /// coordinator applies the report.
    samples: u64,
    /// Whether the batch had a sample ingestion kept (not unrouted, late
    /// or in the future): a sample arrived, so the stream is not idle.
    accepted_any: bool,
    /// Samples of closed windows still kept, to merge into them.
    late: Vec<(ClosedWindow, RawSample)>,
}

/// Most raw samples queued for the `raw-compress` thread at once
/// ([`Shared::raw_compress_queued`]): about 64 MiB of columnar panes.
const RAW_COMPRESS_QUEUE_SAMPLES: usize = 4_000_000;

/// What an ingest shard does next.
enum ShardMessage {
    Samples(Vec<RawSample>),
    /// Seal the panes through the watermark and evict by the routing's
    /// cutoffs.
    Maintain {
        routing: Arc<Routing>,
        watermark_ms: Option<i64>,
    },
    /// Report `Flushed` once every message before is run.
    Flush,
    /// Push mode: seal these windows of groups built by push and send
    /// their partials; each group's windows through `through` are closed
    /// or skipped.
    Seal {
        windows: Vec<ClosedWindow>,
        through: Vec<Option<i64>>,
    },
    /// The coordinator has stopped: exit. Sent rather than left to the
    /// channel closing, as every [`InstalledPrecompute`] handle holds a
    /// sender to each shard.
    Stop,
}

/// What the precompute committer does next, in the order the windows
/// closed.
enum PrecomputeJob {
    Refresh {
        window: ClosedWindow,
        raw_data: RawShards,
        closed_at: Instant,
    },
    /// A window of a group built by push: the shards send its partials.
    Push {
        window: ClosedWindow,
        closed_at: Instant,
    },
    /// Late samples of a closed window (one or more ingest shards' worth),
    /// or late collector states of a collector view's window, to merge
    /// into it once committed.
    Late {
        window: ClosedWindow,
        raw_data: RawShards,
        states: Vec<StagedState>,
        samples: u64,
        /// The window is a collector view's ([`Ingestion::is_collector_group`]).
        collector: bool,
        /// How many marks the collector view's window holds for held
        /// records that have now all applied (`StageOutcome::repaired`):
        /// taken back once the states merge.
        repairs: u32,
    },
    /// A collector view's window a broken state sequence made incomplete: marked,
    /// with the windows built from it, so no query answers from them.
    Incomplete { window: ClosedWindow },
    /// A collector view's window, with the states staged for it.
    Collector {
        window: ClosedWindow,
        states: Vec<StagedState>,
        closed_at: Instant,
    },
    /// Answers `barrier_ms` once every window queued before is refreshed.
    Barrier {
        barrier_ms: i64,
        reply: oneshot::Sender<i64>,
    },
}

/// Why the engine did not take samples.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum IngestError {
    /// A shard would queue more samples than `max_queued_samples`; retry
    /// later.
    #[error("the engine is busy: too many samples queued")]
    Busy,
    /// The ingest thread has stopped; no sample will be ingested again.
    #[error("the engine has stopped")]
    Stopped,
    /// [`EngineThreads::stop`] was called: the data plane is shutting
    /// down; retry against the restarted one.
    #[error("the data plane is shutting down")]
    ShuttingDown,
    /// [`InstalledPrecompute::ingest_collector_states`]: a view metric's
    /// identity or a state's sequence frame does not parse; nothing of the
    /// request is taken.
    #[error(transparent)]
    ViewIdentity(#[from] ViewIdentityError),
}

/// What the engine's threads publish to the HTTP side and to each other.
struct Shared {
    /// Samples sent to the ingest shards and not yet ingested.
    queued_samples: AtomicU64,
    /// The same, per shard.
    shard_queued: Vec<AtomicU64>,
    /// What the shards route samples by, as the coordinator last published.
    routing: RwLock<Arc<Routing>>,
    /// Held (shared) while a request is sent to its shards, and
    /// exclusively while a flush is sent, so no flush splits a request.
    admission: RwLock<()>,
    /// Windows closed and not yet refreshed.
    precompute_backlog: AtomicU64,
    /// Refreshed windows queued for the persist threads and not yet
    /// written (none when the views are not persisted).
    persist_backlog: Arc<PersistBacklog>,
    /// False once the ingest or precompute thread has exited, for any
    /// reason.
    running: Arc<AtomicBool>,
    /// True once [`EngineThreads::stop`] is called: writes are
    /// refused from then on, while the threads finish.
    stopping: AtomicBool,
    /// The ingestion counters: samples and skipped windows as of the last
    /// command the ingest thread ran, refreshed and failed windows as the
    /// precompute thread counts them.
    stats: Mutex<IngestionStats>,
    /// Publishes the raw data query runs read.
    raw_writer: RawWriter,
    /// Publishes the views query runs read.
    view_writer: ViewWriter,
    /// Held by the precompute thread during each refresh; tests hold it to
    /// keep a refresh from finishing.
    precompute_gate: Mutex<()>,
    metrics: Arc<Metrics>,
    clock: WallClock,
    /// For tests: how long the coordinator waits, in ms, after every shard
    /// answered a flush, before it closes windows and publishes the routing
    /// ([`InstalledPrecompute::set_routing_delay_after_flush`]).
    #[cfg(feature = "test-support")]
    routing_delay_after_flush_ms: AtomicU64,
    /// For unit tests: how long, in ms, each of this engine's thread guards
    /// waits before it clears the running flag, so an exit reported before
    /// the flag clears would be seen.
    #[cfg(test)]
    guard_drop_delay_ms: Arc<AtomicU64>,
    /// Raw samples sent to the `raw-compress` thread and not yet encoded:
    /// past [`RAW_COMPRESS_QUEUE_SAMPLES`], shards encode their panes
    /// themselves, so a thread that falls behind bounds the panes waiting
    /// columnar instead of letting them grow.
    raw_compress_queued: AtomicUsize,
}

/// Marks the engine stopped when its thread exits, panics included; the
/// precompute thread's guard then also reports a clean exit
/// ([`Self::exited_cleanly`]). Both happen in this one drop, the flag
/// first, so whoever gets the report (`EngineThreads::stop_and_wait`)
/// finds the engine not running.
struct RunningGuard {
    running: Arc<AtomicBool>,
    /// Sent `()` after `running` clears, when set.
    exited: Option<Sender<()>>,
    /// For unit tests: [`Shared::guard_drop_delay_ms`].
    #[cfg(test)]
    drop_delay_ms: Arc<AtomicU64>,
}

impl RunningGuard {
    /// A guard of `shared`'s running flag.
    fn new(shared: &Shared) -> Self {
        Self {
            running: shared.running.clone(),
            exited: None,
            #[cfg(test)]
            drop_delay_ms: shared.guard_drop_delay_ms.clone(),
        }
    }

    /// Reports on `exited` that the thread exited cleanly, once the drop
    /// has cleared the running flag.
    fn exited_cleanly(&mut self, exited: Sender<()>) {
        self.exited = Some(exited);
    }
}

impl Drop for RunningGuard {
    fn drop(&mut self) {
        #[cfg(test)]
        std::thread::sleep(std::time::Duration::from_millis(
            self.drop_delay_ms.load(Ordering::SeqCst),
        ));
        self.running.store(false, Ordering::SeqCst);
        if let Some(exited) = self.exited.take() {
            let _ = exited.send(());
        }
    }
}

/// How the ingest engine ingests samples and builds the views.
#[derive(Debug, Clone)]
pub struct IngestOptions {
    /// Lateness, future bound and first-window checks of ingestion.
    pub ingestion: IngestionOptions,
    /// The most bytes one ingestion run may hold.
    pub run_memory_limit_bytes: usize,
    /// Samples queued for one ingest shard beyond which `try_ingest` is
    /// `Busy`: each shard's queue is bounded on its own, so all shards
    /// together may queue this many times the shard count.
    pub max_queued_samples: u64,
    /// Refresh windows closed and not yet refreshed beyond which the
    /// ingest coordinator waits.
    pub max_precompute_backlog: usize,
    /// For tests: refresh windows whose computation waits first.
    pub slow_refreshes: Vec<SlowRefresh>,
    /// For tests: fail a window whose inputs are not committed or change.
    pub check_task_inputs: bool,
    /// For tests: how long every shard but the first waits per batch.
    pub shard_delay_ms: u64,
    /// For a task built as samples arrive: how each shard coalesces samples
    /// into morsels.
    pub push_batching: crate::push::MorselBatching,
    /// For tasks built as samples arrive: bytes of open-window state all
    /// shards may hold together.
    pub precompute_memory_budget_bytes: Option<u64>,
    /// For tests, a task built as samples arrive: the combine of the window
    /// ending here panics.
    pub panic_in_combine_of_window_end_ms: Option<i64>,
    /// The wall clock the precompute engine reads (the system clock but in
    /// tests).
    pub clock: WallClock,
    /// The views a collector builds, whose states arrive by
    /// [`InstalledPrecompute::ingest_collector_states`].
    pub collector: CollectorViewOptions,
    /// The data workload the plan was planned for
    /// ([`crate::data_workload_of_plan`]): a sample of a
    /// metric the plan reads whose value breaks the sign it declares is
    /// refused by [`InstalledPrecompute::try_ingest`]
    /// ([`crate::SignViolations`]). `None`: no sign is checked.
    pub data_workload: Option<DataWorkload>,
}

/// The precompute engine: created before any plan; its install compiles
/// the plan's ingestion and starts the threads ([`InstalledPrecompute`]).
/// v1 installs one plan.
pub struct IngestEngine {
    options: IngestOptions,
    raw_writer: RawWriter,
    view_writer: ViewWriter,
    /// Held while a plan is installed, so two installs do not both start.
    installing: Mutex<()>,
    installed: OnceLock<InstalledPrecompute>,
}

impl IngestEngine {
    /// An engine with no plan, which will publish what query runs read
    /// through `raw_writer` and `view_writer` (and persist the views as
    /// the storage was opened to).
    pub fn new(options: IngestOptions, raw_writer: RawWriter, view_writer: ViewWriter) -> Self {
        Self {
            options,
            raw_writer,
            view_writer,
            installing: Mutex::new(()),
            installed: OnceLock::new(),
        }
    }

    /// A handle to the threads running the installed plan; `None` before
    /// the install. The threads' owner is what [`Self::install`] returned.
    pub fn installed(&self) -> Option<&InstalledPrecompute> {
        self.installed.get()
    }

    /// Compiles `installed`'s ingestion and starts its threads, as its
    /// parallelism plan says.
    fn start(&self, installed: &InstalledPlan) -> anyhow::Result<EngineThreads> {
        let (plan, parallelism) = (&installed.plan, &installed.parallelism.ingest);
        if let Some(collector_plan) = &self.options.collector.plan_id {
            let installed = plan.dag.plan_id();
            anyhow::ensure!(
                *collector_plan == installed,
                "the collector views are of plan {collector_plan}, not of the plan installed ({installed})"
            );
        }
        let views = plan.materialized_views()?;
        let groups = plan.ingestion_refresh_groups()?;
        tracing::info!(
            views = views.len(),
            refresh_groups = groups.len(),
            "materialized views"
        );
        let limits = Limits {
            max_bytes: self.options.run_memory_limit_bytes,
        };
        let (ingestion, precompute) = Ingestion::new(
            &plan.dag,
            &views,
            groups,
            &parallelism.tasks,
            self.options.ingestion.clone(),
            limits,
            &self.options.collector,
        )?;
        tracing::info!(pane_width_ms = ingestion.pane_width_ms(), "raw data panes");
        let collector = CollectorViews::new(
            &plan.dag,
            &ingestion,
            &precompute,
            self.options.ingestion.max_future_ms,
            &self.options.collector.previous_plan_match_keys,
        )?;
        let declared_signs = match &self.options.data_workload {
            Some(data) => DeclaredSigns::new(plan, data),
            None => DeclaredSigns::default(),
        };
        InstalledPrecompute::start(
            ingestion,
            precompute,
            collector,
            declared_signs,
            parallelism,
            &self.options,
            self.raw_writer.clone(),
            self.view_writer.clone(),
        )
    }

    /// Compiles `plan`'s ingestion, reads the signs its data workload
    /// declares, and starts its threads, returning their owner, which stops
    /// them when dropped. v1 installs one plan: a second is refused and the
    /// first keeps running.
    pub fn install(&self, plan: &InstalledPlan) -> Result<EngineThreads, InstallError> {
        let _installing = self.installing.lock().unwrap_or_else(|e| e.into_inner());
        if self.installed().is_some() {
            return Err(InstallError::new(
                "the precompute engine has a plan installed and installs one plan",
            ));
        }
        let threads = self
            .start(plan)
            .map_err(|error| InstallError::new(format!("{error:#}")))?;
        let _ = self.installed.set(threads.handle().clone());
        Ok(threads)
    }
}

/// The owner of the threads running the installed plan (the ingest
/// coordinator and shards, `raw-compress`, the precompute pool and
/// committer, and with persisted views the persist threads and the
/// view-cache monitor): exactly one per install, returned by
/// [`IngestEngine::install`], and not `Clone`. The threads cannot exit on
/// their own (the `ingest` coordinator and its shards hold each other's
/// senders), so the owner stops them: dropped, it stops them without
/// waiting ([`Self::stop`]); [`Self::stop_and_wait`] also waits until
/// nothing writes the view directory any more. Everything else gets an [`InstalledPrecompute`]
/// handle ([`Self::handle`]), which sends work but cannot stop the threads
/// or keep them running.
///
/// Only the owner stops the threads; a handle cannot:
///
/// ```compile_fail,E0624
/// fn stop(handle: &asap_ingest_engine::InstalledPrecompute) {
///     handle.stop();
/// }
/// ```
///
/// and there is one owner:
///
/// ```compile_fail,E0599
/// use asap_ingest_engine::EngineThreads;
/// fn second_owner(threads: EngineThreads) -> (EngineThreads, EngineThreads) {
///     (threads.clone(), threads)
/// }
/// ```
#[must_use = "dropping the owner stops the engine's threads at once"]
pub struct EngineThreads {
    handle: InstalledPrecompute,
    /// Gets `()` when the precompute thread exits having committed every
    /// window queued and the persist threads wrote and synced each; is
    /// disconnected without it when the thread failed or panicked. `None`
    /// once [`Self::stop_and_wait`] has got the `()`. In a mutex so that the
    /// owner is `Sync`, as the data plane holding it is shared by reference
    /// across threads.
    precompute_exited: Mutex<Option<Receiver<()>>>,
}

impl EngineThreads {
    /// A handle to the threads, for the routes and tasks that send them
    /// work.
    pub fn handle(&self) -> &InstalledPrecompute {
        &self.handle
    }

    /// Stops the threads without waiting for them: samples, collector
    /// states and barriers are refused with [`IngestError::ShuttingDown`]
    /// from now on; the ingest thread stops after the commands queued
    /// before, and the precompute thread once it has committed the windows
    /// queued before and the persist threads have written and synced them.
    /// Samples of windows still open are lost: raw samples are not
    /// persisted. A second call does nothing more.
    pub fn stop(&self) {
        self.handle.stop();
    }

    /// Stops the threads ([`Self::stop`]) and waits up to `timeout` for the
    /// precompute committer to exit, which it does after committing every
    /// window queued and after the persist threads have written and synced
    /// each, then exited ([`asap_storage_engine::PersistPool::finish`]). True
    /// then: the persist threads' files are closed and nothing writes the
    /// view directory any more, so it may be removed or reopened. False on
    /// timeout, or when a thread failed (a write or sync error, a panic).
    ///
    /// It does not wait for every thread: the ingest coordinator, the
    /// shards, `raw-compress`, the precompute workers and the view-cache
    /// monitor exit on their own shortly after (none of them writes the
    /// view directory). Once it has returned true, it returns true at once.
    pub fn stop_and_wait(&self, timeout: std::time::Duration) -> bool {
        self.handle.stop();
        let mut precompute_exited = self
            .precompute_exited
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let Some(exited) = precompute_exited.as_ref() else {
            return true;
        };
        let clean_exit = exited.recv_timeout(timeout).is_ok();
        if clean_exit {
            *precompute_exited = None;
        }
        clean_exit
    }
}

impl Drop for EngineThreads {
    /// Stops the threads ([`Self::stop`]) without waiting: dropping may run
    /// on a thread that serves requests, which must not wait behind the
    /// persist backlog.
    fn drop(&mut self) {
        self.handle.stop();
    }
}

/// A handle to the threads running the installed plan: the `ingest-N`
/// shards, the `ingest` coordinator, the precompute pool and committer,
/// and (with persisted views) the `persist-N` threads and the `view-cache`
/// monitor. It sends them work; only their owner,
/// [`EngineThreads`], stops them, and a handle does not keep them
/// running: once the owner is gone, writes are refused with
/// [`IngestError::ShuttingDown`].
#[derive(Clone)]
pub struct InstalledPrecompute {
    commands: Sender<Command>,
    /// Each ingest shard's queue; a sample goes to the shard of its series.
    shards: Vec<Sender<ShardMessage>>,
    shared: Arc<Shared>,
    max_queued_samples: u64,
    /// Closed windows not yet refreshed beyond which collector states are
    /// refused as `Busy`, as samples are once the queues fill behind them.
    max_precompute_backlog: u64,
    /// The installed plan's collector views.
    collector: Arc<CollectorViews>,
    /// The metric signs samples are checked against at ingest.
    declared_signs: Arc<DeclaredSigns>,
}

impl InstalledPrecompute {
    /// For tests: the ingest shard threads it runs.
    #[doc(hidden)]
    pub fn shard_count(&self) -> usize {
        self.shards.len()
    }

    /// Bytes of the published views' rows ([`ViewStore::bytes`]), walked
    /// when asked rather than after every commit.
    pub fn view_bytes(&self) -> u64 {
        self.shared.view_writer.published().bytes() as u64
    }

    /// For tests: makes the ingest coordinator wait `delay`, after every
    /// shard answered a flush, before it closes windows and publishes the
    /// routing. Only with the `test-support` feature, so production has no
    /// such wait.
    #[cfg(feature = "test-support")]
    pub fn set_routing_delay_after_flush(&self, delay: std::time::Duration) {
        let delay_ms = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX);
        self.shared
            .routing_delay_after_flush_ms
            .store(delay_ms, Ordering::Relaxed);
    }

    /// Starts the threads that run `ingestion` and `precompute`, compiled
    /// from the installed plan, as its `parallelism` plan says; they
    /// publish what query runs read through `raw_writer` and
    /// `view_writer`. With persisted views, the views stored in their files
    /// are indexed first ([`ViewWriter::open_views`]).
    #[allow(clippy::too_many_arguments)]
    fn start(
        mut ingestion: Ingestion,
        precompute: Precompute,
        collector: CollectorViews,
        declared_signs: DeclaredSigns,
        parallelism: &IngestParallelism,
        options: &IngestOptions,
        raw_writer: RawWriter,
        view_writer: ViewWriter,
    ) -> anyhow::Result<EngineThreads> {
        let precompute = Arc::new(precompute);
        // The tasks the shards build as samples arrive. A dry run checks
        // each: the plan is refused if one would not get exactly its
        // window's samples.
        let as_samples_arrive: Vec<bool> = parallelism
            .tasks
            .iter()
            .map(|task| task.built == BuildTiming::AsSamplesArrive)
            .collect();
        // A task built as samples arrive has one copy per shard: each shard
        // folds the samples routed to it.
        if let Some((index, task)) = parallelism.tasks.iter().enumerate().find(|(_, task)| {
            task.built == BuildTiming::AsSamplesArrive
                && task.data_parallelism
                    != (DataParallelism::BySeries {
                        copies: parallelism.shards,
                    })
        }) {
            anyhow::bail!(
                "the parallelism plan builds task {index} (views {:?}) as samples arrive with {:?}, not one per shard ({} shards)",
                task.views,
                task.data_parallelism,
                parallelism.shards
            );
        }
        let push_groups: Vec<Option<PushGroup>> = crate::push::probe(
            &precompute,
            &as_samples_arrive,
            &ingestion.group_windows(),
            &ingestion.group_metrics(),
        );
        if let Some(task) =
            (0..push_groups.len()).find(|&t| as_samples_arrive[t] && push_groups[t].is_none())
        {
            anyhow::bail!(
                "the parallelism plan builds refresh group {task} (views {:?}) as samples arrive, \
                 but its dry run at install does not read exactly its window's samples",
                parallelism.tasks[task].views
            );
        }
        let any_as_samples_arrive = as_samples_arrive.contains(&true);
        ingestion.set_push_groups(push_groups.iter().map(Option::is_some).collect());
        let (views, persistence) =
            view_writer.open_views(&precompute.views(), options.ingestion.stream_start_ms)?;
        if persistence
            .as_ref()
            .is_some_and(asap_storage_engine::ViewPersistence::restarted)
        {
            ingestion.restarted();
        }
        let shard_count = (parallelism.shards as usize).max(1);
        let raw_shards: Vec<Arc<RawData>> = (0..shard_count)
            .map(|_| Arc::new(ingestion.raw_data()))
            .collect();
        let groups: Vec<(i64, Vec<String>)> = precompute
            .groups()
            .into_iter()
            .map(|(width_ms, views)| (width_ms, views.iter().map(ToString::to_string).collect()))
            .collect();
        let mut metrics = Metrics::new(&groups);
        if any_as_samples_arrive {
            metrics.push = Some(PushMetrics::new(groups.len(), shard_count));
        }
        let metrics = Arc::new(metrics);
        let pushed: Arc<Vec<bool>> = Arc::new(push_groups.iter().map(Option::is_some).collect());
        // The committer's inbox; the shards' partials reach it through a
        // forwarder.
        let (events, inbox) = channel::<PoolEvent>();
        let (partials, partial_inbox) = channel::<Partial>();
        {
            let events = events.clone();
            std::thread::Builder::new()
                .name("precompute-partials".into())
                .spawn(move || {
                    for partial in partial_inbox {
                        if events.send(PoolEvent::Partial(partial)).is_err() {
                            break;
                        }
                    }
                })?;
        }
        let running = Arc::new(AtomicBool::new(true));
        raw_writer.publish(Arc::new(raw_shards.clone()), None);
        let shared = Arc::new(Shared {
            queued_samples: AtomicU64::new(0),
            shard_queued: (0..shard_count).map(|_| AtomicU64::new(0)).collect(),
            routing: RwLock::new(Arc::new(ingestion.routing())),
            admission: RwLock::new(()),
            precompute_backlog: AtomicU64::new(0),
            persist_backlog: Arc::default(),
            running: running.clone(),
            stopping: AtomicBool::new(false),
            stats: Mutex::new(IngestionStats::default()),
            raw_writer,
            view_writer,
            precompute_gate: Mutex::new(()),
            metrics,
            clock: options.clock.clone(),
            raw_compress_queued: AtomicUsize::new(0),
            #[cfg(feature = "test-support")]
            routing_delay_after_flush_ms: AtomicU64::new(0),
            #[cfg(test)]
            guard_drop_delay_ms: Arc::default(),
        });
        let (commands, command_receiver) = channel();
        let (jobs, job_receiver) = sync_channel(options.max_precompute_backlog.max(1));

        // Raw panes kept only for windows computed again are compressed on
        // one thread of their own, off the ingest shards: each shard sends
        // the panes to compress and installs what comes back.
        let (to_compress, compress_inbox) = channel::<(usize, Vec<PanesToCompress>)>();
        let mut compressed_outboxes = Vec::new();
        let mut shards = Vec::new();
        for (index, raw_data) in raw_shards.iter().enumerate() {
            let (shard, messages) = channel();
            let (compressed_outbox, compressed) = channel::<CompressedPanes>();
            compressed_outboxes.push(compressed_outbox);
            let to_compress = to_compress.clone();
            let (coordinator, raw_data) = (commands.clone(), raw_data.clone());
            let shard_shared = shared.clone();
            let guard = RunningGuard::new(&shared);
            let delay = std::time::Duration::from_millis(if index == 0 {
                0
            } else {
                options.shard_delay_ms
            });
            let push_init = any_as_samples_arrive.then(|| {
                (
                    precompute.clone(),
                    push_groups.clone(),
                    ingestion.pane_width_ms(),
                    options.precompute_memory_budget_bytes,
                    partials.clone(),
                    options.push_batching,
                )
            });
            std::thread::Builder::new()
                .name(format!("ingest-{index}"))
                .spawn(move || {
                    let _guard = guard;
                    let push =
                        push_init.map(|(precompute, groups, pane, budget, partials, batching)| {
                            PushShard::new(
                                index, precompute, groups, pane, budget, partials, batching,
                            )
                        });
                    serve_shard(
                        index,
                        raw_data,
                        messages,
                        coordinator,
                        &shard_shared,
                        delay,
                        push,
                        (to_compress, compressed),
                    );
                })?;
            shards.push(shard);
        }
        drop(to_compress);
        // Ends when every shard has.
        let compress_shared = shared.clone();
        std::thread::Builder::new()
            .name("raw-compress".into())
            .spawn(move || {
                for (shard, panes) in compress_inbox {
                    for panes in panes {
                        let samples = panes.samples();
                        let _ = compressed_outboxes[shard].send(panes.encode());
                        compress_shared
                            .raw_compress_queued
                            .fetch_sub(samples, Ordering::Relaxed);
                    }
                }
            })?;
        let ingest_guard = RunningGuard::new(&shared);
        let ingest_shared = shared.clone();
        let coordinator_shards = shards.clone();
        let collector = Arc::new(collector);
        let coordinator_collector = collector.clone();
        let windows_per_seal = options.max_precompute_backlog.max(1);
        std::thread::Builder::new()
            .name("ingest".into())
            .spawn(move || {
                let _guard = ingest_guard;
                serve_ingest(
                    ingestion,
                    raw_shards,
                    coordinator_shards,
                    command_receiver,
                    jobs,
                    windows_per_seal,
                    &ingest_shared,
                    &pushed,
                    &coordinator_collector,
                );
            })?;
        let views = Arc::new(views);
        shared.view_writer.publish(views.clone());
        let persist = match persistence {
            Some(persistence) => Some(persistence.start(
                shared.persist_backlog.clone(),
                shared.metrics.clone(),
                running.clone(),
            )?),
            None => None,
        };
        let precompute_exited = spawn_precompute(
            precompute,
            views,
            persist,
            job_receiver,
            (events, inbox),
            PoolOptions {
                threads: (parallelism.close_time_workers as usize).max(1),
                slow_refreshes: options.slow_refreshes.clone(),
                check_task_inputs: options.check_task_inputs,
                push_parts: shard_count as u32,
                panic_in_combine_of_window_end_ms: options.panic_in_combine_of_window_end_ms,
                collector: collector.clone(),
            },
            RunningGuard::new(&shared),
            &shared,
        )?;
        let handle = Self {
            commands,
            shards,
            shared,
            max_queued_samples: options.max_queued_samples,
            max_precompute_backlog: options.max_precompute_backlog as u64,
            collector,
            declared_signs: Arc::new(declared_signs),
        };
        Ok(EngineThreads {
            handle,
            precompute_exited: Mutex::new(Some(precompute_exited)),
        })
    }

    /// Reads the view states of a request's collector view `metrics`
    /// ([`view_states_of`]), then checks, decodes and stages them
    /// (`crate::collector`) once the ingest coordinator has run the
    /// commands queued before, and returns once the windows they close are
    /// committed (and written, with persisted views). `ViewIdentity` when a
    /// metric does not parse, before anything else; `Busy` while the
    /// precompute backlog is full; `Stopped` when the engine has exited;
    /// `ShuttingDown` once [`EngineThreads::stop`] was called.
    pub async fn ingest_collector_states(
        &self,
        metrics: Vec<CollectorViewMetric<&'static Series>>,
    ) -> Result<CollectorStateIngestReport, IngestError> {
        let batch = view_states_of(metrics)?;
        self.check_takes_writes()?;
        if self.precompute_backlog() >= self.max_precompute_backlog {
            return Err(IngestError::Busy);
        }
        let now_ms = self.shared.clock.now_ms();
        let CheckedStates {
            arrived,
            incomplete_windows,
            mut report,
        } = self.collector.check(batch, now_ms, &self.shared.metrics);
        if arrived.is_empty() && incomplete_windows.is_empty() {
            return Ok(report);
        }
        let (reply, done) = oneshot::channel();
        let (committed, windows_committed) = oneshot::channel();
        self.commands
            .send(Command::CollectorStates(CollectorRequest {
                arrived,
                incomplete_windows,
                reply,
                committed,
            }))
            .map_err(|_| self.stopped_error())?;
        report += done.await.map_err(|_| self.stopped_error())?;
        windows_committed.await.map_err(|_| self.stopped_error())?;
        Ok(report)
    }

    /// Queues `samples` for ingestion, but for those breaking their
    /// metric's declared sign ([`crate::SignViolations`]): `Ok` once the
    /// queues have the others, with the refused ones, if any. `Busy` when
    /// a queue would hold more than `max_queued_samples` (back-pressure:
    /// nothing is queued, so a retry duplicates nothing); `Stopped` when
    /// the engine has exited; `ShuttingDown` once [`EngineThreads::stop`] was
    /// called.
    pub fn try_ingest(
        &self,
        mut samples: Vec<RawSample>,
    ) -> Result<Option<SignViolations>, IngestError> {
        let check = self.declared_signs.check(&mut samples);
        if !samples.is_empty() {
            self.queue(samples)?;
        }
        self.count_sign_check(&check);
        Ok(check.refused)
    }

    /// Counts a batch's sign check once the queues have its kept samples
    /// (so a request retried after `Busy` counts once), and logs the first
    /// sample ever kept though it breaks its metric's default sign.
    fn count_sign_check(&self, check: &SignCheck) {
        let metrics = &self.shared.metrics;
        if let Some(refused) = &check.refused {
            metrics
                .samples_rejected_sign
                .fetch_add(refused.sample_count, Ordering::Relaxed);
        }
        if let Some(counted) = &check.counted {
            metrics
                .samples_sign_unverified
                .fetch_add(counted.sample_count, Ordering::Relaxed);
            if self.declared_signs.first_counted(check) {
                tracing::warn!(
                    "ingested a sample of the other sign than the Planner's default for its \
                     metric, so accuracy guarantees over it may not hold: {}; such samples are \
                     counted in asap_samples_total{{outcome=\"sign_unverified\"}}",
                    counted.first
                );
            }
        }
    }

    /// Queues `samples`, each series' samples to its shard; see
    /// [`Self::try_ingest`] for the errors.
    fn queue(&self, samples: Vec<RawSample>) -> Result<(), IngestError> {
        self.check_takes_writes()?;
        // Each series' samples go to one shard, in order.
        let mut by_shard: Vec<Vec<RawSample>> = Vec::new();
        if self.shards.len() == 1 {
            by_shard.push(samples);
        } else {
            // Room for a fair share and a quarter more, so a request rarely
            // grows a shard's vector.
            let room = samples.len() / self.shards.len() * 5 / 4 + 1;
            by_shard.resize_with(self.shards.len(), || Vec::with_capacity(room));
            for sample in samples {
                by_shard[sample.labels.id as usize % self.shards.len()].push(sample);
            }
        }
        let counts: Vec<u64> = by_shard.iter().map(|s| s.len() as u64).collect();
        // A request reaches its shards whole between two flushes, never
        // split by one: a flush covers all of it or none.
        let _sending = self
            .shared
            .admission
            .read()
            .unwrap_or_else(|e| e.into_inner());
        // Checked again under the lock `stop` sets it under: a request is
        // either queued before the stop or refused.
        self.check_takes_writes()?;
        admit_shards(&self.shared.shard_queued, &counts, self.max_queued_samples)?;
        let shared = &self.shared;
        for (shard, samples) in by_shard.into_iter().enumerate() {
            let count = samples.len() as u64;
            if count == 0 {
                continue;
            }
            shared.queued_samples.fetch_add(count, Ordering::SeqCst);
            if self.shards[shard]
                .send(ShardMessage::Samples(samples))
                .is_err()
            {
                // This shard and the ones not sent to yet were admitted
                // but get nothing.
                shared.queued_samples.fetch_sub(count, Ordering::SeqCst);
                for (queued, &later) in shared.shard_queued[shard..].iter().zip(&counts[shard..]) {
                    queued.fetch_sub(later, Ordering::SeqCst);
                }
                return Err(self.stopped_error());
            }
        }
        Ok(())
    }

    /// Whether the ingest and precompute threads are still running.
    pub fn is_running(&self) -> bool {
        self.shared.running.load(Ordering::SeqCst)
    }

    /// Whether samples, collector states and barriers are taken:
    /// `ShuttingDown` once [`EngineThreads::stop`] was called (its threads then
    /// exit too), else `Stopped` once a thread has exited.
    fn check_takes_writes(&self) -> Result<(), IngestError> {
        if self.shared.stopping.load(Ordering::SeqCst) {
            return Err(IngestError::ShuttingDown);
        }
        if !self.is_running() {
            return Err(IngestError::Stopped);
        }
        Ok(())
    }

    /// Why a request the engine's threads did not answer failed:
    /// `ShuttingDown` after [`EngineThreads::stop`], else `Stopped`.
    fn stopped_error(&self) -> IngestError {
        if self.shared.stopping.load(Ordering::SeqCst) {
            IngestError::ShuttingDown
        } else {
            IngestError::Stopped
        }
    }

    /// Samples queued and not yet ingested.
    pub fn queued_samples(&self) -> u64 {
        self.shared.queued_samples.load(Ordering::SeqCst)
    }

    /// Refresh windows closed and not yet refreshed.
    pub fn precompute_backlog(&self) -> u64 {
        self.shared.precompute_backlog.load(Ordering::SeqCst)
    }

    /// The ingestion counters.
    pub fn stats(&self) -> IngestionStats {
        *self.shared.stats.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Queues an event-time barrier behind every write already acknowledged
    /// and waits until it has run and every window it closed is refreshed:
    /// every window ending at or before `barrier_ms` (capped at the wall
    /// clock) is then answered from. Returns the barrier in force; see
    /// `Ingestion::advance_watermark_at`.
    pub async fn advance_watermark(&self, barrier_ms: i64) -> Result<i64, IngestError> {
        self.check_takes_writes()?;
        let (reply, done) = oneshot::channel();
        self.commands
            .send(Command::AdvanceWatermark { barrier_ms, reply })
            .map_err(|_| self.stopped_error())?;
        done.await.map_err(|_| self.stopped_error())
    }

    /// Stops the threads; only their owner calls it
    /// ([`EngineThreads::stop`]).
    fn stop(&self) {
        {
            // Under the lock `queue` sends under, so no request is
            // admitted after this.
            let _admission = self
                .shared
                .admission
                .write()
                .unwrap_or_else(|e| e.into_inner());
            self.shared.stopping.store(true, Ordering::SeqCst);
        }
        let _ = self.commands.send(Command::Stop);
    }

    /// For tests: marks the engine's threads exited, as a panic would,
    /// without a stop.
    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    pub fn mark_exited(&self) {
        self.shared.running.store(false, Ordering::SeqCst);
    }

    /// For tests: no refresh finishes while the guard is held.
    #[doc(hidden)]
    pub fn hold_precompute(&self) -> MutexGuard<'_, ()> {
        self.shared
            .precompute_gate
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    /// The engine's measurements.
    pub fn metrics(&self) -> &Arc<Metrics> {
        &self.shared.metrics
    }

    /// Refreshed windows queued for the persist threads and their bytes.
    pub fn persist_backlog(&self) -> &PersistBacklog {
        &self.shared.persist_backlog
    }
}

/// Admits `counts[i]` samples to shard `i`'s queue `queued[i]` for every
/// shard, or none: `Busy` if any shard's queue would pass `max_queued`
/// ([`admit`]), and then no queue changes, so a request is taken whole or
/// not at all.
fn admit_shards(queued: &[AtomicU64], counts: &[u64], max_queued: u64) -> Result<(), IngestError> {
    let mut admitted: Vec<usize> = Vec::new();
    for (shard, &count) in counts.iter().enumerate() {
        if count == 0 {
            continue;
        }
        let queue = &queued[shard];
        let mut current = queue.load(Ordering::SeqCst);
        let result = loop {
            let total = match admit(current, count, max_queued) {
                Ok(total) => total,
                Err(error) => break Err(error),
            };
            match queue.compare_exchange(current, total, Ordering::SeqCst, Ordering::SeqCst) {
                Ok(_) => break Ok(()),
                Err(now) => current = now,
            }
        };
        if let Err(error) = result {
            for shard in admitted {
                queued[shard].fetch_sub(counts[shard], Ordering::SeqCst);
            }
            return Err(error);
        }
        admitted.push(shard);
    }
    Ok(())
}

/// The queue length after admitting `count` samples to a queue of
/// `queued`: admitted while the total stays within `max_queued`, and always
/// into an empty queue, so a bound smaller than one request cannot refuse
/// that request forever.
fn admit(queued: u64, count: u64, max_queued: u64) -> Result<u64, IngestError> {
    let total = queued.checked_add(count).ok_or(IngestError::Busy)?;
    if queued == 0 || total <= max_queued {
        Ok(total)
    } else {
        Err(IngestError::Busy)
    }
}

/// What crosses threads: the compiled refresh runs, the store snapshots
/// runs read, and what the threads share.
#[allow(dead_code)]
fn assert_send_sync<T: Send + Sync>() {}
#[allow(dead_code)]
fn assert_send<T: Send>() {}
const _: fn() = || {
    assert_send_sync::<Shared>();
    assert_send_sync::<RawData>();
    assert_send_sync::<ViewStore>();
    assert_send_sync::<Precompute>();
    assert_send::<Ingestion>();
};

/// Sends every shard a flush, with no request half sent: each request
/// already admitted is wholly before it in its shards' queues. Returns
/// when it was sent: every request admitted later holds samples stamped
/// later than its wall-clock time (a sender stamps before it sends).
fn flush(shards: &[Sender<ShardMessage>], shared: &Shared) -> ClockReading {
    let _admission = shared.admission.write().unwrap_or_else(|e| e.into_inner());
    let sent = shared.clock.read();
    for shard in shards {
        let _ = shard.send(ShardMessage::Flush);
    }
    sent
}

/// An ingest shard: routes and appends the samples of its series to its
/// own raw data, seals and evicts it when told, and reports its state to
/// the coordinator after each message.
#[allow(clippy::too_many_arguments)]
fn serve_shard(
    index: usize,
    mut raw_data: Arc<RawData>,
    messages: Receiver<ShardMessage>,
    coordinator: Sender<Command>,
    shared: &Shared,
    delay: std::time::Duration,
    mut push: Option<PushShard>,
    (to_compress, compressed): (
        Sender<(usize, Vec<PanesToCompress>)>,
        Receiver<CompressedPanes>,
    ),
) {
    let mut newest_ms: Option<i64> = None;
    // A message taken while draining a batch, to run next.
    let mut next: Option<ShardMessage> = None;
    // Between answering a flush and getting the routing of that pass (the
    // `Maintain` after it), samples are held, not routed: the pass may
    // close their windows, and a routing from before it would take them
    // for open windows the closed ones no longer read.
    let mut awaiting_routing = false;
    let mut held: Vec<RawSample> = Vec::new();
    let mut sample_times = SampleTimes::default();
    loop {
        let message = match next.take() {
            Some(message) => message,
            None => match messages.recv() {
                Ok(message) => message,
                Err(_) => break,
            },
        };
        let mut samples = match message {
            ShardMessage::Samples(samples) if awaiting_routing => {
                held.extend(samples);
                continue;
            }
            ShardMessage::Samples(samples) => samples,
            // Eviction changes no sample time: no report (each would start
            // another coordinator pass). The samples held since the last
            // flush are routed now.
            ShardMessage::Maintain {
                routing,
                watermark_ms,
            } => {
                if let Some(watermark_ms) = watermark_ms {
                    sample_times.forget_through(watermark_ms);
                }
                let raw = Arc::make_mut(&mut raw_data);
                for panes in compressed.try_iter() {
                    raw.install_compressed(panes);
                }
                // Sent to the `raw-compress` thread while its queue has
                // room; past it, encoded here (backpressure).
                let mut queued = Vec::new();
                for panes in routing.maintain(raw, watermark_ms) {
                    let samples = panes.samples();
                    let before = shared
                        .raw_compress_queued
                        .fetch_add(samples, Ordering::Relaxed);
                    if before + samples <= RAW_COMPRESS_QUEUE_SAMPLES {
                        queued.push(panes);
                    } else {
                        shared
                            .raw_compress_queued
                            .fetch_sub(samples, Ordering::Relaxed);
                        raw.install_compressed(panes.encode());
                    }
                }
                if !queued.is_empty() {
                    let _ = to_compress.send((index, queued));
                }
                awaiting_routing = false;
                if held.is_empty() {
                    continue;
                }
                std::mem::take(&mut held)
            }
            ShardMessage::Stop => break,
            ShardMessage::Flush => {
                // The raw data travels only with a flush, which a window
                // closing reads; the coordinator lets it go after its pass,
                // so appending rarely copies the pane lists it shares.
                if coordinator
                    .send(Command::Flushed(index, raw_data.clone()))
                    .is_err()
                {
                    break;
                }
                awaiting_routing = true;
                continue;
            }
            ShardMessage::Seal { windows, through } => {
                if let Some(push) = &mut push {
                    push.seal(&windows, &through, &shared.metrics);
                }
                continue;
            }
        };
        // Every batch already queued, appended and reported at once: one
        // report (and so at most one coordinator pass) per drained queue,
        // not per request.
        let mut count = 0;
        let mut accepted_any = false;
        let mut first_seen = Vec::new();
        let mut late = Vec::new();
        loop {
            if !delay.is_zero() {
                std::thread::sleep(delay);
            }
            let timer = Timer::start();
            count += samples.len() as u64;
            let routing = shared
                .routing
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            let mut routed = routing.route(samples, shared.clock.now_ms());
            let (accepted, duplicates) = sample_times.keep_new(routed.accepted, &raw_data);
            // A late sample its series had at that time before this request
            // is the same sample: its window has it already. One repeated
            // within this request is merged once.
            if !duplicates.is_empty() && !routed.late.is_empty() {
                let duplicates: HashSet<(u32, i64)> = duplicates.iter().copied().collect();
                let kept: HashSet<(u32, i64)> = accepted
                    .iter()
                    .map(|sample| (sample.labels.id, sample.timestamp_ms))
                    .collect();
                let mut late_kept = HashSet::new();
                routed.late.retain(|(window, sample)| {
                    let key = (sample.labels.id, sample.timestamp_ms);
                    let held_before = duplicates.contains(&key) && !kept.contains(&key);
                    !held_before && late_kept.insert((*window, key))
                });
            }
            Arc::make_mut(&mut raw_data).append(&accepted);
            accepted_any |= !accepted.is_empty();
            newest_ms = newest_ms.max(routed.newest_ms);
            let mut push_dropped = 0;
            if let Some(push) = &mut push {
                push.push(&accepted, &shared.metrics);
                for (window, sample) in push.take_late() {
                    if routing.keeps(window) {
                        late.push((window, sample));
                    } else {
                        push_dropped += 1;
                    }
                }
            }
            {
                let mut stats = shared.stats.lock().unwrap_or_else(|e| e.into_inner());
                stats.samples_dropped_late += push_dropped;
                stats.samples_accepted += routed.stats.samples_accepted - duplicates.len() as u64;
                stats.samples_duplicate += duplicates.len() as u64;
                stats.samples_dropped_late += routed.stats.samples_dropped_late;
                stats.samples_dropped_future += routed.stats.samples_dropped_future;
                stats.samples_unrouted += routed.stats.samples_unrouted;
            }
            shared.metrics.append.record(timer);
            first_seen.extend(routed.first_seen);
            late.extend(routed.late);
            match messages.try_recv() {
                Ok(ShardMessage::Samples(more)) => samples = more,
                Ok(other) => {
                    next = Some(other);
                    break;
                }
                Err(_) => break,
            }
        }
        let report = ShardReport {
            shard: index,
            newest_ms,
            first_seen,
            samples: count,
            accepted_any,
            late,
        };
        // The coordinator counts the samples out of the queues when it
        // applies the report, so samples stay counted while it cannot keep
        // up (waiting for the precompute workers): the queues fill and
        // Remote Write gets 503, and reports waiting for it stay bounded.
        if coordinator.send(Command::Report(report)).is_err() {
            break;
        }
    }
}

/// The ingest coordinator: keeps the watermark over the shards, closes the
/// windows it passes and queues their refreshes over every shard's raw data
/// as it was then, publishes the raw data and the routing, and has the
/// shards seal and evict as the watermark moves. The watermark follows the
/// newest sample of any shard, capped at the wall clock; it moves only
/// behind a flush, which every pass that took a report or a barrier
/// sends: every shard runs the samples queued to it, so a window closes
/// over every sample admitted before. The clock cap is the time that flush
/// was sent (a request admitted later holds samples stamped later), never
/// a report's time. Barriers that come during a flush take the next pass.
/// Shards with nothing queued answer the flush at once, so idle shards
/// never hold the watermark; the coordinator also wakes every tick, and
/// flushes when the idle watermark would close a window
/// ([`Ingestion::idle_closes_at`]).
#[allow(clippy::too_many_arguments)]
fn serve_ingest(
    mut ingestion: Ingestion,
    mut raw_shards: Vec<Arc<RawData>>,
    shards: Vec<Sender<ShardMessage>>,
    commands: Receiver<Command>,
    jobs: SyncSender<PrecomputeJob>,
    windows_per_seal: usize,
    shared: &Shared,
    pushed: &[bool],
    collector: &CollectorViews,
) {
    const TICK: std::time::Duration = std::time::Duration::from_millis(100);
    let mut newest: Vec<Option<i64>> = vec![None; shards.len()];
    let mut sealed_through: Option<i64> = None;
    // Late samples taken in this pass, by window: queued as one merge per
    // window at its end.
    let mut late: BTreeMap<ClosedWindow, Vec<RawSample>> = BTreeMap::new();
    // Takes in a report; whether it ran a sample ingestion kept.
    let apply = |report: ShardReport,
                 ingestion: &mut Ingestion,
                 newest: &mut Vec<Option<i64>>,
                 late: &mut BTreeMap<ClosedWindow, Vec<RawSample>>| {
        for (window, sample) in report.late {
            late.entry(window).or_default().push(sample);
        }
        ingestion.observe(&report.first_seen);
        shared.shard_queued[report.shard].fetch_sub(report.samples, Ordering::SeqCst);
        shared
            .queued_samples
            .fetch_sub(report.samples, Ordering::SeqCst);
        newest[report.shard] = report.newest_ms;
        report.accepted_any
    };
    // Barriers that came while a flush was waited for: written after it,
    // so they take the next pass, behind its own flush.
    let mut deferred: VecDeque<(i64, oneshot::Sender<i64>)> = VecDeque::new();
    // Reports a shard sent after answering a flush, of samples admitted
    // after it: held for the next pass, so they move neither this pass's
    // watermark nor its raw data. Without this, a shard that ran ahead
    // would move the watermark past samples other shards have yet to
    // append, and windows would close without them.
    let mut held: Vec<ShardReport> = Vec::new();
    let queries_read_raw_data = ingestion.queries_read_raw_data();
    // Collector states staged until their window closes, at the end of
    // the pass that took them.
    let mut staging = Staging::default();
    // Collector requests taken this pass: their states, and where to
    // answer what staging did and when their windows are committed.
    let mut collector_requests: Vec<CollectorRequest> = Vec::new();
    // Published in place of the raw data when no query reads it.
    let no_raw_data: RawShards = Arc::new(
        (0..shards.len())
            .map(|_| Arc::new(ingestion.raw_data()))
            .collect(),
    );
    'serve: loop {
        let mut barriers: Vec<_> = deferred.drain(..).collect();
        // Whether anything this pass may move the watermark: a newer
        // sample, the wall clock a report carries (the watermark is capped
        // at it), a metric's first sample, or a barrier.
        let mut moved = !barriers.is_empty() || !held.is_empty();
        // Whether a report taken this pass ran a sample.
        let mut arrived = false;
        for report in held.drain(..) {
            arrived |= apply(report, &mut ingestion, &mut newest, &mut late);
        }
        if !moved {
            match commands.recv_timeout(TICK) {
                Ok(Command::Report(report)) => {
                    arrived |= apply(report, &mut ingestion, &mut newest, &mut late);
                    moved = true;
                }
                Ok(Command::Flushed(..)) => {}
                Ok(Command::AdvanceWatermark { barrier_ms, reply }) => {
                    barriers.push((barrier_ms, reply));
                    moved = true;
                }
                Ok(Command::CollectorStates(request)) => {
                    collector_requests.push(request);
                    moved = true;
                }
                Ok(Command::Stop) => break,
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
            }
        }
        // Drain what was already sent, so one pass takes it all. A barrier
        // taken here is behind every write acknowledged before it, as the
        // flush below is sent after it.
        while let Ok(command) = commands.try_recv() {
            match command {
                Command::Report(report) => {
                    arrived |= apply(report, &mut ingestion, &mut newest, &mut late);
                    moved = true;
                }
                Command::Flushed(..) => {}
                Command::AdvanceWatermark { barrier_ms, reply } => {
                    barriers.push((barrier_ms, reply));
                    moved = true;
                }
                Command::CollectorStates(request) => {
                    collector_requests.push(request);
                    moved = true;
                }
                Command::Stop => break 'serve,
            }
        }
        // An idle stream: when the idle watermark would close a window, the
        // shards are flushed first and it is taken at that flush, so
        // samples still queued count before it.
        moved = moved || ingestion.idle_closes_at(shared.clock.monotonic_ms());
        // Before the watermark moves, every shard runs the samples queued to
        // it, so the windows it closes hold every sample admitted so far
        // and the raw data they read is every shard's as of then.
        let mut flushed_at = None;
        if moved {
            let flush_sent = flush(&shards, shared);
            let mut flushed = vec![false; shards.len()];
            while !flushed.iter().all(|&f| f) {
                match commands.recv_timeout(TICK) {
                    Ok(Command::Report(report))
                        if flushed[report.shard]
                            || held.iter().any(|r| r.shard == report.shard) =>
                    {
                        held.push(report)
                    }
                    Ok(Command::Report(report)) => {
                        arrived |= apply(report, &mut ingestion, &mut newest, &mut late)
                    }
                    Ok(Command::Flushed(shard, raw_data)) => {
                        flushed[shard] = true;
                        raw_shards[shard] = raw_data;
                    }
                    Ok(Command::AdvanceWatermark { barrier_ms, reply }) => {
                        deferred.push_back((barrier_ms, reply))
                    }
                    // This pass closes their windows: it is moving.
                    Ok(Command::CollectorStates(request)) => collector_requests.push(request),
                    Ok(Command::Stop) => break 'serve,
                    // A shard that died never answers: stop, failing the
                    // barriers waiting.
                    Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                        if !shared.running.load(Ordering::SeqCst) {
                            break 'serve;
                        }
                    }
                    Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break 'serve,
                }
            }
            #[cfg(feature = "test-support")]
            {
                let delay_ms = shared.routing_delay_after_flush_ms.load(Ordering::Relaxed);
                if delay_ms > 0 {
                    std::thread::sleep(std::time::Duration::from_millis(delay_ms));
                }
            }
            ingestion.advance_clock(flush_sent.wall_ms);
            if arrived {
                ingestion.sample_arrived(flush_sent);
            }
            flushed_at = Some(flush_sent);
        }
        let newest_ms = newest.iter().flatten().copied().max();
        ingestion.advance_newest_sample(newest_ms);
        if let Some(flushed) = flushed_at {
            ingestion.advance_idle(flushed.monotonic_ms);
        }
        // The collector states this pass took: their windows close below.
        let StagedRequests {
            late: collector_late,
            incomplete: mut collector_incomplete,
            repairs: collector_repairs,
            committed: collector_committed,
        } = stage_requests(
            collector_requests.drain(..),
            &mut staging,
            &mut ingestion,
            &shared.clock,
            &shared.metrics,
        );
        staging.drop_held_past_retention(&ingestion, &shared.metrics);
        // The barriers first, so a window one of them closes is not
        // counted as closed by wall-clock time.
        let mut closed = Vec::new();
        let mut answered = Vec::new();
        for (barrier_ms, reply) in barriers {
            let (barrier_ms, more) =
                ingestion.advance_watermark_at(barrier_ms, shared.clock.now_ms());
            closed.extend(more);
            answered.push((barrier_ms, reply));
        }
        closed.extend(ingestion.close());
        let snapshot: RawShards = Arc::new(raw_shards.clone());
        let through = ingestion.refreshed_through();
        // Each closed collector view window's staged states, for the
        // committer to make its rows. A window with none (a feed gap) is
        // stored empty, as an idle window built here is; states coming
        // later merge into it.
        let mut collector_states = HashMap::new();
        let collector_states_metrics = &shared.metrics.collector_states;
        for &window in closed
            .iter()
            .filter(|w| ingestion.is_collector_group(w.group))
        {
            let states = staging.take(window);
            // A record of it is held: it commits without that record.
            if staging.mark_held_at_close(window) {
                collector_incomplete.push(window);
            }
            let view = collector.view_of_group(window.group);
            let outcome = if states.is_empty() {
                outcome::EMPTY
            } else {
                outcome::COMMITTED
            };
            collector_states_metrics.window(view, outcome);
            collector_states.insert(window, states);
        }
        // States of windows skipped as past their view's retention.
        let closed_through = ingestion.refreshed_through();
        for group in (0..pushed.len()).filter(|&g| ingestion.is_collector_group(g)) {
            if let Some(through) = closed_through[group] {
                let expired = staging.drop_through(group, through);
                if expired > 0 {
                    let view = collector.view_of_group(group);
                    collector_states_metrics.outcome(view, outcome::EXPIRED, expired);
                }
            }
        }
        // The marks before the windows commit, so the committer publishes
        // no window without its mark; and before the repairs queued below,
        // so a repair takes back a mark only after every mark queued
        // before it.
        for &window in &collector_incomplete {
            if jobs.send(PrecomputeJob::Incomplete { window }).is_err() {
                break 'serve;
            }
        }
        let queue = RefreshQueue {
            jobs: &jobs,
            shards: &shards,
            windows_per_seal,
            backlog: &shared.precompute_backlog,
            pushed,
        };
        if !queue_refreshes(&queue, &closed, &snapshot, &through, &mut collector_states) {
            break;
        }
        for (window, samples) in std::mem::take(&mut late) {
            // A group computed again reads the raw data whole, which holds
            // the late samples since this pass's flush.
            let raw_data = if ingestion.recomputes(window.group) {
                snapshot.clone()
            } else {
                let mut raw_data = ingestion.late_raw_data();
                raw_data.append(&samples);
                Arc::new(vec![Arc::new(raw_data)])
            };
            let job = PrecomputeJob::Late {
                window,
                raw_data,
                states: Vec::new(),
                samples: samples.len() as u64,
                collector: ingestion.is_collector_group(window.group),
                repairs: 0,
            };
            if jobs.send(job).is_err() {
                break 'serve;
            }
        }
        for (window, states) in collector_late {
            let job = PrecomputeJob::Late {
                window,
                raw_data: Arc::new(vec![Arc::new(ingestion.late_raw_data())]),
                states,
                samples: 0,
                collector: ingestion.is_collector_group(window.group),
                repairs: collector_repairs.get(&window).copied().unwrap_or(0),
            };
            if jobs.send(job).is_err() {
                break 'serve;
            }
        }
        // Each collector request is answered once the windows its states
        // closed, and the merges queued before, are committed.
        for committed in collector_committed {
            let job = PrecomputeJob::Barrier {
                barrier_ms: 0,
                reply: committed,
            };
            if jobs.send(job).is_err() {
                break 'serve;
            }
        }
        let routing = Arc::new(ingestion.routing());
        *shared.routing.write().unwrap_or_else(|e| e.into_inner()) = routing.clone();
        let watermark_ms = ingestion.watermark_ms();
        // After a flush, always: the shards hold their samples until then.
        if flushed_at.is_some() || watermark_ms != sealed_through || !closed.is_empty() {
            sealed_through = watermark_ms;
            for shard in &shards {
                let _ = shard.send(ShardMessage::Maintain {
                    routing: routing.clone(),
                    watermark_ms,
                });
            }
        }
        let metrics = &shared.metrics;
        if let Some(watermark_ms) = watermark_ms {
            metrics.watermark_ms.store(watermark_ms, Ordering::Relaxed);
        }
        if flushed_at.is_some() {
            let sum = |f: fn(&RawData) -> usize| snapshot.iter().map(|r| f(r) as u64).sum::<u64>();
            metrics
                .raw_data_bytes
                .store(sum(RawData::bytes), Ordering::Relaxed);
            metrics
                .raw_data_samples
                .store(sum(RawData::len), Ordering::Relaxed);
            metrics
                .raw_data_panes
                .store(sum(RawData::panes), Ordering::Relaxed);
        }
        if queries_read_raw_data {
            shared.raw_writer.publish(snapshot.clone(), watermark_ms);
        } else {
            // No query reads the raw data, and the next windows to close
            // read it as of their own flush: let the shards' raw data go,
            // so their next appends own it again instead of copying the
            // pane lists this snapshot shares (only the queued refreshes
            // still hold it, until they run).
            shared.raw_writer.publish(no_raw_data.clone(), watermark_ms);
            drop(snapshot);
            for raw_data in raw_shards.iter_mut() {
                *raw_data = no_raw_data[0].clone();
            }
        }
        {
            let mut stats = shared.stats.lock().unwrap_or_else(|e| e.into_inner());
            stats.windows_skipped_first = ingestion.stats.windows_skipped_first;
            stats.windows_skipped_expired = ingestion.stats.windows_skipped_expired;
            stats.windows_closed_by_wall_clock = ingestion.stats.windows_closed_by_wall_clock;
        }
        for (barrier_ms, reply) in answered {
            if jobs
                .send(PrecomputeJob::Barrier { barrier_ms, reply })
                .is_err()
            {
                break 'serve;
            }
        }
    }
    // The shards run the messages queued before this, then exit.
    for shard in &shards {
        let _ = shard.send(ShardMessage::Stop);
    }
    tracing::warn!("ingest stopped");
}

/// Where the ingest coordinator queues closed windows: the precompute
/// jobs and the shards' seals.
struct RefreshQueue<'a> {
    jobs: &'a SyncSender<PrecomputeJob>,
    shards: &'a [Sender<ShardMessage>],
    /// How many closed windows (pushed or not) one `Seal` run covers.
    windows_per_seal: usize,
    /// The windows queued and not yet refreshed.
    backlog: &'a AtomicU64,
    /// Per group, whether the shards build it by push.
    pushed: &'a [bool],
}

/// Queues a refresh of each of `closed` over `raw_data` (a collector view's
/// window with its states, from `collector_states`), waiting while the
/// backlog is full; `false` once the precompute thread has exited. The
/// shards seal the pushed windows in runs of `windows_per_seal`
/// ([`seal_runs`]), each run just before its windows are queued.
fn queue_refreshes(
    queue: &RefreshQueue,
    closed: &[ClosedWindow],
    raw_data: &RawShards,
    through: &[Option<i64>],
    collector_states: &mut HashMap<ClosedWindow, Vec<StagedState>>,
) -> bool {
    for (run, seal) in seal_runs(closed, queue.pushed, through, queue.windows_per_seal) {
        if let Some((windows, through)) = seal {
            for shard in queue.shards {
                let _ = shard.send(ShardMessage::Seal {
                    windows: windows.clone(),
                    through: through.clone(),
                });
            }
        }
        if !queue_jobs(queue, run, raw_data, collector_states) {
            return false;
        }
    }
    true
}

/// A `Seal`'s windows and `through`.
type SealMessage = (Vec<ClosedWindow>, Vec<Option<i64>>);

/// `closed` in runs of at most `windows_per_seal` windows, in order, each with the
/// `Seal` of its pushed windows (`None`: it has none). Only the last `Seal`
/// carries `through`: the shards drop the instances of skipped windows
/// once every closed window is sealed, as with one `Seal` of them all.
fn seal_runs<'a>(
    closed: &'a [ClosedWindow],
    pushed: &[bool],
    through: &[Option<i64>],
    windows_per_seal: usize,
) -> Vec<(&'a [ClosedWindow], Option<SealMessage>)> {
    let mut runs: Vec<(&[ClosedWindow], Option<SealMessage>)> = closed
        .chunks(windows_per_seal.max(1))
        .map(|run| {
            let windows: Vec<ClosedWindow> = run
                .iter()
                .copied()
                .filter(|w| pushed.get(w.group).copied().unwrap_or(false))
                .collect();
            let seal = (!windows.is_empty()).then(|| (windows, vec![None; through.len()]));
            (run, seal)
        })
        .collect();
    if let Some((_, last)) = runs.iter_mut().rev().find_map(|(_, seal)| seal.as_mut()) {
        *last = through.to_vec();
    }
    runs
}

/// Queues the jobs of `closed`, as [`queue_refreshes`] does.
fn queue_jobs(
    queue: &RefreshQueue,
    closed: &[ClosedWindow],
    raw_data: &RawShards,
    collector_states: &mut HashMap<ClosedWindow, Vec<StagedState>>,
) -> bool {
    for &window in closed {
        queue.backlog.fetch_add(1, Ordering::SeqCst);
        let job = if let Some(states) = collector_states.remove(&window) {
            PrecomputeJob::Collector {
                window,
                states,
                closed_at: Instant::now(),
            }
        } else if queue.pushed.get(window.group).copied().unwrap_or(false) {
            PrecomputeJob::Push {
                window,
                closed_at: Instant::now(),
            }
        } else {
            PrecomputeJob::Refresh {
                window,
                raw_data: raw_data.clone(),
                closed_at: Instant::now(),
            }
        };
        if queue.jobs.send(job).is_err() {
            return false;
        }
    }
    true
}

/// How the precompute task pool runs.
#[derive(Clone)]
struct PoolOptions {
    threads: usize,
    slow_refreshes: Vec<SlowRefresh>,
    check_task_inputs: bool,
    /// The partials a pushed window combines: one per ingest shard.
    push_parts: u32,
    panic_in_combine_of_window_end_ms: Option<i64>,
    /// What makes a collector view window's rows from its staged states.
    collector: Arc<CollectorViews>,
}

/// What the precompute committer waits for.
enum PoolEvent {
    /// The next job, in the order the windows closed.
    Job(PrecomputeJob),
    /// A worker computed window `seq`, or its part `part` of a window split
    /// by series.
    Computed {
        seq: u64,
        part: u32,
        result: Result<Computed, String>,
        times: TaskTimes,
    },
    /// A shard's partial of a pushed window.
    Partial(Partial),
    /// No job will come any more.
    Closed,
}

/// When a window's computation started and ended.
#[derive(Debug, Clone, Copy)]
struct TaskTimes {
    started: Instant,
    computed: Instant,
}

/// A window for a worker to compute.
struct WindowRun {
    seq: u64,
    window: ClosedWindow,
    raw_data: RawShards,
    /// The views as committed when the run was started: every window of
    /// the groups it reads that closed before it.
    views: Arc<ViewStore>,
    /// The series the run reads, when the window is split by series.
    partition: Option<SeriesPartition>,
}

/// Starts the precompute task pool: the committer (`precompute`, today's
/// precompute thread), which takes the closed windows in order, starts
/// them, and stores and publishes their rows in window order, so the view
/// store keeps one writer; and, with more than one thread, the workers
/// `precompute-N` that compute the windows, and `precompute-queue`, which
/// takes jobs from the bounded backlog for the committer as room frees.
#[allow(clippy::too_many_arguments)]
fn spawn_precompute(
    precompute: Arc<Precompute>,
    views: Arc<ViewStore>,
    persist: Option<PersistPool>,
    jobs: Receiver<PrecomputeJob>,
    (events, inbox): (Sender<PoolEvent>, Receiver<PoolEvent>),
    options: PoolOptions,
    guard: RunningGuard,
    shared: &Arc<Shared>,
) -> std::io::Result<Receiver<()>> {
    shared
        .metrics
        .precompute_threads
        .store(options.threads as u64, Ordering::Relaxed);
    for (group, &copies) in precompute.tasks().copies.iter().enumerate() {
        shared.metrics.precompute_windows[group]
            .parts
            .store(u64::from(copies), Ordering::Relaxed);
    }
    // Windows taken from the backlog and not yet committed: one at a time
    // when the committer computes them itself; with workers, two per
    // worker, so a slow window does not leave the others idle while the
    // windows after it wait to be committed.
    let slots = Arc::new(Slots::new(if options.threads == 1 {
        1
    } else {
        2 * options.threads
    }));
    let workers = if options.threads == 1 {
        None
    } else {
        let (runs, run_receiver) = channel::<WindowRun>();
        let run_receiver = Arc::new(Mutex::new(run_receiver));
        for index in 0..options.threads {
            let (precompute, shared, runs, events) = (
                precompute.clone(),
                shared.clone(),
                run_receiver.clone(),
                events.clone(),
            );
            let checks = options.clone();
            std::thread::Builder::new()
                .name(format!("precompute-{index}"))
                .spawn(move || loop {
                    let run = match runs.lock().unwrap_or_else(|e| e.into_inner()).recv() {
                        Ok(run) => run,
                        Err(_) => break,
                    };
                    let (result, times) = compute_window(
                        &precompute,
                        run.window,
                        run.raw_data,
                        run.views,
                        run.partition,
                        &checks,
                        &shared,
                    );
                    let event = PoolEvent::Computed {
                        seq: run.seq,
                        part: run.partition.map_or(0, |p| p.index),
                        result,
                        times,
                    };
                    if events.send(event).is_err() {
                        break;
                    }
                })?;
        }
        Some(runs)
    };
    {
        let slots = slots.clone();
        std::thread::Builder::new()
            .name("precompute-queue".into())
            .spawn(move || {
                for job in jobs {
                    if matches!(
                        job,
                        PrecomputeJob::Refresh { .. }
                            | PrecomputeJob::Push { .. }
                            | PrecomputeJob::Collector { .. }
                    ) && !slots.acquire()
                    {
                        break;
                    }
                    if events.send(PoolEvent::Job(job)).is_err() {
                        break;
                    }
                }
                let _ = events.send(PoolEvent::Closed);
            })?;
    }
    let shared = shared.clone();
    let (exiting, exited) = channel::<()>();
    std::thread::Builder::new()
        .name("precompute".into())
        .spawn(move || {
            let mut guard = guard;
            let _closing = ClosesSlots(slots.clone());
            let committed = serve_precompute(
                &precompute,
                views,
                persist.as_ref(),
                inbox,
                workers,
                &slots,
                &options,
                &shared,
            );
            let written = persist.is_none_or(PersistPool::finish);
            if committed && written {
                guard.exited_cleanly(exiting);
            }
        })?;
    Ok(exited)
}

/// A counting semaphore: the windows taken from the backlog and not yet
/// committed.
struct Slots {
    free: Mutex<usize>,
    freed: Condvar,
    /// Set when the committer exits: no slot is freed again.
    closed: AtomicBool,
}

/// Closes the slots when the committer exits, panics included.
struct ClosesSlots(Arc<Slots>);

impl Drop for ClosesSlots {
    fn drop(&mut self) {
        self.0.closed.store(true, Ordering::SeqCst);
    }
}

impl Slots {
    fn new(count: usize) -> Self {
        Self {
            free: Mutex::new(count),
            freed: Condvar::new(),
            closed: AtomicBool::new(false),
        }
    }

    /// Takes a slot, waiting for one; `false` once the committer has
    /// exited. A stopped engine's committer still frees slots: it commits
    /// every window queued before the stop.
    fn acquire(&self) -> bool {
        let mut free = self.free.lock().unwrap_or_else(|e| e.into_inner());
        while *free == 0 {
            if self.closed.load(Ordering::SeqCst) {
                return false;
            }
            free = self
                .freed
                .wait_timeout(free, std::time::Duration::from_millis(100))
                .unwrap_or_else(|e| e.into_inner())
                .0;
        }
        *free -= 1;
        true
    }

    fn release(&self) {
        *self.free.lock().unwrap_or_else(|e| e.into_inner()) += 1;
        self.freed.notify_one();
    }
}

/// Computes `window` on this thread, after its test delay; a panic in the
/// run fails the window, not the thread.
fn compute_window(
    precompute: &Precompute,
    window: ClosedWindow,
    raw_data: RawShards,
    views: Arc<ViewStore>,
    partition: Option<SeriesPartition>,
    options: &PoolOptions,
    shared: &Shared,
) -> (Result<Computed, String>, TaskTimes) {
    let started = Instant::now();
    let inputs = options
        .check_task_inputs
        .then(|| TaskInputs::read(precompute, window, &raw_data, &views));
    let delay_ms: u64 = options
        .slow_refreshes
        .iter()
        .filter(|s| s.matches(window))
        .filter(|s| {
            s.part
                .is_none_or(|part| partition.is_none_or(|p| p.index == part))
        })
        .map(|s| match (s.per_series, partition) {
            (true, Some(partition)) => s.delay_ms / u64::from(partition.count),
            _ => s.delay_ms,
        })
        .sum();
    if delay_ms > 0 {
        std::thread::sleep(std::time::Duration::from_millis(delay_ms));
    }
    let timer = Timer::start();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        precompute
            .compute(window, raw_data, views, partition)
            .map_err(|e| e.to_string())
    }))
    .unwrap_or_else(|panic| {
        let reason = panic
            .downcast_ref::<&str>()
            .map(ToString::to_string)
            .or_else(|| panic.downcast_ref::<String>().cloned())
            .unwrap_or_default();
        Err(format!("the ingestion run panicked: {reason}"))
    });
    if !matches!(result, Ok(Computed::AlreadyStored)) {
        shared.metrics.precompute[window.group].1.record(timer);
    }
    let result = match inputs {
        Some((before, raw_data, views)) => result.and_then(|computed| {
            before.check(window)?;
            if TaskInputs::read(precompute, window, &raw_data, &views).0 != before {
                return Err("a run's inputs changed while it ran".into());
            }
            Ok(computed)
        }),
        None => result,
    };
    let computed = Instant::now();
    shared
        .metrics
        .precompute_busy_ns
        .fetch_add((computed - started).as_nanos() as u64, Ordering::Relaxed);
    (result, TaskTimes { started, computed })
}

/// What a window's run reads, for tests: each raw shard's identity,
/// samples and panes, the view store's identity, and how far each view of the groups
/// it reads is stored.
#[derive(Debug, PartialEq, Eq)]
struct TaskInputs {
    raw_shards: Vec<(usize, usize, usize)>,
    views: usize,
    read_views_stored_through: Vec<Option<i64>>,
}

impl TaskInputs {
    /// The inputs as of now, and the snapshots to read them again from.
    fn read(
        precompute: &Precompute,
        window: ClosedWindow,
        raw_data: &RawShards,
        views: &Arc<ViewStore>,
    ) -> (Self, RawShards, Arc<ViewStore>) {
        let groups = precompute.groups();
        let inputs = Self {
            raw_shards: raw_data
                .iter()
                // Samples and panes, not bytes: a chunk builds its series
                // identity column once, on first read, and counts it.
                .map(|shard| (Arc::as_ptr(shard) as usize, shard.len(), shard.panes()))
                .collect(),
            views: Arc::as_ptr(views) as usize,
            read_views_stored_through: precompute.tasks().reads[window.group]
                .iter()
                .flat_map(|&group| &groups[group].1)
                .map(|&view| views.stored_through(view))
                .collect(),
        };
        (inputs, raw_data.clone(), views.clone())
    }

    /// Every view of the groups the window reads is committed through the
    /// window's end.
    fn check(&self, window: ClosedWindow) -> Result<(), String> {
        if self
            .read_views_stored_through
            .iter()
            .all(|stored| stored.is_some_and(|end| end >= window.end_ms))
        {
            Ok(())
        } else {
            Err(format!(
                "window {window:?} ran before the views it reads were committed: {:?}",
                self.read_views_stored_through
            ))
        }
    }
}

/// The precompute committer: takes the jobs in the order the windows
/// closed, starts each window once the windows it reads are committed,
/// commits computed windows in window order per group, publishes the views
/// once per pass and then queues the windows for the persist threads, and
/// answers a barrier once every window before it is committed. Without
/// `workers` it computes each window itself. Returns whether it committed
/// every window queued before the jobs closed.
#[allow(clippy::too_many_arguments)]
fn serve_precompute(
    precompute: &Precompute,
    mut views: Arc<ViewStore>,
    persist: Option<&PersistPool>,
    inbox: Receiver<PoolEvent>,
    workers: Option<Sender<WindowRun>>,
    slots: &Slots,
    options: &PoolOptions,
    shared: &Shared,
) -> bool {
    let mut tasks = WindowTasks::new(precompute.tasks().clone());
    // Late samples and collector states by window, merged once it and the
    // windows built from it are committed.
    let mut late: BTreeMap<ClosedWindow, PendingLate> = BTreeMap::new();
    // Per group, the end of the newest window whose job came: the windows
    // closed so far (jobs come in the order windows close).
    let mut closed_through: Vec<Option<i64>> = vec![None; precompute.groups().len()];
    let mut closed = false;
    // Collector view windows to mark incomplete in this pass.
    let mut incomplete: Vec<ClosedWindow> = Vec::new();
    while !(closed && tasks.is_empty()) {
        let Ok(event) = inbox.recv() else {
            break;
        };
        // Take every event already sent, so one pass commits and publishes
        // them together (as an ASAPQuery worker emits the windows one
        // flush closed as one batch: `precompute_engine/worker.rs`,
        // `flush_all`).
        let mut next = Some(event);
        while let Some(event) = next.take().or_else(|| inbox.try_recv().ok()) {
            match event {
                PoolEvent::Job(PrecomputeJob::Refresh {
                    window,
                    raw_data,
                    closed_at,
                }) => {
                    closed_through[window.group] =
                        closed_through[window.group].max(Some(window.end_ms));
                    tasks.push(window, raw_data, closed_at)
                }
                PoolEvent::Job(PrecomputeJob::Push { window, closed_at }) => {
                    closed_through[window.group] =
                        closed_through[window.group].max(Some(window.end_ms));
                    tasks.push_window(window, closed_at, options.push_parts)
                }
                PoolEvent::Job(PrecomputeJob::Collector {
                    window,
                    states,
                    closed_at,
                }) => {
                    closed_through[window.group] =
                        closed_through[window.group].max(Some(window.end_ms));
                    let rows = options.collector.rows(window, states);
                    tasks.collector_window(window, rows, closed_at)
                }
                PoolEvent::Partial(partial) => tasks.partial(partial),
                PoolEvent::Job(PrecomputeJob::Late {
                    window,
                    raw_data,
                    states,
                    samples,
                    collector,
                    repairs,
                }) => {
                    let pending = late.entry(window).or_default();
                    pending.collector = collector;
                    pending.repairs += repairs;
                    if precompute.recomputes(window.group) {
                        // The raw data whole, as of the newest pass: it
                        // holds the late samples of the earlier ones.
                        pending.raw_data = raw_data.iter().cloned().collect();
                    } else {
                        pending.raw_data.extend(raw_data.iter().cloned());
                    }
                    pending.states.extend(states);
                    pending.samples += samples;
                }
                PoolEvent::Job(PrecomputeJob::Incomplete { window }) => incomplete.push(window),
                PoolEvent::Job(PrecomputeJob::Barrier { barrier_ms, reply }) => {
                    tasks.barrier(barrier_ms, reply)
                }
                PoolEvent::Computed {
                    seq,
                    part,
                    result,
                    times,
                } => tasks.computed(seq, part, result, times),
                PoolEvent::Closed => closed = true,
            }
        }
        let mut to_persist = Vec::new();
        let mut committed = false;
        loop {
            // Started after every commit, so a window that reads another
            // group's views sees exactly the windows that closed before it.
            for (seq, window, raw_data, partition) in tasks.start() {
                match &workers {
                    Some(workers) => {
                        let run = WindowRun {
                            seq,
                            window,
                            raw_data,
                            views: views.clone(),
                            partition,
                        };
                        if workers.send(run).is_err() {
                            tracing::error!("the precompute workers have stopped");
                            return false;
                        }
                    }
                    None => {
                        let part = partition.as_ref().map_or(0, |partition| partition.index);
                        let (result, times) = compute_window(
                            precompute,
                            window,
                            raw_data,
                            views.clone(),
                            partition,
                            options,
                            shared,
                        );
                        tasks.computed(seq, part, result, times);
                    }
                }
            }
            let Some(task) = tasks.next_commit() else {
                break;
            };
            commit_window(
                precompute,
                task,
                &mut views,
                &mut to_persist,
                options,
                shared,
            );
            committed = true;
            slots.release();
        }
        for window in incomplete.drain(..) {
            for (group, range_ms, nodes) in precompute.mark_incomplete(window, &mut views) {
                if let Some(persist) = persist {
                    persist.queue_incomplete(group, range_ms, nodes);
                }
            }
            committed = true;
        }
        let ready: Vec<ClosedWindow> = late
            .keys()
            .copied()
            .filter(|&window| precompute.late_ready(window, |w| tasks.pending(w)))
            .collect();
        for window in ready {
            let pending = late.remove(&window).expect("listed");
            merge_late(
                precompute,
                window,
                pending,
                &mut views,
                &closed_through,
                &mut to_persist,
                options,
                shared,
            );
            committed = true;
        }
        if committed {
            shared.view_writer.publish(views.clone());
        }
        if let Some(persist) = persist {
            for (group, range_ms, revision, appended, slots) in to_persist {
                persist.queue(group, range_ms, appended, slots, revision);
            }
        }
        for (barrier_ms, reply) in tasks.passed_barriers() {
            match persist {
                // The barrier answers once the windows before it are also
                // written (not necessarily synced), without the committer
                // waiting for that.
                Some(persist) => persist.barrier(move || {
                    let _ = reply.send(barrier_ms);
                }),
                None => {
                    let _ = reply.send(barrier_ms);
                }
            }
        }
    }
    tracing::warn!("precompute stopped");
    closed && tasks.is_empty()
}

/// Late samples or collector states of one window, waiting on the
/// committer until it may merge them ([`Precompute::late_ready`]).
#[derive(Default)]
struct PendingLate {
    raw_data: Vec<Arc<RawData>>,
    states: Vec<StagedState>,
    samples: u64,
    /// The window is a collector view's.
    collector: bool,
    /// The marks for held records the states repair: taken back once
    /// they merge.
    repairs: u32,
}

/// A window persisted after the views are published: its group, range,
/// revision, each view's rows, and each view's stored window as committed
/// (told where it was written; a later merge in the same pass replaces it
/// with a slot of its own).
type ToPersist = (
    usize,
    (i64, i64),
    u64,
    Vec<(PhysicalASAPNodeId, Vec<Batch>)>,
    Vec<Option<Arc<WindowSlot>>>,
);

/// Merges the late samples of the committed `window` (its raw data parts
/// and how many samples they hold) into it and into the windows built from
/// it, and queues the changed windows to be written again. Samples whose
/// window is no longer stored, or whose merge fails, are dropped and
/// counted. A repaired collector window's marks are taken back once its
/// states merge ([`Precompute::merge_late`]), and kept when the merge
/// fails.
#[allow(clippy::too_many_arguments)]
fn merge_late(
    precompute: &Precompute,
    window: ClosedWindow,
    pending: PendingLate,
    views: &mut Arc<ViewStore>,
    closed_through: &[Option<i64>],
    to_persist: &mut Vec<ToPersist>,
    options: &PoolOptions,
    shared: &Shared,
) {
    let PendingLate {
        raw_data,
        states,
        samples,
        collector: is_collector_group,
        repairs,
    } = pending;
    // A collector view's late states are its rows' change; a window of it
    // not stored (one before the group's first) is stored with them.
    let rows = if states.is_empty() {
        Ok(Vec::new())
    } else {
        match options.collector.rows(window, states) {
            Ok(Computed::Ran(mut rows)) => Ok(rows.pop().map(|(_, rows)| rows).unwrap_or_default()),
            Ok(Computed::AlreadyStored) => Ok(Vec::new()),
            Err(error) => Err(asap_executor::Error::Invalid(error)),
        }
    };
    let merged = rows.and_then(|rows| {
        precompute.merge_late(
            window,
            Arc::new(raw_data),
            rows,
            views,
            is_collector_group,
            closed_through,
            repairs,
        )
    });
    let mut stats = shared.stats.lock().unwrap_or_else(|e| e.into_inner());
    match merged {
        Ok(changed) => {
            let merged_any = changed.iter().any(|c| !c.rows.is_empty());
            if merged_any {
                stats.samples_merged_late += samples;
            } else {
                stats.samples_dropped_late += samples;
            }
            for change in changed.into_iter().filter(|c| !c.rows.is_empty()) {
                let slots = change
                    .rows
                    .iter()
                    .map(|(view, _)| views.slot(*view, change.range_ms.1))
                    .collect();
                to_persist.push((
                    change.group,
                    change.range_ms,
                    change.revision,
                    change.rows,
                    slots,
                ));
            }
        }
        Err(error) => {
            tracing::error!(group = window.group, end = window.end_ms, %error, "merging late samples failed");
            stats.samples_dropped_late += samples;
        }
    }
}

/// Stores a computed window's rows in `views` and counts it.
fn commit_window(
    precompute: &Precompute,
    task: CommitTask,
    views: &mut Arc<ViewStore>,
    to_persist: &mut Vec<ToPersist>,
    options: &PoolOptions,
    shared: &Shared,
) {
    let window = task.window;
    let result = {
        let _gate = shared
            .precompute_gate
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let combine = |parts: Vec<Computed>| -> Result<Computed, String> {
            if task.built == BuiltBy::Push {
                let delay_ms: u64 = options
                    .slow_refreshes
                    .iter()
                    .filter(|s| s.matches(window))
                    .map(|s| s.delay_ms)
                    .sum();
                if delay_ms > 0 {
                    std::thread::sleep(std::time::Duration::from_millis(delay_ms));
                }
            }
            let timer = Timer::start();
            let combined = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                if task.built == BuiltBy::Push
                    && options.panic_in_combine_of_window_end_ms == Some(window.end_ms)
                {
                    panic!(
                        "combine of the window ending at {} panicked (test hook)",
                        window.end_ms
                    );
                }
                let mut parts = parts;
                match parts.len() {
                    1 => Ok(parts.remove(0)),
                    _ => precompute.merge(parts).map_err(|e| e.to_string()),
                }
            }))
            .unwrap_or_else(|_| Err("the combine panicked".to_string()))?;
            if let (BuiltBy::Push, Some(push)) = (task.built, &shared.metrics.push) {
                push.combine[window.group].record(timer);
            }
            // Views loaded from the files at startup may already store a
            // pushed or collector window.
            Ok(if task.built != BuiltBy::Run {
                precompute.missing_only(window, combined, views)
            } else {
                combined
            })
        };
        let timer = Timer::start();
        let result = task.result.and_then(combine).and_then(|computed| {
            precompute
                .commit(window, computed, views)
                .map_err(|e| e.to_string())
        });
        if let (BuiltBy::Push, Some(push)) = (task.built, &shared.metrics.push) {
            push.commit.record(timer);
            push.commit_lag_ms.store(
                (shared.clock.now_ms() - window.end_ms).max(0),
                Ordering::Relaxed,
            );
        }
        result
    };
    let now = Instant::now();
    let latency = &shared.metrics.precompute_windows[window.group];
    latency.record(
        task.times.started.saturating_duration_since(task.closed_at),
        now.saturating_duration_since(task.times.computed),
        (shared.clock.now_ms() - window.end_ms).max(0),
    );
    {
        let mut stats = shared.stats.lock().unwrap_or_else(|e| e.into_inner());
        match result {
            Ok(Refreshed::Ran(appended)) => {
                stats.windows_refreshed += 1;
                let start_ms = window.end_ms - precompute.width_ms(window.group);
                let slots = appended
                    .iter()
                    .map(|(view, _)| views.slot(*view, window.end_ms))
                    .collect();
                to_persist.push((window.group, (start_ms, window.end_ms), 0, appended, slots));
            }
            Ok(Refreshed::AlreadyStored) => stats.windows_already_stored += 1,
            Err(error) => {
                tracing::error!(group = window.group, end = window.end_ms, %error, "ingestion run failed");
                stats.windows_failed += 1;
            }
        }
    }
    shared.precompute_backlog.fetch_sub(1, Ordering::SeqCst);
}

/// How a window's rows were built.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BuiltBy {
    /// Its group's ingestion run, over the raw data (or its parts' runs).
    Run,
    /// Push: its parts are the shards' partials.
    Push,
    /// A collector: its rows are the states staged for it.
    Collector,
}

/// A computed window ready to commit: its run, or its parts' runs by
/// part.
struct CommitTask {
    window: ClosedWindow,
    built: BuiltBy,
    result: Result<Vec<Computed>, String>,
    closed_at: Instant,
    times: TaskTimes,
}

/// Where a window taken from the backlog is.
enum TaskState {
    /// Waiting for the windows it reads to be committed.
    Waiting(RawShards),
    /// Computing: `parts` runs, those done so far by part, and when the
    /// first started and the last ended.
    Running {
        parts: u32,
        done: BTreeMap<u32, Result<Computed, String>>,
        times: Option<TaskTimes>,
    },
    Computed {
        result: Result<Vec<Computed>, String>,
        times: TaskTimes,
    },
}

struct WindowTask {
    window: ClosedWindow,
    built: BuiltBy,
    closed_at: Instant,
    state: TaskState,
}

/// The windows taken from the backlog and not yet committed, by the order
/// they closed (`seq`), and the barriers between them, scheduled by the
/// plan's [`RefreshTaskGraph`]. A window starts once every earlier window
/// of the groups it reads is committed (a superset of the windows covering
/// it, since a group is listed after the groups it reads and its windows
/// close no earlier than theirs), and, in a serial group, once the group's
/// earlier windows are committed; otherwise windows of different groups,
/// and of one group, compute at once. A group's windows commit in window
/// order (a reorder buffer per group).
struct WindowTasks {
    graph: RefreshTaskGraph,
    tasks: BTreeMap<u64, WindowTask>,
    next_seq: u64,
    /// Each barrier, after the windows before `seq`.
    barriers: VecDeque<(u64, i64, oneshot::Sender<i64>)>,
    /// Partials of pushed windows whose job has not come yet, by window.
    early: HashMap<ClosedWindow, Vec<Partial>>,
}

impl WindowTasks {
    /// Whether `window` is closed and not yet committed.
    fn pending(&self, window: ClosedWindow) -> bool {
        self.tasks.values().any(|task| task.window == window)
    }

    fn new(graph: RefreshTaskGraph) -> Self {
        Self {
            graph,
            tasks: BTreeMap::new(),
            next_seq: 0,
            barriers: VecDeque::new(),
            early: HashMap::new(),
        }
    }

    fn is_empty(&self) -> bool {
        self.tasks.is_empty() && self.barriers.is_empty()
    }

    fn push(&mut self, window: ClosedWindow, raw_data: RawShards, closed_at: Instant) {
        self.tasks.insert(
            self.next_seq,
            WindowTask {
                window,
                built: BuiltBy::Run,
                closed_at,
                state: TaskState::Waiting(raw_data),
            },
        );
        self.next_seq += 1;
    }

    /// A pushed window: computing on the shards, one partial per shard.
    fn push_window(&mut self, window: ClosedWindow, closed_at: Instant, parts: u32) {
        let seq = self.next_seq;
        self.tasks.insert(
            seq,
            WindowTask {
                window,
                built: BuiltBy::Push,
                closed_at,
                state: TaskState::Running {
                    parts,
                    done: BTreeMap::new(),
                    times: None,
                },
            },
        );
        self.next_seq += 1;
        for partial in self.early.remove(&window).unwrap_or_default() {
            self.partial(partial);
        }
    }

    /// A collector view's window, computed: `rows` are its staged states.
    fn collector_window(
        &mut self,
        window: ClosedWindow,
        rows: Result<Computed, String>,
        closed_at: Instant,
    ) {
        let now = Instant::now();
        self.tasks.insert(
            self.next_seq,
            WindowTask {
                window,
                built: BuiltBy::Collector,
                closed_at,
                state: TaskState::Computed {
                    result: rows.map(|rows| vec![rows]),
                    times: TaskTimes {
                        started: now,
                        computed: now,
                    },
                },
            },
        );
        self.next_seq += 1;
    }

    /// A shard's partial of a pushed window.
    fn partial(&mut self, partial: Partial) {
        let seq = self.tasks.iter().find_map(|(&seq, task)| {
            (task.built == BuiltBy::Push && task.window == partial.window).then_some(seq)
        });
        match seq {
            Some(seq) => self.computed(
                seq,
                partial.shard,
                partial.result,
                TaskTimes {
                    started: partial.started,
                    computed: partial.sealed_at,
                },
            ),
            None => self.early.entry(partial.window).or_default().push(partial),
        }
    }

    fn barrier(&mut self, barrier_ms: i64, reply: oneshot::Sender<i64>) {
        self.barriers.push_back((self.next_seq, barrier_ms, reply));
    }

    /// The waiting windows that may start now: no earlier window of a
    /// group they read is still uncommitted. They are marked running; a
    /// window of a group split by series starts as one run per part.
    fn start(&mut self) -> Vec<(u64, ClosedWindow, RawShards, Option<SeriesPartition>)> {
        let mut uncommitted = BTreeSet::new();
        let mut started = Vec::new();
        for (&seq, task) in &mut self.tasks {
            let group = task.window.group;
            let waits_for = |g: &usize| uncommitted.contains(g);
            if matches!(task.state, TaskState::Waiting(_))
                && !self.graph.reads[group].iter().any(waits_for)
                && !(self.graph.serial[group] && waits_for(&group))
            {
                let parts = self.graph.copies[group];
                let running = TaskState::Running {
                    parts,
                    done: BTreeMap::new(),
                    times: None,
                };
                let TaskState::Waiting(raw_data) = std::mem::replace(&mut task.state, running)
                else {
                    unreachable!()
                };
                if parts == 1 {
                    started.push((seq, task.window, raw_data, None));
                } else {
                    for index in 0..parts {
                        let partition = SeriesPartition {
                            index,
                            count: parts,
                        };
                        started.push((seq, task.window, raw_data.clone(), Some(partition)));
                    }
                }
            }
            uncommitted.insert(group);
        }
        started
    }

    /// Part `part` of window `seq` is computed; the window is, once every
    /// part is.
    fn computed(
        &mut self,
        seq: u64,
        part: u32,
        result: Result<Computed, String>,
        times: TaskTimes,
    ) {
        let Some(task) = self.tasks.get_mut(&seq) else {
            return;
        };
        let TaskState::Running {
            parts,
            done,
            times: all,
        } = &mut task.state
        else {
            return;
        };
        done.insert(part, result);
        let all = all.get_or_insert(times);
        all.started = all.started.min(times.started);
        all.computed = all.computed.max(times.computed);
        if done.len() as u32 == *parts {
            let times = *all;
            let result = std::mem::take(done).into_values().collect();
            task.state = TaskState::Computed { result, times };
        }
    }

    /// The earliest computed window with no earlier window of its group
    /// still uncommitted, removed.
    fn next_commit(&mut self) -> Option<CommitTask> {
        let mut uncommitted = BTreeSet::new();
        let seq = self.tasks.iter().find_map(|(&seq, task)| {
            let ready = matches!(task.state, TaskState::Computed { .. })
                && !uncommitted.contains(&task.window.group);
            uncommitted.insert(task.window.group);
            ready.then_some(seq)
        })?;
        let task = self.tasks.remove(&seq)?;
        let TaskState::Computed { result, times } = task.state else {
            unreachable!()
        };
        Some(CommitTask {
            window: task.window,
            built: task.built,
            result,
            closed_at: task.closed_at,
            times,
        })
    }

    /// The barriers every window before which is committed, removed.
    fn passed_barriers(&mut self) -> Vec<(i64, oneshot::Sender<i64>)> {
        let first_uncommitted = self.tasks.keys().next().copied().unwrap_or(self.next_seq);
        let mut passed = Vec::new();
        while self
            .barriers
            .front()
            .is_some_and(|(seq, _, _)| *seq <= first_uncommitted)
        {
            let (_, barrier_ms, reply) = self.barriers.pop_front().unwrap();
            passed.push((barrier_ms, reply));
        }
        passed
    }
}

#[cfg(test)]
mod tests {
    use crate::test_planning::one_query_plan;
    use asap_executor::planner::ir::schema::{DataType, Field, Schema};
    use asap_executor::planner::plan::installable_plan::InstallablePlan;
    use asap_planner::{plan_parallelism, FrontendInput, ParallelismInputs, SqlCatalog};
    use asap_storage_engine::StorageConfig;

    use super::*;

    /// A request is admitted while the queue stays within its bound, and
    /// always into an empty queue; otherwise it is `Busy`.
    #[test]
    fn admission() {
        assert_eq!(admit(0, 3, 2), Ok(3));
        assert_eq!(admit(1, 1, 2), Ok(2));
        assert_eq!(admit(1, 2, 2), Err(IngestError::Busy));
        assert_eq!(admit(u64::MAX, 1, u64::MAX), Err(IngestError::Busy));
    }

    /// A request reaching a full shard is refused whole: no other shard's
    /// queue takes its samples.
    #[test]
    fn a_full_shard_refuses_the_whole_request() {
        let queued: Vec<AtomicU64> = [0, 5, 0].into_iter().map(AtomicU64::new).collect();
        assert_eq!(admit_shards(&queued, &[2, 3, 1], 6), Err(IngestError::Busy));
        let now: Vec<u64> = queued.iter().map(|q| q.load(Ordering::SeqCst)).collect();
        assert_eq!(now, [0, 5, 0]);
        assert_eq!(admit_shards(&queued, &[2, 1, 1], 6), Ok(()));
        let now: Vec<u64> = queued.iter().map(|q| q.load(Ordering::SeqCst)).collect();
        assert_eq!(now, [2, 6, 1]);
    }

    fn window(group: usize, end_ms: i64) -> ClosedWindow {
        ClosedWindow { group, end_ms }
    }

    fn times() -> TaskTimes {
        TaskTimes {
            started: Instant::now(),
            computed: Instant::now(),
        }
    }

    /// The tasks of `graph` with `windows` pushed in order.
    fn tasks(graph: RefreshTaskGraph, windows: &[ClosedWindow]) -> WindowTasks {
        let mut tasks = WindowTasks::new(graph);
        for &w in windows {
            tasks.push(w, Arc::new(Vec::new()), Instant::now());
        }
        tasks
    }

    fn started(tasks: &mut WindowTasks) -> Vec<u64> {
        tasks
            .start()
            .into_iter()
            .map(|(seq, _, _, _)| seq)
            .collect()
    }

    /// A group's windows all start at once; one finishing before an
    /// earlier one waits for it and the two commit in window order.
    #[test]
    fn windows_commit_in_window_order_when_computed_out_of_order() {
        let graph = RefreshTaskGraph {
            reads: vec![vec![]],
            serial: vec![false],
            copies: vec![1],
        };
        let mut tasks = tasks(graph, &[window(0, 10), window(0, 20)]);
        assert_eq!(started(&mut tasks), [0, 1]);
        tasks.computed(1, 0, Ok(Computed::AlreadyStored), times());
        assert!(tasks.next_commit().is_none());
        tasks.computed(0, 0, Ok(Computed::AlreadyStored), times());
        let ends: Vec<i64> = std::iter::from_fn(|| tasks.next_commit())
            .map(|t| t.window.end_ms)
            .collect();
        assert_eq!(ends, [10, 20]);
    }

    /// A window of a group reading another group's views starts once the
    /// earlier windows of that group are committed; an unrelated group's
    /// window starts at once.
    #[test]
    fn a_window_waits_for_the_groups_it_reads() {
        let graph = RefreshTaskGraph {
            reads: vec![vec![], vec![0], vec![]],
            serial: vec![false; 3],
            copies: vec![1; 3],
        };
        let mut tasks = tasks(graph, &[window(0, 10), window(1, 10), window(2, 10)]);
        assert_eq!(started(&mut tasks), [0, 2]);
        tasks.computed(0, 0, Ok(Computed::AlreadyStored), times());
        assert!(started(&mut tasks).is_empty());
        assert_eq!(tasks.next_commit().unwrap().window, window(0, 10));
        assert_eq!(started(&mut tasks), [1]);
    }

    /// A serial group's windows start one at a time.
    #[test]
    fn a_serial_group_computes_one_window_at_a_time() {
        let graph = RefreshTaskGraph {
            reads: vec![vec![]],
            serial: vec![true],
            copies: vec![1],
        };
        let mut tasks = tasks(graph, &[window(0, 10), window(0, 20)]);
        assert_eq!(started(&mut tasks), [0]);
        tasks.computed(0, 0, Ok(Computed::AlreadyStored), times());
        assert!(started(&mut tasks).is_empty());
        tasks.next_commit().unwrap();
        assert_eq!(started(&mut tasks), [1]);
    }

    /// A barrier passes once every window queued before it is committed,
    /// not waiting for windows queued after it.
    #[test]
    fn a_barrier_passes_once_the_windows_before_it_are_committed() {
        let graph = RefreshTaskGraph {
            reads: vec![vec![], vec![]],
            serial: vec![false; 2],
            copies: vec![1; 2],
        };
        let mut tasks = tasks(graph, &[window(0, 10)]);
        let (reply, _answer) = oneshot::channel();
        tasks.barrier(10, reply);
        tasks.push(window(1, 20), Arc::new(Vec::new()), Instant::now());
        assert_eq!(started(&mut tasks), [0, 1]);
        assert!(tasks.passed_barriers().is_empty());
        tasks.computed(0, 0, Ok(Computed::AlreadyStored), times());
        tasks.next_commit().unwrap();
        assert_eq!(tasks.passed_barriers().len(), 1);
        assert!(!tasks.is_empty());
    }

    /// A window of a group split by series starts as one run per part and
    /// is committed once every part is computed, with the parts in order.
    #[test]
    fn a_split_window_commits_once_every_part_is_computed() {
        let graph = RefreshTaskGraph {
            reads: vec![vec![]],
            serial: vec![false],
            copies: vec![3],
        };
        let mut tasks = WindowTasks::new(graph);
        tasks.push(window(0, 10), Arc::new(Vec::new()), Instant::now());
        let parts: Vec<Option<SeriesPartition>> =
            tasks.start().into_iter().map(|(_, _, _, p)| p).collect();
        assert_eq!(
            parts,
            (0..3)
                .map(|index| Some(SeriesPartition { index, count: 3 }))
                .collect::<Vec<_>>()
        );
        for part in [2, 0] {
            tasks.computed(0, part, Ok(Computed::AlreadyStored), times());
            assert!(tasks.next_commit().is_none());
        }
        tasks.computed(0, 1, Ok(Computed::AlreadyStored), times());
        assert_eq!(tasks.next_commit().unwrap().result.unwrap().len(), 3);
    }

    /// A pass's closed windows split into runs of at most `windows_per_seal`,
    /// in order; each run's `Seal` holds only its pushed windows, and only
    /// the last `Seal` carries `through`.
    #[test]
    fn a_pass_seals_its_closed_windows_in_runs() {
        let closed = [
            window(0, 10),
            window(1, 10),
            window(0, 20),
            window(0, 30),
            window(1, 20),
        ];
        let through = [Some(30), Some(20)];
        let runs = seal_runs(&closed, &[true, false], &through, 2);
        let runs: Vec<(Vec<ClosedWindow>, Option<SealMessage>)> = runs
            .into_iter()
            .map(|(run, seal)| (run.to_vec(), seal))
            .collect();
        assert_eq!(
            runs,
            [
                (
                    vec![window(0, 10), window(1, 10)],
                    Some((vec![window(0, 10)], vec![None, None]))
                ),
                (
                    vec![window(0, 20), window(0, 30)],
                    Some((vec![window(0, 20), window(0, 30)], through.to_vec()))
                ),
                (vec![window(1, 20)], None),
            ]
        );
        let one = seal_runs(&closed, &[true, false], &through, 256);
        assert_eq!(one.len(), 1);
        assert_eq!(
            one[0].1,
            Some((
                vec![window(0, 10), window(0, 20), window(0, 30)],
                through.to_vec()
            ))
        );
    }

    /// With the backlog full, the shards have the `Seal` of at most one run
    /// past the windows queued: the next `Seal` goes out once a queued job
    /// is taken, not all of a pass's windows at once.
    #[test]
    fn seals_wait_for_the_backlog() {
        use std::time::Duration;
        let (jobs, job_inbox) = sync_channel(1);
        let (shard, shard_inbox) = channel();
        let closed: Vec<ClosedWindow> = (1..=4).map(|i| window(0, i * 10)).collect();
        let backlog = Arc::new(AtomicU64::new(0));
        let queuing = {
            let backlog = backlog.clone();
            std::thread::spawn(move || {
                let queue = RefreshQueue {
                    jobs: &jobs,
                    shards: &[shard],
                    windows_per_seal: 1,
                    backlog: &backlog,
                    pushed: &[true],
                };
                queue_refreshes(
                    &queue,
                    &closed,
                    &Arc::new(Vec::new()),
                    &[Some(40)],
                    &mut HashMap::new(),
                )
            })
        };
        let next_seal = |wait: Duration| match shard_inbox.recv_timeout(wait) {
            Ok(ShardMessage::Seal { windows, through }) => Some((windows, through)),
            Ok(_) => panic!("only seals are sent"),
            Err(_) => None,
        };
        let long = Duration::from_secs(10);
        assert_eq!(next_seal(long), Some((vec![window(0, 10)], vec![None])));
        assert_eq!(next_seal(long), Some((vec![window(0, 20)], vec![None])));
        assert_eq!(next_seal(Duration::from_millis(200)), None);
        job_inbox.recv().unwrap();
        assert_eq!(next_seal(long), Some((vec![window(0, 30)], vec![None])));
        assert_eq!(next_seal(Duration::from_millis(200)), None);
        job_inbox.recv().unwrap();
        assert_eq!(next_seal(long), Some((vec![window(0, 40)], vec![Some(40)])));
        for _ in 0..2 {
            job_inbox.recv().unwrap();
        }
        assert!(queuing.join().unwrap());
        assert_eq!(backlog.load(Ordering::SeqCst), 4);
    }

    /// A shard's partial that comes before its window's job waits for that
    /// job: another window's job does not take it.
    #[test]
    fn an_early_partial_waits_for_its_own_windows_job() {
        let graph = RefreshTaskGraph {
            reads: vec![vec![]],
            serial: vec![false],
            copies: vec![1],
        };
        let mut tasks = WindowTasks::new(graph);
        let partial = |end_ms| Partial {
            window: window(0, end_ms),
            shard: 0,
            result: Ok(Computed::AlreadyStored),
            sealed_at: Instant::now(),
            started: Instant::now(),
        };
        tasks.partial(partial(20));
        tasks.push_window(window(0, 10), Instant::now(), 1);
        assert!(tasks.next_commit().is_none());
        tasks.push_window(window(0, 20), Instant::now(), 1);
        tasks.partial(partial(10));
        let ends: Vec<i64> = std::iter::from_fn(|| tasks.next_commit())
            .map(|t| t.window.end_ms)
            .collect();
        assert_eq!(ends, [10, 20]);
        assert!(tasks.early.is_empty());
    }

    /// The running flag clears when an engine thread panics.
    #[test]
    fn running_guard_clears_on_panic() {
        let running = Arc::new(AtomicBool::new(true));
        let guard = RunningGuard {
            running: running.clone(),
            exited: None,
            drop_delay_ms: Arc::default(),
        };
        let thread = std::thread::spawn(move || {
            let _guard = guard;
            panic!("engine bug");
        });
        assert!(thread.join().is_err());
        assert!(!running.load(Ordering::SeqCst));
    }
    /// A metric read by a pushed 60 s group and a window-path 10 s group:
    /// once the 10 s group closed (10, 20], a sample at 15 s is still in
    /// the pushed group's open window (0, 60], so it is not late.
    #[test]
    fn a_pushed_groups_open_window_keeps_samples_another_group_closed() {
        let workload = serde_json::from_value(serde_json::json!({
            "query_workload": {"language": "promql", "repeating_queries": [
                {
                    "query": "sum_over_time(m_engine_push_late[60s])",
                    "demand": {"fixed_interval_at": {"interval": 60000, "evaluation_phase": 0}},
                    "requirements": {"accuracy": {"max_error": 0.05, "failure_probability": 0.01,
                        "accuracy_scope": "whole_result"}},
                    "predictability": {"predictable": {"known_at": null}},
                },
                {
                    "query": "sum by (job) (sum_over_time(m_engine_push_late[10s]))",
                    "demand": {"fixed_interval_at": {"interval": 10000, "evaluation_phase": 0}},
                    "requirements": {},
                    "predictability": {"predictable": {"known_at": null}},
                },
            ]},
            "data_workload": {"arrival": {"ingesting": {"rows_per_second": 1.0}},
              "sources": {"m_engine_push_late": {"series_count": 1, "sample_interval": 1000,
                  "metric_type": "gauge", "column_signs": {"value": "non_negative"}}}},
        }))
        .unwrap();
        let plan = crate::test_planning::plan(&workload, FrontendInput::Promql, |capabilities| {
            capabilities.raw_data_retained = false
        });
        let options = IngestionOptions {
            allowed_lateness_ms: 0,
            stream_start_ms: Some(0),
            ..Default::default()
        };
        plan.validate().unwrap();
        let views = plan.materialized_views().unwrap();
        let groups = plan.ingestion_refresh_groups().unwrap();
        let limits = asap_executor::runtime::Limits { max_bytes: 4 << 30 };
        let tasks = plan_parallelism(&plan, &ParallelismInputs::default())
            .unwrap()
            .ingest
            .tasks;
        let (mut ingestion, _) = Ingestion::new(
            &plan.dag,
            &views,
            groups,
            &tasks,
            options,
            limits,
            &Default::default(),
        )
        .unwrap();
        let widths: Vec<i64> = ingestion.group_windows().iter().map(|w| w.0).collect();
        assert_eq!(widths, [60_000, 10_000]);
        ingestion.set_push_groups(vec![true, false]);
        let series = asap_storage_engine::intern_pairs(&[("__name__", "m_engine_push_late")]);
        ingestion.observe(&[(series.metric.clone(), 1_000)]);
        ingestion.advance_newest_sample(Some(25_000));
        ingestion.advance_clock(25_000);
        let closed: Vec<(usize, i64)> = ingestion
            .close()
            .iter()
            .map(|w| (w.group, w.end_ms))
            .collect();
        assert_eq!(closed, [(0, 0), (1, 0), (1, 10_000), (1, 20_000)]);
        let sample = RawSample {
            labels: series,
            timestamp_ms: 15_000,
            value: 1.0,
        };
        let routed = ingestion.routing().route(vec![sample], 25_000);
        assert_eq!(routed.accepted.len(), 1, "{:?}", routed.stats);
    }

    fn engine() -> IngestEngine {
        engine_with(16)
    }

    /// `plan` installed as plan `id`, parallelized for 2 shards and 1
    /// close-time worker, building tasks as samples arrive when
    /// `as_samples_arrive` allows it.
    fn installed_plan(id: u64, plan: InstallablePlan, as_samples_arrive: bool) -> InstalledPlan {
        let inputs = ParallelismInputs {
            ingest_shards: 2,
            build_as_samples_arrive: as_samples_arrive,
            ..ParallelismInputs::default()
        };
        InstalledPlan {
            id: asap_installed_plan::PlanId(id),
            parallelism: plan_parallelism(&plan, &inputs).unwrap(),
            plan,
        }
    }

    fn engine_with(max_precompute_backlog: usize) -> IngestEngine {
        let options = IngestOptions {
            ingestion: IngestionOptions {
                allowed_lateness_ms: 0,
                stream_start_ms: Some(0),
                ..Default::default()
            },
            run_memory_limit_bytes: 1 << 30,
            max_queued_samples: 1000,
            max_precompute_backlog,
            slow_refreshes: Vec::new(),
            check_task_inputs: false,
            shard_delay_ms: 0,
            push_batching: crate::push::MorselBatching::default(),
            precompute_memory_budget_bytes: None,
            panic_in_combine_of_window_end_ms: None,
            clock: WallClock::stopped(),
            collector: CollectorViewOptions::default(),
            data_workload: None,
        };
        let (raw_writer, view_writer, _) = asap_storage_engine::open(StorageConfig::default());
        IngestEngine::new(options, raw_writer, view_writer)
    }

    fn samples(seconds: i64) -> Vec<RawSample> {
        let series = asap_storage_engine::intern_pairs(&[("__name__", "data"), ("job", "a")]);
        (1..=seconds)
            .map(|s| RawSample {
                labels: series,
                timestamp_ms: s * 1000,
                value: 1.0,
            })
            .collect()
    }

    /// A collector request of record `sequence` of the one series' state
    /// sequence in the window ending `end_ms`.
    fn collector_request(end_ms: i64, sequence: u64) -> CollectorRequest {
        let arrived = ArrivedState {
            group: 0,
            node_id: 0,
            series: asap_storage_engine::intern_pairs(&[("__name__", "data"), ("job", "a")]),
            end_ms,
            collector_instance_id: 1,
            sequence,
            state: Arc::new(asap_executor::summary_kernels::DDSketchAccumulator::new(
                0.05,
            )),
            encoded_state_len_bytes: 100,
        };
        CollectorRequest {
            arrived: vec![arrived],
            incomplete_windows: BTreeSet::new(),
            reply: oneshot::channel().0,
            committed: oneshot::channel().0,
        }
    }

    /// One pass's requests that repair a closed window twice (the base of
    /// its held delta; another delta, held, which marks it again; that
    /// delta's base) take back both marks: two repairs.
    #[test]
    fn two_repairs_of_a_window_in_one_pass_take_back_both_marks() {
        let (mut ingestion, width) = crate::collector::tests::ingestion();
        let (clock, metrics) = (WallClock::manual(0), Metrics::new(&[]));
        let mut staging = Staging::default();
        let end_ms = 100 * width;
        let window = ClosedWindow { group: 0, end_ms };
        let first = vec![collector_request(end_ms, 0)];
        stage_requests(first, &mut staging, &mut ingestion, &clock, &metrics);
        for closed in ingestion.close() {
            staging.take(closed);
        }
        let held_delta = vec![collector_request(end_ms, 2)];
        let held = stage_requests(held_delta, &mut staging, &mut ingestion, &clock, &metrics);
        assert_eq!(held.incomplete, [window], "marked for the held delta");
        let one_pass = vec![
            collector_request(end_ms, 1),
            collector_request(end_ms, 4),
            collector_request(end_ms, 3),
        ];
        let repaired = stage_requests(one_pass, &mut staging, &mut ingestion, &clock, &metrics);
        assert_eq!(repaired.incomplete, [window], "marked again for delta 4");
        assert_eq!(repaired.repairs, BTreeMap::from([(window, 2)]));
        assert_eq!(repaired.late.keys().copied().collect::<Vec<_>>(), [window]);
    }

    /// The plan installs once; samples after it are ingested; the owner
    /// the install returned stops the engine and waits for it.
    #[tokio::test]
    async fn the_ingest_engine_installs_once_and_ingests_after_it() {
        let engine = engine();
        assert!(engine.installed().is_none());
        let installed =
            |id| installed_plan(id, one_query_plan("sum_over_time(data[10s])", false), false);
        let threads = engine.install(&installed(1)).unwrap();
        assert!(engine.install(&installed(2)).is_err());
        let running = engine.installed().unwrap();
        assert_eq!(running.try_ingest(samples(20)), Ok(None));
        running.advance_watermark(20_000).await.unwrap();
        assert_eq!(running.stats().samples_accepted, 20);
        assert!(running.stats().windows_refreshed > 0);
        assert!(threads.stop_and_wait(std::time::Duration::from_secs(10)));
        assert!(!running.is_running());
    }

    /// A clean stop is reported only after the running flag clears: right
    /// after `stop_and_wait` returns true, `is_running` is false, even when
    /// every engine thread's guard waits 300 ms before it clears the flag.
    /// (The report used to be sent before the guards cleared the flag, so
    /// the check right after could see the engine running; the wait makes
    /// that window wide enough to fail every time.)
    #[tokio::test]
    async fn is_running_is_false_once_stop_and_wait_returns() {
        let engine = engine();
        let installed = installed_plan(1, one_query_plan("sum_over_time(data[10s])", false), false);
        let threads = engine.install(&installed).unwrap();
        let running = threads.handle().clone();
        assert_eq!(running.try_ingest(samples(20)), Ok(None));
        running.advance_watermark(20_000).await.unwrap();
        running
            .shared
            .guard_drop_delay_ms
            .store(300, Ordering::SeqCst);
        assert!(threads.stop_and_wait(std::time::Duration::from_secs(10)));
        assert!(!running.is_running());
    }

    /// A guard told of a clean exit clears the running flag before it
    /// reports the exit.
    #[test]
    fn running_guard_clears_the_flag_before_reporting_the_exit() {
        let running = Arc::new(AtomicBool::new(true));
        let (exiting, exited) = channel::<()>();
        let mut guard = RunningGuard {
            running: running.clone(),
            exited: None,
            drop_delay_ms: Arc::default(),
        };
        guard.exited_cleanly(exiting);
        let seen = std::thread::spawn({
            let running = running.clone();
            move || {
                exited.recv().unwrap();
                running.load(Ordering::SeqCst)
            }
        });
        std::thread::sleep(std::time::Duration::from_millis(20));
        assert!(
            running.load(Ordering::SeqCst),
            "not reported before the drop"
        );
        drop(guard);
        assert!(!seen.join().unwrap(), "the exit was reported while running");
    }

    /// Dropping the owner stops the threads while handles to them are still
    /// held: a handle neither keeps them running nor stops them; once the
    /// owner is gone it is refused with `ShuttingDown`.
    #[tokio::test]
    async fn dropping_the_owner_stops_the_threads_while_handles_live() {
        let engine = engine();
        let installed = installed_plan(1, one_query_plan("sum_over_time(data[10s])", false), false);
        let threads = engine.install(&installed).unwrap();
        let handle = threads.handle().clone();
        assert_eq!(handle.try_ingest(samples(1)), Ok(None));
        drop(threads);
        assert_eq!(
            handle.try_ingest(samples(1)),
            Err(IngestError::ShuttingDown)
        );
        let stopped = Instant::now();
        while handle.is_running() {
            assert!(stopped.elapsed() < std::time::Duration::from_secs(10));
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
    }

    /// Writes to an engine whose threads exited without a stop (a panic)
    /// fail with `Stopped`, which senders must not retry forever; once
    /// stopped, with `ShuttingDown`, which they retry against the restarted
    /// data plane.
    #[tokio::test]
    async fn an_exited_engine_refuses_writes_as_stopped_and_a_stopped_one_as_shutting_down() {
        let engine = engine();
        let installed = installed_plan(1, one_query_plan("sum_over_time(data[10s])", false), false);
        let threads = engine.install(&installed).unwrap();
        let running = engine.installed().unwrap();
        running.shared.running.store(false, Ordering::SeqCst);
        assert_eq!(running.try_ingest(samples(1)), Err(IngestError::Stopped));
        assert_eq!(
            running.advance_watermark(1_000).await,
            Err(IngestError::Stopped)
        );
        threads.stop();
        assert_eq!(
            running.try_ingest(samples(1)),
            Err(IngestError::ShuttingDown)
        );
        assert_eq!(
            running.advance_watermark(1_000).await,
            Err(IngestError::ShuttingDown)
        );
    }

    /// One watermark closing more pushed windows than the precompute backlog
    /// holds, and skipping older ones as expired, stores the same views as
    /// one that fits in it: no window or sample is lost, and once every
    /// window is sealed the shards drop the skipped windows' instances.
    #[tokio::test]
    async fn pushed_windows_past_the_backlog_store_the_same_views() {
        let mut stored = Vec::new();
        for backlog in [1, 1000] {
            let engine = engine_with(backlog);
            let plan = installed_plan(1, one_query_plan("sum_over_time(data[10s])", false), true);
            let threads = engine.install(&plan).unwrap();
            let running = engine.installed().unwrap();
            assert!(running.metrics().push.is_some());
            assert_eq!(running.try_ingest(samples(600)), Ok(None));
            running.advance_watermark(600_000).await.unwrap();
            let stats = running.stats();
            assert!(stats.windows_refreshed > 1, "{stats:?}");
            assert!(stats.windows_skipped_expired > 0, "{stats:?}");
            assert_eq!(stats.windows_failed, 0);
            let push = running.metrics().push.as_ref().unwrap();
            let open = || -> u64 {
                push.open_instances
                    .iter()
                    .map(|n| n.load(Ordering::Relaxed))
                    .sum()
            };
            let sealed = Instant::now();
            while open() > 0 {
                assert!(sealed.elapsed() < std::time::Duration::from_secs(10));
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            assert_eq!(stats.samples_dropped_late + stats.samples_merged_late, 0);
            let views = running.shared.view_writer.published().rows();
            let rows: Vec<(PhysicalASAPNodeId, (i64, i64), Vec<String>)> = views
                .into_iter()
                .flat_map(|(view, windows)| {
                    windows.into_iter().map(move |(range, batches)| {
                        let rows = batches
                            .iter()
                            .flat_map(|b| b.to_rows())
                            .map(|row| format!("{row:?}"))
                            .collect();
                        (view, range, rows)
                    })
                })
                .collect();
            assert!(rows.iter().any(|(_, _, rows)| !rows.is_empty()));
            stored.push((stats.windows_refreshed, rows));
            threads.stop();
        }
        assert_eq!(stored[0], stored[1]);
    }

    /// A sparse backfill through a 1 ms window chain: `max_over_time` over
    /// 10 minutes, evaluated every 61,001 ms, plans a 1 ms chain with a
    /// 60 s level over it. Ten series, one sample each at 1 s and at
    /// `delta_ms`, then one watermark at `delta_ms`: nearly every one of
    /// the `delta_ms` 1 ms windows is empty. Prints the time to the
    /// watermark and the peak RSS; run with `--ignored --nocapture`.
    async fn sparse_backfill_through_a_1ms_chain(delta_ms: i64) {
        let plan = plan_of(&[("max_over_time(data[10m])", 61_001)], &["data"]);
        let (raw_writer, view_writer, _) = asap_storage_engine::open(StorageConfig::default());
        let engine = IngestEngine::new(
            IngestOptions {
                ingestion: IngestionOptions {
                    allowed_lateness_ms: 0,
                    stream_start_ms: Some(0),
                    ..Default::default()
                },
                run_memory_limit_bytes: 1 << 30,
                max_queued_samples: 1_000_000,
                max_precompute_backlog: 256,
                slow_refreshes: Vec::new(),
                check_task_inputs: false,
                shard_delay_ms: 0,
                push_batching: crate::push::MorselBatching::default(),
                precompute_memory_budget_bytes: None,
                panic_in_combine_of_window_end_ms: None,
                clock: WallClock::stopped(),
                collector: CollectorViewOptions::default(),
                data_workload: None,
            },
            raw_writer,
            view_writer,
        );
        let inputs = ParallelismInputs {
            ingest_shards: 4,
            close_time_workers: 4,
            build_as_samples_arrive: true,
            ..ParallelismInputs::default()
        };
        let installed = InstalledPlan {
            id: asap_installed_plan::PlanId(1),
            parallelism: plan_parallelism(&plan, &inputs).unwrap(),
            plan,
        };
        let threads = engine.install(&installed).unwrap();
        let running = engine.installed().unwrap();
        let samples = (0..10)
            .flat_map(|i| {
                let job = format!("j{i}");
                let series =
                    asap_storage_engine::intern_pairs(&[("__name__", "data"), ("job", &job)]);
                [1000, delta_ms].map(|timestamp_ms| RawSample {
                    labels: series,
                    timestamp_ms,
                    value: 1.0,
                })
            })
            .collect();
        let started = Instant::now();
        assert_eq!(running.try_ingest(samples), Ok(None));
        running.advance_watermark(delta_ms).await.unwrap();
        let stats = running.stats();
        let peak_rss = std::fs::read_to_string("/proc/self/status")
            .unwrap_or_default()
            .lines()
            .find(|line| line.starts_with("VmHWM"))
            .unwrap_or("VmHWM: ?")
            .to_string();
        println!(
            "delta {delta_ms} ms: {:.1} s, {peak_rss}, {stats:?}",
            started.elapsed().as_secs_f64(),
        );
        let windows_per_view: Vec<usize> = running
            .shared
            .view_writer
            .published()
            .rows()
            .values()
            .map(Vec::len)
            .collect();
        println!("windows per view {windows_per_view:?}");
        assert_eq!(stats.windows_failed, 0);
        threads.stop();
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "benchmark"]
    async fn sparse_backfill_of_1_minute() {
        sparse_backfill_through_a_1ms_chain(60_000).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "benchmark"]
    async fn sparse_backfill_of_10_minutes() {
        sparse_backfill_through_a_1ms_chain(600_000).await;
    }

    /// The plan of `queries` (each PromQL text and its evaluation interval),
    /// over the gauges `metrics` (ten series each, one sample a second), for
    /// a deployment that keeps no raw data.
    fn plan_of(queries: &[(&str, i64)], metrics: &[&str]) -> InstallablePlan {
        let repeating: Vec<serde_json::Value> = queries
            .iter()
            .map(|(query, interval_ms)| {
                serde_json::json!({
                    "query": query,
                    "demand": {"fixed_interval_at": {"interval": interval_ms, "evaluation_phase": 0}},
                    "requirements": {},
                    "predictability": {"predictable": {"known_at": null}},
                })
            })
            .collect();
        let sources: serde_json::Map<String, serde_json::Value> = metrics
            .iter()
            .map(|metric| {
                let source = serde_json::json!({"series_count": 10, "sample_interval": 1000,
                    "metric_type": "gauge", "column_signs": {"value": "non_negative"}});
                (metric.to_string(), source)
            })
            .collect();
        let workload = serde_json::from_value(serde_json::json!({
            "query_workload": {"language": "promql", "repeating_queries": repeating},
            "data_workload": {"arrival": {"ingesting": {"rows_per_second": 10.0}},
              "sources": sources},
        }))
        .unwrap();
        crate::test_planning::plan(&workload, FrontendInput::Promql, |capabilities| {
            capabilities.raw_data_retained = false
        })
    }

    /// A sparse history, most of whose windows have no sample on a shard:
    /// push mode (a window with no samples on a shard takes the rows of no
    /// samples, with no run) stores the same views as the window path.
    #[tokio::test]
    async fn sparse_pushed_windows_store_what_the_window_path_does() {
        let mut stored = Vec::new();
        for as_samples_arrive in [false, true] {
            let engine = engine_with(16);
            let plan = installed_plan(
                1,
                one_query_plan("sum_over_time(data[10s])", false),
                as_samples_arrive,
            );
            let threads = engine.install(&plan).unwrap();
            let running = engine.installed().unwrap();
            assert_eq!(running.metrics().push.is_some(), as_samples_arrive);
            let sparse: Vec<RawSample> = samples(600)
                .into_iter()
                .filter(|sample| sample.timestamp_ms % 35_000 == 0)
                .collect();
            assert_eq!(running.try_ingest(sparse), Ok(None));
            running.advance_watermark(600_000).await.unwrap();
            let stats = running.stats();
            assert_eq!(stats.windows_failed, 0, "{stats:?}");
            let views = running.shared.view_writer.published().rows();
            let rows: Vec<(PhysicalASAPNodeId, (i64, i64), Vec<String>)> = views
                .into_iter()
                .flat_map(|(view, windows)| {
                    windows.into_iter().map(move |(range, batches)| {
                        let rows = batches
                            .iter()
                            .flat_map(|b| b.to_rows())
                            .map(|row| format!("{row:?}"))
                            .collect();
                        (view, range, rows)
                    })
                })
                .collect();
            assert!(rows.iter().any(|(_, _, rows)| rows.is_empty()));
            assert!(rows.iter().any(|(_, _, rows)| !rows.is_empty()));
            stored.push(rows);
            threads.stop();
        }
        assert_eq!(stored[0], stored[1]);
    }

    /// The plan of `query`, evaluated every 10 s at `phase_ms` over the gauge
    /// `data` (one series, a sample a second), keeping no raw data; SQL
    /// (`clickhouse_sql`, over the table `data` with label `job`) when `sql`.
    fn plan_at_phase(query: &str, phase_ms: i64, sql: bool) -> InstallablePlan {
        let language = if sql {
            serde_json::json!({"sql": "clickhouse_sql"})
        } else {
            serde_json::json!("promql")
        };
        let workload = serde_json::from_value(serde_json::json!({
            "query_workload": {"language": language, "repeating_queries": [{
                "query": query,
                "demand": {"fixed_interval_at": {"interval": 10000, "evaluation_phase": phase_ms}},
                "requirements": {},
                "predictability": {"predictable": {"known_at": null}},
            }]},
            "data_workload": {"arrival": {"ingesting": {"rows_per_second": 1.0}},
              "sources": {"data": {"series_count": 1, "sample_interval": 1000,
                "metric_type": "gauge", "column_signs": {"value": "non_negative"}}}},
        }))
        .unwrap();
        // The table `data`: its time, `value` and the label `job`.
        let catalog = SqlCatalog::new().with_table(
            "data",
            Schema::with_time_index(
                vec![
                    Field::plain("time", DataType::Timestamp, false),
                    Field::plain("value", DataType::Float64, false),
                    Field::plain("job", DataType::Utf8, false),
                ],
                0,
                vec![],
            ),
        );
        let frontend = if sql {
            FrontendInput::Sql { catalog: &catalog }
        } else {
            FrontendInput::Promql
        };
        crate::test_planning::plan(&workload, frontend, |capabilities| {
            capabilities.raw_data_retained = false
        })
    }

    /// The ingest engine executes the parallelism plan but checks it at
    /// install: each case below is a plan the planner produced, changed by
    /// hand into one the engine must not run, and the install is refused
    /// with the reason named.
    #[test]
    fn install_refuses_a_plan_its_checks_disagree_with() {
        // A 1 s chain (task 0) and a 60 s level over it (task 1, reads
        // task 0's view); task 0 is built as samples arrive, ×2.
        let chain = || {
            installed_plan(
                1,
                plan_of(&[("max_over_time(data[10m])", 61_000)], &["data"]),
                true,
            )
        };
        fn as_samples_arrive(
            task: &mut asap_executor::planner::plan::parallelism_plan::IngestTask,
        ) {
            task.built = BuildTiming::AsSamplesArrive;
            task.data_parallelism = DataParallelism::BySeries { copies: 2 };
        }
        type Change =
            Box<dyn Fn(&mut Vec<asap_executor::planner::plan::parallelism_plan::IngestTask>)>;
        let cases: Vec<(&str, InstalledPlan, Change, &str)> = vec![
            (
                "a task reading another task's views built as samples arrive",
                chain(),
                Box::new(|tasks| as_samples_arrive(&mut tasks[1])),
                "reads other tasks' views",
            ),
            (
                "an order-sensitive task (a counter's rate) built as samples arrive",
                installed_plan(1, plan_at_phase("rate(data[10s])", 0, false), true),
                Box::new(|tasks| as_samples_arrive(&mut tasks[0])),
                "order-sensitive",
            ),
            (
                "a task whose windows run one at a time built as samples arrive",
                chain(),
                Box::new(|tasks| tasks[0].one_window_at_a_time = true),
                "one window at a time",
            ),
            (
                "built as samples arrive with copies other than the shards",
                chain(),
                Box::new(|tasks| {
                    tasks[0].data_parallelism = DataParallelism::BySeries { copies: 3 }
                }),
                "not one per shard",
            ),
            (
                "a task that sums series split by series",
                installed_plan(
                    1,
                    plan_at_phase(
                        "SELECT job, SUM(value) FROM data WHERE time BETWEEN DATEADD(s, -10, NOW()) AND NOW() GROUP BY job",
                        0,
                        true,
                    ),
                    false,
                ),
                Box::new(|tasks| {
                    tasks[0].data_parallelism = DataParallelism::BySeries { copies: 2 }
                }),
                "combines series",
            ),
            (
                "a task that does not wait for the task whose views it reads",
                chain(),
                Box::new(|tasks| tasks[1].waits_for.clear()),
                "reads the views of tasks [0]",
            ),
            (
                "a task waiting for a later task",
                chain(),
                Box::new(|tasks| tasks[0].waits_for = vec![1]),
                "not before it",
            ),
            (
                "a task mixing views of different refresh windows",
                chain(),
                Box::new(|tasks| {
                    let level = tasks.remove(1);
                    tasks[0].views.extend(level.views);
                }),
                "different refreshes",
            ),
            (
                "a view run by two tasks",
                chain(),
                Box::new(|tasks| {
                    let view = tasks[0].views[0];
                    tasks[1].views.push(view);
                }),
                "another task runs",
            ),
            (
                "a view no task runs",
                chain(),
                Box::new(|tasks| {
                    tasks.pop();
                }),
                "runs no task for view",
            ),
            (
                "a task's nodes missing a node its views are computed from",
                chain(),
                Box::new(|tasks| {
                    let views = tasks[0].views.clone();
                    tasks[0].nodes.retain(|node| views.contains(node));
                }),
                "leaves out nodes",
            ),
            (
                "a task's nodes holding a node not below its views",
                chain(),
                Box::new(|tasks| {
                    let other = tasks[1].views[0];
                    tasks[0].nodes.push(other);
                }),
                "not below its views",
            ),
            (
                "a chain level (SummaryMergeWindows, carries state) running windows in parallel",
                chain(),
                Box::new(|tasks| tasks[1].one_window_at_a_time = false),
                "carries state across windows",
            ),
            (
                "the collector building views the collector does not",
                chain(),
                Box::new(|tasks| {
                    tasks[0].built = BuildTiming::BySource;
                    tasks[0].data_parallelism = DataParallelism::None;
                }),
                "collector build views",
            ),
        ];
        let mut wrong = Vec::new();
        for (case, mut installed, change, refusal) in cases {
            change(&mut installed.parallelism.ingest.tasks);
            match engine().install(&installed) {
                Ok(_) => wrong.push(format!("{case}: installed")),
                Err(error) if !error.message.contains(refusal) => {
                    wrong.push(format!("{case}: refused for another reason: {error}"))
                }
                Err(_) => {}
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }

    /// A collector view's windows must end on multiples of their width, as
    /// a collector state's do: a collector task over windows ending 2.5 s
    /// past each multiple of 5 s is refused at install.
    #[test]
    fn install_refuses_a_collector_task_off_width_multiples() {
        use asap_executor::planner::plan::materialized_view::{IngestionRefresh, RefreshWindow};
        let plan = one_query_plan("sum_over_time(data[1m])", false);
        let views = plan.materialized_views().unwrap();
        let collector = CollectorViewOptions {
            views: BTreeSet::from([views[0].node_id]),
            ..CollectorViewOptions::default()
        };
        let inputs = ParallelismInputs {
            source_views: collector.views.clone(),
            ..ParallelismInputs::default()
        };
        let tasks = plan_parallelism(&plan, &inputs).unwrap().ingest.tasks;
        let mut groups = plan.ingestion_refresh_groups().unwrap();
        for group in &mut groups {
            let IngestionRefresh::Periodic(window) = group.refresh else {
                panic!("{:?}", group.refresh);
            };
            group.refresh = IngestionRefresh::Periodic(RefreshWindow {
                phase_ms: window.width_ms / 2,
                ..window
            });
        }
        let error = Ingestion::new(
            &plan.dag,
            &views,
            groups,
            &tasks,
            IngestionOptions::default(),
            Limits { max_bytes: 1 << 30 },
            &collector,
        )
        .err()
        .expect("refused");
        assert!(
            error.to_string().contains("multiples of their width"),
            "{error}"
        );
    }

    /// One sample of `metric` a second from `from_s` through `to_s`.
    fn samples_of(metric: &str, from_s: i64, to_s: i64) -> Vec<RawSample> {
        let series = asap_storage_engine::intern_pairs(&[("__name__", metric), ("job", "a")]);
        (from_s..=to_s)
            .map(|s| RawSample {
                labels: series,
                timestamp_ms: s * 1000,
                value: 1.0,
            })
            .collect()
    }

    /// `max_over_time(a[10m])` every 61 s plans a 1 s chain of `a` with a
    /// 60 s level over it; `max_over_time(b[10m])` every 60 s puts its own
    /// 60 s view of `b` in that level's group. Samples of `b` alone start
    /// the level's group while the chain of `a` has none: its windows hold
    /// no rows, and the level stores its windows rather than failing each
    /// one. Once `a` comes, no view keeps rows past its retention. In push
    /// mode and on the window path.
    #[tokio::test]
    async fn a_group_reading_a_group_with_no_samples_yet_stores_its_windows() {
        // Built as samples arrive is the production default; when the
        // window closes too.
        for as_samples_arrive in [true, false] {
            let plan = plan_of(
                &[
                    ("max_over_time(a[10m])", 61_000),
                    ("max_over_time(b[10m])", 60_000),
                ],
                &["a", "b"],
            );
            let retention_ms: HashMap<PhysicalASAPNodeId, i64> = plan
                .materialized_views()
                .unwrap()
                .iter()
                .map(|view| {
                    let margin_ms = IngestionOptions::default().view_retention_margin_ms;
                    (
                        view.node_id,
                        asap_storage_engine::kept_ms(view).saturating_add(margin_ms as i64),
                    )
                })
                .collect();
            let engine = engine_with(16);
            let installed = installed_plan(1, plan, as_samples_arrive);
            let threads = engine.install(&installed).unwrap();
            let running = engine.installed().unwrap();
            assert_eq!(running.try_ingest(samples_of("b", 1, 600)), Ok(None));
            running.advance_watermark(600_000).await.unwrap();
            let stats = running.stats();
            assert_eq!(stats.windows_failed, 0, "{stats:?}");
            let stored = || running.shared.view_writer.published().rows();
            assert_eq!(
                stored().len(),
                retention_ms.len(),
                "every view stores windows"
            );
            let mut both = samples_of("a", 601, 1200);
            both.extend(samples_of("b", 601, 1200));
            assert_eq!(running.try_ingest(both), Ok(None));
            running.advance_watermark(1_200_000).await.unwrap();
            let stats = running.stats();
            assert_eq!(stats.windows_failed, 0, "{stats:?}");
            // No view keeps windows past its retention: the level commits, so
            // it no longer holds the chain's.
            for (view, windows) in stored() {
                let (start, end) = windows[0].0;
                let kept = retention_ms[&view] / (end - start) + 1;
                assert!(
                    windows.len() as i64 <= kept,
                    "view {view}: {} windows",
                    windows.len()
                );
            }
            threads.stop();
        }
    }
}
