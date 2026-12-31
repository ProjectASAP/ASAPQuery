//! How the engines parallelize an installed plan: the parallelism plan the
//! planner's parallelism phase decides after plan selection
//! ([`ParallelismPlan`]) and the engines execute. It is decided when a plan
//! is installed, for that deployment's threads, and never written to a file.
//!
//! Two kinds of parallelism, and their mix:
//!
//! - **node parallelism**: the plan's DAG is cut into tasks that run on
//!   different threads; a task waits for the tasks whose outputs it reads;
//! - **data parallelism**: one task's nodes run as several copies, each on
//!   one partition of the data (here: the series with `series_id % copies
//!   == i`), and the copies' outputs meet at a merge point. Inside one
//!   run, an aggregate can split its input rows by group over several
//!   threads (`aggregate_threads`).
//!
//! When a task's states are built (as samples arrive, or when the window
//! closes) is not a kind of parallelism; it is a separate attribute
//! ([`BuildTiming`]).

use crate::plan::physical_asap_dag::PhysicalASAPNodeId;

/// The parallelism of one installed plan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParallelismPlan {
    pub ingest: IngestParallelism,
    pub query: QueryParallelism,
}

/// How the ingest engine runs the plan's materialized views.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IngestParallelism {
    /// Ingest shard threads (`ingest-N`); a sample goes to shard
    /// `series_id % shards`.
    pub shards: u32,
    /// Threads that build tasks when a window closes (`precompute-N`); with
    /// 1, the committer builds them itself.
    pub close_time_workers: u32,
    /// One task per refresh group as executed: the plan's refresh groups,
    /// with order-sensitive views and the source's views cut into tasks of
    /// their own. A task comes after every task it waits for.
    pub tasks: Vec<IngestTask>,
}

/// One refresh group as the ingest engine runs it: its part of the DAG
/// (node parallelism) and how that part runs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IngestTask {
    /// The views one window of the task stores, in the plan's order.
    pub views: Vec<PhysicalASAPNodeId>,
    /// Every node a window's run computes: the views and the nodes below
    /// them, down to the scans or to other tasks' views.
    pub nodes: Vec<PhysicalASAPNodeId>,
    pub data_parallelism: DataParallelism,
    pub built: BuildTiming,
    /// The tasks whose views it reads, by index: a window starts once their
    /// windows up to its end are committed.
    pub waits_for: Vec<usize>,
    /// Some node may carry state from one window to the next: the task's
    /// windows run one at a time, in order.
    pub one_window_at_a_time: bool,
    /// The most threads one grouped aggregate (`SummaryAgg`,
    /// `SummaryMerge`) of a run uses, the run's own included; at least 1.
    /// The rest are close-time workers idle at that moment, so the threads
    /// computing at once stay within `close_time_workers`.
    pub aggregate_threads: u32,
    /// One sentence on why the task is built as it is, for the install log
    /// and the viewer.
    pub reason: String,
}

/// Data parallelism inside one task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DataParallelism {
    /// One copy over every series: some node combines series, or reads
    /// another task's views.
    None,
    /// Every node computes each series alone: `copies` copies, copy `i`
    /// over the series with `series_id % copies == i`, concatenated at the
    /// task's views when the window closes. Built as samples arrive, one
    /// copy per shard; built when the window closes, one per close-time
    /// worker (1 with one thread: nothing to split over).
    BySeries { copies: u32 },
}

/// When a task's states are built.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BuildTiming {
    /// Each shard folds its samples into its copy as they arrive; closing
    /// the window joins the copies.
    AsSamplesArrive,
    /// From the stored raw samples (and other tasks' views), after the
    /// window closes.
    WhenWindowCloses,
    /// By the source before ingest: the task stages the states the source
    /// sends.
    BySource,
}

/// How the query engine runs the plan's queries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryParallelism {
    /// Query worker threads (`query-N`): the most query runs at once;
    /// independent queries queue FIFO.
    pub workers: u32,
    /// Data parallelism by time: a range query's steps run on different
    /// workers, at most this many of one request in flight.
    pub range_steps_in_flight: u32,
    /// The most threads one grouped aggregate (`SummaryAgg`,
    /// `SummaryMerge`) of a run uses, the run's own included; at least 1.
    /// The rest are query workers idle at that moment, so the threads
    /// computing at once stay within `workers`.
    pub aggregate_threads: u32,
    /// Node parallelism: one task per query root and per shared node; a
    /// task comes after every task it waits for. No shared task: every run
    /// computes every node it reads (sharing off).
    pub tasks: Vec<QueryTask>,
}

/// One query run as the query engine runs it: its part of the DAG.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryTask {
    /// The node the run outputs: a query root, or a shared node.
    pub output: PhysicalASAPNodeId,
    /// Every node the run computes ([`DagInputs::query_run`](crate::plan::physical_asap_dag::DagInputs::query_run)): the output and the
    /// nodes below it, not passing materialized views or other tasks'
    /// shared outputs, in id order.
    pub nodes: Vec<PhysicalASAPNodeId>,
    /// A query-time `OneEvaluation` node several queries' runs read:
    /// computed once per evaluation time by the first run that reads it;
    /// the others wait for it (single flight).
    pub shared: bool,
    /// The shared tasks whose outputs the run reads, by index: the edges
    /// the cut crosses.
    pub waits_for: Vec<usize>,
}
