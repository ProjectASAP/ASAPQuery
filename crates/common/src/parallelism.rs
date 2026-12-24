//! How the engines parallelize an installed plan: the parallelism plan the
//! planner decides ([`ParallelismPlan`]) and the engines execute.
//!
//! Two kinds of parallelism, and their mix:
//!
//! - **node parallelism**: the plan's DAG is cut into tasks that run on
//!   different threads; a task waits for the tasks whose outputs it reads;
//! - **data parallelism**: one task's nodes run as several copies, each on
//!   one partition of the data (here: the series with `series_id % copies
//!   == i`), and the copies' outputs meet at a merge point.
//!
//! When a task's states are built (as samples arrive, or when the window
//! closes) is not a kind of parallelism; it is a separate attribute
//! ([`BuildTiming`]).

use asap_types::ir::operator::arguments::Source;
use asap_types::ir::operator::{mergeability, Mergeability, PartitionKey};
use asap_types::ir::schema::{Schema, PROMQL_SERIES_IDENTITY};
use asap_types::ir::{ASAPOp, NonASAPOp, Operator};
use asap_types::plan::physical_asap_dag::PhysicalASAPNodeId;

/// The parallelism of one installed plan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParallelismPlan {
    pub ingest: IngestParallelism,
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
    /// with order-sensitive views and collector views cut into tasks of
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
    /// By the collector: the task stages the collector's states.
    ByCollector,
}

/// Whether `operator` (of output `schema`) computes each series' rows from
/// that series' input rows alone, so a copy over a subset of the series
/// yields exactly those series' rows. The one rule the planner splits a task
/// by series with and the ingest engine checks a plan's `BySeries` tasks
/// against.
///
/// ASAPPlanner's mergeability by series must be `Concatenate` (so no node
/// whose scalar expressions read another operator's output is split), and
/// the operator one of a narrower list, as before mergeability existed: a
/// `Scan` of a time series that keeps the series identity (the column copies
/// are partitioned by), a `Filter`, and a per-entity summary build.
/// Mergeability also concatenates other operators (`TimeRange`, a
/// per-series `Aggregate`, `SummaryMergeWindows`, …); those stay unsplit
/// (#1020).
pub fn computes_each_series_alone<C>(operator: &Operator<C>, schema: &Schema) -> bool {
    let listed = match operator {
        Operator::NonASAP(NonASAPOp::Scan {
            source: Source::TimeSeries { .. },
            schema,
            ..
        }) => schema
            .fields
            .iter()
            .any(|field| field.name == PROMQL_SERIES_IDENTITY),
        Operator::NonASAP(NonASAPOp::Filter { .. })
        | Operator::ASAP(ASAPOp::SummaryAgg { .. } | ASAPOp::SummaryTumblingWindowChain { .. }) => {
            true
        }
        _ => false,
    };
    listed && mergeability(operator, schema, PartitionKey::BySeries) == Mergeability::Concatenate
}

/// Whether `operator` may carry state from one window's run to the next,
/// so the task holding it runs its windows one at a time, in order. The
/// one rule the planner sets `one_window_at_a_time` by and the ingest
/// engine checks it against. Conservative: only operators known to compute
/// from the run's own inputs are not; any operator added later is, until
/// classified. Mergeability does not answer this (a split into whole
/// windows is not its by-time partition). `SummaryMergeWindows` is among the
/// operators not classified, so a window chain's wider levels run one
/// window at a time (#1016).
pub fn carries_state_across_windows<C>(operator: &Operator<C>) -> bool {
    match operator {
        Operator::NonASAP(_) => false,
        Operator::ASAP(
            ASAPOp::SummaryAgg { .. }
            | ASAPOp::SummaryEstimate { .. }
            | ASAPOp::FinalizeExactAccumulator { .. }
            | ASAPOp::EvaluatePopulation { .. }
            | ASAPOp::SummaryMerge { .. }
            | ASAPOp::SummaryTumblingWindowChain { .. },
        ) => false,
        // `MaintainPopulation` maintains membership over time; the others
        // are reserved and not implemented.
        _ => true,
    }
}

#[cfg(test)]
mod tests {
    use asap_types::ir::scalar::CompareOpKind;
    use asap_types::ir::schema::{DataType, Field};
    use asap_types::ir::{ExprSemantics, Predicate, ScalarExpr};

    use super::*;

    /// A filter whose predicate reads another operator's whole output
    /// (`x > scalar(y)`) is not split by series: a copy would see only its
    /// own series of `y`. The same filter with a plain predicate is.
    #[test]
    fn a_filter_reading_another_operator_is_not_split_by_series() {
        let schema = Schema::new(vec![Field::plain("value", DataType::Float64, false)]);
        let filter = |right: ScalarExpr<usize>| {
            Operator::NonASAP(NonASAPOp::Filter {
                pred: Predicate(ScalarExpr::Compare {
                    left: Box::new(ScalarExpr::Column(0)),
                    op: CompareOpKind::Gt,
                    right: Box::new(right),
                    semantics: ExprSemantics::Promql,
                }),
                child: 0,
            })
        };
        assert!(!computes_each_series_alone(
            &filter(ScalarExpr::PromqlScalarFromVector(1)),
            &schema
        ));
        assert!(computes_each_series_alone(
            &filter(ScalarExpr::Column(0)),
            &schema
        ));
    }
}
