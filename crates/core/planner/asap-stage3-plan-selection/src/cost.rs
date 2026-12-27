//! The objective's coefficients
//! (`docs/design/planner/concepts/memo-groups-properties-requirements.md`,
//! sections 3 and 5, "Cost and retention") under cost model 1, from
//! `asap-cost`: per execution of a candidate in a context
//! ([`crate::selectable`]), per edge in a context, and per amount a
//! candidate retains:
//!
//! $$\sum_v W^{\mathrm{mat}}_v x^{\mathrm{mat}}_v + \sum_{\kappa,v}
//! \rho_\kappa c_{\kappa,v} x_{\kappa,v} + \sum_{\kappa,u,c,i}
//! \rho_\kappa c_{\kappa,u,c,i} y_{\kappa,u,c,i} + \sum_v \pi_v h_v + \sum_s
//! r_s,$$
//!
//! less the request overhead every plan pays (`crate::select_plan` adds
//! it). Each candidate is costed as
//! one plan node ([`candidate_node`],
//! [`asap_cost::node_resource_usage_and_cost`]) over a baseline of each
//! input: the most any producer it may read (on its admissible edges)
//! outputs (rows, bytes and, for a state, its θ), at its execution's rate
//! $\rho_\kappa$ ([`executions_per_second`]). That does not depend on the
//! producers chosen. An ingestion-time consumer reads one batch of raw
//! data, also from a `Scan` materialized at ingestion time
//! ([`reads_one_batch_of`]). The part of a consumer's cost that changes
//! with the producer read is on the edge: $\rho_\kappa c_{\kappa,u,c,i}$ is
//! the consumer's cost in $\kappa$ with input $i$ read from $u$'s own
//! output, minus its own. It is exact when a consumer's cost changes with
//! one input's producer only (every consumer of a state reads one state
//! input). Every state candidate has its own θ (a merge, a `TimeRange` over
//! a chain carry the θ of the states they read, and may read only
//! producers with it), so the baseline over its admissible producers is
//! that θ's.
//!
//! A query-time `Scan` that is not materialized has one consumer per
//! context, and reads in each run what that consumer reads back in one
//! run ([`edge_scan_read_ms`]): that read is on the edge to the consumer,
//! a scan's read cost on its edges. A materialized one (`OneEvaluation`,
//! shared within a context) reads the most any consumer it may have in
//! the context reads, a constant of the execution: exact when that
//! consumer is selected.
//!
//! A candidate that retains time-indexed rows
//! (`PhysicalASAPDAGNode::retains_rows`) is costed retaining the most its
//! consumers read back ([`edge_retention_need_ms`]), the largest $h_v$ (R)
//! allows. Retention is linear in that amount: $\pi_v$ is what retaining
//! one more output (a window, or a second) costs there, and $W^{\mathrm{mat}}_v$ of a
//! materialized candidate is its cost less $\pi_v h_v$. A query-time
//! scan's retention is raw data, on disk or in memory as the data plane
//! keeps it, kept once per source for the selected scan that keeps the
//! most: $r_s \ge \pi_v h_v$
//! ([`asap_cost::raw_data_cost_per_second`]). A candidate one of whose
//! consumers reads it unbounded (a `Scan` read whole, a `TimeShift`
//! anchored with `@`) has no $h_v$: it is costed retaining everything.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use asap_cost::node::analytical::AnalyticalCostError;
use asap_cost::plan::execution_demand::{
    context_executions_per_second, executions_per_second as rate_of_materialized,
    refreshed_once_window_ms,
};
use asap_cost::{
    free_variable_selection_of_scan, keep_columns_restricted_in, node_resource_usage_and_cost,
    output_interval_ms, raw_data_cost_per_second, AnswerCache, CachedViewWindows, CostInputs,
    FreeVariableSelectionOfScan, NodeResourceUsageAndCost, ProducerOutput, RawRowsShortOfRange,
};
use asap_types::ir::operator::Source;
use asap_types::ir::properties::ExecutionTiming;
use asap_types::ir::{NonASAPOp, Operator};
use asap_types::plan::materialized_view;
use asap_types::plan::physical_asap_dag::{
    PhysicalASAPDAGNode, PhysicalASAPNodeId, PhysicalASAPOperatorPayload,
};
use asap_types::plan::{EvaluationGrid, Lifetime, PhysicalCandidateId, StorageMedium};
use asap_types::stages::{
    queries_of_context, ExecutionContext, Memo, MemoGroupId, PhysicalASAPMemoCandidates,
    PhysicalEdgeId,
};
use asap_types::workload::bounds::source_name;
use asap_types::workload::{DataWorkload, FreeVariable, QueryWorkloadEntry};

use crate::plan::candidate_node;
use crate::resident_windows::{resident_reads, ResidentRead};
use crate::retention::{
    edge_retention_need_ms, edge_scan_read_ms, least_retention_ms_per_execution, ms_to_seconds,
};
use crate::selectable::{read_need, Execution, ReadBack, Reader, SelectableExecutions};

/// The objective's coefficients
/// (`docs/design/planner/concepts/memo-groups-properties-requirements.md`,
/// section 5, "Cost and retention"), per second.
#[cfg_attr(test, derive(Default))]
pub(crate) struct ExecutionCosts {
    /// $\rho_\kappa c_{\kappa,v}$ of each execution, $W^{\mathrm{mat}}_v$
    /// of an execution in `Materialized(v)`, by position in
    /// `SelectableExecutions::executions`; or why `asap-cost` could not
    /// cost it (the MILP leaves it out).
    pub(crate) per_execution: Vec<Result<f64, String>>,
    /// Each execution's share at the largest retention its readers may
    /// need (`per_execution` before $\pi_v h_v$ is taken off): what the
    /// latency rows read, whose coefficients cannot depend on $h_v$.
    pub(crate) per_execution_at_largest_retention: Vec<Result<f64, String>>,
    /// $\rho_\kappa c_{\kappa,u,c,i}$ of each edge, by position in
    /// `SelectableExecutions::edges`; `None` when it could not be costed
    /// (the MILP leaves it out).
    pub(crate) per_edge: Vec<Option<f64>>,
    /// $\pi_v$, the cost per second of each second retained, of each
    /// candidate that retains rows (`PhysicalASAPDAGNode::retains_rows`)
    /// only within a bound: it has $h_v$ and constraint (R). One whose
    /// consumer reads it unbounded is costed retaining everything.
    pub(crate) retention_cost_per_retained_second: BTreeMap<PhysicalCandidateId, f64>,
    /// $\operatorname{need}_{\kappa,u,c,i}$ in ms of each edge, by position
    /// in `SelectableExecutions::edges` ([`edge_retention_need_ms`]);
    /// `None` when its producer retains no rows or the edge reads it
    /// unbounded.
    pub(crate) retention_need_ms_per_edge: Vec<Option<u64>>,
    /// Per candidate that retains rows, its output interval Δ in ms
    /// (`asap_cost::output_interval_ms`; a chain's window, the window an
    /// ingestion-time view maintains, else a second): a store always keeps a
    /// stored result's newest output whatever its retention, so a selected
    /// one retains at least Δ, as `plan_cost` charges at least one retained
    /// output ([`Self::retention_ms_for_need`]). Example: an ingestion-time
    /// chain of 60 s windows read only at its newest window retains 60 s,
    /// not 0.
    pub(crate) newest_output_retention_ms: BTreeMap<PhysicalCandidateId, u64>,
    /// The least retention, in ms, over each execution's costed reads
    /// ([`Self::retention_ms_for_need`] of each), by position in
    /// `SelectableExecutions::executions` ([`least_retention_ms_per_execution`]).
    pub(crate) least_retention_ms_per_execution: Vec<Option<u64>>,
    /// The source of each query-time `Scan`: its retention is raw data on
    /// disk, which a plan keeps once per source for the selected scan that
    /// keeps the most, as `plan_cost` charges it ($r_s$).
    pub(crate) raw_data_source: BTreeMap<PhysicalCandidateId, Source>,
    /// Each read of a query-time `Scan` without $h_v$, or whose raw data
    /// kept is not linear in its retention, with what that read alone keeps.
    /// The second keeps `min(rows per second × retention, rows the source
    /// holds)` (`asap_cost`), so its $\pi_v$ is 0. The raw data of both is
    /// charged per read, $r_s \ge d_e w_e$ for the read's edge or output $w_e$.
    ///
    /// Also each read of raw rows that builds columns
    /// (`NodeResourceUsageAndCost::column_build`), charged in the same way.
    pub(crate) charged_once_per_source: Vec<ChargedRead>,
    /// Each read of a store without $h_v$ ([`StoreRead`]).
    pub(crate) reads_of_stores_without_bound: Vec<StoreRead>,
    /// Each query-time computation not offered because it would read
    /// fewer raw rows than arrive over its range
    /// ([`AnalyticalCostError::FewerSourceRowsThanItsRange`]), with that
    /// shortfall: reported as `PruneReason::ReadsFewerSourceRowsThanItsRange`.
    pub(crate) short_of_source_rows: BTreeMap<PhysicalCandidateId, RawRowsShortOfRange>,
    /// Under the data plane's window cache, each read of an in-memory
    /// ingestion-time view's execution with the windows it keeps resident
    /// in memory ([`resident_reads`]); empty without the cache.
    pub(crate) resident_reads: Vec<ResidentRead>,
    /// Per such view, the quantity of one window resident in memory: the
    /// memory cost per second of its bytes (cost model 1, over each read's
    /// mean resident windows), or its bytes (peak memory, over each read's
    /// most); absent for the other quantities. The view's execution and
    /// $\pi_v$ charge its retained windows as disk.
    pub(crate) per_resident_window: BTreeMap<PhysicalCandidateId, f64>,
    /// The bytes of results each execution keeps after its evaluation times
    /// (`DataPlaneExecution::kept_query_time_results`; in its
    /// `per_execution` already), by position in
    /// `SelectableExecutions::executions`; empty without them.
    pub(crate) kept_result_bytes_per_execution: Vec<f64>,
    /// The bytes of each execution's output, its answer to a query output
    /// it answers (`DataPlaneExecution::answer_cache`), by position; empty
    /// without an answer cache.
    pub(crate) answer_bytes_per_execution: Vec<f64>,
    /// The quantity of one byte kept in memory by the data plane's result
    /// and answer caches, and of a cached view's resident windows
    /// ([`Self::per_resident_window`]): the memory cost per byte-second
    /// (cost model 1), 1 (peak memory); `None` for the other quantities.
    pub(crate) per_kept_byte: Option<f64>,
}

impl ExecutionCosts {
    /// The executions that build columns from the raw rows they read, by
    /// position: what one pays for them depends on the plan's other reads.
    pub(crate) fn building_columns(&self, selectable: &SelectableExecutions) -> BTreeSet<usize> {
        let reads = self.charged_once_per_source.iter();
        reads
            .filter(|read| matches!(read.charge, OncePerSource::Columns(_)))
            .filter_map(|read| match read.reader {
                Reader::Edge(position) => Some(selectable.edges()[position].consumer),
                Reader::Output(_) => None,
            })
            .collect()
    }

    /// What candidate `v` retains, in ms, for a read needing `need_ms`: at
    /// least its newest output ([`Self::newest_output_retention_ms`]),
    /// which a store always keeps.
    ///
    /// Example: a chain of 60 s windows read at its newest window (need 0)
    /// retains 60,000 ms; read over the last 5 minutes, 300,000 ms.
    pub(crate) fn retention_ms_for_need(&self, v: PhysicalCandidateId, need_ms: u64) -> u64 {
        self.newest_output_retention_ms
            .get(&v)
            .map_or(need_ms, |&newest_ms| need_ms.max(newest_ms))
    }

    /// $\pi_v h_v$ of candidate `v` retaining `retention_ms`, per second; 0
    /// for a candidate with no retention cost.
    pub(crate) fn retention_cost_per_second(
        &self,
        v: PhysicalCandidateId,
        retention_ms: u64,
    ) -> f64 {
        self.retention_cost_per_retained_second
            .get(&v)
            .map_or(0.0, |per_retained_second| {
                per_retained_second * ms_to_seconds(retention_ms)
            })
    }
}

/// A read of a store kept across evaluations that has no $h_v$, because some
/// consumer could read it whole. A plan retains what its selected readers
/// read, so the store uses the most of what each alone makes it use. Its own
/// share (`ExecutionCosts::per_execution`) is the least of them, and a read
/// uses `quantity_beyond_least` more. Example: raw rows of a day that two queries read
/// 5 and 65 minutes back, and a copy could read whole: the share of 5 minutes,
/// and an hour's more when the second reads it.
#[derive(Debug, Clone)]
pub(crate) struct StoreRead {
    /// The store's execution, by position.
    pub(crate) execution: usize,
    pub(crate) reader: Reader,
    pub(crate) quantity_beyond_least: f64,
}

/// What a plan pays once per source, for the selected read that needs the most.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum OncePerSource {
    /// The raw data query-time scans read.
    RawData(Source),
    /// Building the columns of the source (by name) that reads of raw rows use.
    Columns(String),
}

/// A read of raw rows with what it alone makes a plan pay once per source
/// ([`ExecutionCosts::charged_once_per_source`]).
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ChargedRead {
    /// The execution read, by position in `SelectableExecutions::executions`.
    pub(crate) execution: usize,
    /// The edge or query output that reads it.
    pub(crate) reader: Reader,
    pub(crate) charge: OncePerSource,
    /// In the costed quantity (cost per second, bytes or cores).
    pub(crate) quantity: f64,
}

/// A candidate costed at a rate (`execution_quantities`'s `cost_reading`;
/// its `at_rate` per execution): its own quantity and a query-time scan's
/// raw data kept apart ([`quantity_of`]), the executions per second it
/// was costed at, and the bytes of results it keeps and of its output,
/// which the result and answer caches hold.
struct QuantityAtRate {
    own: f64,
    raw_data: f64,
    /// The source whose columns it builds, and what that takes.
    columns: Option<(String, f64)>,
    per_second: f64,
    kept_result_bytes: f64,
    output_bytes: f64,
}

/// The objective's coefficients of every execution and edge of
/// `selectable` ([`ExecutionCosts`]; module doc). Errs on nothing: what
/// `asap-cost` cannot cost is reported in [`ExecutionCosts::per_execution`]
/// or left out of [`ExecutionCosts::per_edge`].
pub(crate) fn execution_costs(
    physical: &PhysicalASAPMemoCandidates,
    selectable: &SelectableExecutions,
    entries: &[QueryWorkloadEntry],
    data: &DataWorkload,
    cost_inputs: &CostInputs,
) -> ExecutionCosts {
    execution_quantities(
        physical,
        selectable,
        entries,
        data,
        cost_inputs,
        Quantity::CostPerSecond,
    )
}

/// What [`execution_quantities`] attributes to executions, edges and
/// retention, by the rules cost model 1's cost follows: a candidate's
/// `quantity` over its baseline inputs on its execution, the difference
/// a producer makes on the edge, and its retention's share per retained
/// second.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Quantity {
    /// Cost model 1's cost per second.
    CostPerSecond,
    /// The time one run's query-time work takes, in ms (0 at ingestion
    /// time): its CPU time over the operator's
    /// `MeasuredOperationCosts::query_time_speedup`, plus reading from disk.
    QueryMsPerRun,
    /// The CPU time of one run's query-time work, in ms (0 at ingestion
    /// time).
    QueryCpuMsPerRun,
    /// Refresh wall time per window close, in ms (0 at query time).
    RefreshWallMsPerWindow,
    /// CPU core-seconds per second.
    CpuCoreSecondsPerSecond,
    /// Peak memory, in bytes.
    PeakMemoryBytes,
    /// Disk, in bytes, a query-time scan's raw data apart (per source).
    DiskBytes,
}

/// [`execution_costs`] of `quantity` instead of cost model 1's cost
/// ([`Quantity`]). `cost_inputs` must be cost model 1's, which every
/// quantity is costed under (only [`Quantity::CostPerSecond`] reads its
/// prices).
pub(crate) fn execution_quantities(
    physical: &PhysicalASAPMemoCandidates,
    selectable: &SelectableExecutions,
    entries: &[QueryWorkloadEntry],
    data: &DataWorkload,
    cost_inputs: &CostInputs,
    quantity: Quantity,
) -> ExecutionCosts {
    let memo = &physical.logical_candidates.memo;
    // The memo's free variable table: a free variable relation returns its declared rows, and
    // a semi-join with one keeps the heaviest values' share when its free variable
    // holds them, as `plan_cost` reads them.
    let free_variables: Vec<FreeVariable> = memo.free_variables().cloned().collect();
    let count = physical.physical_candidates.len();
    let executions = selectable.executions();
    // Each candidate's node, its inputs numbered 0.. (the ids do not
    // matter to `node_resource_usage_and_cost`), retaining nothing yet.
    let node_retaining = |v: PhysicalCandidateId, retention_ms: Option<u64>| {
        let inputs: Vec<PhysicalASAPNodeId> = (0..physical.input_count(v)).collect();
        let mut node = candidate_node(physical, v, v.0, &inputs);
        node.retention_ms = retention_ms;
        node
    };
    let unretained_nodes: Vec<PhysicalASAPDAGNode> = (0..count)
        .map(|v| node_retaining(PhysicalCandidateId(v), None))
        .collect();
    let retains_rows: Vec<bool> = unretained_nodes
        .iter()
        .map(PhysicalASAPDAGNode::retains_rows)
        .collect();
    let query_time_scan: Vec<bool> = (0..count)
        .map(|v| physical.is_query_time_scan(PhysicalCandidateId(v)))
        .collect();
    let producer_of = |position: usize| {
        let edge = selectable.edges()[position];
        (edge.edge, executions[edge.producer].candidate)
    };
    // Each edge's need, computed once per edge of the physical memo: an
    // edge is read in every context it is selectable in.
    let mut need_ms_of_edge: HashMap<PhysicalEdgeId, Option<u64>> = HashMap::new();
    let retention_need_ms_per_edge: Vec<Option<u64>> = (0..selectable.edges().len())
        .map(|position| {
            let (edge, u) = producer_of(position);
            if !retains_rows[u.0] {
                return None;
            }
            *need_ms_of_edge.entry(edge).or_insert_with(|| {
                edge_retention_need_ms(physical, selectable.retained_span_ms_of_query(), edge)
            })
        })
        .collect();
    // Δ of each candidate that retains rows, the newest output a store
    // always keeps (`ExecutionCosts::newest_output_retention_ms`).
    let newest_output_retention_ms: BTreeMap<PhysicalCandidateId, u64> = (0..count)
        .filter(|&v| retains_rows[v])
        .map(PhysicalCandidateId)
        .map(|v| {
            let node = &unretained_nodes[v.0];
            let window_ms = match node.output_state.timing {
                ExecutionTiming::IngestionTime => ingestion_window_ms(physical, v),
                ExecutionTiming::QueryTime => None,
            };
            (v, output_interval_ms(&node.payload, window_ms))
        })
        .collect();
    // The most any consumer of each candidate that retains rows reads back
    // ($h_v$ at its largest), at least its newest output: `None` when one
    // reads it unbounded.
    let mut most_read_ms: BTreeMap<PhysicalCandidateId, Option<u64>> = newest_output_retention_ms
        .iter()
        .map(|(&v, &newest_ms)| (v, Some(newest_ms)))
        .collect();
    // A reader that could read raw rows whole cannot be costed when their source
    // does not say how many it holds: it is left out, not the rows it would read.
    let cannot_be_read_whole: Vec<bool> = (0..count)
        .map(|v| {
            retains_rows[v] && raw_rows_of_unknown_number(physical, PhysicalCandidateId(v), data)
        })
        .collect();
    let left_out = |position: usize| {
        let (_, u) = producer_of(position);
        cannot_be_read_whole[u.0] && retention_need_ms_per_edge[position].is_none()
    };
    for (index, reader, need_ms) in selectable.reads_back(&retention_need_ms_per_edge) {
        if matches!(reader, Reader::Edge(position) if left_out(position)) {
            continue;
        }
        if let Some(most) = most_read_ms.get_mut(&executions[index].candidate) {
            *most = most.zip(need_ms).map(|(most, need)| most.max(need));
        }
    }
    // How far back a query-time `Scan` reads for the consumer of each edge
    // out of it, in one run (`None`: read whole): as far as that consumer
    // needs, for one kept across evaluations as far as any reader above may.
    let mut scan_read_ms_of_edge: HashMap<PhysicalEdgeId, Option<u64>> = HashMap::new();
    let scan_read_ms_per_edge: Vec<Option<Option<u64>>> = (0..selectable.edges().len())
        .map(|position| {
            let (edge, u) = producer_of(position);
            query_time_scan[u.0].then(|| match selectable.read_need(position) {
                Some(need) => need.ms(),
                None => *scan_read_ms_of_edge
                    .entry(edge)
                    .or_insert_with(|| edge_scan_read_ms(physical, edge)),
            })
        })
        .collect();
    // Each query-time `Scan`'s read for its baseline output (what its
    // consumers' baselines read): the most any of its consumers reads.
    let mut baseline_scan_read_ms: BTreeMap<PhysicalCandidateId, Option<u64>> = (0..count)
        .filter(|&v| query_time_scan[v])
        .map(|v| (PhysicalCandidateId(v), Some(0)))
        .collect();
    // A query-time `Scan`'s read per execution: one that is not
    // materialized has one reader per context, and its read is on the edge
    // to it (0 here); one materialized, shared by its readers, reads the
    // most any of them reads in one run.
    let mut execution_read_ms: Vec<Option<u64>> = executions
        .iter()
        .map(|execution| query_time_scan[execution.candidate.0].then_some(0))
        .collect();
    for (position, read_ms) in scan_read_ms_per_edge.iter().enumerate() {
        let Some(read_ms) = read_ms.filter(|_| !left_out(position)) else {
            continue;
        };
        let producer = selectable.edges()[position].producer;
        let u = executions[producer].candidate;
        let most = baseline_scan_read_ms
            .get_mut(&u)
            .expect("a query-time scan");
        *most = most.zip(read_ms).map(|(most, read)| most.max(read));
        if physical.physical_candidates[u.0]
            .physical_properties
            .is_materialized()
        {
            let of_execution = &mut execution_read_ms[producer];
            *of_execution = of_execution.zip(read_ms).map(|(most, read)| most.max(read));
        }
    }
    // The length of a shared one, and of a node that reads what its readers
    // read, which reads as much of raw rows kept at ingestion time.
    for (execution, read_ms) in executions.iter().zip(&mut execution_read_ms) {
        if let Some(read) = execution.read_back {
            *read_ms = read.ms();
        }
    }
    let baseline_scan_read_of =
        |v: PhysicalCandidateId| baseline_scan_read_ms.get(&v).copied().flatten();
    let nodes: Vec<PhysicalASAPDAGNode> = unretained_nodes
        .into_iter()
        .enumerate()
        .map(|(v, mut node)| {
            node.retention_ms = most_read_ms.get(&PhysicalCandidateId(v)).copied().flatten();
            node
        })
        .collect();
    // Each group's expression as a payload, for its logical output.
    let group_payloads: Vec<PhysicalASAPOperatorPayload> = memo
        .groups()
        .iter()
        .map(|group| group.expression.map_children(|input| input.0 as usize))
        .collect();
    let mut candidates_of_group: Vec<Vec<PhysicalCandidateId>> =
        vec![Vec::new(); memo.groups().len()];
    for (v, candidate) in physical.physical_candidates.iter().enumerate() {
        candidates_of_group[candidate.logical_candidate_id.group.0 as usize]
            .push(PhysicalCandidateId(v));
    }
    let order = memo
        .topological_order()
        .unwrap_or_else(|| (0..memo.groups().len() as u32).map(MemoGroupId).collect());
    // A candidate's quantity as `node` over `inputs` at `per_second`
    // executions per second ([`QuantityAtRate`]), a query-time `Scan`
    // reading `scan_read_ms` per execution.
    // `evaluation_grid`: the grid of the context it runs in, which a
    // `TimeRangeCover`'s windows are averaged over.
    let cost_reading =
        |v: PhysicalCandidateId,
         node: &PhysicalASAPDAGNode,
         inputs: &[ProducerOutput<'_>],
         per_second: f64,
         scan_read_ms: Option<u64>,
         evaluation_grid: Option<EvaluationGrid>,
         free_variable_selection: Option<FreeVariableSelectionOfScan<'_>>| {
            cost_node(
                physical,
                v,
                node,
                inputs,
                per_second,
                scan_read_ms,
                evaluation_grid,
                data,
                cost_inputs,
                &free_variables,
                free_variable_selection,
            )
            .map_err(|error| error.to_string())
            .and_then(|usage| {
                let (own, raw_data) = quantity_of(quantity, &usage, node, cost_inputs)?;
                Ok(QuantityAtRate {
                    own,
                    raw_data,
                    columns: columns_built(quantity, &usage, cost_inputs),
                    per_second,
                    kept_result_bytes: usage.kept_result_bytes,
                    output_bytes: usage.output_facts.statistics.bytes as f64,
                })
            })
        };
    // The evaluation grid of a context, which a cover's windows are
    // averaged over; `None` for a context not on one evaluation grid.
    let context_grid = |context| match selectable.context(context) {
        ExecutionContext::Evaluation { grid } => Some(grid),
        _ => None,
    };
    let cost = |v: PhysicalCandidateId,
                node: &PhysicalASAPDAGNode,
                inputs: &[ProducerOutput<'_>],
                per_second: f64| {
        cost_reading(
            v,
            node,
            inputs,
            per_second,
            baseline_scan_read_of(v),
            None,
            None,
        )
    };
    // Each candidate's usage of one computation (what it outputs does not
    // depend on how often it runs) over its baseline inputs.
    let mut usage: Vec<Option<Result<NodeResourceUsageAndCost<'_>, String>>> =
        (0..count).map(|_| None).collect();
    let mut baseline: Vec<Option<Vec<ProducerOutput<'_>>>> = vec![None; count];
    let mut short_of_source_rows = BTreeMap::new();
    for group in &order {
        for &v in &candidates_of_group[group.0 as usize] {
            baseline[v.0] = baseline_inputs(memo, physical, &group_payloads, &nodes, &usage, v);
            usage[v.0] = Some(match &baseline[v.0] {
                Some(inputs) => cost_node(
                    physical,
                    v,
                    &nodes[v.0],
                    inputs,
                    1.0,
                    baseline_scan_read_of(v),
                    None,
                    data,
                    cost_inputs,
                    &free_variables,
                    None,
                )
                .map_err(|error| {
                    // A query-time computation over too few raw rows is
                    // reported by name (`PruneReason`), not as uncostable.
                    if let AnalyticalCostError::FewerSourceRowsThanItsRange {
                        rows,
                        rows_in_range,
                        ..
                    } = error
                    {
                        short_of_source_rows.insert(
                            v,
                            RawRowsShortOfRange {
                                rows,
                                rows_in_range,
                            },
                        );
                    }
                    error.to_string()
                }),
                None => Err("an input has no costable producer".to_string()),
            });
        }
    }
    // Producer `u`'s output at `evaluation_grid` when it is a
    // `TimeRangeCover` (its windows, and so its rows, depend on the grid it
    // runs on); `None` for any other producer, whose baseline output holds.
    let cover_output_at = |u: PhysicalCandidateId, evaluation_grid: Option<EvaluationGrid>| {
        if !matches!(
            physical.operator(u),
            asap_types::ir::Operator::NonASAP(asap_types::ir::NonASAPOp::TimeRangeCover { .. })
        ) {
            return None;
        }
        evaluation_grid?;
        let usage = cost_node(
            physical,
            u,
            &nodes[u.0],
            baseline[u.0].as_ref()?,
            1.0,
            None,
            evaluation_grid,
            data,
            cost_inputs,
            &free_variables,
            None,
        )
        .ok()?;
        Some(usage.producer_output(&nodes[u.0].payload, &nodes[u.0].output_schema))
    };
    // What each candidate that outputs what its readers read
    // (`outputs_what_its_readers_read`) outputs at each length they may
    // read, producers first: a `Scan` its rows; any other over its inputs at
    // the length it needs of them, the largest of its candidates', as the
    // baseline.
    let mut lengths: BTreeMap<PhysicalCandidateId, BTreeSet<ReadBack>> = BTreeMap::new();
    for (position, edge) in selectable.edges().iter().enumerate() {
        if let Some(need) = selectable.read_need(position) {
            let producer = executions[edge.producer];
            let of_producer = lengths.entry(producer.candidate).or_default();
            of_producer.insert(producer.read_back.unwrap_or(need));
        }
    }
    let mut output_by_length: BTreeMap<(PhysicalCandidateId, ReadBack), ProducerOutput<'_>> =
        BTreeMap::new();
    let producers_first = order
        .iter()
        .flat_map(|group| &candidates_of_group[group.0 as usize]);
    for &u in producers_first {
        for &read in lengths.get(&u).into_iter().flatten() {
            let Some(mut inputs) = baseline[u.0].clone() else {
                continue;
            };
            for (i, input) in inputs.iter_mut().enumerate() {
                let at_length = physical
                    .admissible_edges_into(u, i)
                    .iter()
                    .filter_map(|&edge| {
                        let need = read_need(physical, u, Some(read), edge);
                        let producer = physical.edge(edge).producer_candidate_id;
                        let of_length = |read| output_by_length.get(&(producer, read));
                        of_length(need).or_else(|| of_length(read))
                    })
                    .max_by_key(|output| output.output_facts.statistics.bytes);
                if let Some(largest) = at_length {
                    *input = largest.clone();
                }
            }
            let costed = cost_node(
                physical,
                u,
                &nodes[u.0],
                &inputs,
                1.0,
                read.ms(),
                None,
                data,
                cost_inputs,
                &free_variables,
                None,
            );
            if let Ok(usage) = costed {
                let output = usage.producer_output(&nodes[u.0].payload, &nodes[u.0].output_schema);
                output_by_length.insert((u, read), output);
            }
        }
    }
    // `v`'s baseline inputs, each cover among them as it runs at
    // `evaluation_grid` (the largest of its candidates', as the baseline).
    let inputs_at = |v: PhysicalCandidateId, evaluation_grid: Option<EvaluationGrid>| {
        let mut inputs = baseline[v.0].clone()?;
        for (i, input) in inputs.iter_mut().enumerate() {
            let at_grid: Vec<ProducerOutput<'_>> = physical
                .admissible_edges_into(v, i)
                .iter()
                .filter_map(|&edge| {
                    cover_output_at(physical.edge(edge).producer_candidate_id, evaluation_grid)
                })
                .collect();
            if let Some(largest) = at_grid
                .into_iter()
                .max_by_key(|output| output.output_facts.statistics.bytes)
            {
                *input = largest;
            }
        }
        Some(inputs)
    };
    // Each execution costed at its rate, over its baseline inputs (covers
    // at its context's grid).
    let at_rate: Vec<Result<QuantityAtRate, String>> = executions
        .iter()
        .zip(&execution_read_ms)
        .map(|(&execution, &read_ms)| {
            let v = execution.candidate;
            if let Some(Err(error)) = &usage[v.0] {
                return Err(error.clone());
            }
            let per_second = executions_per_second(
                physical,
                entries,
                selectable,
                execution,
                cost_inputs.data_plane_execution.answer_cache,
                cost_inputs.non_repeating_query_horizon_seconds,
                cost_inputs.plan_lifetime_seconds,
            )?;
            // A context on one grid charges a cover its windows there.
            let evaluation_grid = context_grid(execution.context);
            let inputs =
                inputs_at(v, evaluation_grid).ok_or("it reads a group on a cycle of candidates")?;
            cost_reading(
                v,
                &nodes[v.0],
                &inputs,
                per_second,
                read_ms,
                evaluation_grid,
                None,
            )
        })
        .collect();
    // The one execution of each candidate materialized across evaluations,
    // by position.
    let own_execution: BTreeMap<PhysicalCandidateId, usize> = executions
        .iter()
        .enumerate()
        .filter(|(_, execution)| {
            physical.physical_candidates[execution.candidate.0]
                .physical_properties
                .is_across_evaluations()
        })
        .map(|(index, execution)| (execution.candidate, index))
        .collect();
    // π_v of a candidate retaining rows every consumer reads within a bound:
    // what one more Δ ms of retention (one more output; a retention is a
    // whole number of outputs) costs, per second retained, at its
    // retention's largest; its whole own cost when it is materialized, its
    // raw data kept for a query-time scan (each of its runs reads what
    // it reads at that retention, ρ_κ c_{κ,v}).
    let mut retention_cost_per_retained_second = BTreeMap::new();
    for (&v, &most_read_ms) in &most_read_ms {
        let Some(most_read_ms) = most_read_ms else {
            continue;
        };
        let delta_ms = newest_output_retention_ms[&v];
        let longer = node_retaining(v, Some(most_read_ms + delta_ms));
        let delta_seconds = ms_to_seconds(delta_ms);
        let per_retained_second = match physical.physical_candidates[v.0]
            .physical_properties
            .is_across_evaluations()
        {
            true => own_execution.get(&v).and_then(|&index| {
                let &QuantityAtRate {
                    own,
                    raw_data,
                    per_second,
                    ..
                } = at_rate[index].as_ref().ok()?;
                let inputs = baseline[v.0].as_ref()?;
                let longer = cost(v, &longer, inputs, per_second).ok()?;
                Some((longer.own + longer.raw_data - own - raw_data) / delta_seconds)
            }),
            false => usage[v.0]
                .as_ref()
                .and_then(|usage| usage.as_ref().ok())
                .and_then(|_| {
                    let inputs = baseline[v.0].as_ref()?;
                    let raw_data = cost(v, &nodes[v.0], inputs, 1.0).ok()?.raw_data;
                    let longer_raw_data = cost(v, &longer, inputs, 1.0).ok()?.raw_data;
                    Some((longer_raw_data - raw_data) / delta_seconds)
                }),
        };
        if let Some(per_retained_second) = per_retained_second {
            retention_cost_per_retained_second.insert(v, per_retained_second.max(0.0));
        }
    }
    // What each read of a store without $h_v$ alone makes it use
    // ([`StoreRead`]).
    let mut reads_of_stores_without_bound: Vec<StoreRead> = Vec::new();
    let mut least_used_by_store: BTreeMap<usize, f64> = BTreeMap::new();
    for (execution, reader, need_ms) in selectable.reads_back(&retention_need_ms_per_edge) {
        let v = executions[execution].candidate;
        if most_read_ms.get(&v) != Some(&None) || own_execution.get(&v) != Some(&execution) {
            continue;
        }
        let Ok(whole) = &at_rate[execution] else {
            continue;
        };
        let retaining = need_ms.and_then(|need_ms| {
            let node = node_retaining(v, Some(need_ms.max(newest_output_retention_ms[&v])));
            let inputs = baseline[v.0].as_ref()?;
            cost(v, &node, inputs, whole.per_second).ok()
        });
        let used = retaining.as_ref().unwrap_or(whole);
        let used = used.own + used.raw_data;
        let least = least_used_by_store.entry(execution).or_insert(used);
        *least = least.min(used);
        // The least taken off below.
        reads_of_stores_without_bound.push(StoreRead {
            execution,
            reader,
            quantity_beyond_least: used,
        });
    }
    for read in &mut reads_of_stores_without_bound {
        read.quantity_beyond_least -= least_used_by_store[&read.execution];
    }
    // Each query-time scan's source.
    let mut raw_data_source = BTreeMap::new();
    for v in (0..count)
        .filter(|&v| query_time_scan[v])
        .map(PhysicalCandidateId)
    {
        let Some(Ok(scan)) = &usage[v.0] else {
            continue;
        };
        if let Some((source, _)) = scan.raw_scan {
            raw_data_source.insert(v, source.clone());
        }
    }
    // A scan whose raw data is not linear in its retention: the source
    // holds fewer rows than its largest retention keeps by rate, so
    // `π_v h_v` would miss what it keeps. Its `π_v` becomes 0 and each of
    // its reads is charged what that read alone keeps.
    // `retention_ms` `None`: it retains everything.
    let raw_data_at =
        |v: PhysicalCandidateId, retention_ms: Option<u64>, scan_read_ms: Option<u64>| {
            let inputs = baseline[v.0].as_ref()?;
            cost_reading(
                v,
                &node_retaining(v, retention_ms),
                inputs,
                1.0,
                scan_read_ms,
                None,
                None,
            )
            .ok()
            .map(|at_rate| at_rate.raw_data)
        };
    let mut not_linear: HashSet<PhysicalCandidateId> = HashSet::new();
    // A not-linear scan's raw data at its largest retention: what a read
    // is charged when costing it at its own need fails.
    let mut raw_data_at_most_read: BTreeMap<PhysicalCandidateId, f64> = BTreeMap::new();
    for (&v, per_retained_second) in retention_cost_per_retained_second.iter_mut() {
        if !raw_data_source.contains_key(&v) {
            continue;
        }
        let Some(Some(most_read_ms)) = most_read_ms.get(&v).copied() else {
            continue;
        };
        // The raw data's own slope at the largest retention (a scan kept
        // across evaluations also holds its rows in memory, in `π_v` too):
        // linear when it is that slope times the retention.
        let delta_ms = newest_output_retention_ms[&v];
        let scan_read_ms = baseline_scan_read_of(v);
        // Left as costed when its raw data cannot be costed here.
        let (Some(at_most), Some(longer)) = (
            raw_data_at(v, Some(most_read_ms), scan_read_ms),
            raw_data_at(v, Some(most_read_ms + delta_ms), scan_read_ms),
        ) else {
            continue;
        };
        let raw_data_per_retained_second = (longer - at_most) / ms_to_seconds(delta_ms);
        let charged = raw_data_per_retained_second * ms_to_seconds(most_read_ms);
        let linear = raw_data_per_retained_second > 0.0
            && (at_most - charged).abs() <= 1e-9 * at_most.abs().max(charged.abs());
        if !linear {
            *per_retained_second = (*per_retained_second - raw_data_per_retained_second).max(0.0);
            not_linear.insert(v);
            raw_data_at_most_read.insert(v, at_most);
        }
    }
    let mut charged_once_per_source = Vec::new();
    for (execution, reader, need_ms) in selectable.reads_back(&retention_need_ms_per_edge) {
        let v = executions[execution].candidate;
        let without_bound = raw_data_source.contains_key(&v)
            && !retention_cost_per_retained_second.contains_key(&v);
        if !without_bound && (!not_linear.contains(&v) || need_ms.is_none()) {
            continue;
        }
        // What the reader reads in one run: an edge's consumer what it
        // reads back; a query output reads the scan's own rows, nothing
        // back (`read_back_ms` of a root).
        let scan_read_ms = match reader {
            Reader::Edge(position) => scan_read_ms_per_edge[position].flatten(),
            Reader::Output(_) => Some(0),
        };
        let retention_ms = need_ms.map(|need_ms| need_ms.max(newest_output_retention_ms[&v]));
        if let Some(raw_data_kept) =
            raw_data_at(v, retention_ms, scan_read_ms).or(raw_data_at_most_read.get(&v).copied())
        {
            charged_once_per_source.push(ChargedRead {
                execution,
                reader,
                charge: OncePerSource::RawData(raw_data_source[&v].clone()),
                quantity: raw_data_kept,
            });
        }
    }
    // Each execution's own share at its largest retention (no $\pi_v h_v$
    // taken off): a time row's coefficient, an upper bound whatever $h_v$
    // the plan selects, exact when retention does not change the time.
    let per_execution_at_largest_retention: Vec<Result<f64, String>> = executions
        .iter()
        .zip(&at_rate)
        .map(|(execution, at_rate)| {
            let &QuantityAtRate { own, raw_data, .. } = at_rate.as_ref().map_err(Clone::clone)?;
            Ok(match query_time_scan[execution.candidate.0] {
                true => own,
                false => own + raw_data,
            })
        })
        .collect();
    let per_execution: Vec<Result<f64, String>> = executions
        .iter()
        .enumerate()
        .zip(&at_rate)
        .map(|((index, execution), at_rate)| {
            let &QuantityAtRate { own, raw_data, .. } = at_rate.as_ref().map_err(Clone::clone)?;
            let v = execution.candidate;
            if let Some(&least) = least_used_by_store.get(&index) {
                return Ok(least);
            }
            let per_retained_second = retention_cost_per_retained_second.get(&v);
            Ok(if query_time_scan[v.0] {
                // A query-time scan's raw data is charged per source.
                own
            } else if let (Some(per_retained_second), true) = (
                per_retained_second,
                physical.physical_candidates[v.0]
                    .physical_properties
                    .is_across_evaluations(),
            ) {
                let retention_ms =
                    most_read_ms[&v].expect("a candidate with π_v is read within a bound");
                own + raw_data - per_retained_second * ms_to_seconds(retention_ms)
            } else {
                own + raw_data
            })
        })
        .collect();
    // A query that answers with a scan's rows.
    for (query, answering) in selectable.answering() {
        for &execution in answering {
            let scan = query_time_scan[executions[execution].candidate.0];
            let at_rate = at_rate[execution].as_ref().ok().filter(|_| scan);
            if let Some((source, quantity)) = at_rate.and_then(|at_rate| at_rate.columns.clone()) {
                charged_once_per_source.push(ChargedRead {
                    execution,
                    reader: Reader::Output(*query),
                    charge: OncePerSource::Columns(source),
                    quantity,
                });
            }
        }
    }
    let per_edge: Vec<Option<f64>> = selectable
        .edges()
        .iter()
        .enumerate()
        .zip(&scan_read_ms_per_edge)
        .map(|((position, edge), scan_read_ms)| {
            let (consumer, producer) = (edge.consumer, edge.producer);
            let e = physical.edge(edge.edge);
            let (u, c) = (e.producer_candidate_id, e.consumer_candidate_id);
            if left_out(position) {
                return None;
            }
            per_execution[producer].as_ref().ok()?;
            let &QuantityAtRate {
                own,
                raw_data,
                per_second,
                ..
            } = at_rate[consumer].as_ref().ok()?;
            let mut columns = match query_time_scan[u.0] {
                true => at_rate[producer].as_ref().ok()?.columns.clone(),
                false => None,
            };
            let produced = usage[u.0].as_ref()?.as_ref().ok()?;
            // At the consumer's context grid, as its own cost (`at_rate`).
            let evaluation_grid = context_grid(selectable.executions()[consumer].context);
            // A scan that is not materialized reads, in its one consumer's
            // run, what that consumer reads: on this edge. When that
            // consumer is a semi-join with a free variable relation reading it as
            // its left input, the scan reads only the rows the free variable
            // selects, which the consumer passes on
            // ([`asap_cost::free_variable_selection_of_scan`]), as `plan_cost`
            // charges them.
            let unshared_scan_read_ms =
                scan_read_ms.filter(|_| nodes[u.0].lifetime == Lifetime::None);
            // The consumer's node numbers its inputs 0..; input `i` is its
            // candidate's `i`-th child group.
            let free_variable_selection = unshared_scan_read_ms.and_then(|_| {
                free_variable_selection_of_scan(
                    &nodes[u.0],
                    &nodes[c.0].payload,
                    e.input_index_of_consumer,
                    |&input| {
                        let group = **physical.operator(c).children().get(input)?;
                        Some(&group_payloads[group.0 as usize])
                    },
                )
            });
            // The unshared scan, costed once at its rate for this edge's
            // read: its usage (with the free variable's selection, its output is what
            // the consumer reads) and the cost its read adds to its own.
            let scan_on_edge = match unshared_scan_read_ms {
                Some(read_ms) => {
                    let &QuantityAtRate {
                        own: scan_own,
                        per_second: scan_per_second,
                        ..
                    } = at_rate[producer].as_ref().ok()?;
                    let reading = cost_node(
                        physical,
                        u,
                        &nodes[u.0],
                        baseline[u.0].as_ref()?,
                        scan_per_second,
                        read_ms,
                        // A scan's cost does not depend on its readers' grid.
                        None,
                        data,
                        cost_inputs,
                        &free_variables,
                        free_variable_selection,
                    )
                    .ok()?;
                    let (reading_own, _) =
                        quantity_of(quantity, &reading, &nodes[u.0], cost_inputs).ok()?;
                    Some((reading, reading_own - scan_own))
                }
                None => None,
            };
            let mut inputs = inputs_at(c, evaluation_grid)?;
            if !reads_one_batch_of(&nodes, c, u) {
                // One that outputs what its readers read: as much as its
                // execution's readers do, or, a `Scan` that is not
                // materialized, this consumer, not the most any may.
                let as_read = selectable.read_need(position).and_then(|need| {
                    let read = executions[producer].read_back.unwrap_or(need);
                    output_by_length.get(&(u, read)).cloned()
                });
                inputs[e.input_index_of_consumer] = match (&scan_on_edge, free_variable_selection) {
                    (Some((selected, _)), Some(_)) => {
                        selected.producer_output(&nodes[u.0].payload, &nodes[u.0].output_schema)
                    }
                    _ => cover_output_at(u, evaluation_grid)
                        .or(as_read)
                        .unwrap_or_else(|| {
                            produced.producer_output(&nodes[u.0].payload, &nodes[u.0].output_schema)
                        }),
                };
            }
            let with_u = cost_reading(
                c,
                &nodes[c.0],
                &inputs,
                per_second,
                execution_read_ms[consumer],
                evaluation_grid,
                None,
            )
            .ok()?;
            let scan_read = scan_on_edge.as_ref().map_or(0.0, |(_, read)| *read);
            // The columns the unshared scan's read builds, on this edge.
            if let Some((reading, _)) = &scan_on_edge {
                columns = columns_built(quantity, reading, cost_inputs);
            }
            // Of kept rows the consumer builds them.
            if let Some((source, quantity)) = with_u.columns.or(columns) {
                charged_once_per_source.push(ChargedRead {
                    execution: producer,
                    reader: Reader::Edge(position),
                    charge: OncePerSource::Columns(source),
                    quantity,
                });
            }
            Some(with_u.own + with_u.raw_data - own - raw_data + scan_read)
        })
        .collect();
    let mut costs = ExecutionCosts {
        per_execution,
        per_execution_at_largest_retention,
        per_edge,
        retention_cost_per_retained_second,
        retention_need_ms_per_edge,
        newest_output_retention_ms,
        least_retention_ms_per_execution: Vec::new(),
        raw_data_source,
        charged_once_per_source,
        reads_of_stores_without_bound,
        short_of_source_rows,
        resident_reads: Vec::new(),
        per_resident_window: BTreeMap::new(),
        kept_result_bytes_per_execution: Vec::new(),
        answer_bytes_per_execution: Vec::new(),
        per_kept_byte: match quantity {
            Quantity::CostPerSecond => cost_inputs
                .cost_model
                .per_node_unit_costs()
                .map(|unit_cost| unit_cost.cost_per_memory_byte_second),
            Quantity::PeakMemoryBytes => Some(1.0),
            _ => None,
        },
    };
    // With the data plane's result or answer cache, each execution's kept
    // results and output at its rate and grid (`at_rate`).
    let execution = &cost_inputs.data_plane_execution;
    if execution.kept_query_time_results.is_some() || execution.answer_cache.is_some() {
        (
            costs.kept_result_bytes_per_execution,
            costs.answer_bytes_per_execution,
        ) = at_rate
            .iter()
            .map(|at_rate| {
                at_rate.as_ref().map_or((0.0, 0.0), |at_rate| {
                    (at_rate.kept_result_bytes, at_rate.output_bytes)
                })
            })
            .unzip();
    }
    costs.least_retention_ms_per_execution = least_retention_ms_per_execution(selectable, &costs);
    // Under a window cache, each cached view's resident windows, per read.
    if let Some(cache) = cost_inputs.data_plane_execution.view_window_cache {
        let cached: HashMap<PhysicalCandidateId, CachedViewWindows> = usage
            .iter()
            .enumerate()
            .filter_map(|(v, usage)| {
                let windows = usage.as_ref()?.as_ref().ok()?.cached_windows?;
                Some((PhysicalCandidateId(v), windows))
            })
            .collect();
        costs.per_resident_window = cached
            .iter()
            .filter_map(|(&v, windows)| {
                let per_kept_byte = costs.per_kept_byte?;
                Some((v, per_kept_byte * windows.bytes_per_window as f64))
            })
            .collect();
        let uses_reads = matches!(
            quantity,
            Quantity::CostPerSecond | Quantity::PeakMemoryBytes | Quantity::QueryMsPerRun
        );
        let reads = if !uses_reads {
            Vec::new()
        } else {
            resident_reads(
                physical,
                selectable,
                entries,
                (cache, cost_inputs.data_plane_execution.answer_cache),
                &cached,
                &costs,
                quantity == Quantity::PeakMemoryBytes,
            )
        };
        // A read's windows read from disk: scanned bytes on its edge, at
        // their cost (cost model 1) and their time per run (latency).
        for read in &reads {
            let Reader::Edge(position) = read.reader else {
                continue;
            };
            let added = match quantity {
                Quantity::CostPerSecond => {
                    cost_inputs
                        .cost_model
                        .per_node_unit_costs()
                        .map(|unit_cost| {
                            unit_cost.cost_per_scanned_byte * read.bytes_read_from_disk_per_second
                        })
                }
                Quantity::QueryMsPerRun => Some(
                    read.most_bytes_read_from_disk_per_run
                        * cost_inputs.resource_speed.ms_per_scanned_byte,
                ),
                _ => None,
            };
            if let (Some(added), Some(edge)) = (added, costs.per_edge[position].as_mut()) {
                *edge += added;
            }
        }
        if !costs.per_resident_window.is_empty() {
            costs.resident_reads = reads;
        }
    }
    costs
}

/// $\rho$ of `execution`'s context, how often it runs, from the queries it
/// serves ([`context_executions_per_second`], which `plan_cost` uses too):
/// in an evaluation context, for the queries on its grid whose walk over
/// the memo reaches the execution's group in their evaluation context
/// (`SelectableExecutions::readers_of`, [`asap_types::stages::query_reads`],
/// the walk `plan_cost` takes over the plan), at their evaluations; for
/// the inputs of a `TimeShift` anchored with `@`, once per request of the
/// queries on the shift's grid that reach the shift. The memo walk goes
/// through every candidate of a group, so a query reading a group through
/// one candidate counts for its other candidates too;
/// in `Materialized(m)`, as often as $m$ runs
/// ([`asap_cost::plan::execution_demand::executions_per_second`]: never per
/// second for a view refreshed once, whose inputs run in its one ingestion
/// run, in that context); in the ingestion pipeline, once per second of
/// arriving rows.
///
/// In a context streaming for one query alone
/// (`SelectableExecutions::streamed_for_query`), as often as that query
/// runs.
///
/// Example: queries every 10 s, 10 s and 30 s reaching a scan: 1/10 per
/// second in the 10 s context, 1/30 in the 30 s one.
pub(crate) fn executions_per_second(
    physical: &PhysicalASAPMemoCandidates,
    entries: &[QueryWorkloadEntry],
    selectable: &SelectableExecutions,
    execution: Execution,
    answer_cache: Option<AnswerCache>,
    non_repeating_query_horizon_seconds: f64,
    plan_lifetime_seconds: f64,
) -> Result<f64, String> {
    let memo = &physical.logical_candidates.memo;
    let group_of =
        |v: PhysicalCandidateId| physical.physical_candidates[v.0].logical_candidate_id.group;
    let reaching = |v: PhysicalCandidateId| {
        memo.groups()[group_of(v).0 as usize]
            .reached_by_queries()
            .iter()
            .copied()
    };
    let entries_of = |queries: Vec<usize>| -> Vec<&QueryWorkloadEntry> {
        queries
            .into_iter()
            .filter_map(|query| entries.get(query))
            .collect()
    };
    let rate = match selectable.context(execution.context) {
        ExecutionContext::Evaluation { grid } => {
            // The queries the execution runs for: a copy context's one
            // query, a request context's queries, or those on the grid
            // whose walk reaches its group.
            let (at, queries) = match (
                selectable.streamed_for_query(execution.context),
                selectable.request_anchor(execution.context),
            ) {
                (Some(query), _) => (None, vec![query.0]),
                (None, Some((at, queries))) => {
                    (Some(at), queries.iter().map(|query| query.0).collect())
                }
                (None, None) => (
                    None,
                    queries_of_context(
                        grid.period_ms,
                        selectable
                            .readers_of(group_of(execution.candidate), |anchor| anchor.is_none()),
                        entries,
                    ),
                ),
            };
            context_executions_per_second(
                at,
                entries_of(queries),
                answer_cache,
                non_repeating_query_horizon_seconds,
            )
        }
        ExecutionContext::Materialized(m) => {
            let properties = physical.physical_candidates[m.0].physical_properties;
            rate_of_materialized(
                properties.timing(),
                properties.lifetime(),
                (properties.timing() == ExecutionTiming::IngestionTime)
                    .then(|| refreshed_once_window_ms(physical, m))
                    .flatten(),
                entries_of(reaching(m).collect()),
                answer_cache,
                non_repeating_query_horizon_seconds,
                plan_lifetime_seconds,
            )
        }
        // Each arriving row once.
        ExecutionContext::IngestionPipeline(_) => Ok(1.0),
    };
    rate.map_err(|error| error.to_string())
}

/// Candidate `v`'s baseline inputs, by input index: over the producers it
/// may read (its admissible edges) whose usage is known, the most any
/// outputs ([`logical_output`]); `None` when an input has none. A producer
/// of which `v` reads one batch ([`reads_one_batch_of`]) is left out.
fn baseline_inputs<'a>(
    memo: &'a Memo,
    physical: &PhysicalASAPMemoCandidates,
    group_payloads: &'a [PhysicalASAPOperatorPayload],
    nodes: &[PhysicalASAPDAGNode],
    usage: &[Option<Result<NodeResourceUsageAndCost<'a>, String>>],
    v: PhysicalCandidateId,
) -> Option<Vec<ProducerOutput<'a>>> {
    physical
        .operator(v)
        .children()
        .into_iter()
        .enumerate()
        .map(|(i, input)| {
            logical_output(
                &group_payloads[input.0 as usize],
                &memo.groups()[input.0 as usize].group_properties.schema,
                physical
                    .admissible_edges_into(v, i)
                    .iter()
                    .map(|&edge| physical.edge(edge).producer_candidate_id)
                    .filter(|&u| !reads_one_batch_of(nodes, v, u))
                    .filter_map(|u| Some((&nodes[u.0], usage[u.0].as_ref()?.as_ref().ok()?))),
            )
        })
        .collect()
}

/// Whether consumer `c` reads only one batch of producer `u`'s output
/// ([`asap_cost::reads_one_batch_of`]): such an edge costs what reading a
/// `Scan` that is not materialized does.
fn reads_one_batch_of(
    nodes: &[PhysicalASAPDAGNode],
    c: PhysicalCandidateId,
    u: PhysicalCandidateId,
) -> bool {
    asap_cost::reads_one_batch_of(&nodes[c.0], &nodes[u.0])
}

/// An input's logical output over its readable costed candidates' `usages`: the most
/// rows and bytes any outputs and the longest time their raw rows span, the
/// state family and the rows each state folds of the one with the most
/// bytes, the sources any reads and the columns every one leaves unchanged;
/// `payload` and `schema` the group's own. `None` without a costed
/// candidate. Example: of two KLL candidates, one at k = 547 whose states
/// fold 10 rows and one at k = 1,404 whose states fold 3,600, the larger
/// gives both its family and its rows, so a merge over the input never
/// sizes one candidate's `k` for the other's rows.
fn logical_output<'a: 'b, 'b, 'c>(
    payload: &'a PhysicalASAPOperatorPayload,
    schema: &'a asap_types::ir::schema::Schema,
    usages: impl Iterator<Item = (&'c PhysicalASAPDAGNode, &'b NodeResourceUsageAndCost<'a>)>,
) -> Option<ProducerOutput<'a>> {
    let mut output: Option<ProducerOutput<'a>> = None;
    // The rows each state family (with θ) folds, of the first candidate
    // with it: every candidate of the input group with that family and θ
    // computes the same states, whichever operator and timing build them,
    // so it folds the same rows, and the baseline is exact for each.
    let mut folded_by_family: Vec<(&'c PhysicalASAPDAGNode, &'b NodeResourceUsageAndCost<'a>)> =
        Vec::new();
    for (candidate, usage) in usages {
        let folds_the_same = |first: &NodeResourceUsageAndCost<'_>| match (
            first.output_facts.state_input_rows,
            usage.output_facts.state_input_rows,
        ) {
            (Some(a), Some(b)) => a.folds_the_same_as(&b),
            (a, b) => a.is_none() && b.is_none(),
        };
        match folded_by_family
            .iter()
            .find(|(_, first)| first.output_facts.family == usage.output_facts.family)
        {
            Some((first_candidate, first)) => debug_assert!(
                usage.output_facts.family == asap_cost::StateFamily::None || folds_the_same(first),
                "candidates with the same family and θ fold different rows: {:?}\n  {:?} {:?} {:?}\n  {:?} {:?} {:?}",
                usage.output_facts.family,
                first_candidate.output_state.timing,
                first_candidate.payload,
                first.output_facts.state_input_rows,
                candidate.output_state.timing,
                candidate.payload,
                usage.output_facts.state_input_rows,
            ),
            None => folded_by_family.push((candidate, usage)),
        }
        let Some(known) = output.as_mut() else {
            output = Some(usage.producer_output(payload, schema));
            continue;
        };
        if known.output_facts.raw_rows_per_ms != usage.output_facts.raw_rows_per_ms {
            known.output_facts.raw_rows_per_ms = None;
        }
        // The source rows behind an aggregate's rows are the same for every
        // candidate of the group (each folds the same samples); kept as a
        // total so that the rows the baseline takes (the most any outputs)
        // times the rows each folds still count each source row once.
        let source_rows_behind = known
            .output_facts
            .folded_per_row
            .and_then(|folded| folded.folded_rows_per_state)
            .map(|per_row| per_row * known.output_facts.statistics.rows as f64);
        // Short of its range only when every candidate is: a consumer may
        // read one that is not.
        if usage.output_facts.raw_rows_short_of_range.is_none() {
            known.output_facts.raw_rows_short_of_range = None;
        }
        // States built at query time from raw rows only when every
        // candidate's are: a consumer may read an ingestion-time chain,
        // which saw every row. An edge to a query-time chain is checked
        // against that chain's own output (`per_edge`).
        if usage.output_facts.state_data_span_ms.is_none() {
            known.output_facts.state_data_span_ms = None;
        }
        if usage.output_facts.statistics.bytes > known.output_facts.statistics.bytes {
            known.output_facts.family = usage.output_facts.family;
            known.output_facts.state_input_rows = usage.output_facts.state_input_rows;
        }
        known.output_facts.raw_rows_span_ms = known
            .output_facts
            .raw_rows_span_ms
            .max(usage.output_facts.raw_rows_span_ms);
        known.output_facts.statistics.rows = known
            .output_facts
            .statistics
            .rows
            .max(usage.output_facts.statistics.rows);
        if let (Some(folded), Some(total)) = (
            known.output_facts.folded_per_row.as_mut(),
            source_rows_behind,
        ) {
            folded.folded_rows_per_state =
                Some(total / known.output_facts.statistics.rows.max(1) as f64);
        }
        known.output_facts.statistics.bytes = known
            .output_facts
            .statistics
            .bytes
            .max(usage.output_facts.statistics.bytes);
        known
            .output_facts
            .sources
            .extend(usage.output_facts.sources.iter().copied());
        known
            .output_facts
            .unchanged_columns
            .retain(|column| usage.output_facts.unchanged_columns.contains(column));
        // Keys bounded by every candidate, at the most groups any takes.
        known.output_facts.key_group_count_bound = known
            .output_facts
            .key_group_count_bound
            .zip(usage.output_facts.key_group_count_bound)
            .map(|(known, other)| known.max(other));
        // A column restricted by every candidate, at the most values any
        // keeps: the baseline is the most any outputs.
        keep_columns_restricted_in(
            &mut known.output_facts.kept_values_per_column,
            &usage.output_facts.kept_values_per_column,
        );
    }
    output
}

/// Candidate `v`'s usage as `node` over `inputs`, computed `per_second`
/// times per second, over its refresh window at ingestion time
/// ([`ingestion_window_ms`]) or, for a
/// query-time `Scan` or a node that reads what its readers read of raw rows
/// kept at ingestion time, `scan_read_ms` per execution, with
/// `free_variable_selection` when its consumer selects its rows by a free variable.
#[allow(clippy::too_many_arguments)]
fn cost_node<'a>(
    physical: &PhysicalASAPMemoCandidates,
    v: PhysicalCandidateId,
    node: &'a PhysicalASAPDAGNode,
    inputs: &[ProducerOutput<'a>],
    per_second: f64,
    scan_read_ms: Option<u64>,
    evaluation_grid: Option<EvaluationGrid>,
    data: &DataWorkload,
    cost_inputs: &'a CostInputs,
    free_variables: &[FreeVariable],
    free_variable_selection: Option<FreeVariableSelectionOfScan<'_>>,
) -> Result<NodeResourceUsageAndCost<'a>, AnalyticalCostError> {
    let window_ms = match node.output_state.timing {
        ExecutionTiming::QueryTime => scan_read_ms,
        ExecutionTiming::IngestionTime => ingestion_window_ms(physical, v),
    };
    // An ingestion-time view refreshed once, as `plan_cost` decides it.
    let view_refreshed_once = node.output_state.timing == ExecutionTiming::IngestionTime
        && matches!(node.lifetime, Lifetime::AcrossEvaluations(_))
        && refreshed_once_window_ms(physical, v).is_some();
    node_resource_usage_and_cost(
        node,
        inputs,
        (1, per_second),
        view_refreshed_once,
        window_ms,
        evaluation_grid,
        data,
        cost_inputs,
        free_variables,
        free_variable_selection,
    )
}

/// Whether `v` is a `Scan`, or a `TimeShift` over one, of a source that does not
/// say how many rows it holds (`rows_held`).
fn raw_rows_of_unknown_number(
    physical: &PhysicalASAPMemoCandidates,
    v: PhysicalCandidateId,
    data: &DataWorkload,
) -> bool {
    let scanned = |v: PhysicalCandidateId| match physical.operator(v) {
        Operator::NonASAP(NonASAPOp::Scan { source, .. }) => Some(source_name(source)),
        _ => None,
    };
    let source = match physical.operator(v) {
        Operator::NonASAP(NonASAPOp::TimeShift { .. }) => physical
            .admissible_edges_into(v, 0)
            .iter()
            .find_map(|&edge| scanned(physical.edge(edge).producer_candidate_id)),
        _ => scanned(v),
    };
    source.is_some_and(|source| {
        let facts = data.sources.get(source);
        facts.and_then(|facts| facts.rows_held).is_none()
    })
}

/// The time between two outputs of ingestion-time candidate `v`: the
/// width of its refresh window, or of the absolute window it is refreshed
/// once over, by the rule the installed plan refreshes it on
/// (`materialized_view::ingestion_window_ms` over the candidates, so
/// `plan_cost` charges the same); `None` without one (one output per
/// second).
fn ingestion_window_ms(
    physical: &PhysicalASAPMemoCandidates,
    v: PhysicalCandidateId,
) -> Option<u64> {
    materialized_view::ingestion_window_ms(physical, v)
}

/// A candidate's `quantity` from its usage: its own, and a query-time
/// scan's raw data kept apart ([`cost_per_second`]).
fn quantity_of(
    quantity: Quantity,
    usage: &NodeResourceUsageAndCost<'_>,
    node: &PhysicalASAPDAGNode,
    cost_inputs: &CostInputs,
) -> Result<(f64, f64), String> {
    let query_time = usage.cost.timing == ExecutionTiming::QueryTime;
    // The ingest threads building partial copies of its newest window, as
    // `plan_cost` counts them: the deployment's `ingest_threads`, else one
    // per core of its own ingestion work (`plan_cost` also counts its
    // producers' work there, which the candidate alone does not know).
    let copies = || -> f64 {
        let own_cores = match query_time {
            true => 0.0,
            false => usage.work_ms_per_execution / 1_000.0,
        };
        (asap_cost::ingest_threads_building_copies(cost_inputs, own_cores) - 1) as f64
    };
    // A query-time scan's raw data, where the data plane keeps it.
    let raw_bytes_in = |medium: StorageMedium| -> f64 {
        match usage.raw_scan {
            Some((_, bytes)) if cost_inputs.data_plane_execution.raw_data_medium == medium => bytes,
            Some(_) | None => 0.0,
        }
    };
    Ok(match quantity {
        Quantity::CostPerSecond => return cost_per_second(usage, cost_inputs),
        Quantity::QueryMsPerRun | Quantity::QueryCpuMsPerRun if !query_time => (0.0, 0.0),
        Quantity::QueryMsPerRun => (
            usage.work_ms_per_execution / usage.cost.query_time_speedup,
            0.0,
        ),
        Quantity::QueryCpuMsPerRun => (usage.work_ms_per_execution, 0.0),
        // With the merging of the partial copies of its newest window.
        Quantity::RefreshWallMsPerWindow => {
            let refresh = &usage.cost.phase_times;
            let compaction = match refresh.refresh_window_width_ms {
                Some(_) => {
                    copies()
                        * usage.output_facts.statistics.rows as f64
                        * asap_cost::partial_copy_merge_ms(node, usage, cost_inputs)
                }
                None => 0.0,
            };
            (refresh.refresh_wall_ms_per_window + compaction, 0.0)
        }
        Quantity::CpuCoreSecondsPerSecond => (usage.cost.cpu_core_seconds_per_second, 0.0),
        // With the partial copies of an in-memory state's newest window.
        Quantity::PeakMemoryBytes => (
            usage.cost.memory_and_disk.peak_memory_bytes as f64
                + copies() * usage.maintained.unwrap_or(0) as f64,
            raw_bytes_in(StorageMedium::Memory),
        ),
        Quantity::DiskBytes => (
            usage.cost.memory_and_disk.disk_bytes as f64,
            raw_bytes_in(StorageMedium::Disk),
        ),
    })
}

/// The source whose columns `usage` builds and what that takes in
/// `quantity`; `None` when it builds none, or they take nothing.
fn columns_built(
    quantity: Quantity,
    usage: &NodeResourceUsageAndCost<'_>,
    cost_inputs: &CostInputs,
) -> Option<(String, f64)> {
    let build = usage.column_build?;
    let built = columns_quantity(quantity, build.cpu_ms_per_second, cost_inputs);
    (built > 0.0).then(|| (build.source.to_string(), built))
}

/// `ms_per_second` of CPU that builds columns, in `quantity`.
fn columns_quantity(quantity: Quantity, ms_per_second: f64, cost_inputs: &CostInputs) -> f64 {
    match quantity {
        Quantity::CostPerSecond => {
            let unit_cost = cost_inputs.cost_model.per_node_unit_costs();
            unit_cost.map_or(0.0, |unit_cost| {
                unit_cost.cost_per_cpu_op * ms_per_second / cost_inputs.resource_speed.ms_per_cpu_op
            })
        }
        Quantity::CpuCoreSecondsPerSecond => ms_per_second / 1_000.0,
        Quantity::QueryMsPerRun
        | Quantity::QueryCpuMsPerRun
        | Quantity::RefreshWallMsPerWindow
        | Quantity::PeakMemoryBytes
        | Quantity::DiskBytes => 0.0,
    }
}

/// A candidate's cost per second from its usage under cost model 1: its
/// own, and the raw data a query-time scan keeps
/// ([`asap_cost::raw_data_cost_per_second`]).
fn cost_per_second(
    usage: &NodeResourceUsageAndCost<'_>,
    cost_inputs: &CostInputs,
) -> Result<(f64, f64), String> {
    let own = usage
        .cost
        .cost_per_second
        .ok_or("the selection MILP costs under cost model 1 only")?;
    let raw_data = match usage.raw_scan {
        Some((_, bytes)) => raw_data_cost_per_second(bytes, cost_inputs)
            .ok_or("the selection MILP costs under cost model 1 only")?,
        None => 0.0,
    };
    match [own, raw_data]
        .iter()
        .all(|cost| cost.is_finite() && *cost >= 0.0)
    {
        true => Ok((own, raw_data)),
        false => Err(format!(
            "its cost per second {own} + {raw_data} is not a finite non-negative number"
        )),
    }
}

#[cfg(test)]
mod tests;
