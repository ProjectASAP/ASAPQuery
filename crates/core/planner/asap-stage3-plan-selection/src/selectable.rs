//! What the selection may select
//! (`docs/design/planner/concepts/memo-groups-properties-requirements.md`,
//! section 5, "Execution contexts, by example"): the distinct execution
//! contexts $\kappa$ of a workload, every execution of a candidate in a
//! context, the edges $y_{\kappa,u,c,i}$ between executions, and per query
//! output the executions that may answer it ([`SelectableExecutions::new`]).
//!
//! - A query is evaluated in the evaluation context of its grid
//!   (`QueryWorkloadEntry::evaluation_grid`); queries on one grid share it, a range query's
//!   steps included.
//! - A candidate with $\ell$ = None or `OneEvaluation` runs once per context
//!   that selects it ($x_{\kappa,v}$), the context of its consumer; at
//!   ingestion time, where each arriving row is computed once whatever
//!   reads it (`asap_cost::computations`), in the one ingestion context
//!   `ExecutionContext::EVERY_ARRIVING_ROW`; read by a view refreshed once,
//!   in that view's one ingestion run, its context `Materialized(m)`.
//! - A candidate with $\ell$ = `AcrossEvaluations` runs once, in its own
//!   context `Materialized(v)` ($x^{\mathrm{mat}}_v = x_{\mathrm{Materialized}(v),v}$).
//!   Its inputs run in that context at query time; at ingestion time its
//!   producers must deliver on the ingestion pipeline of its refresh
//!   window.
//! - The input of a `TimeShift` anchored with `@ end()` runs at the request
//!   end minus the shift's offset (front ends lower `@ start()` as
//!   `@ end() offset <span>`), once per request of a range query, in a
//!   context of its own per shift: two offsets of a request and an
//!   evaluation are different times, so their results are not shared. An
//!   `@ end()` with no offset read by an instant query is anchored at its
//!   evaluation time, so its input runs in the evaluation context
//!   (`asap_types::stages::anchor_is_evaluation_time`).
//! - An input of a consumer in $\kappa$ reads a producer, over an admissible
//!   edge, only where the producer delivers on $\kappa$
//!   (`PhysicalASAPMemoCandidates::delivers_on`).
//! - A query-time result that is not materialized (`None`) is read once
//!   per run, so in a root evaluation context it has one reader. Where
//!   several queries of the context read its group, a consumer read by one
//!   query $q$ alone (or $q$'s output) may instead read a copy of it
//!   streamed for $q$ alone, in a context of its own, $\kappa_q$ (same
//!   grid, run as often as $q$ is requested): one streamed copy per reader
//!   instead of one result held for all. A query-time `Scan` offers such
//!   copies to every reader; any other result only when every reader of the
//!   group is an alternative of one exclusive choice
//!   (`RepeatedDemand::FixedIntervalAt::exclusive_choice`). Readers of one
//!   alternative of a named choice (one `alternative_index`) are asked in
//!   the same rounds, so their copies run together: each is costed at its
//!   own reader's fraction, as it runs. One copy shared by them would have
//!   two readers in a run, which a result not held cannot serve. In
//!   $\kappa_q$ a `None` input is $q$'s copy too; any other input is the
//!   one of $\kappa$.
//!   Examples: entropy and L2 over one hour of raw rows, two alternatives
//!   asked 0.4 and 0.6 of the rounds: each reads its own streamed
//!   `TimeRange` (0.4 and 0.6 of the rounds) instead of one `TimeRange`
//!   held in memory every round. `metrics[1h]` asked in a tenth of the
//!   rounds and `metrics[1m]` in every round of one 10 s grid: each streams
//!   its own scan at its own rate, as each would planned alone, instead of
//!   one scan of the hour held for both every round.
//! - **How far back an output goes (read length).** What a query-time node
//!   reading raw rows costs depends on how far back its selected readers
//!   read. Two mechanisms make that exact, each for its own case:
//!   - a `Scan` with $\ell$ = None is read by one reader per context, so its
//!     read is on that reader's edge; per-reader streamed copies (above)
//!     give each reader its own;
//!   - a held `Scan` ($\ell$ = `OneEvaluation`) and a `TimeShift` or chain
//!     that forwards raw rows (`TimeIndexedPlan::forwards_what_it_reads`)
//!     have one execution per length their readers may need
//!     ([`Execution::read_back`], [`SelectableExecutions::variants_by_read_back`]);
//!     the selection picks at most one, and (L) ties it to a reader that
//!     needs exactly that length. `asap_cost`'s `raw_read_ms` charges a plan
//!     the same lengths.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use good_lp::Variable;

use asap_cost::plan::execution_demand::refreshed_once_window_ms;

use asap_types::deployment_capabilities::FinalResultsCache;

use asap_types::ir::operator::TimeShift;
use asap_types::ir::properties::ExecutionTiming;
use asap_types::plan::materialized_view::RefreshWindow;
use asap_types::plan::time_window::{InputRows, TimeIndexedPlan};
use asap_types::plan::{EvaluationGrid, Lifetime, PhysicalCandidateId};
use asap_types::stages::{
    anchor_is_evaluation_time, producer_satisfies_physical_requirements, queries_of_context,
    query_reads, ExecutionContext, ExecutionContextId, MemoGroupId, PhysicalASAPMemoCandidates,
    PhysicalEdgeId,
};
use asap_types::workload::{
    greatest_common_divisor, QueryRecurrence, QueryWorkloadEntry, RepeatedDemand,
};

use crate::plan::candidate_node;
use crate::retention::edge_scan_read_ms;

/// A query, by index in the workload.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct QueryId(pub usize);

/// What reads an execution's rows back ([`SelectableExecutions::reads_back`]): a selectable edge
/// out of it, by position in [`SelectableExecutions::edges`], or a query
/// output it may answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Reader {
    Edge(usize),
    Output(QueryId),
}

impl Reader {
    /// The selection variable of this read of execution `execution`: the
    /// edge's $y$ or the query output's $z_{q,e}$; `None` when the MILP has
    /// none (the edge or output is not selectable).
    pub(crate) fn variable(
        self,
        execution: usize,
        y: &BTreeMap<usize, Variable>,
        z: &BTreeMap<(QueryId, usize), Variable>,
    ) -> Option<Variable> {
        match self {
            Reader::Edge(position) => y.get(&position).copied(),
            Reader::Output(query) => z.get(&(query, execution)).copied(),
        }
    }

    /// Whether this read of execution `execution` is in a selection: its
    /// edge among `edges` (by position) or its query output among
    /// `outputs` (query, answering execution).
    pub(crate) fn is_selected(
        self,
        execution: usize,
        edges: &HashSet<usize>,
        outputs: &HashSet<(QueryId, usize)>,
    ) -> bool {
        match self {
            Reader::Edge(position) => edges.contains(&position),
            Reader::Output(query) => outputs.contains(&(query, execution)),
        }
    }
}

/// How far back from its evaluation time an execution's output goes, or a
/// reader of it reads, shortest first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) enum ReadBack {
    /// The last so many ms.
    LastMs(u64),
    /// Every row there is.
    Whole,
}

impl ReadBack {
    /// Of a read of the last `ms`; `None`: every row.
    pub(crate) fn of_ms(ms: Option<u64>) -> Self {
        ms.map_or(Self::Whole, Self::LastMs)
    }

    /// The last so many ms; `None`: every row.
    pub(crate) fn ms(self) -> Option<u64> {
        match self {
            Self::LastMs(ms) => Some(ms),
            Self::Whole => None,
        }
    }
}

/// One run of candidate `candidate` in context `context`: a node of the
/// plan. $x^{\mathrm{mat}}_v$ is the execution of $v$ in
/// `Materialized(v)`, $x_{\kappa,v}$ that of $v$ in $\kappa$.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) struct Execution {
    pub(crate) context: ExecutionContextId,
    pub(crate) candidate: PhysicalCandidateId,
    /// How far back its output goes, for a query-time execution that outputs
    /// what its readers read ([`outputs_what_its_readers_read`]): one
    /// execution per length that may be
    /// ([`SelectableExecutions::variants_by_read_back`]). `None` for any
    /// other execution, and for a `Scan` with $\ell$ = None: its one
    /// reader's edge says how far it reads (see the module doc, "How far
    /// back an output goes").
    pub(crate) read_back: Option<ReadBack>,
}

/// One $y_{\kappa,u,c,i}$ the selection may choose: edge `edge` from the
/// producer execution `producer` into the consumer execution `consumer`,
/// executions by position in [`SelectableExecutions::executions`];
/// $\kappa$ is the consumer's context.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct SelectableEdge {
    pub(crate) consumer: usize,
    pub(crate) edge: PhysicalEdgeId,
    pub(crate) producer: usize,
}

/// A context's request anchor ([`SelectableExecutions::request_anchor`]):
/// the `TimeShift` whose inputs it runs (its anchor and offset), and the
/// queries whose requests it runs for. The offset is in the key: one query
/// may read `@ end()` and `@ end() offset <span>` (its `@ start()`) over
/// one group, whose inputs run at two times of each request.
type RequestAnchor = Option<(TimeShift, Vec<QueryId>)>;

/// The distinct contexts of a workload and every execution and edge the
/// selection may choose, with the executions that may answer each query
/// output ([`Self::new`]). Executions are referred to by position in
/// [`Self::executions`].
pub(crate) struct SelectableExecutions {
    /// The distinct contexts, by [`ExecutionContextId`].
    contexts: Vec<ExecutionContext>,
    /// Per context, by [`ExecutionContextId`]: for the inputs of a
    /// `TimeShift` anchored with `@ end()` or `@ start()`, the shift and
    /// the queries whose requests they run for (those on the shift's
    /// evaluation grid that reach it), ascending; `None` for any other
    /// context.
    request_anchor_of_context: Vec<RequestAnchor>,
    /// Per context, by [`ExecutionContextId`]: the query a copy context
    /// $\kappa_q$ streams its `None` results for, alone; `None` for any
    /// other context.
    streamed_for_query_of_context: Vec<Option<QueryId>>,
    /// The id of each context with its request anchor and the query it
    /// streams for.
    context_ids: HashMap<(ExecutionContext, RequestAnchor, Option<QueryId>), ExecutionContextId>,
    /// Per memo group, each (query, anchor) whose walk over the memo reaches
    /// it ([`query_reads`]): the anchor of the `TimeShift` above it it is
    /// read per request below, `None` in the query's evaluation context.
    reads_of_group: HashMap<MemoGroupId, Vec<(usize, Option<TimeShift>)>>,
    /// Every execution reached from a query output, ascending.
    executions: Vec<Execution>,
    /// Every $y_{\kappa,u,c,i}$, ascending.
    edges: Vec<SelectableEdge>,
    /// Per execution, by position, and per input of its candidate, the
    /// positions in [`Self::edges`] of the edges into it.
    edges_into: Vec<Vec<Vec<usize>>>,
    /// Per execution, by position, the positions in [`Self::edges`] of the
    /// edges out of it.
    edges_out_of: Vec<Vec<usize>>,
    /// Each query output reference (a query, and the group its operator
    /// root, or one operator of its scalar root, reads), in
    /// `Memo::output_groups` order, with the executions, by position, that may
    /// answer it: $z_{q,v}$ exists only for them.
    answering: Vec<(QueryId, Vec<usize>)>,
    /// The query output references [`Self::answering`] lists, in its
    /// order: `Memo::output_groups` of the queries the plan answers.
    outputs: Vec<(QueryId, MemoGroupId)>,
    /// Per query, by [`QueryId`], the evaluation context it is evaluated
    /// in: `Evaluation { grid: entry.evaluation_grid() }`, no request
    /// anchor; `None` for a query with no output reference. Its answering
    /// executions may run elsewhere (an `AcrossEvaluations` one in its own
    /// `Materialized(v)`), so this is not read off them.
    ///
    /// Example: a query every 60 s is evaluated in the context of grid
    /// 60 s at phase 0.
    evaluation_context_of_query: Vec<Option<ExecutionContextId>>,
    /// Per query, by [`QueryId`], how far back from a request's end its
    /// evaluations' inputs are kept beyond their look-back, in ms
    /// ([`QueryWorkloadEntry::retained_range_span_ms`]).
    ///
    /// Example: a 1 h range evaluation at 15 s steps every 15 s: 3,600,000
    /// ms, or 15,000 ms when the data plane caches final query results.
    retained_span_ms_of_query: Vec<u64>,
    /// [`Self::variants_by_read_back`].
    variants_by_read_back: Vec<Vec<usize>>,
    /// [`Self::read_need`], by position in [`Self::edges`].
    read_need_of_edge: BTreeMap<usize, ReadBack>,
    /// [`Self::forwards_what_it_reads`], by position in [`Self::executions`].
    forwards_of_execution: Vec<bool>,
}

/// Whether `v` keeps raw rows at ingestion time
/// (`PhysicalASAPDAGNode::keeps_raw_rows_at_ingestion`): a query-time reader
/// reads those of its range.
fn keeps_raw_rows(physical: &PhysicalASAPMemoCandidates, v: PhysicalCandidateId) -> bool {
    let inputs: Vec<usize> = (0..physical.input_count(v)).collect();
    candidate_node(physical, v, v.0, &inputs).keeps_raw_rows_at_ingestion()
}

/// Whether `v` runs at query time, is not kept across evaluations, and outputs
/// the raw rows, or windows of them, that its readers read: a `Scan`, and over
/// one or over raw rows kept at ingestion time a node that reads what its
/// readers read
/// (`TimeIndexedPlan::forwards_what_it_reads`: a `TimeShift` or a chain). What such a
/// node costs and outputs depends on how far back its selected readers read.
fn outputs_what_its_readers_read(
    physical: &PhysicalASAPMemoCandidates,
    v: PhysicalCandidateId,
) -> bool {
    fn of(
        physical: &PhysicalASAPMemoCandidates,
        v: PhysicalCandidateId,
        open: &mut BTreeSet<PhysicalCandidateId>,
    ) -> bool {
        let properties = physical.physical_candidates[v.0].physical_properties;
        if properties.timing() != ExecutionTiming::QueryTime || properties.is_across_evaluations() {
            return false;
        }
        if physical.is_query_time_scan(v) {
            return true;
        }
        physical.forwards_what_it_reads(v)
            && open.insert(v)
            && (0..physical.input_count(v)).any(|input| {
                let edges = physical.admissible_edges_into(v, input);
                edges.iter().any(|&edge| {
                    let producer = physical.edge(edge).producer_candidate_id;
                    keeps_raw_rows(physical, producer) || of(physical, producer, open)
                })
            })
    }
    of(physical, v, &mut BTreeSet::new())
}

/// How far back `consumer`, whose own output goes `read_back`, needs the
/// producer of `edge`, which outputs what its readers read, to go: one that
/// forwards what it reads as far as that, shifted by its offset; any other as
/// far as its operator reads (`asap_cost::read_back_ms` over a plan, one step
/// at a time).
///
/// Example: `TimeRange(5m)` needs 5 minutes of the `TimeShift(1h)` below it,
/// and that one 65 minutes of its scan.
pub(crate) fn read_need(
    physical: &PhysicalASAPMemoCandidates,
    consumer: PhysicalCandidateId,
    read_back: Option<ReadBack>,
    edge: PhysicalEdgeId,
) -> ReadBack {
    let access = physical.input_time_access(consumer);
    let shifted = |ms: u64| match u64::try_from(access.shifts_back_ms) {
        Ok(shift_ms) => ReadBack::LastMs(ms.saturating_add(shift_ms)),
        Err(_) => ReadBack::Whole,
    };
    match (access.reads, read_back) {
        (InputRows::LastWindow { length_ms }, _) => shifted(length_ms),
        (InputRows::WhatItsReadersRead, Some(ReadBack::LastMs(ms))) => shifted(ms),
        (InputRows::WhatItsReadersRead, Some(read)) => read,
        // For every reader it may have. `edge_scan_read_ms` counts from the
        // evaluation time; a producer that forwards what it reads outputs it
        // shifted by its own offset, which its reader does not read.
        (InputRows::WhatItsReadersRead, None) => {
            let producer = physical.edge(edge).producer_candidate_id;
            let own_shift_ms = match physical.forwards_what_it_reads(producer) {
                true => {
                    u64::try_from(physical.input_time_access(producer).shifts_back_ms).unwrap_or(0)
                }
                false => 0,
            };
            let read_ms = edge_scan_read_ms(physical, edge);
            ReadBack::of_ms(read_ms.map(|ms| ms.saturating_sub(own_shift_ms)))
        }
        (InputRows::CurrentTimeOnly | InputRows::AllRows, _) => ReadBack::Whole,
    }
}

/// An edge by its ends: consumer, memo edge and producer.
type EdgeKey = (Execution, PhysicalEdgeId, Execution);

/// The executions reached, the edges between them and those answering each
/// query output, with each that outputs what its readers read split by how far
/// back they do.
struct SplitByReadBack {
    reached: BTreeSet<Execution>,
    edges: BTreeSet<EdgeKey>,
    answering: Vec<(QueryId, Vec<Execution>)>,
    /// Per execution split into several, those, shortest first.
    variants: Vec<Vec<Execution>>,
    /// What the consumer of each edge out of an execution that outputs what
    /// its readers read needs.
    need_of_edge: BTreeMap<EdgeKey, ReadBack>,
}

impl SplitByReadBack {
    /// One execution per length instead of each that outputs what its readers
    /// read ([`outputs_what_its_readers_read`]). Every reader gets all of its
    /// output, so its cost and theirs depend on how far back it goes, and that
    /// on the selection; per length they do not.
    ///
    /// - A `Scan` goes as far back as the longest any selected reader needs.
    ///   One with $\ell$ = None has one reader and is not split: the
    ///   reader's edge carries its read.
    /// - A `TimeShift` or chain forwards what it gets: it reads a producer of
    ///   exactly its own length, shifted. It may go further back than its
    ///   readers need, as far as a producer it shares with others. Raw rows kept
    ///   at ingestion time can be read at any length, so over them it goes as
    ///   far as its readers need.
    /// - Any other consumer may read one of at least the length it needs, a
    ///   query output (which reads nothing back) any.
    ///
    /// Example: a 5-minute range an hour ago, over `TimeShift(1h)`, and a plain
    /// 2-hour range. The shift reads a scan of its own 65 minutes back and
    /// outputs 5 minutes, or the scan of the second range and outputs an hour.
    fn of(
        physical: &PhysicalASAPMemoCandidates,
        reached: BTreeSet<Execution>,
        edges: BTreeSet<EdgeKey>,
        answering: Vec<(QueryId, Vec<Execution>)>,
    ) -> Self {
        let candidates: BTreeSet<PhysicalCandidateId> = reached
            .iter()
            .map(|execution| execution.candidate)
            .collect();
        let as_read: BTreeSet<PhysicalCandidateId> = candidates
            .into_iter()
            .filter(|&v| outputs_what_its_readers_read(physical, v))
            .collect();
        let shared = |v: PhysicalCandidateId| {
            let properties = physical.physical_candidates[v.0].physical_properties;
            matches!(properties.lifetime(), Lifetime::OneEvaluation(_))
        };
        // Split by length: see the module doc, "How far back an output goes".
        let is_split = |v: PhysicalCandidateId| {
            as_read.contains(&v) && (shared(v) || !physical.is_query_time_scan(v))
        };
        let reading = |execution: Execution, read: ReadBack| Execution {
            read_back: Some(read),
            ..execution
        };
        let forwards =
            |v: PhysicalCandidateId| as_read.contains(&v) && !physical.is_query_time_scan(v);
        // Each execution's producers to split, and each one's consumers that
        // forward.
        let mut split_producers: BTreeMap<Execution, Vec<(PhysicalEdgeId, Execution)>> =
            BTreeMap::new();
        let mut handing_on: BTreeMap<Execution, Vec<Execution>> = BTreeMap::new();
        for &(consumer, edge, producer) in &edges {
            if is_split(producer.candidate) {
                let producers = split_producers.entry(consumer).or_default();
                producers.push((edge, producer));
                if forwards(consumer.candidate) {
                    handing_on.entry(producer).or_default().push(consumer);
                }
            }
        }
        // The lengths of each execution split: what its readers need, and what
        // one that forwards may get. Each new length may add one below or
        // above it.
        let mut lengths: BTreeMap<Execution, BTreeSet<ReadBack>> = BTreeMap::new();
        let mut open: Vec<Execution> = reached
            .iter()
            .copied()
            .filter(|execution| !is_split(execution.candidate))
            .collect();
        let mut add = |execution: Execution, read: ReadBack, open: &mut Vec<Execution>| {
            if lengths.entry(execution).or_default().insert(read) {
                open.push(reading(execution, read));
            }
        };
        for &execution in answering.iter().flat_map(|(_, executions)| executions) {
            if is_split(execution.candidate) {
                add(execution, ReadBack::LastMs(0), &mut open);
            }
        }
        while let Some(execution) = open.pop() {
            let unsplit = Execution {
                read_back: None,
                ..execution
            };
            for &(edge, producer) in split_producers.get(&unsplit).into_iter().flatten() {
                let need = read_need(physical, execution.candidate, execution.read_back, edge);
                add(producer, need, &mut open);
            }
            for &consumer in handing_on.get(&unsplit).into_iter().flatten() {
                let shift_ms = physical
                    .input_time_access(consumer.candidate)
                    .shifts_back_ms;
                let handed_on = match execution.read_back {
                    Some(ReadBack::LastMs(ms)) => u64::try_from(shift_ms)
                        .ok()
                        .and_then(|shift_ms| ms.checked_sub(shift_ms))
                        .map(ReadBack::LastMs),
                    read => read,
                };
                if let Some(read) = handed_on {
                    add(consumer, read, &mut open);
                }
            }
        }
        let variants_of = |execution: Execution| match lengths.get(&execution) {
            Some(lengths) => lengths
                .iter()
                .map(|&read| reading(execution, read))
                .collect(),
            None if is_split(execution.candidate) => Vec::new(),
            None => vec![execution],
        };
        let mut need_of_edge = BTreeMap::new();
        let mut split = BTreeSet::new();
        for (consumer, edge, producer) in edges {
            for consumer in variants_of(consumer) {
                if !as_read.contains(&producer.candidate) {
                    let key = (consumer, edge, producer);
                    // Any length can be read of kept rows.
                    if let (true, Some(read)) = (forwards(consumer.candidate), consumer.read_back) {
                        need_of_edge.insert(key, read);
                    }
                    split.insert(key);
                    continue;
                }
                let need = read_need(physical, consumer.candidate, consumer.read_back, edge);
                for producer in variants_of(producer) {
                    let long_enough = match producer.read_back {
                        None => true,
                        Some(read) if forwards(consumer.candidate) => read == need,
                        Some(read) => read >= need,
                    };
                    if long_enough {
                        let key = (consumer, edge, producer);
                        // One with one reader reads that one's range, however
                        // far back it lies.
                        let need = match (producer.read_back, consumer.read_back) {
                            (None, Some(read)) if forwards(consumer.candidate) => read,
                            _ => need,
                        };
                        need_of_edge.insert(key, need);
                        split.insert(key);
                    }
                }
            }
        }
        let answering = answering
            .into_iter()
            .map(|(query, executions)| {
                (
                    query,
                    executions.into_iter().flat_map(variants_of).collect(),
                )
            })
            .collect();
        Self {
            reached: reached
                .iter()
                .flat_map(|&execution| variants_of(execution))
                .collect(),
            edges: split,
            answering,
            variants: lengths
                .keys()
                .map(|&execution| variants_of(execution))
                .filter(|variants| variants.len() > 1)
                .collect(),
            need_of_edge,
        }
    }
}

impl SelectableExecutions {
    /// The contexts, executions and edges of `physical` for the queries
    /// `entries` (by query index), reached from `outputs` (each query output
    /// reference, a query and the group it reads, `Memo::output_groups`), and
    /// per output the executions that may answer it: a candidate of its
    /// group a query-time consumer may read
    /// (`producer_satisfies_physical_requirements`) that delivers on the
    /// query's context. `final_results_cache` (whether the data plane
    /// caches final query results) sets how far back each query's
    /// evaluations are read ([`Self::retained_span_ms_of_query`]).
    pub(crate) fn new(
        physical: &PhysicalASAPMemoCandidates,
        entries: &[QueryWorkloadEntry],
        outputs: &[(QueryId, MemoGroupId)],
        final_results_cache: FinalResultsCache,
    ) -> Self {
        let mut selectable = Self {
            reads_of_group: reads_of_groups(physical, entries, outputs),
            contexts: Vec::new(),
            request_anchor_of_context: Vec::new(),
            streamed_for_query_of_context: Vec::new(),
            context_ids: HashMap::new(),
            executions: Vec::new(),
            edges: Vec::new(),
            edges_into: Vec::new(),
            edges_out_of: Vec::new(),
            answering: Vec::new(),
            outputs: outputs.to_vec(),
            variants_by_read_back: Vec::new(),
            read_need_of_edge: BTreeMap::new(),
            forwards_of_execution: Vec::new(),
            evaluation_context_of_query: vec![None; entries.len()],
            retained_span_ms_of_query: entries
                .iter()
                .map(|entry| entry.retained_range_span_ms(final_results_cache))
                .collect(),
        };
        let mut reached: BTreeSet<Execution> = BTreeSet::new();
        let mut pending: Vec<Execution> = Vec::new();
        let mut answering = Vec::with_capacity(outputs.len());
        for &(query, group) in outputs {
            let context = selectable.context_id(
                ExecutionContext::Evaluation {
                    grid: entries[query.0].evaluation_grid(),
                },
                None,
            );
            selectable.evaluation_context_of_query[query.0] = Some(context);
            let mut executions = Vec::new();
            for (v, candidate) in physical.physical_candidates.iter().enumerate() {
                if candidate.logical_candidate_id.group != group
                    || !producer_satisfies_physical_requirements(
                        candidate,
                        ExecutionTiming::QueryTime,
                    )
                {
                    continue;
                }
                let v = PhysicalCandidateId(v);
                let copy = selectable.streamed_copy_context(physical, entries, context, query, v);
                for context in std::iter::once(context).chain(copy) {
                    if let Some(execution) =
                        selectable.execution_reading(physical, context, v, false)
                    {
                        executions.push(execution);
                        if reached.insert(execution) {
                            pending.push(execution);
                        }
                    }
                }
            }
            answering.push((query, executions));
        }
        let mut edges = BTreeSet::new();
        // Copies are offered only where some may run: a query-time scan
        // read by two or more queries of one evaluation context, or an
        // alternative of an exclusive choice. Any other workload keeps its
        // executions (and the MILP's symmetry reduction over equivalent
        // contexts) unchanged, and skips looking for each consumer's one
        // reader.
        let offers_copies = (0..entries.len())
            .any(|query| exclusive_choice_of(entries, QueryId(query)).is_some())
            || (0..physical.physical_candidates.len()).any(|v| {
                let v = PhysicalCandidateId(v);
                physical.is_query_time_scan(v)
                    && selectable.is_read_by_two_queries_of_one_context(
                        entries,
                        physical.physical_candidates[v.0].logical_candidate_id.group,
                    )
            });
        while let Some(consumer) = pending.pop() {
            let c = consumer.candidate;
            let context = selectable.input_context(physical, entries, consumer);
            // The one query reading the consumer, when its inputs may be
            // copies streamed for that query alone.
            let only_reader = (offers_copies && context == consumer.context)
                .then(|| selectable.only_reader(physical, entries, consumer))
                .flatten();
            for input in 0..physical.input_count(c) {
                for &edge in physical.admissible_edges_into(c, input) {
                    let u = physical.edge(edge).producer_candidate_id;
                    let off_the_grid = physical.operator(c).reads_input_off_the_grid(input);
                    let copy = only_reader.filter(|_| !off_the_grid).and_then(|query| {
                        selectable.streamed_copy_context(physical, entries, context, query, u)
                    });
                    for context in std::iter::once(context).chain(copy) {
                        if let Some(producer) =
                            selectable.execution_reading(physical, context, u, off_the_grid)
                        {
                            edges.insert((consumer, edge, producer));
                            if reached.insert(producer) {
                                pending.push(producer);
                            }
                        }
                    }
                }
            }
        }
        let SplitByReadBack {
            reached,
            edges,
            answering,
            variants,
            need_of_edge,
        } = SplitByReadBack::of(physical, reached, edges, answering);
        selectable.executions = reached.into_iter().collect();
        selectable.forwards_of_execution = selectable
            .executions
            .iter()
            .map(|execution| {
                execution.read_back.is_some()
                    && physical.forwards_what_it_reads(execution.candidate)
            })
            .collect();
        let position = |execution: Execution| {
            selectable
                .executions
                .binary_search(&execution)
                .expect("a reached execution")
        };
        selectable.variants_by_read_back = variants
            .into_iter()
            .map(|variants| variants.into_iter().map(position).collect())
            .collect();
        selectable.read_need_of_edge = edges
            .iter()
            .enumerate()
            .filter_map(|(position, key)| Some((position, *need_of_edge.get(key)?)))
            .collect();
        selectable.edges = edges
            .into_iter()
            .map(|(consumer, edge, producer)| SelectableEdge {
                consumer: position(consumer),
                edge,
                producer: position(producer),
            })
            .collect();
        selectable.answering = answering
            .into_iter()
            .map(|(query, executions)| (query, executions.into_iter().map(position).collect()))
            .collect();
        selectable.edges_into = selectable
            .executions
            .iter()
            .map(|execution| vec![Vec::new(); physical.input_count(execution.candidate)])
            .collect();
        selectable.edges_out_of = vec![Vec::new(); selectable.executions.len()];
        for (position, edge) in selectable.edges.iter().enumerate() {
            selectable.edges_into[edge.consumer][physical.edge(edge.edge).input_index_of_consumer]
                .push(position);
            selectable.edges_out_of[edge.producer].push(position);
        }
        selectable
    }

    /// The id of `context` with `request_anchor`
    /// ([`Self::request_anchor_of_context`]), added to the list when new.
    fn context_id(
        &mut self,
        context: ExecutionContext,
        request_anchor: RequestAnchor,
    ) -> ExecutionContextId {
        self.context_id_streamed_for(context, request_anchor, None)
    }

    /// [`Self::context_id`] of the context streaming for `streamed_for`
    /// alone ([`Self::streamed_for_query_of_context`]) when given.
    fn context_id_streamed_for(
        &mut self,
        context: ExecutionContext,
        request_anchor: RequestAnchor,
        streamed_for: Option<QueryId>,
    ) -> ExecutionContextId {
        let id = ExecutionContextId(self.contexts.len());
        *self
            .context_ids
            .entry((context, request_anchor.clone(), streamed_for))
            .or_insert_with(|| {
                self.contexts.push(context);
                self.request_anchor_of_context.push(request_anchor);
                self.streamed_for_query_of_context.push(streamed_for);
                id
            })
    }

    /// The queries of root evaluation context `context` whose walk
    /// reaches `group` there.
    fn readers_in_context(
        &self,
        entries: &[QueryWorkloadEntry],
        context: ExecutionContextId,
        group: MemoGroupId,
    ) -> Vec<usize> {
        let ExecutionContext::Evaluation { grid } = self.contexts[context.0] else {
            return Vec::new();
        };
        queries_of_context(
            grid.period_ms,
            self.readers_of(group, |anchor| anchor.is_none()),
            entries,
        )
    }

    /// Whether two or more queries on one evaluation grid read `group` in
    /// their evaluation context (`Self::readers_of`, no request anchor).
    ///
    /// Example: `m[1h]` and `m[1m]` every 10 s reading the scan of `m`:
    /// true; the same two every 10 s and every 20 s: false.
    fn is_read_by_two_queries_of_one_context(
        &self,
        entries: &[QueryWorkloadEntry],
        group: MemoGroupId,
    ) -> bool {
        let grids: Vec<EvaluationGrid> = self
            .readers_of(group, |anchor| anchor.is_none())
            .into_iter()
            .filter_map(|query| entries.get(query))
            .map(QueryWorkloadEntry::evaluation_grid)
            .collect();
        grids.iter().collect::<HashSet<_>>().len() < grids.len()
    }

    /// The one query reading `consumer`, an execution in a root evaluation
    /// context, there; `None` when it has several or none.
    fn only_reader(
        &self,
        physical: &PhysicalASAPMemoCandidates,
        entries: &[QueryWorkloadEntry],
        consumer: Execution,
    ) -> Option<QueryId> {
        if !self.is_root_evaluation_context(consumer.context) {
            return None;
        }
        let group = physical.physical_candidates[consumer.candidate.0]
            .logical_candidate_id
            .group;
        match self.readers_in_context(entries, consumer.context, group)[..] {
            [query] => Some(QueryId(query)),
            _ => None,
        }
    }

    /// $\kappa_q$, the context streaming for `query` alone in root
    /// evaluation context `context`, when `u` is a query-time result that
    /// is not materialized (one reader per context) whose group several
    /// queries read there, all alternatives of `query`'s exclusive choice
    /// ([`exclusive_choice_of`]), or a query-time `Scan` whatever its
    /// readers: `query`'s own streamed copy of `u` runs in it (one per
    /// reader, also for readers of one alternative), as often as `query`.
    /// Example: `metrics[1h]` asked in a tenth of the rounds and
    /// `metrics[1m]` in every round each stream their own scan, at 1/100
    /// and 1/10 per second on a 10 s grid.
    fn streamed_copy_context(
        &mut self,
        physical: &PhysicalASAPMemoCandidates,
        entries: &[QueryWorkloadEntry],
        context: ExecutionContextId,
        query: QueryId,
        u: PhysicalCandidateId,
    ) -> Option<ExecutionContextId> {
        let candidate = &physical.physical_candidates[u.0];
        // A query-time scan's copy reads what its one query reads, at that
        // query's rate, as the query planned alone would.
        let scan = physical.is_query_time_scan(u);
        let choice = exclusive_choice_of(entries, query);
        if (choice.is_none() && !scan)
            || !candidate.physical_properties.has_one_reader_per_context()
            || !self.is_root_evaluation_context(context)
        {
            return None;
        }
        // Any other result only where every reader is an alternative of
        // `query`'s choice: any other reader keeps the hold-or-share
        // choice already made.
        let readers =
            self.readers_in_context(entries, context, candidate.logical_candidate_id.group);
        if readers.len() < 2
            || (!scan
                && readers
                    .iter()
                    .any(|&reader| exclusive_choice_of(entries, QueryId(reader)) != choice))
        {
            return None;
        }
        Some(self.context_id_streamed_for(self.contexts[context.0], None, Some(query)))
    }

    /// Whether `context` is the one ingestion run of a view refreshed once
    /// (`Materialized(m)`, `m` an ingestion-time view refreshed once,
    /// `asap_cost::plan::execution_demand::refreshed_once_window_ms`), which
    /// runs once per plan lifetime.
    fn runs_once(
        &self,
        physical: &PhysicalASAPMemoCandidates,
        context: ExecutionContextId,
    ) -> bool {
        let ExecutionContext::Materialized(m) = self.contexts[context.0] else {
            return false;
        };
        physical.physical_candidates[m.0]
            .physical_properties
            .timing()
            == ExecutionTiming::IngestionTime
            && refreshed_once_window_ms(physical, m).is_some()
    }

    /// The execution of producer `u` a consumer whose inputs run in
    /// `context` reads, when `u` delivers on it (an input read off the grid
    /// on purpose, `read_off_the_grid`, only when stored at ingestion
    /// time): its own for an
    /// `AcrossEvaluations` producer, the one ingestion context
    /// `ExecutionContext::EVERY_ARRIVING_ROW` for another ingestion-time producer, otherwise
    /// its run in `context`.
    fn execution_reading(
        &mut self,
        physical: &PhysicalASAPMemoCandidates,
        context: ExecutionContextId,
        u: PhysicalCandidateId,
        read_off_the_grid: bool,
    ) -> Option<Execution> {
        let producer = &physical.physical_candidates[u.0];
        // Read off the grid on purpose (`Operator::reads_input_off_the_grid`):
        // only windows stored at ingestion time, anchored at the epoch; a
        // chain built at query time ends its windows at the evaluation
        // time, not on the epoch grid.
        if read_off_the_grid {
            let epoch_anchored = producer.physical_properties.timing()
                == ExecutionTiming::IngestionTime
                && producer.physical_properties.is_across_evaluations();
            if !epoch_anchored {
                return None;
            }
        } else if !physical.delivers_on(u, &self.contexts[context.0]) {
            return None;
        }
        let properties = producer.physical_properties;
        let context = if properties.is_across_evaluations() {
            self.context_id(ExecutionContext::Materialized(u), None)
        } else if properties.timing() == ExecutionTiming::IngestionTime
            && self.runs_once(physical, context)
        {
            // In the one ingestion run of a view refreshed once.
            context
        } else if properties.timing() == ExecutionTiming::IngestionTime {
            self.context_id(ExecutionContext::EVERY_ARRIVING_ROW, None)
        } else if self.streamed_for_query_of_context[context.0].is_some()
            && !properties.has_one_reader_per_context()
        {
            // In a copy context only `None` results are the query's own
            // copies; a held one is the root evaluation context's.
            self.context_id(self.contexts[context.0], None)
        } else {
            context
        };
        Some(Execution {
            context,
            candidate: u,
            read_back: None,
        })
    }

    /// The context the inputs of `consumer` run in: an `AcrossEvaluations`
    /// candidate's at ingestion time, the ingestion pipeline of its refresh
    /// window, the one the installed plan refreshes it on
    /// (`RefreshWindow::computed_from` over the candidates: `sum(TimeRange(5m))`
    /// every 5 min, a 60 s chain over `TimeShift(30s)` at phase 30 s); a `TimeShift` anchored at
    /// `@ end()` in an evaluation context, a context of its own per shift,
    /// on the grid of its queries' request ends minus its offset
    /// (`QueryWorkloadEntry::request_time_grid_ms`): two offsets of a
    /// request, and an evaluation, are different times (unless the anchor
    /// is the queries' evaluation time, `anchor_is_evaluation_time`); else
    /// the consumer's own context.
    fn input_context(
        &mut self,
        physical: &PhysicalASAPMemoCandidates,
        entries: &[QueryWorkloadEntry],
        consumer: Execution,
    ) -> ExecutionContextId {
        let candidate = &physical.physical_candidates[consumer.candidate.0];
        let group = candidate.logical_candidate_id.group;
        let properties = candidate.physical_properties;
        if properties.timing() == ExecutionTiming::IngestionTime
            && properties.is_across_evaluations()
        {
            return match RefreshWindow::computed_from(physical, consumer.candidate) {
                Some(window) => self.context_id(ExecutionContext::IngestionPipeline(window), None),
                None => consumer.context,
            };
        }
        let (Some(at), ExecutionContext::Evaluation { grid }) = (
            physical.operator(consumer.candidate).request_anchor(),
            self.contexts[consumer.context.0],
        ) else {
            return consumer.context;
        };
        let queries: Vec<QueryId> =
            queries_of_context(grid.period_ms, self.readers_of(group, |_| true), entries)
                .into_iter()
                .map(QueryId)
                .collect();
        if anchor_is_evaluation_time(at, queries.iter().map(|query| &entries[query.0])) {
            return consumer.context;
        }
        let period_ms = queries.iter().fold(0, |period_ms, query| {
            greatest_common_divisor(period_ms, entries[query.0].request_time_grid_ms(at))
        });
        match period_ms {
            0 => consumer.context,
            period_ms => self.context_id(
                ExecutionContext::Evaluation {
                    grid: EvaluationGrid {
                        period_ms,
                        phase_ms: 0,
                    },
                },
                Some((at, queries)),
            ),
        }
    }

    /// The queries whose walk reaches `group` ([`Self::reads_of_group`]),
    /// each once, reading it with an anchor `anchored` keeps.
    pub(crate) fn readers_of(
        &self,
        group: MemoGroupId,
        anchored: impl Fn(Option<TimeShift>) -> bool,
    ) -> BTreeSet<usize> {
        self.reads_of_group
            .get(&group)
            .into_iter()
            .flatten()
            .filter(|(_, anchor)| anchored(*anchor))
            .map(|&(query, _)| query)
            .collect()
    }

    /// Keeps, of the executions answering each query output, those `keep`
    /// keeps (given the query, the execution's position and the
    /// execution).
    pub(crate) fn retain_answering(
        &mut self,
        mut keep: impl FnMut(QueryId, usize, Execution) -> bool,
    ) {
        let executions = &self.executions;
        for (query, answering) in &mut self.answering {
            answering.retain(|&index| keep(*query, index, executions[index]));
        }
    }

    /// The evaluation context query `query` is evaluated in
    /// ([`Self::evaluation_context_of_query`]); `None` for a query with no
    /// output reference.
    pub(crate) fn evaluation_context(&self, query: QueryId) -> Option<ExecutionContextId> {
        self.evaluation_context_of_query
            .get(query.0)
            .copied()
            .flatten()
    }

    /// Whether the context with id `id` is a root evaluation context: a
    /// query's own (`Evaluation`, no request anchor), not a request
    /// context, `Materialized(v)` or an ingestion pipeline.
    pub(crate) fn is_root_evaluation_context(&self, id: ExecutionContextId) -> bool {
        matches!(self.contexts[id.0], ExecutionContext::Evaluation { .. })
            && self.request_anchor_of_context[id.0].is_none()
            && self.streamed_for_query_of_context[id.0].is_none()
    }

    /// For a context $\kappa_q$ that streams `None` results for one query
    /// alone, that query; `None` for any other context.
    pub(crate) fn streamed_for_query(&self, id: ExecutionContextId) -> Option<QueryId> {
        self.streamed_for_query_of_context[id.0]
    }

    /// The context with id `id`.
    pub(crate) fn context(&self, id: ExecutionContextId) -> ExecutionContext {
        self.contexts[id.0]
    }

    /// For the context with id `id` that runs the inputs of a `TimeShift`
    /// anchored with `@ end()` or `@ start()`: the shift, and the queries
    /// whose requests it runs for.
    pub(crate) fn request_anchor(&self, id: ExecutionContextId) -> Option<(TimeShift, &[QueryId])> {
        self.request_anchor_of_context[id.0]
            .as_ref()
            .map(|(at, queries)| (*at, queries.as_slice()))
    }

    /// The executions, by position, that one execution is split into by how
    /// far back its output goes ([`Execution::read_back`]), shortest first,
    /// where there are several. The plan has one node for them, so it selects
    /// at most one.
    pub(crate) fn variants_by_read_back(&self) -> &[Vec<usize>] {
        &self.variants_by_read_back
    }

    /// Whether execution `index` forwards what it reads, as long as it gets
    /// it: one length of a query-time `TimeShift` or chain over raw rows
    /// (`TimeIndexedPlan::forwards_what_it_reads`, split by
    /// [`Execution::read_back`]).
    pub(crate) fn forwards_what_it_reads(&self, index: usize) -> bool {
        self.forwards_of_execution[index]
    }

    /// How far back the consumer of the edge at `position` needs its producer
    /// to go, when that outputs what its readers read
    /// ([`outputs_what_its_readers_read`]); `None` for any other edge.
    pub(crate) fn read_need(&self, position: usize) -> Option<ReadBack> {
        self.read_need_of_edge.get(&position).copied()
    }

    /// Every execution reached from a query output, ascending.
    pub(crate) fn executions(&self) -> &[Execution] {
        &self.executions
    }

    /// Every $y_{\kappa,u,c,i}$, ascending.
    pub(crate) fn edges(&self) -> &[SelectableEdge] {
        &self.edges
    }

    /// The positions in [`Self::edges`] of the edges out of the execution
    /// at position `producer`.
    pub(crate) fn edges_out_of(&self, producer: usize) -> &[usize] {
        &self.edges_out_of[producer]
    }

    /// Each query output reference with the executions, by position, that
    /// may answer it, in `Memo::output_groups` order.
    pub(crate) fn answering(&self) -> &[(QueryId, Vec<usize>)] {
        &self.answering
    }

    /// Each query output reference the plan answers, in
    /// [`Self::answering`] order: the query, the group its operator root
    /// (or one operator of its scalar root) reads, and the executions, by
    /// position, that may answer it.
    pub(crate) fn answered_outputs(
        &self,
    ) -> impl Iterator<Item = (QueryId, MemoGroupId, &[usize])> + '_ {
        self.outputs
            .iter()
            .zip(&self.answering)
            .map(|(&(query, group), (_, executions))| (query, group, executions.as_slice()))
    }

    /// Every read of an execution's rows, as (the execution read, by
    /// position in [`Self::executions`]; its reader; how far back it reads,
    /// in ms, `None` when unbounded): each selectable edge into its
    /// producer, `need_ms_per_edge` by edge position
    /// (`crate::retention::edge_retention_need_ms`), and each query output
    /// into each execution that may answer it, the query's retained span
    /// ([`Self::retained_span_ms_of_query`]). Costing ($h_v$ at its largest), (R), the least $h_v$ of a
    /// selection and the greedy bound each fold it.
    pub(crate) fn reads_back<'a>(
        &'a self,
        need_ms_per_edge: &'a [Option<u64>],
    ) -> impl Iterator<Item = (usize, Reader, Option<u64>)> + 'a {
        let edges =
            self.edges().iter().zip(need_ms_per_edge).enumerate().map(
                |(position, (edge, &need_ms))| (edge.producer, Reader::Edge(position), need_ms),
            );
        let outputs = self.answering().iter().flat_map(move |(query, answering)| {
            let need_ms = self.retained_span_ms_of_query[query.0];
            answering
                .iter()
                .map(move |&index| (index, Reader::Output(*query), Some(need_ms)))
        });
        edges.chain(outputs)
    }

    /// Per query, by [`QueryId`], how far back from a request's end its
    /// evaluations' inputs are kept beyond their look-back, in ms
    /// ([`QueryWorkloadEntry::retained_range_span_ms`]).
    pub(crate) fn retained_span_ms_of_query(&self) -> &[u64] {
        &self.retained_span_ms_of_query
    }

    /// The positions in [`Self::edges`] of the edges into input `input` of
    /// the execution at position `consumer`.
    pub(crate) fn edges_into(&self, consumer: usize, input: usize) -> &[usize] {
        &self.edges_into[consumer][input]
    }

    /// The number of inputs of the execution at position `index`.
    pub(crate) fn input_count(&self, index: usize) -> usize {
        self.edges_into[index].len()
    }
}

/// Per memo group of `physical`, each (query, anchor) whose walk from the
/// groups its outputs read (`outputs`) reaches it ([`query_reads`]),
/// through the inputs of every candidate of a group.
fn reads_of_groups(
    physical: &PhysicalASAPMemoCandidates,
    entries: &[QueryWorkloadEntry],
    outputs: &[(QueryId, MemoGroupId)],
) -> HashMap<MemoGroupId, Vec<(usize, Option<TimeShift>)>> {
    let memo = &physical.logical_candidates.memo;
    let query_count = outputs
        .iter()
        .map(|(query, _)| query.0 + 1)
        .max()
        .unwrap_or(0);
    let mut starts = vec![Vec::new(); query_count];
    for &(query, group) in outputs {
        starts[query.0].push(group);
    }
    let inputs_of = |group: MemoGroupId| -> Vec<MemoGroupId> {
        let inputs: BTreeSet<MemoGroupId> = memo.groups()[group.0 as usize]
            .candidates
            .iter()
            .flat_map(|candidate| candidate.expression.operator.children())
            .copied()
            .collect();
        inputs.into_iter().collect()
    };
    query_reads(
        &starts,
        inputs_of,
        |group| memo.groups()[group.0 as usize].expression.request_anchor(),
        |_| false,
        entries,
    )
}

/// The exclusive choice query `query` is one alternative of
/// (`RepeatedDemand::FixedIntervalAt::exclusive_choice`), if any: asked in
/// some rounds only, never with its choice's other alternatives (only with
/// the queries of its own `alternative_index`), so a result only they
/// share may be better streamed once per reader than held.
fn exclusive_choice_of(entries: &[QueryWorkloadEntry], query: QueryId) -> Option<&str> {
    match entries.get(query.0).map(|entry| &entry.recurrence) {
        Some(QueryRecurrence::Repeated(RepeatedDemand::FixedIntervalAt {
            exclusive_choice: Some(choice),
            ..
        })) => Some(choice.as_str()),
        _ => None,
    }
}
