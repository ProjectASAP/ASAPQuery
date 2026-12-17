//! Execution demand shared by DAG evaluation and candidate-connection selection.
//!
//! This preserves the configured accounting policy, not an exact timestamp
//! union: different fixed intervals add, estimated rates add, and
//! one-off/scheduled demand uses a batch maximum.
//! Call `schedule_groups` or `evaluation_rate` on the chosen query subset
//! only; neither enumerates subsets. For retained query-time state pass `None` for each range evaluation
//! to cost once per request, as `computations` does.

use crate::node::analytical::AnalyticalCostError;
use crate::plan::kept_results::computed_range;
use crate::AnswerCache;
use asap_types::ir::operator::AtModifier;
use asap_types::ir::properties::ExecutionTiming;
use asap_types::ir::Operator;
use asap_types::plan::physical_asap_dag::{PhysicalASAPDAG, PhysicalASAPNodeId};
use asap_types::stages::{queries_of_context, query_reads, Lifetime};
use asap_types::workload::{
    exclusive_choice_fraction, greatest_common_divisor, QueryRecurrence, QueryWorkloadEntry,
    RangeEvaluation, RepeatedDemand,
};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

/// How a [`ScheduleGroup`]'s evaluations add to the others'.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Schedule {
    /// Repeating queries on one interval and phase: evaluated together,
    /// once per distinct instant their steps fall on.
    FixedInterval,
    /// One query with an estimated rate: its rate times its steps.
    EstimatedRate,
    /// The one-off, scheduled and unknown queries, run as one batch: the
    /// most evaluations among them, spread over the horizon.
    NonRepeating,
}

/// Queries of one node that are evaluated together, and how often the node
/// is computed for them. Groups add ([`evaluation_rate`]).
#[derive(Debug, Clone, PartialEq)]
pub struct ScheduleGroup {
    /// The queries in the group, as positions in the query list given to
    /// [`schedule_groups`], ascending.
    pub queries: Vec<usize>,
    /// How often the node is computed per second for these queries.
    pub evaluations_per_second: f64,
    /// Which kind of group it is.
    pub schedule: Schedule,
}

/// The queries of one fixed (interval, phase) schedule.
#[derive(Default)]
struct FixedSchedule<'r> {
    /// Each step in ms its queries use, with the longest span in ms at
    /// that step; once per request is the interval with span 0.
    longest_span_ms_by_step_ms: BTreeMap<u64, u64>,
    /// The queries, as positions in the query list.
    queries: Vec<usize>,
    /// The largest fraction of the schedule's times any query outside an
    /// exclusive choice is requested at.
    largest_requested_fraction: f64,
    /// Per exclusive choice, each reader's alternative index and requested
    /// fraction ([`exclusive_choice_fraction`]).
    readers_by_exclusive_choice: BTreeMap<&'r str, Vec<(Option<usize>, f64)>>,
}

/// The groups of `queries` evaluated together (each a recurrence with its
/// range evaluation), in the order [`evaluation_rate`] adds them: fixed
/// intervals by (interval, phase), then each estimated rate, then the
/// non-repeating batch. A request with a range evaluation is
/// [`RangeEvaluation::evaluations_per_request`] evaluations, one without it
/// one. Repeating queries with equal intervals and equal phases form one
/// group, every request ending at the same instant: a node they share is
/// computed once per distinct instant their steps fall on,
/// `end − k · step_ms` for `k · step_ms ≤ span_ms`. A query evaluated once
/// per request (no range, or one step) evaluates only at the end. Different
/// intervals or phases are different groups (an over-estimate for intervals
/// whose instants coincide, e.g. every 20 s and every 30 s meet every 60 s);
/// each estimated rate is its own group.
/// A fixed group is computed at the largest `requested_fraction` of its
/// queries' times (all of them when none gives one), the readers of one
/// exclusive choice (`exclusive_choice`, one alternative asked a time)
/// counting as one query at [`exclusive_choice_fraction`] of theirs: per
/// alternative (`alternative_index`, else each query alone) the largest
/// fraction, summed over the alternatives, at most 1.
/// One-off, scheduled and unknown queries form one batch group: the most
/// evaluations among them, spread over `non_repeating_query_horizon_seconds`.
pub fn schedule_groups<'r>(
    queries: impl IntoIterator<Item = (&'r QueryRecurrence, Option<RangeEvaluation>)>,
    non_repeating_query_horizon_seconds: f64,
) -> Result<Vec<ScheduleGroup>, AnalyticalCostError> {
    // Per interval in ms and phase in ms on it, its queries.
    let mut by_schedule: BTreeMap<(u32, u64), FixedSchedule<'r>> = BTreeMap::new();
    let mut estimated = Vec::new();
    let mut invocations = 0.0_f64;
    let mut non_repeating = Vec::new();
    for (query, (recurrence, range_evaluation)) in queries.into_iter().enumerate() {
        // Steps per request, on average (a range as computed may have a
        // fractional mean, `RangeEvaluation::mean_evaluations_per_request`).
        let steps = range_evaluation.map_or(1.0, |range| range.mean_evaluations_per_request());
        match recurrence {
            QueryRecurrence::Repeated(RepeatedDemand::FixedIntervalAt {
                interval,
                evaluation_phase,
                requested_fraction,
                exclusive_choice,
                alternative_index,
            }) => {
                if interval.0 == 0 {
                    return Err(AnalyticalCostError::InvalidRecurrence);
                }
                let phase_ms = evaluation_phase.0 % u64::from(interval.0);
                let (step_ms, span_ms) = range_evaluation
                    .filter(|range| range.span_ms > 0)
                    .map_or((u64::from(interval.0), 0), |range| {
                        (range.step_ms, range.span_ms)
                    });
                let schedule = by_schedule.entry((interval.0, phase_ms)).or_default();
                // A node read by queries requested at different fractions of
                // one schedule's times is computed at the largest: the
                // others' requests (a dependent query's, below its upstream
                // requested every time) fall on times it is computed anyway.
                // Exclusive alternatives are asked at different times, so
                // their fractions add; the readers of one alternative
                // (one `alternative_index`) are asked together.
                let requested = requested_fraction.unwrap_or(1.0);
                match exclusive_choice {
                    Some(choice) => schedule
                        .readers_by_exclusive_choice
                        .entry(choice.as_str())
                        .or_default()
                        .push((*alternative_index, requested)),
                    None => {
                        schedule.largest_requested_fraction =
                            schedule.largest_requested_fraction.max(requested)
                    }
                }
                let longest_span_ms = schedule
                    .longest_span_ms_by_step_ms
                    .entry(step_ms)
                    .or_default();
                *longest_span_ms = (*longest_span_ms).max(span_ms);
                schedule.queries.push(query);
            }
            QueryRecurrence::Repeated(RepeatedDemand::EstimatedRate(estimate)) => {
                let rate = estimate.expected_rate.0;
                if !rate.is_finite() || rate < 0.0 {
                    return Err(AnalyticalCostError::InvalidRecurrence);
                }
                estimated.push(ScheduleGroup {
                    queries: vec![query],
                    evaluations_per_second: rate * steps,
                    schedule: Schedule::EstimatedRate,
                });
            }
            QueryRecurrence::Repeated(RepeatedDemand::Scheduled(times)) => {
                invocations = invocations.max(times.len() as f64 * steps);
                non_repeating.push(query);
            }
            QueryRecurrence::OneTime {
                invocations: count, ..
            } => {
                invocations = invocations.max(*count as f64 * steps);
                non_repeating.push(query);
            }
            QueryRecurrence::Unknown => {
                invocations = invocations.max(steps);
                non_repeating.push(query);
            }
        }
    }
    let mut groups: Vec<ScheduleGroup> = by_schedule
        .into_iter()
        .map(|((interval_ms, _), schedule)| {
            let fraction = schedule
                .readers_by_exclusive_choice
                .values()
                .fold(schedule.largest_requested_fraction, |largest, readers| {
                    largest.max(exclusive_choice_fraction(readers).min(1.0))
                });
            ScheduleGroup {
                queries: schedule.queries,
                evaluations_per_second: 1_000.0 / f64::from(interval_ms)
                    * fraction
                    * distinct_instants_per_request(&schedule.longest_span_ms_by_step_ms),
                schedule: Schedule::FixedInterval,
            }
        })
        .collect();
    groups.extend(estimated);
    if !non_repeating.is_empty() {
        groups.push(ScheduleGroup {
            queries: non_repeating,
            evaluations_per_second: invocations / non_repeating_query_horizon_seconds,
            schedule: Schedule::NonRepeating,
        });
    }
    Ok(groups)
}

/// Evaluations per second of a node computed once for `queries` together:
/// the sum of their [`schedule_groups`].
pub fn evaluation_rate<'r>(
    queries: impl IntoIterator<Item = (&'r QueryRecurrence, Option<RangeEvaluation>)>,
    non_repeating_query_horizon_seconds: f64,
) -> Result<f64, AnalyticalCostError> {
    let groups = schedule_groups(queries, non_repeating_query_horizon_seconds)?;
    let rates = |schedule| {
        groups
            .iter()
            .filter(move |group| group.schedule == schedule)
            .map(|group| group.evaluations_per_second)
    };
    // Added as fixed intervals, estimated rates and the batch, each kind
    // summed on its own first.
    let repeated: f64 = rates(Schedule::FixedInterval).sum();
    let mut estimated = 0.0;
    for rate in rates(Schedule::EstimatedRate) {
        estimated += rate;
    }
    let batch = rates(Schedule::NonRepeating).next().unwrap_or(0.0);
    Ok(repeated + estimated + batch)
}

/// Number of offsets common to nonempty arithmetic progressions
/// `{k * step | k * step <= span}`. A checked LCM beyond the shortest span
/// means only offset zero is shared. Kept in costing so both evaluator and
/// MILP demand atoms use the same integer arithmetic without layer inversion.
pub fn offset_intersection_count(geometries: &[(u64, u64)]) -> i128 {
    let Some(span) = geometries.iter().map(|(_, span)| *span).min() else {
        return 0;
    };
    let mut lcm = 1u64;
    for &(step, _) in geometries {
        let step = step.max(1);
        match (lcm / greatest_common_divisor(lcm, step)).checked_mul(step) {
            Some(next) if next <= span => lcm = next,
            _ => return 1,
        }
    }
    i128::from(span / lcm) + 1
}

/// The distinct instants one request evaluates at, for steps in ms each with
/// the longest span in ms at that step: the union of the offsets
/// `k · step_ms ≤ span_ms` back from the request's end. One step needs no
/// union: `span_ms / step_ms + 1`, in reals (a range as a data plane
/// keeping its answers computes it may average a fractional number of
/// steps). Several steps count whole offsets: a fractional span among them
/// counts its whole steps only.
fn distinct_instants_per_request(longest_span_ms_by_step_ms: &BTreeMap<u64, u64>) -> f64 {
    if longest_span_ms_by_step_ms.len() == 1 {
        let (&step_ms, &span_ms) = longest_span_ms_by_step_ms.iter().next().expect("one step");
        return RangeEvaluation { step_ms, span_ms }.mean_evaluations_per_request();
    }
    // Inclusion-exclusion is bounded by 4095 intersections for up to twelve
    // distinct steps, regardless of the number of evaluations in each range.
    if longest_span_ms_by_step_ms.len() <= 12 {
        let geometries: Vec<_> = longest_span_ms_by_step_ms
            .iter()
            .map(|(&step, &span)| (step, span))
            .collect();
        let mut total = 0i128;
        for mask in 1usize..(1usize << geometries.len()) {
            let intersection: Vec<_> = geometries
                .iter()
                .enumerate()
                .filter(|(bit, _)| mask & (1 << bit) != 0)
                .map(|(_, geometry)| *geometry)
                .collect();
            let count = offset_intersection_count(&intersection);
            if mask.count_ones() % 2 == 1 {
                total += count;
            } else {
                total -= count;
            }
        }
        return total as f64;
    }
    let mut offsets_ms = BTreeSet::new();
    for (&step_ms, &span_ms) in longest_span_ms_by_step_ms {
        offsets_ms.extend((0..=span_ms / step_ms.max(1)).map(|k| k * step_ms));
    }
    offsets_ms.len() as f64
}

/// The nodes each query reads first, in query order: query `i` is the scalar
/// root keyed `i` when there is one, else the next operator root.
pub fn query_starts(dag: &PhysicalASAPDAG) -> Vec<Vec<PhysicalASAPNodeId>> {
    let mut roots = dag.roots.iter();
    (0..dag.roots.len() + dag.scalar_roots.len())
        .map(|query| {
            match dag
                .scalar_roots
                .iter()
                .find(|(position, _)| *position == query)
            {
                Some((_, expr)) => expr.operator_refs().into_iter().copied().collect(),
                None => roots.next().into_iter().copied().collect(),
            }
        })
        .collect()
}

/// How many times per second a node computed once for the queries
/// `reaching` it runs, at `timing` with `lifetime`: at ingestion time once
/// per second (each arriving row once); at query time at their combined
/// rate ([`evaluation_rate`]), a range query's steps each an evaluation
/// (with an `answer_cache`, the steps a request computes,
/// [`computed_range`]), except a node materialized across evaluations,
/// which is computed once per request (its newest window). Shared by [`computations`] and
/// Stage 3, which costs each candidate at the queries reaching its group.
///
/// Example: two queries every 60 s at phase 0 reaching a query-time
/// `OneEvaluation` node: 1/60 per second.
pub fn executions_per_second<'e>(
    timing: ExecutionTiming,
    lifetime: Lifetime,
    reaching: impl IntoIterator<Item = &'e QueryWorkloadEntry>,
    answer_cache: Option<AnswerCache>,
    non_repeating_query_horizon_seconds: f64,
) -> Result<f64, AnalyticalCostError> {
    if timing == ExecutionTiming::IngestionTime {
        return Ok(1.0);
    }
    let per_request = matches!(lifetime, Lifetime::AcrossEvaluations(_));
    evaluation_rate(
        reaching.into_iter().map(|entry| {
            (
                &entry.recurrence,
                (!per_request)
                    .then(|| computed_range(entry, answer_cache))
                    .flatten(),
            )
        }),
        non_repeating_query_horizon_seconds,
    )
}

/// What computes a node that is not materialized across evaluations once
/// per its own execution ([`consumers`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Consumer {
    /// Query `.0` (an operator or scalar root), at its own rate.
    Query(usize),
    /// Query `query` below a `TimeShift` anchored with `at` (`@ end()` or
    /// `@ start()`): once per request ([`context_executions_per_second`]).
    QueryRequest { query: usize, at: AtModifier },
    /// A node materialized across evaluations, at that node's rate.
    Materialized(PhysicalASAPNodeId),
}

/// The consumers of each node of `dag` not materialized across evaluations
/// that any consumer reaches ([`computations`]): the queries
/// ([`query_reads`](asap_types::stages::query_reads)) and the nodes materialized across evaluations whose
/// walk down their inputs reaches it before meeting such a node, each
/// once, sorted. A `OneEvaluation` node is computed within its consumers'
/// context, so a walk goes through it.
pub fn consumers(
    dag: &PhysicalASAPDAG,
    entries: &[QueryWorkloadEntry],
) -> HashMap<PhysicalASAPNodeId, Vec<Consumer>> {
    let materialized_nodes: Vec<PhysicalASAPNodeId> = dag
        .nodes
        .iter()
        .filter(|n| matches!(n.lifetime, Lifetime::AcrossEvaluations(_)))
        .map(|n| n.id)
        .collect();
    let is_materialized: HashSet<PhysicalASAPNodeId> = materialized_nodes.iter().copied().collect();
    let inputs = |id: PhysicalASAPNodeId| -> Vec<PhysicalASAPNodeId> {
        dag.edges
            .iter()
            .filter(|e| e.consumer == id)
            .map(|e| e.producer)
            .collect()
    };
    let payload: HashMap<PhysicalASAPNodeId, &Operator<PhysicalASAPNodeId>> = dag
        .nodes
        .iter()
        .map(|node| (node.id, &node.payload))
        .collect();
    let mut consumers: HashMap<_, Vec<Consumer>> = HashMap::new();
    let queries = query_reads(
        &query_starts(dag),
        inputs,
        |id| {
            payload
                .get(&id)
                .and_then(|operator| operator.request_anchor())
        },
        |id| is_materialized.contains(&id),
        entries,
    );
    for (id, reads) in queries {
        consumers
            .entry(id)
            .or_default()
            .extend(reads.into_iter().map(|read| match read {
                (query, None) => Consumer::Query(query),
                (query, Some(at)) => Consumer::QueryRequest { query, at },
            }));
    }
    // Each node materialized across evaluations, over the nodes it reads
    // down to the next such node.
    for &materialized in &materialized_nodes {
        let mut seen = HashSet::new();
        let mut stack = inputs(materialized);
        while let Some(id) = stack.pop() {
            if is_materialized.contains(&id) || !seen.insert(id) {
                continue;
            }
            consumers
                .entry(id)
                .or_default()
                .push(Consumer::Materialized(materialized));
            stack.extend(inputs(id));
        }
    }
    // Queries first, in order, then the materialized nodes.
    for of_node in consumers.values_mut() {
        of_node.sort();
    }
    consumers
}

/// How many times per second a node runs in one execution context of the
/// queries `queries` (a node not materialized across evaluations, run once
/// per execution of the context; Stage 3 and [`computations`] both cost it
/// so): with no `anchor`, at every evaluation of theirs, a range query's
/// steps each one ([`evaluation_rate`]); below a `TimeShift` anchored with
/// `anchor`, once per request: below `@ end()` once per distinct request
/// end ([`evaluation_rate`] of their request schedules); below
/// `@ start()` that per span, summed over the distinct spans, as two
/// queries requested together with different spans need the input at two
/// start times, and a result not kept across evaluations serves only the
/// request it is computed for.
///
/// Example: two range queries every 60 s at phase 0 with steps of 30 s,
/// spans 1 h and 2 m: below `@ start()` 2/60 per second (one run per
/// request of each); below `@ end()` both end at `k · 60 s`, 1/60 per
/// second.
///
/// With an `answer_cache`, a range request's steps are those it computes
/// ([`computed_range`]).
pub fn context_executions_per_second<'e>(
    anchor: Option<AtModifier>,
    queries: impl IntoIterator<Item = &'e QueryWorkloadEntry>,
    answer_cache: Option<AnswerCache>,
    non_repeating_query_horizon_seconds: f64,
) -> Result<f64, AnalyticalCostError> {
    let queries = queries.into_iter();
    match anchor {
        // Requests of one span need the input at one start time each;
        // different spans need it at different times of one request.
        Some(AtModifier::Start) => {
            // An instant query anchors `@ start()` where a span-0 range
            // query does.
            let mut by_span: BTreeMap<u64, Vec<&QueryRecurrence>> = BTreeMap::new();
            for entry in queries {
                by_span
                    .entry(entry.range_span_ms())
                    .or_default()
                    .push(&entry.recurrence);
            }
            by_span
                .values()
                .map(|recurrences| {
                    evaluation_rate(
                        recurrences.iter().map(|&recurrence| (recurrence, None)),
                        non_repeating_query_horizon_seconds,
                    )
                })
                .sum()
        }
        // Once per request end, however many steps the request evaluates.
        Some(_) => evaluation_rate(
            queries.map(|entry| (&entry.recurrence, None)),
            non_repeating_query_horizon_seconds,
        ),
        None => evaluation_rate(
            queries.map(|entry| (&entry.recurrence, computed_range(entry, answer_cache))),
            non_repeating_query_horizon_seconds,
        ),
    }
}

/// How often each node of `dag` is computed: `(multiplier, per_second)`
/// (module doc, "Cost model"). A node materialized across evaluations is
/// computed once for all its queries: once per second at ingestion time,
/// or once per request of the queries reaching it at query time, a chain
/// building only its newest tumbling window however many range steps it
/// evaluates ([`executions_per_second`]). `entries[q]` is query `q`'s
/// workload entry (its recurrence and range evaluation). Any other node
/// (ℓ None or `OneEvaluation`) is computed once per execution context of
/// the consumers that reach it ([`consumers`]; the execution contexts of
/// the concepts doc, section 5). A consumer is a query (operator or scalar
/// root) or a node materialized across evaluations; a walk stops at the
/// first such node it meets, and a node read several times within one
/// consumer's walk counts once for it. The queries on one evaluation grid
/// ([`QueryWorkloadEntry::evaluation_grid_ms`]) are one context, and the requests of the
/// queries on one grid below a `TimeShift` anchored with `@ end()` (or
/// `@ start()`) another, each at [`context_executions_per_second`]; a
/// materialized node is a context of its own, at its rate. Its
/// `multiplier` is that number of contexts. A node computed at ingestion
/// time, materialized or not, computes each arriving row once: once per
/// second, `(1, 1.0)`, however many ingestion-time views of however many
/// refresh windows read it. With an `answer_cache`, a range request's steps
/// are those it computes ([`computed_range`]).
pub fn computations(
    dag: &PhysicalASAPDAG,
    entries: &[QueryWorkloadEntry],
    answer_cache: Option<AnswerCache>,
    non_repeating_query_horizon_seconds: f64,
) -> Result<HashMap<PhysicalASAPNodeId, (u64, f64)>, AnalyticalCostError> {
    // Each node materialized across evaluations: its timing and lifetime.
    let materialized_nodes: HashMap<PhysicalASAPNodeId, (ExecutionTiming, Lifetime)> = dag
        .nodes
        .iter()
        .filter(|node| matches!(node.lifetime, Lifetime::AcrossEvaluations(_)))
        .map(|node| (node.id, (node.output_state.timing, node.lifetime)))
        .collect();
    let inputs = |id: PhysicalASAPNodeId| {
        dag.edges
            .iter()
            .filter(move |e| e.consumer == id)
            .map(|e| e.producer)
    };
    let starts = query_starts(dag);
    // The queries reaching each node, through any node.
    let mut reached: HashMap<PhysicalASAPNodeId, Vec<usize>> = HashMap::new();
    for (query, start) in starts.iter().enumerate() {
        let mut stack = start.clone();
        while let Some(id) = stack.pop() {
            let queries = reached.entry(id).or_default();
            if queries.last() == Some(&query) {
                continue;
            }
            queries.push(query);
            stack.extend(inputs(id));
        }
    }
    let mut rate_of_materialized = HashMap::new();
    for (&id, &(timing, lifetime)) in &materialized_nodes {
        let reaching = reached
            .get(&id)
            .into_iter()
            .flatten()
            .filter_map(|&q| entries.get(q));
        let rate = executions_per_second(
            timing,
            lifetime,
            reaching,
            answer_cache,
            non_repeating_query_horizon_seconds,
        )?;
        rate_of_materialized.insert(id, rate);
    }
    let mut count: HashMap<_, (u64, f64)> = HashMap::new();
    for (id, of_node) in consumers(dag, entries) {
        let entry = count.entry(id).or_default();
        // The queries reaching it, per anchor.
        let mut queries_by_anchor: BTreeMap<Option<AtModifier>, BTreeSet<usize>> = BTreeMap::new();
        for consumer in of_node {
            let (query, anchor) = match consumer {
                Consumer::Query(query) => (query, None),
                Consumer::QueryRequest { query, at } => (query, Some(at)),
                Consumer::Materialized(node) => {
                    entry.0 += 1;
                    entry.1 += rate_of_materialized[&node];
                    continue;
                }
            };
            queries_by_anchor.entry(anchor).or_default().insert(query);
        }
        // One context per (evaluation grid, anchor).
        for (anchor, reaching) in queries_by_anchor {
            let grids: BTreeSet<u64> = reaching
                .iter()
                .map(|&query| {
                    entries
                        .get(query)
                        .map_or(1, QueryWorkloadEntry::evaluation_grid_ms)
                })
                .collect();
            for grid_ms in grids {
                let queries = queries_of_context(grid_ms, reaching.iter().copied(), entries);
                entry.0 += 1;
                entry.1 += context_executions_per_second(
                    anchor,
                    queries.iter().filter_map(|&query| entries.get(query)),
                    answer_cache,
                    non_repeating_query_horizon_seconds,
                )?;
            }
        }
    }
    Ok(dag
        .nodes
        .iter()
        .map(|n| {
            let times = match rate_of_materialized.get(&n.id) {
                Some(&rate) => (1, rate),
                // Each arriving row is computed once at ingestion, whatever
                // its consumers.
                None if n.output_state.timing == ExecutionTiming::IngestionTime => (1, 1.0),
                None => count.get(&n.id).copied().unwrap_or((0, 0.0)),
            };
            (n.id, times)
        })
        .collect())
}

#[cfg(test)]
mod tests;
