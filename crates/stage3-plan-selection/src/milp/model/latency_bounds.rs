//! Cost model 1's latency bounds: rows of the selection MILP that keep the
//! plan within each query's `max_latency_ms`, each group latency bound and
//! each round's interval. A round's queries are all issued at its clock's
//! tick, so the bounds are those of a deterministic schedule (no queueing):
//!
//! - per query: its query-time latency $E_q \le$ `max_latency_ms` ($E_q$
//!   the query-time work it reads, each execution once, plus its fixed
//!   cost per request; the freshness wait is not bounded);
//! - per group $G$ with bound $L$ (Graham's list-scheduling bound):
//!   $CP_G + W_G / (P - B(x)) \le L$, the value the plan report gives:
//!   $W_G$ the query-time work of $G$'s queries in core-ms, an execution
//!   several of them read once; $CP_G$ the $E_q$ summed along a chain of
//!   [`QueryDependency`]; $P$ the deployment's cores
//!   (`DataPlaneExecution::cpu_cores`); $B(x)$ the plan's ingest and
//!   precompute cores. Without $P$: $CP_G \le L$;
//! - per round, for each clock and each set of clocks whose ticks
//!   coincide: $W + T \cdot B(x) \le T \cdot P$, $W$ their queries' work,
//!   $T$ the shortest of their intervals (only with $P$).
//!
//! A group's row is not linear: it divides by the free cores. It holds at
//! breakpoints $b$ of the background instead: a binary says whether
//! $B(x) \ge b$, and then $CP + W / (P - b) \le L$. Every plan the report
//! accepts meets these rows, as its own background is at least $b$. A plan
//! that meets them and not the report's bound is cut off and may add a
//! breakpoint, and the solve repeats ([`super::latency_search`]).
//!
//! A target no plan meets, or none together with the others, is best
//! effort ([`super::latency_search::solve_within_latency_targets`]); the rounds' rows always hold.
//!
//! The rows are worst-case: a dependent requested in a fraction of the
//! rounds counts in full, and of an exclusive choice's alternatives (at
//! most one requested per round) the work and critical path are each
//! scenario's (one alternative per choice), every scenario bounded.
//! Before the MILP, a query-time execution whose least query-time latency
//! is over the bound of every query that may read it is left out
//! ([`over_every_readers_bound`]).

use std::collections::{BTreeMap, BTreeSet, HashSet};

use good_lp::{constraint, variable, Constraint, Expression, ProblemVariables, Variable};

use asap_cost::{
    dependency_chains, group_latency_ms, ingest_decode_cpu_core_seconds_per_second,
    request_fixed_cost, round_scenarios, CostInputs, LatencyLimit, LatencyTarget,
};
use asap_types::ir::properties::ExecutionTiming;
use asap_types::stages::PhysicalCandidateId;
use asap_types::workload::{
    greatest_common_divisor, DataWorkload, GroupLatencyBound, QueryDependency, QueryRecurrence,
    RepeatedDemand,
};

use super::independent_blocks::Aggregator;
use super::{at_ingestion, once_per_request, SelectionInputs, SelectionVariables, SolvedSelection};
use crate::cost::ExecutionCosts;
use crate::milp::retention::{store_read_terms, store_use_beyond_least};
use crate::selectable::{QueryId, Reader as SelectableReader};

/// The most distinct clocks whose coinciding sets are enumerated; with
/// more, only the set of the clocks that coincide with every other one is
/// bounded beside each clock alone.
const MOST_ENUMERATED_CLOCKS: usize = 12;

/// The least limit a target's row is scaled by, ms (a target may be 0).
const LEAST_LIMIT_MS: f64 = 1e-6;

/// How far the rows are from what is accepted (`LatencyLimit::accepts`),
/// relative to the limit: wider than the solver's tolerance. The rows only
/// guide the search: a plan is accepted on its own values
/// (`super::latency_search`).
///
/// - A limit the workload states: the rows admit this much more, so an error
///   within the margin refuses no plan that is accepted.
/// - A limit the search sets itself, some way above a least value or sum: the
///   rows admit this much less, so it refuses no plan they admit. Otherwise
///   each of many plans of one cost that lie in between is cut off alone:
///   one solver seed took over 20 minutes for that, not one.
pub(super) const MARGIN: f64 = 1e-5;

/// What a target's rows are scaled to: the most its value may be, its limit and
/// the excess allowed ([`LatencyModel::most_in_limits`]), is this much. The solver
/// holds a row to 1e-6 (HiGHS's `mip_feasibility_tolerance`), so to 1e-8 of that,
/// well within [`MARGIN`].
const LIMIT_IN_ROWS: f64 = 100.0;

/// The relative gap a [`Goal::Completion`] solve stops at: it only asks for
/// some cheap plan to start from.
const COMPLETION_GAP: f64 = 0.5;

/// What the latency rows read beside the selection's inputs.
pub(crate) struct LatencyBoundInputs<'a> {
    /// The time one run of each execution and edge takes at query time, ms
    /// (`Quantity::QueryMsPerRun`): $E_q$'s.
    pub(crate) query_ms: &'a ExecutionCosts,
    /// The CPU time of that run, ms (`Quantity::QueryCpuMsPerRun`): $W$'s.
    pub(crate) query_cpu_ms: &'a ExecutionCosts,
    /// CPU core-seconds per second of each execution and edge
    /// (`Quantity::CpuCoreSecondsPerSecond`): the background of the
    /// ingestion-time ones.
    pub(crate) cpu: &'a ExecutionCosts,
    pub(crate) group_latency_bounds: &'a [GroupLatencyBound],
    pub(crate) query_dependencies: &'a [QueryDependency],
    pub(crate) cost_inputs: &'a CostInputs,
    pub(crate) data: &'a DataWorkload,
}

/// One latency target in a solve: its limit, and whether the solve may
/// exceed it.
#[derive(Debug, Clone, Copy)]
pub(super) struct TargetLimit {
    pub(super) target: LatencyTarget,
    pub(super) limit: LatencyLimit,
    /// `None`: a hard row. `Some`: the plan may be over it, the relative
    /// excess counted in this sum.
    pub(super) excess: Option<Excess>,
    /// Whether the search set the limit, not the workload ([`MARGIN`]).
    pub(super) relaxed: bool,
}

impl TargetLimit {
    /// The most the rows admit for a plan with no excess, ms.
    pub(super) fn most_admitted_ms(&self) -> f64 {
        let ms = self.limit.ms.max(LEAST_LIMIT_MS);
        match (self.excess, self.relaxed) {
            // What is accepted has no excess.
            (Some(_), _) => self.limit.most_accepted_ms().max(LEAST_LIMIT_MS),
            (None, false) => self.limit.most_accepted_ms().max(LEAST_LIMIT_MS) + MARGIN * ms,
            (None, true) => self.limit.ms - MARGIN * ms,
        }
    }
}

/// The most the rows admit for a sum of excesses of at most `most`, which the
/// search sets ([`MARGIN`]).
pub(super) fn most_admitted_sum(most: f64) -> f64 {
    most - MARGIN * (1.0 + most)
}

/// Which sum a target's relative excess counts in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Excess {
    /// Targets some plan meets.
    Meetable,
    /// Targets no plan meets, over their least achievable latency.
    Unmeetable,
}

/// What a solve with latency rows minimizes.
#[derive(Debug, Clone, Copy)]
pub(super) enum Goal {
    /// The plan's cost per second.
    Cost,
    /// The plan's cost per second, to within [`COMPLETION_GAP`]: some cheap
    /// plan of those the rows allow.
    Completion,
    /// The sum of relative excesses.
    LeastExcess(Excess),
    /// A target's value, known to be at most `most_ms`, in `unit_ms`.
    LeastValue {
        target: LatencyTarget,
        most_ms: Option<f64>,
        unit_ms: f64,
    },
}

/// A binary of the selection that is 1 in some plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Chosen {
    /// $x$, by position in `SelectableExecutions::executions`.
    Execution(usize),
    /// $y$, by position in `SelectableExecutions::edges`.
    Edge(usize),
    /// $z$, by query and answering execution.
    Output(QueryId, usize),
}

/// A row that cuts off a plan and every plan whose value of some target or
/// round is no less for the same reason ([`cut_of`]): not all of
/// `chosen` are selected, or one of `lowering` is.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct Cut {
    pub(super) chosen: BTreeSet<Chosen>,
    /// The ingestion-time executions not in the plan that may take more off
    /// the background than they add, by position.
    pub(super) lowering: Vec<usize>,
}

impl Cut {
    /// Whether it cuts off `plan`: the one it was made for, or another that has
    /// all of `chosen` and none of `lowering`.
    pub(super) fn cuts_off(&self, plan: &SolvedSelection) -> bool {
        self.chosen.iter().all(|chosen| match chosen {
            Chosen::Execution(index) => plan.execution_positions.contains(index),
            Chosen::Edge(position) => plan.edge_positions.contains(position),
            Chosen::Output(query, index) => plan.answering_positions.contains(&(*query, *index)),
        }) && !self
            .lowering
            .iter()
            .any(|index| plan.execution_positions.contains(index))
    }
}

/// What one solve with latency rows reads: the inputs, each answered
/// query's reach, the executions left out before the MILP, the targets'
/// limits, the most each excess sum may be, the cuts and the goal.
#[derive(Clone, Copy)]
pub(crate) struct LatencyModel<'a> {
    pub(super) bounds: &'a LatencyBoundInputs<'a>,
    pub(super) readers: &'a [Reader],
    pub(super) excluded: &'a [bool],
    /// Some plan the rows allow, when one is known: the solve starts from it
    /// and leaves out the executions dearer than it.
    pub(super) feasible: Option<&'a SolvedSelection>,
    /// The background cores the group rows hold at, ascending: what every
    /// plan uses, then the breakpoints.
    pub(super) background_breakpoints: &'a [f64],
    /// [`least_query_ms`].
    pub(super) least_ms: &'a [f64],
    pub(super) limits: &'a [TargetLimit],
    /// The rounds that must fit, of [`coinciding_clocks`].
    pub(super) rounds: &'a [Round],
    /// `(Meetable, Unmeetable)`; `None`: no bound.
    pub(super) most_excess: (Option<f64>, Option<f64>),
    pub(super) cuts: &'a [&'a Cut],
    pub(super) goal: Goal,
    /// Whether it repeats a solve whose result contradicts a known plan.
    pub(super) repeats: bool,
}

impl LatencyModel<'_> {
    /// Whether the solve minimizes cost, so its optimum is a plan cost.
    pub(super) fn minimizes_cost(&self) -> bool {
        matches!(self.goal, Goal::Cost | Goal::Completion)
    }

    /// The cost per second, less the request overhead, of `feasible` when the
    /// solve minimizes cost: another goal's optimum may cost more.
    pub(super) fn feasible_cost_per_second(&self) -> Option<f64> {
        self.feasible
            .filter(|_| self.minimizes_cost())
            .map(|plan| plan.cost_per_second_without_request_overhead)
    }

    /// The most `limit`'s target may exceed it by, relative; `None`: no
    /// bound.
    fn most_excess_of(&self, limit: &TargetLimit) -> Option<f64> {
        match limit.excess {
            None => Some(0.0),
            Some(Excess::Meetable) => self.most_excess.0,
            Some(Excess::Unmeetable) => self.most_excess.1,
        }
    }

    /// The most a target whose excess counts in `class` may be, in its limits:
    /// what its rows and the sum are relative to. Relative to the limit alone, a
    /// limit of microseconds beside reads of minutes gives coefficients of 1e9,
    /// in which the solver's tolerance hides real differences.
    pub(super) fn most_in_limits(most_excess: (Option<f64>, Option<f64>), class: Excess) -> f64 {
        let most = match class {
            Excess::Meetable => most_excess.0,
            Excess::Unmeetable => most_excess.1,
        };
        1.0 + most.unwrap_or(0.0)
    }

    /// The target the solve minimizes, if one.
    fn goal_target(&self) -> Option<LatencyTarget> {
        match self.goal {
            Goal::LeastValue { target, .. } => Some(target),
            Goal::Cost | Goal::Completion | Goal::LeastExcess(_) => None,
        }
    }

    /// Whether a row or the goal reads a group's latency.
    fn reads_a_group(&self) -> bool {
        self.limits
            .iter()
            .map(|limit| limit.target)
            .chain(self.goal_target())
            .any(|target| matches!(target, LatencyTarget::Group(_)))
    }

    /// The queries some row or the goal reads.
    pub(super) fn queries_in_rows(&self, selection: &SelectionInputs<'_>) -> BTreeSet<usize> {
        self.limits
            .iter()
            .map(|limit| limit.target)
            .chain(self.goal_target())
            .flat_map(|target| match target {
                LatencyTarget::Query(query) => vec![query],
                LatencyTarget::Group(group) => {
                    answered(selection, &self.bounds.group_latency_bounds[group])
                }
            })
            .chain(self.rounds.iter().flat_map(|round| round.queries.clone()))
            .collect()
    }

    /// The unit of a [`Goal::LeastValue`] solve's objective, ms, for values of
    /// about `ms`: they are [`LIMIT_IN_ROWS`] of it.
    pub(super) fn unit_ms(ms: f64) -> f64 {
        ms.max(LEAST_LIMIT_MS) / LIMIT_IN_ROWS
    }

    /// The most a target's value may be in the rows, ms, when `excess`
    /// (relative) is allowed.
    fn most_in_rows_ms(limit: LatencyLimit, excess: f64) -> f64 {
        let least_ms = limit.ms.max(LEAST_LIMIT_MS);
        limit.most_accepted_ms().max(LEAST_LIMIT_MS) + least_ms * (excess + 2.0 * MARGIN)
    }

    /// With it HiGHS 1.15 can return the plan it starts from as the optimum
    /// although that plan meets every row and the rows admit a better one: in 23
    /// of 2,456 solves for a target's least value over random workloads. Without it
    /// that is rarer (6 of 87,000), and no one way is always right, so a least value
    /// or excess is solved for in several. For the least cost either way loses the
    /// optimum, in about one solve in 10,000.
    pub(super) fn aggregator(&self) -> Aggregator {
        match self.goal {
            Goal::LeastValue { .. } | Goal::LeastExcess(_) => Aggregator::OffInSeveralWays,
            Goal::Cost => Aggregator::OnAndOff,
            Goal::Completion => Aggregator::On,
        }
    }

    /// How far above the optimum, relative to it, the solve may stop.
    pub(super) fn relative_gap(&self) -> f64 {
        match self.goal {
            Goal::Completion => COMPLETION_GAP,
            Goal::Cost | Goal::LeastExcess(_) | Goal::LeastValue { .. } => 0.0,
        }
    }
}

/// Queries issued at one instant, which must finish within `interval_ms`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Round {
    pub(super) interval_ms: u64,
    pub(super) queries: Vec<usize>,
}

/// One answered query as the latency rows read it.
#[derive(Debug, Clone)]
pub(super) struct Reader {
    pub(super) query: QueryId,
    pub(super) answering: Vec<usize>,
    /// Executions it may read, from its answering ones down the selectable
    /// edges, stopping at ingestion time; ascending.
    pub(super) reach: BTreeSet<usize>,
    /// Edges between them, by position.
    edges: Vec<usize>,
    /// Its fixed latency per request, ms.
    request_ms: f64,
    /// Its fixed CPU per request (every step's), ms.
    request_cpu_ms: f64,
    /// Steps per request, each its CPU.
    steps: f64,
    /// Rounds of steps per request over the query threads, each its time.
    step_rounds: f64,
    /// Its clock: (interval, phase within the interval), ms; `None` for a
    /// query that does not repeat on a fixed interval.
    clock: Option<(u64, u64)>,
}

/// Whether any latency row applies: a query with a bound, a group bound,
/// or the deployment's cores (the rounds).
pub(crate) fn any_latency_bound(
    entries: &[asap_types::workload::QueryWorkloadEntry],
    group_latency_bounds: &[GroupLatencyBound],
    cost_inputs: &CostInputs,
) -> bool {
    entries
        .iter()
        .any(|entry| entry.requirements.max_latency_ms.is_some())
        || !group_latency_bounds.is_empty()
        || cost_inputs.data_plane_execution.cpu_cores.is_some()
}

/// Each answered query's reach, fixed costs and clock; a query with a
/// scalar root (`42`) reads nothing and takes its fixed costs.
pub(super) fn readers(selection: &SelectionInputs<'_>, cost_inputs: &CostInputs) -> Vec<Reader> {
    let selectable = selection.selectable;
    let mut by_query: BTreeMap<QueryId, Vec<usize>> = (0..selection.entries.len())
        .map(|query| (QueryId(query), Vec::new()))
        .collect();
    for (query, answering) in selectable.answering() {
        by_query
            .entry(*query)
            .or_default()
            .extend(answering.iter().copied());
    }
    by_query
        .into_iter()
        .map(|(query, answering)| {
            let entry = selection.entries.get(query.0);
            let fixed = request_fixed_cost(entry, cost_inputs);
            let mut reach = BTreeSet::new();
            let mut edges = Vec::new();
            let mut stack = answering.clone();
            while let Some(execution) = stack.pop() {
                if !reach.insert(execution) || at_ingestion(selection, execution) {
                    continue;
                }
                for input in 0..selectable.input_count(execution) {
                    for &position in selectable.edges_into(execution, input) {
                        edges.push(position);
                        stack.push(selectable.edges()[position].producer);
                    }
                }
            }
            edges.sort_unstable();
            edges.dedup();
            let clock = match entry.map(|entry| &entry.recurrence) {
                Some(QueryRecurrence::Repeated(RepeatedDemand::FixedIntervalAt {
                    interval,
                    evaluation_phase,
                    ..
                })) if interval.0 > 0 => {
                    let interval = u64::from(interval.0);
                    Some((interval, evaluation_phase.0 % interval))
                }
                _ => None,
            };
            Reader {
                query,
                answering,
                reach,
                edges,
                request_ms: fixed.latency_ms,
                request_cpu_ms: fixed.cpu_ms,
                steps: fixed.steps,
                step_rounds: fixed.step_rounds,
                clock,
            }
        })
        .collect()
}

/// Execution `index`'s query-time work per run at the largest retention
/// its readers may need, ms (0 when it could not be costed).
fn work_ms(costs: &ExecutionCosts, index: usize) -> f64 {
    costs.per_execution_at_largest_retention[index]
        .as_ref()
        .copied()
        .unwrap_or(0.0)
        .max(0.0)
}

/// Edge `position`'s producer-dependent share of `costs`, ms: its
/// consumer's time reading that producer less its time reading the one
/// the consumer's own share assumes, so it may be negative.
fn edge_work_ms(costs: &ExecutionCosts, position: usize) -> f64 {
    costs.per_edge[position].unwrap_or(0.0)
}

/// Per input of execution `index`, the least any edge into it takes off
/// the execution's time, at most 0, ms.
fn least_edge_share_ms(
    selection: &SelectionInputs<'_>,
    query_ms: &ExecutionCosts,
    index: usize,
) -> Vec<f64> {
    let selectable = selection.selectable;
    (0..selectable.input_count(index))
        .map(|input| {
            selectable
                .edges_into(index, input)
                .iter()
                .map(|&position| edge_work_ms(query_ms, position))
                .fold(0.0, f64::min)
        })
        .collect()
}

/// Per execution, its least query-time latency, ms: its own time and, per
/// input, the cheapest producer beneath it; the inputs' largest, a lower
/// bound whatever they share. 0 at ingestion time.
pub(super) fn least_query_ms(
    selection: &SelectionInputs<'_>,
    query_ms: &ExecutionCosts,
) -> Vec<f64> {
    // Depth-first, in post-order; an execution on a cycle of selectable
    // edges counts what is below it once (0 for the edge closing the cycle).
    fn least_of(
        index: usize,
        selection: &SelectionInputs<'_>,
        query_ms: &ExecutionCosts,
        least: &mut Vec<Option<f64>>,
        open: &mut BTreeSet<usize>,
    ) -> f64 {
        if let Some(known) = least[index] {
            return known;
        }
        if at_ingestion(selection, index) || !open.insert(index) {
            return 0.0;
        }
        let selectable = selection.selectable;
        let shares = least_edge_share_ms(selection, query_ms, index);
        let all_shares: f64 = shares.iter().sum();
        // The inputs' largest, each with the most the others may take off.
        let mut largest_input = all_shares;
        for (input, share) in shares.iter().enumerate() {
            let cheapest = selectable
                .edges_into(index, input)
                .iter()
                .filter(|&&position| query_ms.per_edge[position].is_some())
                .map(|&position| {
                    let producer = selectable.edges()[position].producer;
                    edge_work_ms(query_ms, position)
                        + least_of(producer, selection, query_ms, least, open)
                })
                .fold(f64::INFINITY, f64::min);
            if cheapest.is_finite() {
                largest_input = largest_input.max(cheapest + all_shares - share);
            }
        }
        open.remove(&index);
        let value = (work_ms(query_ms, index) + largest_input).max(0.0);
        least[index] = Some(value);
        value
    }
    let count = selection.selectable.executions().len();
    let mut least = vec![None; count];
    let mut open = BTreeSet::new();
    (0..count)
        .map(|index| least_of(index, selection, query_ms, &mut least, &mut open))
        .collect()
}

/// Per execution, whether it is a query-time execution whose least
/// query-time latency, plus a reader's fixed cost per request, is over the
/// hard limit in `limits` of every query that may read it. Compared in f64,
/// away from the solver's tolerances.
pub(super) fn over_every_readers_bound(
    selection: &SelectionInputs<'_>,
    bounds: &LatencyBoundInputs<'_>,
    readers: &[Reader],
    least_ms: &[f64],
    limits: &[TargetLimit],
) -> Vec<bool> {
    let hard_limit: BTreeMap<usize, LatencyLimit> = limits
        .iter()
        .filter_map(|limit| match (limit.target, limit.excess) {
            (LatencyTarget::Query(query), None) => Some((query, limit.limit)),
            _ => None,
        })
        .collect();
    let execution = &bounds.cost_inputs.data_plane_execution;
    (0..least_ms.len())
        .map(|index| {
            let mut readers_of = readers
                .iter()
                .filter(|reader| reader.reach.contains(&index))
                .peekable();
            !at_ingestion(selection, index)
                && readers_of.peek().is_some()
                && readers_of.all(|reader| {
                    let least = (reader.request_ms + least_ms[index])
                        .max(execution.request_latency_floor_ms);
                    hard_limit
                        .get(&reader.query.0)
                        .is_some_and(|limit| !limit.accepts(least))
                })
        })
        .collect()
}

/// What each query may take at most in a solve of `model`, ms.
#[derive(Default)]
struct MostQueryMs {
    /// Its latency: its own limit.
    latency: BTreeMap<usize, f64>,
    /// Its latency and, over the deployment's cores, its CPU time: the limit
    /// of each group it is in, less the least latencies of the queries
    /// before and after it on its longest chain (the group's latency is at
    /// least $CP + W / P$).
    latency_and_cpu: BTreeMap<usize, f64>,
}

/// Each limit with the most excess its sum allows and, under a goal to
/// lower a target's value, that value so far. A query without one is
/// absent. Example: a group of least 2,694 ms whose third query takes at
/// least 2,077 ms leaves 617 ms to the first.
fn most_query_ms(selection: &SelectionInputs<'_>, model: &LatencyModel<'_>) -> MostQueryMs {
    let bounds = model.bounds;
    let least_latency: BTreeMap<usize, f64> = model
        .readers
        .iter()
        .map(|reader| {
            let least = reader
                .answering
                .iter()
                .map(|&index| model.least_ms[index])
                .fold(f64::INFINITY, f64::min);
            (reader.query.0, reader.request_ms + least)
        })
        .collect();
    let mut most = MostQueryMs::default();
    let mut limit_target = |target: LatencyTarget, limit_ms: f64| {
        let group = match target {
            LatencyTarget::Query(query) => {
                let known = most.latency.entry(query).or_insert(f64::INFINITY);
                *known = known.min(limit_ms);
                return;
            }
            LatencyTarget::Group(group) => &bounds.group_latency_bounds[group],
        };
        for scenario in round_scenarios(&answered(selection, group), selection.entries) {
            for chain in dependency_chains(&scenario, bounds.query_dependencies) {
                let least: f64 = chain.iter().map(|query| least_latency[query]).sum();
                for query in chain {
                    let left = limit_ms - (least - least_latency[&query]);
                    let known = most.latency_and_cpu.entry(query).or_insert(f64::INFINITY);
                    *known = known.min(left);
                }
            }
        }
    };
    for limit in model.limits {
        if let Some(excess) = model.most_excess_of(limit) {
            limit_target(
                limit.target,
                LatencyModel::most_in_rows_ms(limit.limit, excess),
            );
        }
    }
    if let Goal::LeastValue {
        target,
        most_ms: Some(most_ms),
        ..
    } = model.goal
    {
        limit_target(target, most_ms * (1.0 + 2.0 * MARGIN));
    }
    most
}

/// The executions and edges no plan has `reader` read within `most_ms` of
/// its latency and `per_cpu_ms` times its CPU time: the cheapest path down to
/// each, and the least latency beneath it, is over it.
fn unreadable_within(
    selection: &SelectionInputs<'_>,
    bounds: &LatencyBoundInputs<'_>,
    reader: &Reader,
    least_ms: &[f64],
    most_ms: f64,
    per_cpu_ms: f64,
) -> (BTreeSet<usize>, BTreeSet<usize>) {
    let selectable = selection.selectable;
    let most_ms = most_ms - reader.request_ms - per_cpu_ms * reader.request_cpu_ms;
    // The cheapest path above each execution, by relaxation to a fixed
    // point (times are not negative).
    let mut above: BTreeMap<usize, f64> = reader.answering.iter().map(|&e| (e, 0.0)).collect();
    let mut open: Vec<usize> = reader.answering.clone();
    let through = |above: &BTreeMap<usize, f64>, position: usize| -> Option<f64> {
        let edge = selectable.edges()[position];
        let consumer = edge.consumer;
        let input = selection.physical.edge(edge.edge).input_index_of_consumer;
        // The consumer's time with this producer, the other inputs taking
        // off the most they may.
        let taken_by = |costs| {
            let shares = least_edge_share_ms(selection, costs, consumer);
            let others = shares.iter().sum::<f64>() - shares[input];
            (work_ms(costs, consumer) + others + edge_work_ms(costs, position)).max(0.0)
        };
        let cpu = per_cpu_ms * taken_by(bounds.query_cpu_ms);
        Some(above.get(&consumer)? + taken_by(bounds.query_ms) + cpu)
    };
    while let Some(consumer) = open.pop() {
        if at_ingestion(selection, consumer) {
            continue;
        }
        for input in 0..selectable.input_count(consumer) {
            for &position in selectable.edges_into(consumer, input) {
                let producer = selectable.edges()[position].producer;
                let Some(ms) = through(&above, position) else {
                    continue;
                };
                if above.get(&producer).is_none_or(|&known| ms < known) {
                    above.insert(producer, ms);
                    open.push(producer);
                }
            }
        }
    }
    let executions = reader
        .reach
        .iter()
        .copied()
        .filter(|index| {
            above
                .get(index)
                .is_none_or(|ms| ms + least_ms[*index] > most_ms)
        })
        .collect();
    let edges = reader
        .edges
        .iter()
        .copied()
        .filter(|&position| {
            let producer = selectable.edges()[position].producer;
            through(&above, position).is_none_or(|ms| ms + least_ms[producer] > most_ms)
        })
        .collect();
    (executions, edges)
}

/// One reader's variables: its reads of executions and of edges.
struct ReadVariables {
    executions: BTreeMap<usize, Variable>,
    edges: BTreeMap<usize, Variable>,
    /// $E_q$, ms.
    latency: Expression,
}

/// The latency rows of `model` over the selection's `variables` and the
/// executions `kept`, their variables added to `problem`, and the goal's
/// expression (empty when the goal is the cost).
pub(crate) fn latency_bound_rows(
    selection: &SelectionInputs<'_>,
    model: &LatencyModel<'_>,
    variables: &SelectionVariables,
    kept: &[bool],
    problem: &mut ProblemVariables,
) -> (Vec<Constraint>, Expression) {
    let bounds = model.bounds;
    let selectable = selection.selectable;
    let mut rows = Vec::new();
    // The readers some row or the goal reads.
    let needed = model.queries_in_rows(selection);
    let readers: Vec<&Reader> = model
        .readers
        .iter()
        .filter(|reader| needed.contains(&reader.query.0))
        .collect();
    // Per reader: reads as a flow down its selected path (what it reads of
    // a consumer flows into exactly one selected producer per input, at
    // most the edge's y; a producer is read at least as much as any edge
    // into it), and E_q.
    let most_query_ms = most_query_ms(selection, model);
    // Per execution, whether only one query may read it: a query-time
    // execution is selected only when some query reads it ((F)), so then its
    // x and y are that query's reads.
    let mut reader_count = vec![0_usize; selectable.executions().len()];
    for reader in model.readers {
        for &index in &reader.reach {
            reader_count[index] += 1;
        }
    }
    let has_one_reader: Vec<bool> = reader_count
        .iter()
        .enumerate()
        .map(|(index, &count)| count == 1 && !at_ingestion(selection, index))
        .collect();
    let cores = bounds.cost_inputs.data_plane_execution.cpu_cores;
    let per_cpu_ms = cores.map_or(0.0, |cores| 1.0 / f64::from(cores));
    let reads: Vec<ReadVariables> = readers
        .iter()
        .map(|reader| {
            let (mut unread, mut unread_edges) = (BTreeSet::new(), BTreeSet::new());
            for (most, per_cpu_ms) in [
                (&most_query_ms.latency, 0.0),
                (&most_query_ms.latency_and_cpu, per_cpu_ms),
            ] {
                if let Some(&most) = most.get(&reader.query.0) {
                    let least_ms = model.least_ms;
                    let (executions, edges) =
                        unreadable_within(selection, bounds, reader, least_ms, most, per_cpu_ms);
                    unread.extend(executions);
                    unread_edges.extend(edges);
                }
            }
            let executions: BTreeMap<usize, Variable> = reader
                .reach
                .iter()
                .filter(|&&index| kept[index] && !unread.contains(&index))
                .map(|&index| match has_one_reader[index] {
                    true => (index, variables.x[index]),
                    false => (index, problem.add(variable().min(0).max(1))),
                })
                .collect();
            for &index in unread.iter().filter(|&&index| has_one_reader[index]) {
                rows.push(constraint!(variables.x[index] <= 0.0));
            }
            for &index in &reader.answering {
                if let (Some(&z), Some(&read)) = (
                    variables.z.get(&(reader.query, index)),
                    executions.get(&index),
                ) {
                    rows.push(constraint!(read >= z));
                } else if let (true, Some(&z)) = (
                    unread.contains(&index),
                    variables.z.get(&(reader.query, index)),
                ) {
                    rows.push(constraint!(z <= 0.0));
                }
            }
            let runs = |index: usize| match once_per_request(selection, index) {
                true => 1.0,
                false => reader.step_rounds,
            };
            let mut latency = Expression::from(reader.request_ms);
            let mut edges = BTreeMap::new();
            let mut flows: BTreeMap<(usize, usize), Expression> = BTreeMap::new();
            for &position in &reader.edges {
                let Some(&y) = variables.y.get(&position) else {
                    continue;
                };
                let edge = selectable.edges()[position];
                if !executions.contains_key(&edge.consumer) {
                    continue;
                }
                let input = selection.physical.edge(edge.edge).input_index_of_consumer;
                // An input all of whose producers are out of reach is not
                // read, nor is its consumer.
                let flow = flows.entry((edge.consumer, input)).or_default();
                let only_reader = has_one_reader[edge.consumer];
                if only_reader && unread_edges.contains(&position) {
                    rows.push(constraint!(y <= 0.0));
                }
                let producer = match executions.get(&edge.producer) {
                    Some(&producer) if !unread_edges.contains(&position) => producer,
                    _ => continue,
                };
                let read = match only_reader {
                    true => y,
                    false => {
                        let read = problem.add(variable().min(0).max(1));
                        rows.push(constraint!(read <= y));
                        read
                    }
                };
                // Between an only reader's executions (F) says it already.
                if !has_one_reader[edge.producer] {
                    rows.push(constraint!(producer >= read));
                }
                *flow += read;
                let d = edge_work_ms(bounds.query_ms, position);
                latency += d * runs(edge.consumer) * read;
                edges.insert(position, read);
            }
            // Those of an only reader are the structure's rows.
            for ((consumer, _), flow) in flows {
                if !has_one_reader[consumer] {
                    rows.push(constraint!(flow == executions[&consumer]));
                }
            }
            for (&index, &read) in &executions {
                if !at_ingestion(selection, index) {
                    latency += work_ms(bounds.query_ms, index) * runs(index) * read;
                }
            }
            // The deployment's least request latency (a constant beside the
            // work, so `max(floor, work) <= bound` is `work <= bound` once
            // the floor is within it, which `over_every_readers_bound`
            // checks; CP takes the larger of the two in a variable).
            let floor_ms = bounds
                .cost_inputs
                .data_plane_execution
                .request_latency_floor_ms;
            if floor_ms > 0.0 {
                let floored = problem.add(variable().min(floor_ms));
                // To 1e-9 of the floor.
                let scale = 1e3 / floor_ms;
                rows.push(constraint!(scale * floored >= scale * latency));
                latency = Expression::from(floored);
            }
            ReadVariables {
                executions,
                edges,
                latency,
            }
        })
        .collect();
    let position_of: BTreeMap<usize, usize> = readers
        .iter()
        .enumerate()
        .map(|(position, reader)| (reader.query.0, position))
        .collect();
    let cores = cores.map(f64::from);
    let background = background_cores(selection, bounds, variables, kept, problem, &mut rows);
    // The query-time work of the readers at `members` (positions in
    // `readers`), every step's, an execution or edge several of them read
    // once, for the most steps any of them runs it: where their steps differ
    // (`steps`, ascending), a variable per number of steps, each the steps
    // above the one before. Also the most the work can be.
    let work_of = |members: &[usize], problem: &mut ProblemVariables, rows: &mut Vec<_>| {
        let (mut work, mut most) = (Expression::default(), 0.0);
        let mut steps: Vec<f64> = members.iter().map(|&m| readers[m].steps).collect();
        steps.sort_by(f64::total_cmp);
        steps.dedup();
        let mut once: BTreeMap<(bool, usize, usize), Variable> = BTreeMap::new();
        // The reads of a share that takes work off: it counts only where it
        // is read.
        let mut reads_of_shares: BTreeMap<(bool, usize, usize), Expression> = BTreeMap::new();
        for &member in members {
            let reader = readers[member];
            work += reader.request_cpu_ms;
            most += reader.request_cpu_ms;
            let mut use_once = |key: (bool, usize), index: usize, cpu_ms: f64, read: Variable| {
                let runs = match once_per_request(selection, index) {
                    true => &[1.0][..],
                    false => &steps[..],
                };
                let mut before = 0.0;
                for (level, &run) in runs.iter().enumerate() {
                    if level > 0 && run > reader.steps {
                        break;
                    }
                    let key = (key.0, key.1, level);
                    let used = *once.entry(key).or_insert_with(|| {
                        let used = problem.add(variable().min(0).max(1));
                        work += cpu_ms * (run - before) * used;
                        most += f64::max(cpu_ms * (run - before), 0.0);
                        used
                    });
                    match cpu_ms < 0.0 {
                        true => *reads_of_shares.entry(key).or_insert(-1.0 * used) += read,
                        false => rows.push(constraint!(used >= read)),
                    }
                    before = run;
                }
            };
            for (&index, &read) in &reads[member].executions {
                if !at_ingestion(selection, index) {
                    let cpu_ms = work_ms(bounds.query_cpu_ms, index);
                    use_once((false, index), index, cpu_ms, read);
                }
            }
            for (&position, &read) in &reads[member].edges {
                let consumer = selectable.edges()[position].consumer;
                let cpu_ms = edge_work_ms(bounds.query_cpu_ms, position);
                use_once((true, position), consumer, cpu_ms, read);
            }
        }
        for (_, reads_less_used) in reads_of_shares {
            rows.push(constraint!(reads_less_used >= 0.0));
        }
        (work, most)
    };
    let positions = |queries: &[usize]| -> Vec<usize> {
        queries.iter().map(|query| position_of[query]).collect()
    };
    // Per breakpoint after the first, whether the background reaches it.
    let reaches: Vec<Variable> = match cores {
        // Only a group's latency depends on the free cores.
        Some(p) if model.reads_a_group() => {
            // A plan that leaves no core free is over every limit.
            let most = p * (1.0 + MARGIN);
            let scale = LIMIT_IN_ROWS / p;
            rows.push(constraint!(scale * background.clone() <= scale * most));
            model.background_breakpoints[1..]
                .iter()
                .map(|&b| {
                    let reached = problem.add(variable().binary());
                    let above = scale * (most - b) * reached;
                    rows.push(constraint!(scale * background.clone() <= scale * b + above));
                    reached
                })
                .collect()
        }
        _ => Vec::new(),
    };
    for pair in reaches.windows(2) {
        rows.push(constraint!(pair[1] <= pair[0]));
    }
    // What each target's value is at least, in units of `unit_ms`: a query's
    // $E_q$, a group's $CP + W / (P - b)$ per scenario and chain at every
    // breakpoint reached. `most_ms`: the most the value may be, when the
    // solve bounds it.
    let parts_of = |target: LatencyTarget,
                    unit_ms: f64,
                    most_ms: Option<f64>,
                    problem: &mut ProblemVariables,
                    rows: &mut Vec<Constraint>|
     -> Vec<Expression> {
        let group = match target {
            LatencyTarget::Query(query) => {
                return vec![(1.0 / unit_ms) * reads[position_of[&query]].latency.clone()]
            }
            LatencyTarget::Group(group) => &bounds.group_latency_bounds[group],
        };
        let mut parts = Vec::new();
        for scenario in round_scenarios(&answered(selection, group), selection.entries) {
            let paths = dependency_chains(&scenario, bounds.query_dependencies)
                .into_iter()
                .map(|chain| -> Expression {
                    chain
                        .iter()
                        .map(|query| (1.0 / unit_ms) * reads[position_of[query]].latency.clone())
                        .sum()
                });
            let Some(p) = cores else {
                parts.extend(paths);
                continue;
            };
            let (work, most_work) = work_of(&positions(&scenario), problem, rows);
            let per_core = |b: f64| 1.0 / (unit_ms * (p - b));
            let least = per_core(model.background_breakpoints[0]);
            let most_work = most_ms.map_or(most_work, |ms| most_work.min(ms / (unit_ms * least)));
            let spread = problem.add(variable().min(0));
            rows.push(constraint!(spread >= least * work.clone()));
            for (&b, &reached) in model.background_breakpoints[1..].iter().zip(&reaches) {
                let not_reached = (per_core(b) - least) * most_work * (1.0 - reached);
                rows.push(constraint!(
                    spread >= per_core(b) * work.clone() - not_reached
                ));
            }
            parts.extend(paths.map(|path| path + spread));
        }
        parts
    };
    // Rows relative to the most their target may be, so one tolerance fits every
    // target; the sums of excesses in the same unit.
    let (mut meetable, mut unmeetable) = (Expression::default(), Expression::default());
    let most_in_limits = |class| LatencyModel::most_in_limits(model.most_excess, class);
    for limit in model.limits {
        let limit_ms = limit.limit.ms.max(LEAST_LIMIT_MS);
        let most_ms_in_rows = limit_ms * limit.excess.map_or(1.0, most_in_limits);
        let admitted = limit.most_admitted_ms() / most_ms_in_rows;
        let within = match limit.excess {
            None => Expression::from(admitted),
            Some(sum) => {
                let excess = problem.add(variable().min(0));
                match sum {
                    Excess::Meetable => meetable += excess,
                    Excess::Unmeetable => unmeetable += excess,
                }
                Expression::from(excess) + admitted
            }
        };
        let most_ms = model
            .most_excess_of(limit)
            .map(|excess| LatencyModel::most_in_rows_ms(limit.limit, excess));
        let unit_ms = most_ms_in_rows / LIMIT_IN_ROWS;
        for part in parts_of(limit.target, unit_ms, most_ms, problem, &mut rows) {
            rows.push(constraint!(part <= LIMIT_IN_ROWS * within.clone()));
        }
    }
    let (most_meetable, most_unmeetable) = model.most_excess;
    for (sum, most, class) in [
        (&meetable, most_meetable, Excess::Meetable),
        (&unmeetable, most_unmeetable, Excess::Unmeetable),
    ] {
        if let Some(most) = most {
            let most = most_admitted_sum(most) / most_in_limits(class);
            rows.push(constraint!(
                LIMIT_IN_ROWS * sum.clone() <= LIMIT_IN_ROWS * most
            ));
        }
    }
    let goal = match model.goal {
        Goal::Cost | Goal::Completion => Expression::default(),
        Goal::LeastExcess(Excess::Meetable) => meetable,
        Goal::LeastExcess(Excess::Unmeetable) => unmeetable,
        Goal::LeastValue {
            target,
            most_ms,
            unit_ms,
        } => {
            let largest = problem.add(variable().min(0));
            let most_ms = most_ms.map(|ms| ms * (1.0 + 2.0 * MARGIN));
            for part in parts_of(target, unit_ms, most_ms, problem, &mut rows) {
                rows.push(constraint!(largest >= part));
            }
            Expression::from(largest)
        }
    };
    // Rounds.
    if let Some(p) = cores {
        for round in model.rounds {
            let budget = round.interval_ms as f64;
            for scenario in round_scenarios(&round.queries, selection.entries) {
                let (work, _) = work_of(&positions(&scenario), problem, &mut rows);
                let scale = LIMIT_IN_ROWS / (budget * p);
                rows.push(constraint!(
                    scale * work + scale * budget * background.clone()
                        <= LIMIT_IN_ROWS * (1.0 + LatencyLimit::TOLERANCE + MARGIN)
                ));
            }
        }
    }
    for cut in model.cuts {
        // A binary the model leaves out is 0: the cut holds already.
        let chosen: Option<Vec<Variable>> = cut
            .chosen
            .iter()
            .map(|chosen| match chosen {
                Chosen::Execution(index) => Some(variables.x[*index]),
                Chosen::Edge(position) => variables.y.get(position).copied(),
                Chosen::Output(query, index) => variables.z.get(&(*query, *index)).copied(),
            })
            .collect();
        if let Some(chosen) = chosen {
            let count = chosen.len() as f64;
            let selected: Expression = chosen.into_iter().sum();
            let lowering: Expression = cut.lowering.iter().map(|&index| variables.x[index]).sum();
            rows.push(constraint!(selected - lowering <= count - 1.0));
        }
    }
    (rows, goal)
}

/// The queries of `group` the plan answers.
pub(super) fn answered(selection: &SelectionInputs<'_>, group: &GroupLatencyBound) -> Vec<usize> {
    group
        .query_indices
        .iter()
        .copied()
        .filter(|&query| query < selection.entries.len())
        .collect()
}

/// Whether candidate `v` is kept at ingestion time.
fn kept_at_ingestion(selection: &SelectionInputs<'_>, v: PhysicalCandidateId) -> bool {
    selection.physical.physical_candidates[v.0]
        .physical_properties
        .timing()
        == ExecutionTiming::IngestionTime
}

/// $B(x)$: the plan's ingest and precompute CPU cores, those of its
/// ingestion-time executions at the retention $h_v$ their readers need and
/// of the edges into them, plus the decode of arriving samples every plan
/// pays. Where a store has no $h_v$, what its selected readers read
/// (`ExecutionCosts::reads_of_stores_without_bound`), a variable added to
/// `problem` with its rows.
fn background_cores(
    selection: &SelectionInputs<'_>,
    bounds: &LatencyBoundInputs<'_>,
    variables: &SelectionVariables,
    kept: &[bool],
    problem: &mut ProblemVariables,
    rows: &mut Vec<Constraint>,
) -> Expression {
    let selectable = selection.selectable;
    let mut background = Expression::from(ingest_decode_cpu_core_seconds_per_second(
        bounds.data,
        bounds.cost_inputs,
    ));
    for (store, most, share) in
        store_read_terms(bounds.cpu, &variables.y, &variables.z, problem, rows)
    {
        if at_ingestion(selection, store) {
            background += most * share;
        }
    }
    for (index, &kept) in kept.iter().enumerate() {
        if kept && at_ingestion(selection, index) {
            let cores = bounds.cpu.per_execution[index]
                .as_ref()
                .copied()
                .unwrap_or(0.0);
            background += cores * variables.x[index];
        }
    }
    // What a store's CPU grows by with its retention.
    for (v, h) in &variables.h {
        let per_retained_second = bounds.cpu.retention_cost_per_retained_second.get(v);
        if let (Some(&cores), true) = (per_retained_second, kept_at_ingestion(selection, *v)) {
            background += cores * h.seconds();
        }
    }
    for (&position, &y) in &variables.y {
        if at_ingestion(selection, selectable.edges()[position].consumer) {
            background += edge_work_ms(bounds.cpu, position) * y;
        }
    }
    background
}

/// Each clock of the readers alone, and each largest set of clocks whose
/// ticks coincide (pairwise, their phases agree modulo the gcd of their
/// intervals, which by the generalized Chinese remainder theorem is when
/// all of them tick at one instant): the shortest interval among them and
/// the queries on them.
pub(super) fn coinciding_clocks(readers: &[Reader]) -> Vec<Round> {
    let clocks: Vec<(u64, u64)> = readers
        .iter()
        .filter_map(|reader| reader.clock)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let on = |set: &[usize]| -> Round {
        let interval = set.iter().map(|&c| clocks[c].0).min().expect("a clock");
        let members = readers
            .iter()
            .filter(|reader| {
                reader
                    .clock
                    .is_some_and(|clock| set.iter().any(|&c| clocks[c] == clock))
            })
            .map(|reader| reader.query.0)
            .collect();
        Round {
            interval_ms: interval,
            queries: members,
        }
    };
    let coincide = |a: usize, b: usize| {
        let ((ta, pa), (tb, pb)) = (clocks[a], clocks[b]);
        let gcd = greatest_common_divisor(ta, tb).max(1);
        pa % gcd == pb % gcd
    };
    let mut sets: Vec<Vec<usize>> = (0..clocks.len()).map(|c| vec![c]).collect();
    if clocks.len() <= MOST_ENUMERATED_CLOCKS {
        let compatible: Vec<Vec<usize>> = (1u32..(1 << clocks.len()))
            .map(|mask| {
                (0..clocks.len())
                    .filter(|&c| mask & (1 << c) != 0)
                    .collect::<Vec<_>>()
            })
            .filter(|set| set.len() >= 2)
            .filter(|set| {
                set.iter()
                    .enumerate()
                    .all(|(i, &a)| set[i + 1..].iter().all(|&b| coincide(a, b)))
            })
            .collect();
        sets.extend(
            compatible
                .iter()
                .filter(|set| {
                    !compatible.iter().any(|other| {
                        other.len() > set.len() && set.iter().all(|c| other.contains(c))
                    })
                })
                .cloned(),
        );
    } else {
        let with_first: Vec<usize> = (0..clocks.len())
            .filter(|&c| (0..clocks.len()).all(|d| d == c || coincide(c, d)))
            .collect();
        if with_first.len() >= 2 {
            sets.push(with_first);
        }
    }
    sets.iter().map(|set| on(set)).collect()
}

/// A selection's latencies and background cores as the rows count them,
/// checked against the report's.
#[derive(Debug, Default)]
#[cfg(debug_assertions)]
pub(crate) struct LatencyValues {
    /// Each answered query's latency, ms, by query.
    pub(crate) query_ms: BTreeMap<usize, f64>,
    /// Each group's latency, ms, by group; infinite when no core is free.
    pub(crate) group_ms: Vec<f64>,
    /// The cores ingest and precompute keep busy.
    pub(crate) background_cores: f64,
}

/// What a selection's targets come to, read off the selection itself.
#[derive(Debug, Clone)]
pub(super) struct PlanLatency {
    /// $E_q$ per reader, ms.
    pub(super) query_ms: BTreeMap<usize, f64>,
    /// Per group and scenario, its longest chain $CP$, ms, and its work $W$,
    /// core-ms.
    group_parts: Vec<Vec<(f64, f64)>>,
    /// $P$, when the deployment states it.
    cores: Option<f64>,
    /// $B$, cores.
    pub(super) background: f64,
    /// Per round, the most work of a scenario, core-ms.
    round_work: Vec<f64>,
}

impl PlanLatency {
    /// `target`'s value, as the plan report gives it.
    pub(super) fn value(&self, target: LatencyTarget) -> f64 {
        self.value_at(target, self.background)
    }

    /// `target`'s value were `background` cores busy.
    pub(super) fn value_at(&self, target: LatencyTarget, background: f64) -> f64 {
        match target {
            LatencyTarget::Query(query) => self.query_ms[&query],
            LatencyTarget::Group(group) => self.group_parts[group]
                .iter()
                .map(|&(path, work)| group_latency_ms(path, work, self.cores, background))
                .fold(0.0, f64::max),
        }
    }

    /// The summed relative excess over the limits of `class` were
    /// `background` cores busy.
    pub(super) fn excess_at(&self, limits: &[TargetLimit], class: Excess, background: f64) -> f64 {
        limits
            .iter()
            .filter(|limit| limit.excess == Some(class))
            .map(|limit| limit.limit.excess(self.value_at(limit.target, background)))
            .sum()
    }

    /// Whether the rows of `limits` and of the sums bounded by `most_excess`
    /// (`(Meetable, Unmeetable)`) admit the plan: a limit or sum the search
    /// sets admits a margin less than it accepts
    /// ([`TargetLimit::most_admitted_ms`], [`most_admitted_sum`]). Only such a
    /// plan may start a solve, whose cost then bounds it.
    pub(super) fn within_rows(
        &self,
        limits: &[TargetLimit],
        most_excess: (Option<f64>, Option<f64>),
    ) -> bool {
        let limits_admit = limits
            .iter()
            .filter(|limit| limit.excess.is_none())
            .all(|limit| self.value(limit.target) <= limit.most_admitted_ms());
        let sums_admit = [
            (Excess::Meetable, most_excess.0),
            (Excess::Unmeetable, most_excess.1),
        ]
        .into_iter()
        .all(|(class, most)| {
            most.is_none_or(|most| {
                self.excess_at(limits, class, self.background) <= most_admitted_sum(most)
            })
        });
        limits_admit && sums_admit
    }

    /// Whether the work of `round` finishes within its interval on the cores
    /// the background leaves free.
    pub(super) fn fits(&self, rounds: &[Round], round: usize) -> bool {
        let ms = rounds[round].interval_ms as f64;
        let takes = group_latency_ms(0.0, self.round_work[round], self.cores, self.background);
        LatencyLimit { ms }.accepts(takes)
    }

    /// The least background above the last of the `known` breakpoints the
    /// plan reaches, up to its own, at which `measure`, which grows with it,
    /// is at least `threshold`: with a breakpoint there the rows count the
    /// plan at the threshold. `None` when they do already, or the plan's own
    /// value is less.
    ///
    /// Example: 2,500 ms of path and 9,000 core-ms of work over 56 cores, 4.4
    /// of them busy, take 2,674.4 ms. It is 2,670 ms with 3.1 busy.
    pub(super) fn breakpoint(
        &self,
        known: &[f64],
        measure: &dyn Fn(f64) -> f64,
        threshold: f64,
    ) -> Option<f64> {
        // Clear of the cores, where the rows divide by 0.
        let most = self.cores? * (1.0 - 1e-6);
        let reached = known.iter().copied().filter(|&b| b <= self.background);
        let (mut low, mut high) = (reached.fold(known[0], f64::max), self.background.min(most));
        if measure(low) >= threshold || measure(high) < threshold {
            return None;
        }
        for _ in 0..100 {
            let middle = 0.5 * (low + high);
            match measure(middle) >= threshold {
                true => high = middle,
                false => low = middle,
            }
        }
        Some(high)
    }

    /// Whether a group's latency depends on the background cores.
    pub(super) fn depends_on_background(&self) -> bool {
        self.cores.is_some()
    }

    #[cfg(debug_assertions)]
    pub(super) fn into_values(self) -> LatencyValues {
        LatencyValues {
            group_ms: (0..self.group_parts.len())
                .map(|group| self.value(LatencyTarget::Group(group)))
                .collect(),
            query_ms: self.query_ms,
            background_cores: self.background,
        }
    }
}

/// The cut of `plan` for a value read from `queries` and, with
/// `reads_background`, from the plan's background cores (a group's latency or
/// a round's): every plan it cuts off has at least that value.
///
/// Why: such a plan selects every output and edge `queries` read in `plan`.
/// Each input has one selected producer ((A)), so they read the same
/// executions over the same edges: the same latencies and work, whatever the
/// edges' signs. It also selects every ingestion-time execution of `plan` with
/// the same inputs, and per store the read that sets its retention, so each
/// uses no fewer cores. Any other ingestion-time execution it has adds cores,
/// or is one of `lowering`, which the cut allows.
pub(super) fn cut_of(
    selection: &SelectionInputs<'_>,
    bounds: &LatencyBoundInputs<'_>,
    plan: &SolvedSelection,
    queries: &[usize],
    reads_background: bool,
) -> Cut {
    let selectable = selection.selectable;
    let mut chosen = BTreeSet::new();
    let selected: HashSet<usize> = plan.execution_positions.iter().copied().collect();
    let edges: HashSet<usize> = plan.edge_positions.iter().copied().collect();
    let outputs: HashSet<(QueryId, usize)> = plan.answering_positions.iter().copied().collect();
    let inputs_of = |index: usize| {
        (0..selectable.input_count(index))
            .flat_map(move |input| selectable.edges_into(index, input))
            .copied()
            .filter(|position| edges.contains(position))
    };
    let mut stack = Vec::new();
    for &(query, index) in &plan.answering_positions {
        if queries.contains(&query.0) {
            chosen.insert(Chosen::Output(query, index));
            stack.push(index);
        }
    }
    let mut seen = BTreeSet::new();
    while let Some(index) = stack.pop() {
        if at_ingestion(selection, index) || !seen.insert(index) {
            continue;
        }
        for position in inputs_of(index) {
            chosen.insert(Chosen::Edge(position));
            stack.push(selectable.edges()[position].producer);
        }
    }
    let mut lowering = Vec::new();
    if reads_background {
        let cpu = bounds.cpu;
        // Per store, its longest read and the read that uses the most.
        let mut longest: BTreeMap<PhysicalCandidateId, (u64, Chosen)> = BTreeMap::new();
        let chosen_read = |reader: SelectableReader, execution: usize| match reader {
            SelectableReader::Edge(position) => Chosen::Edge(position),
            SelectableReader::Output(query) => Chosen::Output(query, execution),
        };
        for (execution, reader, need_ms) in selectable.reads_back(&cpu.retention_need_ms_per_edge) {
            let v = selectable.executions()[execution].candidate;
            if let (Some(need_ms), true, true) = (
                need_ms,
                cpu.retention_cost_per_retained_second.contains_key(&v),
                reader.is_selected(execution, &edges, &outputs),
            ) {
                let read = chosen_read(reader, execution);
                let most = longest.entry(v).or_insert((need_ms, read));
                if need_ms > most.0 {
                    *most = (need_ms, read);
                }
            }
        }
        chosen.extend(longest.into_values().map(|(_, read)| read));
        let mut most_used: BTreeMap<usize, (f64, Chosen)> = BTreeMap::new();
        for read in &cpu.reads_of_stores_without_bound {
            if read.reader.is_selected(read.execution, &edges, &outputs) {
                let by = chosen_read(read.reader, read.execution);
                let most = most_used
                    .entry(read.execution)
                    .or_insert((read.quantity_beyond_least, by));
                if read.quantity_beyond_least > most.0 {
                    *most = (read.quantity_beyond_least, by);
                }
            }
        }
        chosen.extend(most_used.into_values().map(|(_, read)| read));
        for index in 0..selectable.executions().len() {
            if !at_ingestion(selection, index) {
                continue;
            }
            if selected.contains(&index) {
                chosen.insert(Chosen::Execution(index));
                chosen.extend(inputs_of(index).map(Chosen::Edge));
            } else if least_background_share(selection, cpu, index) < 0.0 {
                lowering.push(index);
            }
        }
    }
    Cut { chosen, lowering }
}

/// The least ingestion-time execution `index` adds to the background, cores:
/// its own at the least retention any reader needs, and per input the least
/// edge.
fn least_background_share(
    selection: &SelectionInputs<'_>,
    cpu: &ExecutionCosts,
    index: usize,
) -> f64 {
    let v = selection.selectable.executions()[index].candidate;
    let least_ms = cpu.least_retention_ms_per_execution[index].unwrap_or(0);
    let own = cpu.per_execution[index].as_ref().copied().unwrap_or(0.0)
        + cpu.retention_cost_per_second(v, least_ms);
    let inputs = least_edge_share_ms(selection, cpu, index);
    own + inputs.iter().sum::<f64>()
}

/// What one query reads at query time: per execution (`false`) or edge
/// (`true`) position, its time and its CPU time in a request, ms.
type WorkRead = BTreeMap<(bool, usize), (f64, f64)>;

/// [`PlanLatency`] of `solved`.
pub(super) fn plan_latency(
    selection: &SelectionInputs<'_>,
    bounds: &LatencyBoundInputs<'_>,
    readers: &[Reader],
    rounds: &[Round],
    solved: &SolvedSelection,
) -> PlanLatency {
    let selectable = selection.selectable;
    let mut edges_into: BTreeMap<usize, Vec<usize>> = BTreeMap::new();
    for &position in &solved.edge_positions {
        let consumer = selectable.edges()[position].consumer;
        edges_into.entry(consumer).or_default().push(position);
    }
    let (time, cpu) = (bounds.query_ms, bounds.query_cpu_ms);
    // Per reader, the query-time executions and edges it reads, each with
    // its time and CPU time in the request, ms.
    let read: BTreeMap<usize, WorkRead> = readers
        .iter()
        .map(|reader| {
            // How often an execution runs: in rounds one after another, and
            // in all.
            let runs = |index: usize| match once_per_request(selection, index) {
                true => (1.0, 1.0),
                false => (reader.step_rounds, reader.steps),
            };
            let mut work = WorkRead::new();
            let mut stack: Vec<usize> = solved
                .answering_positions
                .iter()
                .filter(|(query, _)| *query == reader.query)
                .map(|&(_, index)| index)
                .collect();
            while let Some(index) = stack.pop() {
                if at_ingestion(selection, index) || work.contains_key(&(false, index)) {
                    continue;
                }
                let (rounds, steps) = runs(index);
                work.insert(
                    (false, index),
                    (work_ms(time, index) * rounds, work_ms(cpu, index) * steps),
                );
                for &position in edges_into.get(&index).into_iter().flatten() {
                    work.insert(
                        (true, position),
                        (
                            edge_work_ms(time, position) * rounds,
                            edge_work_ms(cpu, position) * steps,
                        ),
                    );
                    stack.push(selectable.edges()[position].producer);
                }
            }
            (reader.query.0, work)
        })
        .collect();
    let execution = &bounds.cost_inputs.data_plane_execution;
    let query_ms: BTreeMap<usize, f64> = readers
        .iter()
        .map(|reader| {
            let work: f64 = read[&reader.query.0].values().map(|(time, _)| time).sum();
            let latency = (reader.request_ms + work).max(execution.request_latency_floor_ms);
            (reader.query.0, latency)
        })
        .collect();
    let request_cpu_ms: BTreeMap<usize, f64> = readers
        .iter()
        .map(|reader| (reader.query.0, reader.request_cpu_ms))
        .collect();
    let cores = execution.cpu_cores.map(f64::from);
    // The CPU of `scenario`'s queries, what several of them read once.
    let work = |scenario: &[usize]| -> f64 {
        let mut once: BTreeMap<(bool, usize), f64> = BTreeMap::new();
        for (&key, &(_, cpu)) in scenario.iter().flat_map(|query| &read[query]) {
            let most = once.entry(key).or_insert(cpu);
            // The most steps of any query that reads it.
            if cpu.abs() > most.abs() {
                *most = cpu;
            }
        }
        let requests: f64 = scenario.iter().map(|query| request_cpu_ms[query]).sum();
        once.values().sum::<f64>() + requests
    };
    let group_parts = bounds
        .group_latency_bounds
        .iter()
        .map(|group| {
            round_scenarios(&answered(selection, group), selection.entries)
                .iter()
                .map(|scenario| {
                    let critical_path = dependency_chains(scenario, bounds.query_dependencies)
                        .iter()
                        .map(|chain| chain.iter().map(|query| query_ms[query]).sum::<f64>())
                        .fold(0.0, f64::max);
                    (critical_path, work(scenario))
                })
                .collect()
        })
        .collect();
    let edges: HashSet<usize> = solved.edge_positions.iter().copied().collect();
    let outputs: HashSet<(QueryId, usize)> = solved.answering_positions.iter().copied().collect();
    let stores = store_use_beyond_least(bounds.cpu, &edges, &outputs);
    let background: f64 = solved
        .execution_positions
        .iter()
        .filter(|&&index| at_ingestion(selection, index))
        .filter_map(|&index| bounds.cpu.per_execution[index].as_ref().ok())
        .sum::<f64>()
        + solved
            .retention_ms
            .iter()
            .filter(|(&v, _)| kept_at_ingestion(selection, v))
            .map(|(&v, &ms)| bounds.cpu.retention_cost_per_second(v, ms))
            .sum::<f64>()
        + solved
            .edge_positions
            .iter()
            .filter(|&&position| at_ingestion(selection, selectable.edges()[position].consumer))
            .map(|&position| edge_work_ms(bounds.cpu, position))
            .sum::<f64>()
        + stores
            .iter()
            .filter(|(&index, _)| at_ingestion(selection, index))
            .map(|(_, &cores)| cores)
            .sum::<f64>()
        + ingest_decode_cpu_core_seconds_per_second(bounds.data, bounds.cost_inputs);
    PlanLatency {
        query_ms,
        group_parts,
        cores,
        background,
        round_work: rounds
            .iter()
            .map(|round| {
                round_scenarios(&round.queries, selection.entries)
                    .iter()
                    .map(|scenario| work(scenario))
                    .fold(0.0, f64::max)
            })
            .collect(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Query `query` on clock `clock`.
    fn reader(query: usize, clock: Option<(u64, u64)>) -> Reader {
        Reader {
            query: QueryId(query),
            answering: Vec::new(),
            reach: BTreeSet::new(),
            edges: Vec::new(),
            request_ms: 0.0,
            request_cpu_ms: 0.0,
            steps: 1.0,
            step_rounds: 1.0,
            clock,
        }
    }

    /// Clocks of 10 s and 20 s at phase 0 tick together every 20 s; a 10 s
    /// clock at phase 5 s never ticks with them. Each clock is a round, and
    /// the two that coincide are one more, at the shorter interval.
    #[test]
    fn coinciding_clocks_add_up_at_the_shorter_interval() {
        let readers = vec![
            reader(0, Some((10_000, 0))),
            reader(1, Some((20_000, 0))),
            reader(2, Some((10_000, 5_000))),
            reader(3, None),
        ];
        let mut rounds: Vec<(u64, Vec<usize>)> = coinciding_clocks(&readers)
            .into_iter()
            .map(|round| (round.interval_ms, round.queries))
            .collect();
        rounds.sort();
        assert_eq!(
            rounds,
            vec![
                (10_000, vec![0]),
                (10_000, vec![0, 1]),
                (10_000, vec![2]),
                (20_000, vec![1]),
            ]
        );
    }

    /// The rows admit every value a stated limit accepts, with room for the
    /// solver's tolerance, and no value that is refused for a limit or a sum
    /// the search sets: a plan between the two would be cut off alone, and so
    /// would each other plan of its cost.
    #[test]
    fn the_rows_lie_outside_a_stated_limit_and_inside_one_the_search_sets() {
        let solver = 1e-6;
        for ms in [1e-3, 1.0, 2_000.0, 1e7] {
            let limit = LatencyLimit { ms };
            let admitted = |relaxed: bool| {
                TargetLimit {
                    target: LatencyTarget::Group(0),
                    limit,
                    excess: None,
                    relaxed,
                }
                .most_admitted_ms()
            };
            assert!(admitted(false) > limit.most_accepted_ms() + solver * ms);
            assert!(limit.accepts(admitted(true) + solver * ms));
            // The least it was set from stays well within.
            assert!(admitted(true) > ms / (1.0 + 4e-4));
        }
        for sum in [0.0, 3e-3, 64.0] {
            let most = sum + 5e-4 * (1.0 + sum);
            assert!(most_admitted_sum(most) + solver * (1.0 + most) <= most);
            assert!(most_admitted_sum(most) > sum);
        }
    }

    /// A group of 2,500 ms of path and 9,000 core-ms over 56 cores, 4.4 of
    /// them busy, takes 2,674.4 ms. The breakpoint for 2,670 ms is where the
    /// same path and work take that, 3.06 cores, not just below 4.4: the rows
    /// then count a plan of 4.3 busy cores over it too.
    #[test]
    fn a_breakpoint_lies_where_the_plan_breaks_its_limit() {
        let plan = |background: f64| PlanLatency {
            query_ms: BTreeMap::new(),
            group_parts: vec![vec![(2_500.0, 9_000.0)]],
            cores: Some(56.0),
            background,
            round_work: Vec::new(),
        };
        let target = LatencyTarget::Group(0);
        let at = |background: f64, known: &[f64]| {
            let plan = plan(background);
            plan.breakpoint(known, &|b| plan.value_at(target, b), 2_670.0)
        };
        let b = at(4.4, &[0.2]).unwrap();
        assert!((b - (56.0 - 9_000.0 / 170.0)).abs() < 1e-3, "{b}");
        assert!(plan(4.3).value_at(target, b) >= 2_670.0);
        // Within it, and counted there already.
        assert_eq!(at(3.0, &[0.2]), None);
        assert_eq!(at(4.4, &[0.2, b]), None);
    }
    /// A target of 1,000 ms whose least is 2,500 ms gets a limit the search
    /// sets, 2,523.74 ms. A plan of 2,523.73 ms is accepted, but the rows
    /// admit at most 2,523.71 ms, so it cannot start a solve that bounds the
    /// cost by it; one of 2,500 ms can. A sum of excesses bounded by 0.2006
    /// likewise admits 0.2005 and not 0.2006.
    #[test]
    fn a_plan_the_rows_do_not_admit_is_no_start() {
        let limit = LatencyLimit {
            ms: 2_500.0 * 1.01 / 1.0005,
        };
        let relaxed = TargetLimit {
            target: LatencyTarget::Query(0),
            limit,
            excess: None,
            relaxed: true,
        };
        let plan = |ms: f64| PlanLatency {
            query_ms: BTreeMap::from([(0, ms)]),
            group_parts: Vec::new(),
            cores: None,
            background: 0.0,
            round_work: Vec::new(),
        };
        let near = plan(limit.ms - 0.01);
        assert!(limit.accepts(near.value(relaxed.target)));
        assert!(!near.within_rows(&[relaxed], (None, None)));
        assert!(plan(2_500.0).within_rows(&[relaxed], (None, None)));
        let over = TargetLimit {
            limit: LatencyLimit { ms: 1_000.0 },
            excess: Some(Excess::Meetable),
            relaxed: false,
            ..relaxed
        };
        let most = 0.2006;
        assert!(!plan(1_200.6).within_rows(&[over], (Some(most), None)));
        assert!(plan(1_200.5).within_rows(&[over], (Some(most), None)));
    }
}
