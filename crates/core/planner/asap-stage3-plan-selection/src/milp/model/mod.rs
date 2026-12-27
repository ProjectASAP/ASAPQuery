//! Stage 3's selection MILP, named after the formulation
//! (`docs/design/planner/concepts/memo-groups-properties-requirements.md`,
//! sections 3–5).
//!
//! | Family | Variables | Constraints |
//! |---|---|---|
//! | baseline (section 3) over execution contexts (section 5) | $x_{\kappa,v}$ (with $x^{\mathrm{mat}}_v = x_{\mathrm{Materialized}(v),v}$), $y_{\kappa,u,c,i}$, $z_{q,v}$, $t$, $r_s$ ([`SelectionVariables`]) | (A) [`input_satisfaction_constraints`], (B) [`producer_selection_constraints`], (C)/(D) [`query_coverage_constraints`], (E) [`acyclicity_constraints`], (F) and one consumer per context of a query-time result that is not materialized [`use_constraints`], each source's raw data kept once [`selection_cost_terms`]; (G), (H): $y$ exists only on admissible edges where the producer delivers on the consumer's context |
//! | retention (section 5) | $h_v$, held as a share of its longest need ([`super::retention::RetentionShare`]) | (R) [`super::retention::retention_constraints`] |
//! | result and answer caches (`cost-terms-from-calibration.md`, section 2) | $t$, $b$, $H$, $w_{q,e}$ | [`super::kept_results::kept_result_terms`] |
//! | resident windows under a window cache (`cost-terms-from-calibration.md`, section 1) | $r_v$, held as a share of the most windows any kept read keeps | (W) [`super::retention::resident_window_terms`] |
//! | exact-only reads per query | $a_{q,e}$ | (X) [`super::exact_only::exact_only_constraints`] |
//! | accuracy (`accuracy-models.md`, constraint (K)), per execution | $E_{\kappa,c,m}$, $D_{\kappa,c}$ ([`AccuracyVariables`]); $F_{\kappa,c,i,m}$, $H_{\kappa,c,i}$ | (K) [`accuracy_constraints`], over [`ErrorModel`] |
//!
//! The strongly connected components (E) needs are in [`super::graph`]; the
//! executions left out before scaling, those dearer than a feasible plan,
//! those their lifetime twin dominates (`None` by `OneEvaluation`, or
//! a `OneEvaluation` read at most once by `None`) and the θ-families
//! another does as well as (at equal cost, the more accurate θ is kept), in
//! [`super::upper_bound`] and [`super::dominance`].

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::time::Instant;

use good_lp::{constraint, variable, Constraint, Expression, ProblemVariables, Variable};

use asap_cost::{AnswerCache, KeptQueryTimeResults};
use asap_types::accuracy::FailureProbabilityBound;
use asap_types::ir::operator::Source;
use asap_types::plan::PhysicalCandidateId;
use asap_types::stages::{PhysicalASAPMemoCandidates, PhysicalEdgeId};
use asap_types::workload::QueryWorkloadEntry;

use super::accuracy::{accuracy_constraints, AccuracyRules, AccuracyVariables, ErrorModel};
use super::dominance::{dominated_by_lifetime_twin, dominated_theta_families};
use super::equivalent_contexts::{copies_in_equivalent_contexts, SharedVariables};
use super::exact_only::{exact_only_constraints, exact_only_variables};
use super::graph::Components;
use super::kept_results::{kept_result_terms, kept_results_quantity, KeptResultVariables};
use super::retention::{
    bounded_retention_without_cost_ms, least_retention_ms, resident_window_terms,
    resident_windows_quantity, retention_constraints, retention_variables, store_read_terms,
    store_use_beyond_least, RetentionShare,
};
use super::upper_bound::{dearer_than, dearer_than_a_feasible_plan};
use crate::cost::{ExecutionCosts, OncePerSource};
use crate::selectable::{Execution, QueryId, ReadBack, SelectableExecutions};
use independent_blocks::{
    blocks_to_solve, solution_with, solve_by_blocks, Aggregator, HighsSettings, Milp,
    MilpSolveError, INTEGER_TOLERANCE_OF_REPEAT, MOST_BLOCK_SOLVER_THREADS,
};

pub(crate) mod cluster;
mod independent_blocks;
#[cfg(feature = "test-support")]
pub use independent_blocks::{
    last_selection_milp_blocks_over_one_column, with_selection_milp_solved_whole,
};
pub(crate) mod latency_bounds;
pub(crate) mod latency_search;

use latency_bounds::{latency_bound_rows, LatencyModel};

/// What the MILP is built over.
#[derive(Clone, Copy)]
pub(crate) struct SelectionInputs<'a> {
    pub(crate) physical: &'a PhysicalASAPMemoCandidates,
    /// Each query's workload entry, for the retention needs of (R).
    pub(crate) entries: &'a [QueryWorkloadEntry],
    /// The executions $x$, edges $y$ and query outputs $z$ are over:
    /// $z_{q,v}$ exists only for the executions
    /// `SelectableExecutions::answering` lists.
    pub(crate) selectable: &'a SelectableExecutions,
    /// The objective's coefficients: $x$ is 0 for an execution it could
    /// not cost, $y$ exists only on an edge it costs, $h_v$ only for a
    /// candidate with a retention cost.
    pub(crate) costs: &'a ExecutionCosts,
    /// The data plane's result cache
    /// (`DataPlaneExecution::kept_query_time_results`), charged as
    /// `plan_cost` charges it (`super::kept_results`); `None` without one.
    pub(crate) kept_query_time_results: Option<KeptQueryTimeResults>,
    /// The data plane's answer cache (`DataPlaneExecution::answer_cache`):
    /// what a query's request computes and the answers it keeps
    /// (`super::kept_results`); `None` without one.
    pub(crate) answer_cache: Option<AnswerCache>,
    /// Whether θ-families another does as well as are left out
    /// (`LatencySelectionChecks::theta_dominance`): on, the selection among
    /// plans of equal cost is [`dominated_theta_families`]' tie order; off
    /// (to check that the optimum's cost does not change), the solver's.
    pub(crate) theta_dominance: bool,
}

/// The variables (sections 3 and 5). Executions are by position in
/// `SelectableExecutions::executions`, edges by position in
/// `SelectableExecutions::edges`.
pub(crate) struct SelectionVariables {
    /// $x_{\kappa,v}$, by execution.
    pub(super) x: Vec<Variable>,
    /// $y_{\kappa,u,c,i}$, by edge, on the edges costed between executions
    /// kept, in edge order.
    pub(super) y: BTreeMap<usize, Variable>,
    /// $z_{q,v}$, by query and the execution answering it, in key order.
    pub(super) z: BTreeMap<(QueryId, usize), Variable>,
    /// $t$, by execution: only for executions on a cycle of selectable
    /// edges (a strongly connected component); `None` elsewhere.
    t: Vec<Option<Variable>>,
    /// $h_v$ in seconds, [`RetentionShare::seconds`]: its longest need
    /// times a share in $[0, 1]$, for a candidate with a retention cost and
    /// an execution kept ([`retention_variables`]).
    pub(super) h: BTreeMap<PhysicalCandidateId, RetentionShare>,
    /// $n_v$ of (L), by execution that forwards what it reads: whether its
    /// output is needed to its full length.
    needed_to_full_length: BTreeMap<usize, Variable>,
    /// $n_{v,w}$ of (L), by edge into such an execution $w$: whether $w$
    /// needs its producer to its full length.
    needed_by_edge: BTreeMap<usize, Variable>,
    /// $r_s$, what is paid once per source: the cost per second, at least
    /// each selected read's, scaled by the objective's scale
    /// ([`selection_cost_terms`]).
    once_per_source: BTreeMap<OncePerSource, Variable>,
    /// $a_{q,e}$: query $q$'s selected path reads execution $e$, where
    /// (X) needs it ([`exact_only_variables`]).
    read_by_query: BTreeMap<(QueryId, usize), Variable>,
}

/// Whether execution `index` runs at ingestion time.
pub(super) fn at_ingestion(inputs: &SelectionInputs<'_>, index: usize) -> bool {
    runs_at_ingestion(inputs, inputs.selectable.executions()[index].candidate)
}

/// Whether candidate `v` runs at ingestion time.
pub(super) fn runs_at_ingestion(inputs: &SelectionInputs<'_>, v: PhysicalCandidateId) -> bool {
    inputs.physical.physical_candidates[v.0]
        .physical_properties
        .timing()
        == asap_types::ir::properties::ExecutionTiming::IngestionTime
}

/// Whether execution `index` runs once per request, not per step: kept
/// across evaluations.
pub(super) fn once_per_request(inputs: &SelectionInputs<'_>, index: usize) -> bool {
    let v = inputs.selectable.executions()[index].candidate;
    inputs.physical.physical_candidates[v.0]
        .physical_properties
        .is_across_evaluations()
}

/// $x$, $y$, $z$, $t$, $h$ and $r$ over `inputs`, added to `problem`: $x$
/// fixed at 0 for an execution that is not `kept` (not costed, or dearer
/// than a feasible plan), and no $y$ on an edge of one. The executions,
/// edges and queries of a copy of an equivalent evaluation context take the
/// original's $x$, $y$ and $z$ (`shared`, [`copies_in_equivalent_contexts`]),
/// so their costs add up on one variable.
fn selection_variables(
    inputs: &SelectionInputs<'_>,
    kept: &[bool],
    shared: &SharedVariables,
    components: &Components,
    problem: &mut ProblemVariables,
) -> SelectionVariables {
    let selectable = inputs.selectable;
    let SharedVariables {
        original_of_execution,
        original_of_edge,
        original_of_query,
    } = shared;
    let mut x: Vec<Variable> = Vec::with_capacity(kept.len());
    for (index, &kept) in kept.iter().enumerate() {
        let variable = match (original_of_execution[index], kept) {
            (original, _) if original != index => x[original],
            (_, true) => problem.add(variable().binary()),
            (_, false) => problem.add(variable().min(0).max(0)),
        };
        x.push(variable);
    }
    let mut y: BTreeMap<usize, Variable> = BTreeMap::new();
    for (position, (edge, cost)) in selectable
        .edges()
        .iter()
        .zip(&inputs.costs.per_edge)
        .enumerate()
    {
        if cost.is_some() && kept[edge.consumer] && kept[edge.producer] {
            let variable = match original_of_edge[position] {
                original if original != position => y[&original],
                _ => problem.add(variable().binary()),
            };
            y.insert(position, variable);
        }
    }
    let mut z = BTreeMap::new();
    #[cfg(debug_assertions)]
    let answering_pairs: std::collections::BTreeSet<(QueryId, usize)> = selectable
        .answering()
        .iter()
        .flat_map(|(query, executions)| {
            executions.iter().map(move |&execution| (*query, execution))
        })
        .collect();
    for (query, executions) in selectable.answering() {
        for &execution in executions {
            let original = (original_of_query[query.0], original_of_execution[execution]);
            // A shared z is that of a real (query, answering execution)
            // pair: a copy's query pairs with an original query of the
            // same output executions.
            #[cfg(debug_assertions)]
            debug_assert!(
                answering_pairs.contains(&original),
                "z of {query:?} at execution {execution} shares {original:?}, not an answering pair"
            );
            let variable = *z
                .entry(original)
                .or_insert_with(|| problem.add(variable().binary()));
            z.insert((*query, execution), variable);
        }
    }
    // t only inside a strongly connected component of the selectable
    // edges, bounded by its size.
    let t = components
        .size
        .iter()
        .map(|&size| (size > 1).then(|| problem.add(variable().min(0).max((size - 1) as f64))))
        .collect();
    let h = retention_variables(inputs, kept, problem);
    // (L), where some length may be chosen.
    let (mut needed_to_full_length, mut needed_by_edge) = (BTreeMap::new(), BTreeMap::new());
    if !inputs.selectable.variants_by_read_back().is_empty() {
        for index in (0..kept.len()).filter(|&index| kept[index]) {
            if inputs.selectable.forwards_what_it_reads(index) {
                needed_to_full_length.insert(index, problem.add(variable().min(0).max(1)));
                for input in 0..inputs.selectable.input_count(index) {
                    for position in inputs.selectable.edges_into(index, input) {
                        let of_rows_as_read = inputs.selectable.read_need(*position).is_some();
                        if y.contains_key(position) && of_rows_as_read {
                            needed_by_edge.insert(*position, problem.add(variable().min(0).max(1)));
                        }
                    }
                }
            }
        }
    }
    let raw_data = inputs.costs.raw_data_source.values();
    let raw_data = raw_data.map(|source| OncePerSource::RawData(source.clone()));
    let of_reads = inputs.costs.charged_once_per_source.iter();
    let mut once_per_source = BTreeMap::new();
    for charge in raw_data.chain(of_reads.map(|read| read.charge.clone())) {
        once_per_source
            .entry(charge)
            .or_insert_with(|| problem.add(variable().min(0)));
    }
    let read_by_query = exact_only_variables(inputs, &y, problem);
    SelectionVariables {
        x,
        y,
        z,
        t,
        h,
        needed_to_full_length,
        needed_by_edge,
        once_per_source,
        read_by_query,
    }
}

/// (A) $\sum_{u \in P_{c,i}} y_{\kappa,u,c,i} = x_{\kappa,c}$, per execution
/// of $c$ and input $i$.
fn input_satisfaction_constraints(
    inputs: &SelectionInputs<'_>,
    variables: &SelectionVariables,
) -> Vec<Constraint> {
    let selectable = inputs.selectable;
    let mut constraints = Vec::new();
    for (index, &x) in variables.x.iter().enumerate() {
        for i in 0..selectable.input_count(index) {
            let chosen: Expression = selectable
                .edges_into(index, i)
                .iter()
                .filter_map(|position| variables.y.get(position))
                .sum();
            constraints.push(constraint!(chosen == x));
        }
    }
    constraints
}

/// (B) $y_{\kappa,u,c,i} \le x$ of $u$'s execution it reads, except for
/// a producer with one reader per context ([`has_one_reader`]), whose (F) row
/// implies it.
fn producer_selection_constraints(
    inputs: &SelectionInputs<'_>,
    variables: &SelectionVariables,
) -> Vec<Constraint> {
    variables
        .y
        .iter()
        .filter_map(|(&position, &y)| {
            let producer = inputs.selectable.edges()[position].producer;
            (!has_one_reader(inputs, producer)).then(|| constraint!(y <= variables.x[producer]))
        })
        .collect()
}

/// (C) $\sum_{v \in G_q} z_{q,v} = 1$; (D) $z_{q,v} \le x$ of $v$'s
/// execution answering $q$, except for one with one reader per context
/// ([`has_one_reader`]), whose (F) row implies it.
fn query_coverage_constraints(
    inputs: &SelectionInputs<'_>,
    variables: &SelectionVariables,
) -> Vec<Constraint> {
    let mut constraints = Vec::new();
    for (query, executions) in inputs.selectable.answering() {
        let covered: Expression = executions
            .iter()
            .map(|&execution| variables.z[&(*query, execution)])
            .sum();
        constraints.push(constraint!(covered == 1));
    }
    for (&(_, execution), &z) in &variables.z {
        if !has_one_reader(inputs, execution) {
            constraints.push(constraint!(z <= variables.x[execution]));
        }
    }
    constraints
}

/// Whether the execution at position `index` has one reader per context
/// (`PhysicalProperties::has_one_reader_per_context`): its (F) row is the equality
/// $\sum y + \sum_q z_{q,v} = x_{\kappa,v}$ ([`use_constraints`]), which
/// with $y, z \ge 0$ implies (B) and (D) for it, so those rows are left
/// out.
pub(super) fn has_one_reader(inputs: &SelectionInputs<'_>, index: usize) -> bool {
    let v = inputs.selectable.executions()[index].candidate;
    inputs.physical.physical_candidates[v.0]
        .physical_properties
        .has_one_reader_per_context()
}

/// (E) $t_u + 1 \le t_c + n(1 - y_{\kappa,u,c,i})$ between the producer's
/// and the consumer's executions, only on edges inside a strongly connected
/// component of the selectable edges, $n$ its size.
fn acyclicity_constraints(
    inputs: &SelectionInputs<'_>,
    variables: &SelectionVariables,
    components: &Components,
) -> Vec<Constraint> {
    variables
        .y
        .iter()
        .filter_map(|(&position, &y)| {
            let edge = inputs.selectable.edges()[position];
            let (c, u) = (edge.consumer, edge.producer);
            if components.of[u] != components.of[c] {
                return None;
            }
            let (t_u, t_c) = (variables.t[u]?, variables.t[c]?);
            let n = components.size[u] as f64;
            Some(constraint!(t_u + 1 <= t_c + n * (1 - y)))
        })
        .collect()
}

/// (F) $x_{\kappa,v} \le \sum y + \sum_q z_{q,v}$ over the edges and query
/// outputs reading that execution; with it, a candidate with one reader
/// per context (`PhysicalProperties::has_one_reader_per_context`: a query-time result that
/// is not materialized) has $\sum y + \sum_q z_{q,v} \le x_{\kappa,v}$, so
/// for such an execution the two are one row, $\sum y + \sum_q z_{q,v} =
/// x_{\kappa,v}$. An ingestion-time producer is exempt from the
/// one-consumer rule: there is no `OneEvaluation` at ingestion time, and
/// the consumers of one ingestion run share its rows.
fn use_constraints(
    inputs: &SelectionInputs<'_>,
    variables: &SelectionVariables,
) -> Vec<Constraint> {
    uses_of(inputs, variables)
        .into_iter()
        .enumerate()
        .map(|(index, used)| match has_one_reader(inputs, index) {
            true => constraint!(used == variables.x[index]),
            false => constraint!(variables.x[index] <= used),
        })
        .collect()
}

/// (L) An execution that outputs what its readers read goes as far back as the
/// plan makes it go, as the plan's one node does:
///
/// - at most one of its variants by length
///   (`SelectableExecutions::variants_by_read_back`) is selected,
///   $\sum_r x_r \le 1$;
/// - a shared `Scan` of length $r$ only where a selected reader needs exactly
///   $r$, as a reader may read only what is long enough. A `TimeShift` or
///   chain above it is such a reader only if one of its own is, so the need
///   follows the readers up: $n_v \in [0, 1]$, whether the output of such a
///   node $v$ is needed to its full length, is at most $\sum y$ over its
///   readers of exactly that need, plus $n_{v,w} \le \min(y, n_w)$ for each
///   reader $w$ that hands it on;
/// - where such a node reads a producer it shares its length with nobody by,
///   it is needed to its full length.
///
/// Example: a 5-minute range over `TimeShift(1h)` and a 2-hour range, both on
/// one scan of 2 hours. The shift outputs an hour, which its reader does not
/// need; the scan is justified by the second range.
fn read_back_constraints(
    inputs: &SelectionInputs<'_>,
    variables: &SelectionVariables,
) -> Vec<Constraint> {
    let selectable = inputs.selectable;
    let mut rows = Vec::new();
    // Who needs an execution's output to its full length.
    let needing = |index: usize| -> Expression {
        let read = selectable.executions()[index].read_back;
        let mut needing = Expression::default();
        for position in selectable.edges_out_of(index) {
            if let Some(&needed) = variables.needed_by_edge.get(position) {
                needing += needed;
            } else if selectable.read_need(*position) == read
                && !selectable.forwards_what_it_reads(selectable.edges()[*position].consumer)
            {
                needing += variables
                    .y
                    .get(position)
                    .map_or_else(Expression::default, |&y| y.into());
            }
        }
        if read == Some(ReadBack::LastMs(0)) {
            let outputs = variables.z.iter();
            needing += outputs
                .filter(|((_, execution), _)| *execution == index)
                .map(|(_, &z)| z)
                .sum::<Expression>();
        }
        needing
    };
    for variants in selectable.variants_by_read_back() {
        let selected: Expression = variants.iter().map(|&index| variables.x[index]).sum();
        rows.push(constraint!(selected <= 1));
        for &index in variants {
            if !selectable.forwards_what_it_reads(index) {
                rows.push(constraint!(variables.x[index] <= needing(index)));
            }
        }
    }
    for (&index, &needed) in &variables.needed_to_full_length {
        rows.push(constraint!(needed <= needing(index)));
    }
    for (position, &needed) in &variables.needed_by_edge {
        let edge = selectable.edges()[*position];
        let y = variables.y[position];
        rows.push(constraint!(needed <= y));
        rows.push(constraint!(
            needed <= variables.needed_to_full_length[&edge.consumer]
        ));
        if selectable.executions()[edge.producer].read_back.is_none() {
            rows.push(constraint!(y <= needed));
        }
    }
    rows
}

/// One row that keeps a source's raw data, unscaled: ($r_s$,
/// coefficient, variable) for $r_s \ge$ coefficient × variable.
pub(super) type RawDataRow = (Variable, f64, Variable);

/// `costs` over the selection, unscaled: the terms (coefficient,
/// variable) of each kept execution's share ($x$), each edge's ($y$) and
/// each retention cost ($\pi_v h_v$, over [`RetentionShare::share`]) of a
/// candidate that is not a query-time
/// scan, and the rows ($r_s$, coefficient, variable) that keep each
/// source's raw data once, for the selected scan that keeps the
/// most: $r_s \ge \pi_v h_v$ for each query-time `Scan` $v$ of source $s$
/// with $h_v$ (and $\pi_v > 0$), and $r_s \ge d_e w_e$ for each read $e$
/// (edge $y$ or output $z$) of one without, or whose raw data is not linear
/// in its retention. The columns reads of raw rows build are charged as the second
/// ([`ExecutionCosts::charged_once_per_source`]). `most_of` gives $r_s$: cost model 1's one objective holds it in
/// [`SelectionVariables`]; cost model 3 adds one per quantity.
pub(super) fn selection_cost_terms(
    costs: &ExecutionCosts,
    variables: &SelectionVariables,
    kept: &[bool],
    mut most_of: impl FnMut(&OncePerSource) -> Variable,
) -> (Vec<(f64, Variable)>, Vec<RawDataRow>) {
    let mut terms: Vec<(f64, Variable)> = Vec::new();
    for (index, &x) in variables.x.iter().enumerate() {
        if kept[index] {
            terms.push((
                costs.per_execution[index].as_ref().copied().unwrap_or(0.0),
                x,
            ));
        }
    }
    for (&position, &y) in &variables.y {
        terms.push((costs.per_edge[position].unwrap_or(0.0), y));
    }
    let cost_per_retained_second = |v: &PhysicalCandidateId| {
        costs
            .retention_cost_per_retained_second
            .get(v)
            .copied()
            .unwrap_or(0.0)
    };
    for (v, h) in &variables.h {
        if !costs.raw_data_source.contains_key(v) {
            terms.push((cost_per_retained_second(v) * h.longest_need_s, h.share));
        }
    }
    let mut raw_data_rows = Vec::new();
    let mut scans: Vec<(&PhysicalCandidateId, &Source)> = costs.raw_data_source.iter().collect();
    scans.sort_unstable_by_key(|(v, _)| **v);
    for (v, source) in scans {
        let r = most_of(&OncePerSource::RawData(source.clone()));
        if let Some(h) = variables.h.get(v) {
            let per_retained_second = cost_per_retained_second(v);
            if per_retained_second > 0.0 {
                raw_data_rows.push((r, per_retained_second * h.longest_need_s, h.share));
            }
        }
    }
    for read in &costs.charged_once_per_source {
        if let (Some(reader), true) = (
            read.reader
                .variable(read.execution, &variables.y, &variables.z),
            read.quantity > 0.0,
        ) {
            raw_data_rows.push((most_of(&read.charge), read.quantity, reader));
        }
    }
    (terms, raw_data_rows)
}

/// What every solve of the selection MILP builds first: the variables
/// ([`selection_variables`]) and, when some query has an accuracy target,
/// (K)'s variables and rows, added to `problem`.
pub(super) struct SelectionModel {
    pub(super) variables: SelectionVariables,
    /// The strongly connected components of the selectable edges, for (E).
    pub(super) components: Components,
    /// (K)'s rows; empty without accuracy targets.
    pub(super) accuracy_rows: Vec<Constraint>,
    /// How many variables `problem` held before (K)'s were added.
    pub(super) selection_variable_count: usize,
}

/// [`SelectionModel`] over the executions `kept`, with (K) under `rules`;
/// the contexts of the queries `in_latency_rows` share no variables
/// ([`copies_in_equivalent_contexts`]).
pub(super) fn selection_model(
    inputs: &SelectionInputs<'_>,
    kept: &[bool],
    rules: Option<&AccuracyRules>,
    problem: &mut ProblemVariables,
    in_latency_rows: &BTreeSet<usize>,
) -> SelectionModel {
    let components = Components::of(inputs);
    let shared = copies_in_equivalent_contexts(inputs, kept, rules, in_latency_rows);
    let variables = selection_variables(inputs, kept, &shared, &components, problem);
    let selection_variable_count = problem.len();
    let accuracy_rows = rules
        .map(|rules| {
            let error_model = ErrorModel::new(inputs, rules, &variables.y, &shared);
            let accuracy = AccuracyVariables::new(&error_model, problem);
            accuracy_constraints(
                inputs,
                &error_model,
                &accuracy,
                &variables.y,
                &variables.z,
                &shared,
                problem,
            )
        })
        .unwrap_or_default();
    SelectionModel {
        variables,
        components,
        accuracy_rows,
        selection_variable_count,
    }
}

/// The rows of the selection's structure, in order: (A), (B), (C)/(D),
/// (E), (F), (L), (R) and (X).
pub(super) fn structure_constraints(
    inputs: &SelectionInputs<'_>,
    variables: &SelectionVariables,
    components: &Components,
) -> Vec<Constraint> {
    [
        input_satisfaction_constraints(inputs, variables),
        producer_selection_constraints(inputs, variables),
        query_coverage_constraints(inputs, variables),
        acyclicity_constraints(inputs, variables, components),
        use_constraints(inputs, variables),
        read_back_constraints(inputs, variables),
        retention_constraints(
            inputs,
            &variables.h,
            &variables.x,
            &variables.y,
            &variables.z,
        ),
        exact_only_constraints(inputs, &variables.read_by_query, &variables.y, &variables.z),
    ]
    .into_iter()
    .flatten()
    .collect()
}

/// HiGHS's column of each variable of `problem`: the variables in the
/// order they were added.
pub(super) fn column_of(problem: &ProblemVariables) -> HashMap<Variable, usize> {
    problem
        .iter_variables_with_def()
        .enumerate()
        .map(|(column, (variable, _))| (variable, column))
        .collect()
}

/// The HiGHS options every selection solve sets: `relative_gap` as
/// `mip_rel_gap`, no absolute gap, one thread, HiGHS's log only when `log`,
/// and only the LP relaxation when `relaxation`.
pub(super) fn set_selection_solve_options(
    model: &mut highs::Model,
    relative_gap: f64,
    log: bool,
    relaxation: bool,
) {
    model.set_option("mip_rel_gap", relative_gap);
    model.set_option("mip_abs_gap", 0.0);
    model.set_option("output_flag", log);
    model.set_option("log_to_console", log);
    model.set_option("threads", 1);
    if relaxation {
        model.set_option("solve_relaxation", true);
    }
}

/// The column values of a solved MILP (or block) of `variable_count`
/// variables: all 0 for an empty model (no column), and the solution of
/// a feasible plan at an optimum or at a node limit; otherwise HiGHS's
/// status, for the caller's error.
pub(super) fn solution_columns(
    solved: &highs::SolvedModel,
    variable_count: usize,
) -> Result<Vec<f64>, highs::HighsModelStatus> {
    use highs::{HighsModelStatus, HighsSolutionStatus};
    match solved.status() {
        HighsModelStatus::ModelEmpty => Ok(vec![0.0; variable_count]),
        HighsModelStatus::Optimal | HighsModelStatus::ReachedSolutionLimit
            if solved.primal_solution_status() == HighsSolutionStatus::Feasible =>
        {
            Ok(solved.get_solution().columns().to_vec())
        }
        other => Err(other),
    }
}

/// The executions ($x$) and edges ($y$) a solution selects, by position,
/// ascending; `chosen` says whether a variable is 1 in it.
pub(super) fn selected_executions_and_edges(
    variables: &SelectionVariables,
    chosen: impl Fn(Variable) -> bool,
) -> (Vec<usize>, Vec<usize>) {
    let selected: Vec<usize> = (0..variables.x.len())
        .filter(|&index| chosen(variables.x[index]))
        .collect();
    let edges: Vec<usize> = variables
        .y
        .iter()
        .filter(|&(_, &y)| chosen(y))
        .map(|(&position, _)| position)
        .collect();
    (selected, edges)
}

/// The execution answering each query output of
/// `SelectableExecutions::answering` in a solution, in its order;
/// `chosen` says whether a variable is 1 in it.
pub(super) fn answering_executions(
    selectable: &SelectableExecutions,
    variables: &SelectionVariables,
    chosen: impl Fn(Variable) -> bool,
) -> Vec<(QueryId, usize)> {
    selectable
        .answering()
        .iter()
        .map(|(query, answering)| {
            let execution = answering
                .iter()
                .copied()
                .find(|&execution| chosen(variables.z[&(*query, execution)]))
                .expect("(C): one output per query output reference");
            (*query, execution)
        })
        .collect()
}

/// Per execution, its selected edges to consumers and query outputs:
/// $\sum y + \sum_q z_{q,v}$.
fn uses_of(inputs: &SelectionInputs<'_>, variables: &SelectionVariables) -> Vec<Expression> {
    let mut uses: Vec<Expression> = vec![Expression::default(); variables.x.len()];
    for (&position, &y) in &variables.y {
        uses[inputs.selectable.edges()[position].producer] += y;
    }
    for (&(_, execution), &z) in &variables.z {
        uses[execution] += z;
    }
    uses
}

/// The MILP's optimum: the executions with $x = 1$, the edges with
/// $y = 1$, the execution answering each query output ($z = 1$) and the
/// retention of each selected candidate with $h_v$, and the MILP's size
/// and time.
#[derive(Debug, Clone)]
pub(crate) struct SolvedSelection {
    /// The selected executions, ascending.
    pub(crate) executions: Vec<Execution>,
    /// The selected edges, ascending.
    pub(crate) edges: Vec<SelectedEdge>,
    /// The execution answering each of `SelectableExecutions::answering`,
    /// in its order.
    pub(crate) outputs: Vec<Execution>,
    /// The same by position: in `SelectableExecutions::executions`, in
    /// `SelectableExecutions::edges`, and per query output reference.
    pub(crate) execution_positions: Vec<usize>,
    pub(crate) edge_positions: Vec<usize>,
    pub(crate) answering_positions: Vec<(QueryId, usize)>,
    /// $h_v$ in ms of each selected candidate with $h_v$: the least (R)
    /// allows for the selection.
    pub(crate) retention_ms: BTreeMap<PhysicalCandidateId, u64>,
    /// The optimum, unscaled: the selected plan's cost per second, less
    /// the request overhead every plan pays.
    pub(crate) cost_per_second_without_request_overhead: f64,
    /// The MILP's own optimum, unscaled, less the request overhead, under
    /// cost model 1: in debug builds `crate::select_plan` checks it against
    /// `asap_cost::plan_cost` of the selected plan. `None` under cost model
    /// 3, whose objective is latency.
    pub(crate) milp_optimum_per_second: Option<f64>,
    /// The greedy feasible plan's cost per second, less the request
    /// overhead, under cost model 1 ([`dearer_than_a_feasible_plan`]): an
    /// upper bound on the optimum; `None` without a feasible plan found
    /// that way, and under cost model 3.
    pub(crate) upper_bound_per_second: Option<f64>,
    /// The LP relaxation's optimum, less the request overhead, under cost
    /// model 1 when asked for: a lower bound on the optimum; `None`
    /// otherwise.
    pub(crate) lp_bound_per_second: Option<f64>,
    /// The MILP's variables and constraint rows.
    pub(crate) variable_count: usize,
    pub(crate) constraint_count: usize,
    pub(crate) construction_ms: u64,
    /// The wall time of every solve of the MILP, summed; one solve runs
    /// its independent blocks on parallel threads
    /// ([`independent_blocks::solve_by_blocks`]).
    pub(crate) solve_ms: u64,
    /// How many times the MILP was solved (each solve covers every block):
    /// 1, or 2 when the selection at
    /// HiGHS's default tolerances missed an accuracy target when checked
    /// exactly and the MILP was solved again at
    /// [`LEAST_HIGHS_FEASIBILITY_TOLERANCE`].
    pub(crate) solve_count: usize,
    /// The objective's value: the cost per second, less the request
    /// overhead, or what a latency goal minimizes, in its rows' unit.
    pub(crate) optimum: f64,
}

impl SolvedSelection {
    /// The selection of `executions`, `edges` and `answering` (by position),
    /// with the retention its reads need, its cost, and no solver statistics.
    pub(crate) fn of(
        inputs: &SelectionInputs<'_>,
        executions: Vec<usize>,
        edges: Vec<usize>,
        answering: Vec<(QueryId, usize)>,
    ) -> Self {
        let selectable = inputs.selectable;
        let (cost_per_second_without_request_overhead, mut retention_ms) =
            selection_cost_per_second(inputs, &executions, &edges, &answering);
        let without_cost = bounded_retention_without_cost_ms(
            inputs,
            edges.iter().copied(),
            answering.iter().copied(),
        );
        retention_ms.extend(without_cost);
        let at = |index: usize| selectable.executions()[index];
        Self {
            executions: executions.iter().map(|&index| at(index)).collect(),
            edges: edges
                .iter()
                .map(|&position| {
                    let edge = selectable.edges()[position];
                    SelectedEdge {
                        consumer: at(edge.consumer),
                        edge: edge.edge,
                        producer: at(edge.producer),
                    }
                })
                .collect(),
            outputs: answering.iter().map(|&(_, index)| at(index)).collect(),
            execution_positions: executions,
            edge_positions: edges,
            answering_positions: answering,
            retention_ms,
            cost_per_second_without_request_overhead,
            milp_optimum_per_second: None,
            upper_bound_per_second: None,
            lp_bound_per_second: None,
            variable_count: 0,
            constraint_count: 0,
            construction_ms: 0,
            solve_ms: 0,
            solve_count: 0,
            optimum: 0.0,
        }
    }
}

/// A selected $y_{\kappa,u,c,i}$: edge `edge` from execution `producer`
/// into execution `consumer`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SelectedEdge {
    pub(crate) consumer: Execution,
    pub(crate) edge: PhysicalEdgeId,
    pub(crate) producer: Execution,
}

/// Why the MILP has no optimum.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum SelectionMilpError {
    /// No plan meets the constraints.
    Infeasible,
    /// The solver failed.
    Solver(String),
    /// The solver's selection misses `query`'s accuracy target when
    /// checked exactly: its limits, such as a failure probability of
    /// 1e-12 for each covered value (δ = 0.01 over 1e10 values), are below the
    /// solver's least feasibility tolerance,
    /// [`LEAST_HIGHS_FEASIBILITY_TOLERANCE`], so (K) cannot be trusted.
    TargetBelowSolverPrecision {
        query: QueryId,
        /// The union bound the target's δ is checked by, with its limit
        /// (`AccuracyTarget::failure_probability_bound`); `None` without
        /// one.
        failure_probability_bound: Option<FailureProbabilityBound>,
    },
}

/// The smallest primal and MIP feasibility tolerance HiGHS accepts, 1e-10
/// (absolute; HiGHS's default is 1e-7). A second solve uses it when the
/// selection at the default tolerances misses an accuracy target: a
/// per-value δ of 1e-6 (δ = 0.01 over 1e4 values) may be passed by up to
/// 1e-7 at the default, but only by 1e-10 here. With the objective scaled
/// to [`LARGEST_SCALED_OBJECTIVE_COEFFICIENT`], a raw-data row's activity
/// can reach about 1e6, where one rounding step is about 1.2e-10, so this
/// tolerance is at the limit of double precision on those rows.
const LEAST_HIGHS_FEASIBILITY_TOLERANCE: f64 = 1e-10;

/// The objective's largest coefficient once scaled, 1e6. HiGHS ends its
/// search when no branch can beat the best plan found by more than its MIP
/// feasibility tolerance (absolute, 1e-6), so plans within 1e-6 of each
/// other after scaling tie, and which one it returns depends on its search
/// path (row order, build). At 1e6 that margin is 1e-12 of the largest
/// coefficient. Example: two quantiles over the same 5 minutes, raw data
/// retained, have three plans within 5.5e-10 of each other (relative);
/// scaled to 1,000 their differences (6e-7) were ties, and two machines
/// returned different plans; at 1e6 every row order returns the cheapest.
const LARGEST_SCALED_OBJECTIVE_COEFFICIENT: f64 = 1e6;

/// The factor that scales an objective whose largest absolute coefficient
/// is `largest` to [`LARGEST_SCALED_OBJECTIVE_COEFFICIENT`]; 1 when
/// `largest` is 0 or not finite.
pub(super) fn objective_scale(largest: f64) -> f64 {
    match largest > 0.0 && largest.is_finite() {
        true => LARGEST_SCALED_OBJECTIVE_COEFFICIENT / largest,
        false => 1.0,
    }
}

/// Builds and solves the MILP: minimize
/// $\sum_v W^{\mathrm{mat}}_v x^{\mathrm{mat}}_v + \sum_{\kappa,v}
/// \rho_\kappa c_{\kappa,v} x_{\kappa,v} + \sum \rho_\kappa c_{\kappa,u,c,i}
/// y_{\kappa,u,c,i} + \sum_v \pi_v h_v + \sum_s r_s$ ($\pi_v h_v$ of a
/// query-time scan is in $r_s$; $h_v$ in seconds, held as a share of its
/// longest need, [`RetentionShare`]) under (A)–(F), [`use_constraints`],
/// the raw-data rows of [`selection_cost_terms`], (R), (X) and (K), with HiGHS at gap 0 (or the
/// latency model's gap) on one thread per independent block ([`independent_blocks`]: blocks share no
/// variable and no row, so solving them apart finds the same optimum),
/// up to [`MOST_BLOCK_SOLVER_THREADS`] blocks at once. The executions dearer than a feasible plan
/// ([`dearer_than_a_feasible_plan`]), dominated by their lifetime twin
/// ([`dominated_by_lifetime_twin`]) or in a θ-family another does as well
/// as ([`dominated_theta_families`]: of plans of equal cost, the more
/// accurate θ) are left out first (and a
/// copy of an equivalent context shares its original's variables,
/// [`copies_in_equivalent_contexts`]), with
/// the $h_v$ of a candidate whose
/// executions are all left out, then the coefficients kept are scaled so
/// the largest is [`LARGEST_SCALED_OBJECTIVE_COEFFICIENT`] (HiGHS's
/// tolerances are absolute). HiGHS solves
/// at its default tolerances and the selection is then checked exactly
/// ([`AccuracyRules::selection_meets_targets`]); a selection that misses a
/// target is solved once more at [`LEAST_HIGHS_FEASIBILITY_TOLERANCE`],
/// and if that one misses too, or finds no plan at all, the error is
/// [`SelectionMilpError::TargetBelowSolverPrecision`].
pub(crate) fn solve_selection(
    inputs: &SelectionInputs<'_>,
) -> Result<SolvedSelection, SelectionMilpError> {
    solve_selection_for(inputs, false, None)
}

/// [`solve_selection`], first solving the LP relaxation of the same model
/// when `report_lp_bound` (`LatencySelectionChecks::report_root_lp_bound`),
/// for [`SolvedSelection::lp_bound_per_second`], with cost model 1's latency rows
/// of `latency` ([`latency_bounds`]), when given: its excluded executions
/// left out, and an execution left out for being dearer than a feasible
/// plan only when that plan meets the rows (the greedy one may not, so its
/// cost bounds nothing).
/// A latency goal other than the cost replaces the objective.
pub(crate) fn solve_selection_for(
    inputs: &SelectionInputs<'_>,
    report_lp_bound: bool,
    latency: Option<LatencyModel<'_>>,
) -> Result<SolvedSelection, SelectionMilpError> {
    let started = Instant::now();
    let costs = inputs.costs;
    let rules = AccuracyRules::of(inputs);
    let (upper_bound_per_second, dearer) = match latency {
        None => dearer_than_a_feasible_plan(inputs, rules.as_ref()),
        Some(model) => {
            let mut excluded = model.excluded.to_vec();
            let bound = model.feasible_cost_per_second();
            if let Some(bound) = bound {
                for (excluded, dearer) in excluded.iter_mut().zip(dearer_than(inputs, bound)) {
                    *excluded |= dearer;
                }
            }
            (bound, excluded)
        }
    };
    let mut kept: Vec<bool> = dearer
        .iter()
        .zip(dominated_by_lifetime_twin(inputs))
        .zip(&costs.per_execution)
        .map(|((&dearer, dominated), cost)| cost.is_ok() && !dearer && !dominated)
        .collect();
    // θ-families another does as well as, in the cost and in what the
    // latency rows read: of plans of equal cost, the one with the more
    // accurate θ is selected, whatever the solver's search path.
    if inputs.theta_dominance {
        let latency_quantities: Vec<&ExecutionCosts> = latency.map_or_else(Vec::new, |model| {
            vec![
                model.bounds.query_ms,
                model.bounds.query_cpu_ms,
                model.bounds.cpu,
            ]
        });
        let dominated =
            dominated_theta_families(inputs, &latency_quantities, &kept, rules.as_ref());
        for (kept, dominated) in kept.iter_mut().zip(dominated) {
            *kept &= !dominated;
        }
    }
    let mut problem = ProblemVariables::new();
    // (K), only when some query has an accuracy target.
    let SelectionModel {
        variables,
        components,
        accuracy_rows,
        ..
    } = selection_model(
        inputs,
        &kept,
        rules.as_ref(),
        &mut problem,
        &latency.map_or_else(BTreeSet::new, |model| model.queries_in_rows(inputs)),
    );
    // The windows cached views keep resident in memory, $r_v$ and (W).
    let mut resident_rows = Vec::new();
    let resident_terms = resident_window_terms(
        costs,
        inputs.selectable,
        &variables.y,
        &variables.z,
        &mut problem,
        &mut resident_rows,
    );
    // Stores without $h_v$, by what their selected readers read.
    let store_terms = store_read_terms(
        costs,
        &variables.y,
        &variables.z,
        &mut problem,
        &mut resident_rows,
    );
    // The data plane's result and answer caches.
    let kept_terms = kept_result_terms(
        inputs,
        costs,
        &KeptResultVariables {
            x: &variables.x,
            z: &variables.z,
            h: &variables.h,
        },
        &kept,
        &mut problem,
        &mut resident_rows,
    );
    // Cost model 1's objective is `costs` itself: every y is on a costed
    // edge and every h_v has a retention cost (`selection_cost_terms`
    // reads a missing one as 0, which only cost model 3's quantities have).
    assert!(
        variables
            .y
            .keys()
            .all(|&position| costs.per_edge[position].is_some()),
        "a costed edge"
    );
    assert!(
        variables
            .h
            .keys()
            .all(|v| costs.retention_cost_per_retained_second.contains_key(v)),
        "a retention cost for each h_v"
    );
    // The objective's terms per second, unscaled: (cost, variable). A
    // query-time scan's retention is in its source's r_s.
    let (mut terms, raw_data_rows) = selection_cost_terms(costs, &variables, &kept, |charge| {
        variables.once_per_source[charge]
    });
    terms.extend(resident_terms);
    terms.extend(
        store_terms
            .into_iter()
            .map(|(_, most, share)| (most, share)),
    );
    terms.extend(kept_terms);
    // Scaled by the largest coefficient kept, the raw-data rows' included.
    let largest = terms
        .iter()
        .map(|(cost, _)| *cost)
        .chain(raw_data_rows.iter().map(|&(_, coefficient, _)| coefficient))
        .fold(0.0_f64, |largest, cost| largest.max(cost.abs()));
    let scale = objective_scale(largest);
    let (latency_rows, latency_goal) = match latency {
        Some(model) => latency_bound_rows(inputs, &model, &variables, &kept, &mut problem),
        None => Default::default(),
    };
    let minimizes_cost = latency.is_none_or(|model| model.minimizes_cost());
    let constraints: Vec<Constraint> = [
        structure_constraints(inputs, &variables, &components),
        latency_rows,
        // The objective's scale is in the raw-data rows, so $r_s$ is the
        // scaled cost and its objective coefficient is 1.
        raw_data_rows
            .iter()
            .map(|&(r, coefficient, variable)| constraint!(r >= coefficient * scale * variable))
            .collect(),
        resident_rows,
        accuracy_rows,
    ]
    .into_iter()
    .flatten()
    .collect();
    // The raw data kept is scaled by its rows ([`selection_cost_terms`]).
    let objective: Expression = terms
        .iter()
        .map(|&(cost, v)| cost * scale * v)
        .chain(
            variables
                .once_per_source
                .values()
                .map(|&r| Expression::from(r)),
        )
        .sum();
    let objective = match minimizes_cost {
        true => objective,
        false => latency_goal,
    };
    let variable_count = problem.len();
    let column_of = column_of(&problem);
    let constraint_count = constraints.len();
    // Solved block by block ([`independent_blocks`]): blocks share no
    // variable and no row, so the optimum is the whole model's.
    let milp = Milp::of(&problem, &objective, &constraints);
    let blocks = blocks_to_solve(&milp);
    let mut highs_settings = HighsSettings {
        relative_gap: latency.map_or(0.0, |model| model.relative_gap()),
        integer_tolerance: latency
            .is_some_and(|model| model.repeats)
            .then_some(INTEGER_TOLERANCE_OF_REPEAT),
        aggregator: latency.map_or(Aggregator::OnAndOff, |model| model.aggregator()),
        ..HighsSettings::default()
    };
    let threads = std::thread::available_parallelism()
        .map_or(1, usize::from)
        .min(MOST_BLOCK_SOLVER_THREADS);
    let start = latency.and_then(|model| model.feasible).and_then(|plan| {
        let value = |chosen: bool| f64::from(u8::from(chosen));
        let executions: HashSet<usize> = plan.execution_positions.iter().copied().collect();
        let edges: HashSet<usize> = plan.edge_positions.iter().copied().collect();
        let outputs: HashSet<(QueryId, usize)> = plan.answering_positions.iter().copied().collect();
        let x = variables
            .x
            .iter()
            .enumerate()
            .map(|(index, &x)| (column_of[&x], value(executions.contains(&index))));
        let y = variables
            .y
            .iter()
            .map(|(position, &y)| (column_of[&y], value(edges.contains(position))));
        let z = variables
            .z
            .iter()
            .map(|(answer, &z)| (column_of[&z], value(outputs.contains(answer))));
        solution_with(&milp, x.chain(y).chain(z), threads)
    });
    highs_settings.start = start.as_deref();
    let construction_ms = started.elapsed().as_millis() as u64;
    // The LP relaxation's optimum, unscaled, when asked for: solved after
    // the MILP, on the same blocks, so the measurement cannot change the
    // plan. The executions left out before the model was built are left
    // out exactly ([`dearer_than_a_feasible_plan`],
    // [`dominated_by_lifetime_twin`]), so it still bounds the MILP's
    // optimum from below.
    let mut lp_bound_per_second = None;
    let selectable = inputs.selectable;
    let mut solve_ms = 0;
    let mut solve_count = 0;
    // The query the first solve's selection missed, checked exactly: the
    // error names it if the second solve finds no plan at all.
    let mut missed_at_default_tolerance: Option<QueryId> = None;
    let below_solver_precision = |query: QueryId| SelectionMilpError::TargetBelowSolverPrecision {
        query,
        failure_probability_bound: inputs
            .physical
            .logical_candidates
            .failure_probability_bound(query.0),
    };
    let exact = highs_settings.relative_gap == 0.0;
    let mut lost_least_cost = false;
    // The MILP's optimum, unscaled, to check against `plan_cost`.
    let mut optimum_per_second;
    let (selected, selected_edges, answering) = loop {
        let started = Instant::now();
        let solved = solve_by_blocks(&milp, &blocks, highs_settings, threads);
        solve_ms += started.elapsed().as_millis() as u64;
        solve_count += 1;
        use highs::HighsModelStatus;
        // No node or solution limit is set, so a feasible plan is an
        // optimum, to within the relative gap.
        let columns: Vec<f64> = match solved {
            Ok(solved) => {
                optimum_per_second = solved.objective / scale;
                // The least cost is at most that of a plan known before. One
                // above it is solved for once more, without the start and at a
                // tighter integer tolerance. The known plan is no way out: it
                // may be far dearer than the least.
                let known = upper_bound_per_second.filter(|_| minimizes_cost && exact);
                if known.is_some_and(|known| dearer_than_known(optimum_per_second, known)) {
                    if lost_least_cost {
                        return Err(SelectionMilpError::Solver(
                            "its least cost is above that of a known plan".into(),
                        ));
                    }
                    lost_least_cost = true;
                    highs_settings.start = None;
                    highs_settings.integer_tolerance = Some(INTEGER_TOLERANCE_OF_REPEAT);
                    continue;
                }
                solved.column_values
            }
            // At LEAST_HIGHS_FEASIBILITY_TOLERANCE no plan meets every
            // target at the tighter tolerance; the first selection missed
            // this query by less than 1e-7.
            Err(MilpSolveError::Status(
                HighsModelStatus::Infeasible | HighsModelStatus::UnboundedOrInfeasible,
            )) => {
                return Err(match missed_at_default_tolerance {
                    Some(query) => below_solver_precision(query),
                    None => SelectionMilpError::Infeasible,
                })
            }
            Err(MilpSolveError::Status(other)) => {
                return Err(SelectionMilpError::Solver(format!("{other:?}")))
            }
            Err(MilpSolveError::Solver(error)) => return Err(SelectionMilpError::Solver(error)),
        };
        let chosen = |variable: Variable| columns[column_of[&variable]] > 0.5;
        let (selected, selected_edges) = selected_executions_and_edges(&variables, chosen);
        let answering = answering_executions(selectable, &variables, chosen);
        // (K) holds only to the solver's tolerance: at the default 1e-7, a
        // per-value δ of 1e-6 may be missed by a tenth, and at 1e-10 a δ
        // near or below 1e-10 by orders of magnitude. The exact check sends
        // a selection that misses a target to a second solve at
        // LEAST_HIGHS_FEASIBILITY_TOLERANCE, and refuses one that misses
        // after it rather than return a plan that may not meet its target.
        let Some(Err(query)) = rules
            .as_ref()
            .map(|rules| rules.selection_meets_targets(inputs, &selected_edges, &answering))
        else {
            if report_lp_bound {
                lp_bound_per_second = solve_by_blocks(
                    &milp,
                    &blocks,
                    HighsSettings {
                        relaxation: true,
                        aggregator: Aggregator::On,
                        ..highs_settings
                    },
                    threads,
                )
                .ok()
                .map(|relaxed| relaxed.objective / scale);
            }
            break (selected, selected_edges, answering);
        };
        if missed_at_default_tolerance.is_some() {
            return Err(below_solver_precision(query));
        }
        missed_at_default_tolerance = Some(query);
        highs_settings.feasibility_tolerance = Some(LEAST_HIGHS_FEASIBILITY_TOLERANCE);
    };
    Ok(SolvedSelection {
        milp_optimum_per_second: minimizes_cost.then_some(optimum_per_second),
        upper_bound_per_second,
        lp_bound_per_second,
        variable_count,
        constraint_count,
        construction_ms,
        solve_ms,
        solve_count,
        optimum: match minimizes_cost {
            true => optimum_per_second,
            false => optimum_per_second * scale,
        },
        ..SolvedSelection::of(inputs, selected, selected_edges, answering)
    })
}

/// Whether the solver's least cost is above that of a known plan, beyond its
/// tolerances.
fn dearer_than_known(least: f64, known: f64) -> bool {
    least > known + 1e-6 * known.abs().max(1e-9)
}

/// The cost per second of a selection, less the request overhead every
/// plan pays: its executions (`selected`, by position in
/// `SelectableExecutions::executions`) and edges (`edges`, by position in
/// `SelectableExecutions::edges`), the retention they and the query
/// outputs `answering` (by execution position) need
/// ([`least_retention_ms`]), and each source's raw data kept at its
/// largest selected scan; with that retention.
pub(crate) fn selection_cost_per_second(
    inputs: &SelectionInputs<'_>,
    selected: &[usize],
    edges: &[usize],
    answering: &[(QueryId, usize)],
) -> (f64, BTreeMap<PhysicalCandidateId, u64>) {
    let costs = inputs.costs;
    let retention_ms = least_retention_ms(inputs, edges.iter().copied(), answering.iter().copied());
    let mut once_per_source: BTreeMap<OncePerSource, f64> = BTreeMap::new();
    let mut retention_cost_per_second = 0.0;
    for (&v, &ms) in &retention_ms {
        let cost = costs.retention_cost_per_second(v, ms);
        match costs.raw_data_source.get(&v) {
            Some(source) => {
                let raw_data = OncePerSource::RawData(source.clone());
                let most = once_per_source.entry(raw_data).or_default();
                *most = most.max(cost);
            }
            None => retention_cost_per_second += cost,
        }
    }
    let selected_edges: HashSet<usize> = edges.iter().copied().collect();
    let selected_outputs: HashSet<(QueryId, usize)> = answering.iter().copied().collect();
    for read in &costs.charged_once_per_source {
        if read
            .reader
            .is_selected(read.execution, &selected_edges, &selected_outputs)
        {
            let most = once_per_source.entry(read.charge.clone()).or_default();
            *most = most.max(read.quantity);
        }
    }
    let cost = selected
        .iter()
        .filter_map(|&index| costs.per_execution[index].as_ref().ok())
        .sum::<f64>()
        + edges
            .iter()
            .filter_map(|&position| costs.per_edge[position])
            .sum::<f64>()
        + retention_cost_per_second
        + once_per_source.values().sum::<f64>()
        + store_use_beyond_least(costs, &selected_edges, &selected_outputs)
            .values()
            .sum::<f64>()
        + resident_windows_quantity(costs, inputs.selectable, edges, answering)
        + kept_results_quantity(inputs, costs, selected, answering, &retention_ms);
    (cost, retention_ms)
}

#[cfg(test)]
mod tests;
