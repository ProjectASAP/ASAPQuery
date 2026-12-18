//! Stage 3, plan selection
//! (`docs/design_docs/concepts/memo-groups-properties-requirements.md`,
//! section 3, "Stage 3: baseline selection and plan output", and sections
//! 4 and 5).
//!
//! [`select_plan`] reads Stage 2's physical candidates $\mathcal C$ and the
//! admissible part of the physical edges $\mathcal E$, finds every
//! execution of a candidate in an execution context $\kappa$ and every edge
//! between executions the plan may select ([`selectable`]), costs them with
//! `asap-cost` ([`cost`]), and selects with a MILP ([`milp`]) over
//! $x_{\kappa,v}$ per execution (an `AcrossEvaluations` candidate runs
//! once, $x^{\mathrm{mat}}_v$), $y_{\kappa,u,c,i}$, $z_{q,v}$, $t$, $r_s$ and
//! the retention $h_v$, under constraints (A)–(F) per context, the
//! one-consumer rule, (R) ((G) and (H) hold because $y$ exists only on
//! admissible edges whose producer delivers on the consumer's context) and
//! (X): a query reads the groups Pass 2 lists as exact-only for it through
//! exact candidates only, $a_{q,e}$ marking what its selected path reads. It
//! builds the plan (`PhysicalASAPDAG`) from the selected executions and
//! edges as its last step ([`plan`], each node retaining its candidate's
//! $h_v$, the needs from [`retention`]). Accuracy at each query root is
//! constraint (K) (`accuracy-models.md`, "Checking each query's target in
//! selection"): error bounds $E_{\kappa,c,m}$ per execution
//! and metric and failure probabilities $D_{\kappa,c}$, composed along the
//! selected edges and checked at each query's root. Costs come from
//! `asap-cost`.

mod cost;
mod milp;
mod plan;
mod report;
mod resident_windows;
mod retention;
mod selectable;
#[cfg(feature = "test-support")]
pub mod test_support;

use asap_cost::{
    request_overhead_cost_per_second, ClusterObjective, CostInputs, CostModel, LatencyCalibration,
    ResourceUnitCost,
};
use asap_types::deployment_capabilities::FinalResultsCache;
use asap_types::plan::physical_asap_dag::PhysicalASAPDAG;
use asap_types::stages::{
    MemoGroupId, OriginOfCandidateForMemoGroup, PhysicalASAPMemoCandidates, PruneReason,
    PrunedCandidate,
};
use asap_types::workload::{DataWorkload, GroupLatencyBound, QueryDependency, QueryWorkloadEntry};

use crate::cost::{execution_costs, execution_quantities, Quantity};
use crate::milp::model::cluster::{
    solve_cluster_selection, ClusterInputs, ClusterSelectionError, FeasiblePlan,
};
use crate::milp::model::latency_bounds::{any_latency_bound, LatencyBoundInputs};
use crate::milp::model::latency_search::{solve_within_latency_targets, LatencySelectionError};
use crate::milp::model::{
    solve_selection, solve_selection_for, SelectionInputs, SelectionMilpError,
};
use crate::plan::plan_of;
use crate::report::{accepted_accuracy, excluded_by_deployment, infeasible};
use crate::selectable::{Execution, QueryId, SelectableExecutions};

pub use milp::model::cluster::{ClusterLimit, ClusterLimitShortfall};
#[cfg(feature = "test-support")]
pub use milp::model::{
    last_selection_milp_blocks_over_one_column, with_selection_milp_solved_whole,
};

/// The latency targets beyond each query's own `max_latency_ms`: the
/// workload's group latency bounds (`QueryWorkload::group_latency_bounds`) and
/// which queries start after which (`ParsedWorkload::query_dependencies`).
#[derive(Debug, Clone, Copy, Default)]
pub struct LatencyTargets<'a> {
    pub group_latency_bounds: &'a [GroupLatencyBound],
    pub query_dependencies: &'a [QueryDependency],
}

pub use report::{
    large_peak_memory_warning, AcceptedAccuracy, ErrorSelectingPlan, OptimalityGap, RejectionCause,
    Selection,
};

/// Stage 3, plan selection: select one plan among `physical`'s candidates
/// (module documentation) under `cost_inputs`, and build it: one
/// `PhysicalASAPDAG` node per selected execution, its inputs from the
/// selected edges, each node's `selected_physical_candidate` set and each
/// materialized view node's `view_coverage` from its memo group
/// (`asap_types::plan::view_coverage`).
/// `entries[q]` is query `q`'s workload entry; `latency_targets` the
/// workload's group latency bounds and which queries start after which
/// ([`LatencyTargets`]). Cost model 1
/// keeps each query's query-time latency within its `max_latency_ms`, each
/// group within Graham's bound of its schedule and each round within its
/// interval; a query's or group's bound that cannot be met is best effort
/// ([`milp::model::latency_bounds`]); cost model 3's
/// `lowest_mean_latency` bounds each query's latency and each group's
/// summed latency. `data` the data workload
/// with its bounds. `final_results_cache` is whether the deployment's data
/// plane caches final query results (`DeploymentCapabilities::final_results_cache`):
/// when it does, a range evaluation repeating on its step grid retains its
/// inputs for its refresh interval beyond their look-back, not for its
/// whole span ([`QueryWorkloadEntry::retained_range_span_ms`]).
///
/// Err: invalid or unsupported cost inputs, an infeasible catalog (reported
/// as excluded by the deployment when Stage 2 pruned some candidate as
/// such), or a solver failure.
pub fn select_plan(
    physical: &PhysicalASAPMemoCandidates,
    entries: &[QueryWorkloadEntry],
    latency_targets: LatencyTargets<'_>,
    data: &DataWorkload,
    cost_inputs: &CostInputs,
    final_results_cache: FinalResultsCache,
) -> Result<(PhysicalASAPDAG, Selection), ErrorSelectingPlan> {
    let LatencyTargets {
        group_latency_bounds,
        query_dependencies,
    } = latency_targets;
    cost_inputs
        .validate()
        .map_err(ErrorSelectingPlan::InvalidSettings)?;
    // Cost model 3's `lowest_mean_latency` selects over cost model 1's
    // structure (which executions can be costed, retention), costed at the
    // illustrative prices, with its own rows and objective.
    let cluster_limits = match &cost_inputs.cost_model {
        CostModel::UsageOverTime(_) => None,
        CostModel::ClusterCapacity(limits)
            if limits.objective == ClusterObjective::LowestMeanLatency =>
        {
            if cost_inputs.latency_calibration == LatencyCalibration::NotChecked {
                return Err(ErrorSelectingPlan::LatencyNotCalibrated);
            }
            Some(limits)
        }
        _ => {
            return Err(ErrorSelectingPlan::UnsupportedCostModel(
                "cost model 2 and cost model 3's lowest_latency and least_memory (the \
                 selection MILP implements cost model 1 and cost model 3's \
                 lowest_mean_latency)"
                    .into(),
            ))
        }
    };
    let structure_inputs;
    let cost_inputs_for_structure = match cluster_limits {
        Some(_) => {
            structure_inputs = CostInputs {
                cost_model: CostModel::UsageOverTime(ResourceUnitCost::illustrative()),
                ..cost_inputs.clone()
            };
            &structure_inputs
        }
        None => cost_inputs,
    };
    let queries = physical.logical_candidates.memo.queries();
    if entries.len() != queries.len() {
        return Err(ErrorSelectingPlan::EntryCount {
            candidate: "the physical memo".into(),
            roots: queries.len(),
            entries: entries.len(),
        });
    }
    let outputs: Vec<(QueryId, MemoGroupId)> = physical
        .logical_candidates
        .memo
        .output_groups()
        .into_iter()
        .map(|(query, group)| (QueryId(query), group))
        .collect();
    let mut selectable =
        SelectableExecutions::new(physical, entries, &outputs, final_results_cache);
    let request_overhead_cost_per_second = request_overhead_cost_per_second(entries, cost_inputs)
        .map_err(|error| ErrorSelectingPlan::Cost {
        candidate: "every plan (the request overhead)".into(),
        node: 0,
        error,
    })?;
    let mut costs = execution_costs(
        physical,
        &selectable,
        entries,
        data,
        cost_inputs_for_structure,
    );
    // Cost model 3's latency selection does not take wider tumbling-window
    // levels and covers yet: its model over them is not bounded (a 10,000
    // series dashboard did not solve in minutes). They are left out, so it
    // selects among the single-chain plans it did before them.
    if cluster_limits.is_some() {
        let memo = &physical.logical_candidates.memo;
        for (index, execution) in selectable.executions().iter().enumerate() {
            let logical = physical.physical_candidates[execution.candidate.0].logical_candidate_id;
            if memo.candidate(logical).origin == OriginOfCandidateForMemoGroup::MultiLevelWindows {
                costs.per_execution[index] = Err(
                    "wider tumbling-window levels are not selected under lowest_mean_latency yet"
                        .into(),
                );
            }
        }
    }
    // A query output is answered by an execution that could be costed and
    // that its query may read (X).
    selectable.retain_answering(|query, index, execution| {
        costs.per_execution[index].is_ok()
            && !physical.logical_candidates.query_must_not_read(
                query.0,
                physical.physical_candidates[execution.candidate.0].logical_candidate_id,
            )
    });
    if let Some((query, _)) = selectable
        .answering()
        .iter()
        .find(|(_, executions)| executions.is_empty())
    {
        return Err(
            excluded_by_deployment(&physical.pruned_candidates, Some(query.0), &costs)
                .unwrap_or_else(|| infeasible(&costs)),
        );
    }
    let selection_inputs = SelectionInputs {
        physical,
        entries,
        selectable: &selectable,
        costs: &costs,
        kept_query_time_results: cost_inputs.data_plane_execution.kept_query_time_results,
        answer_cache: cost_inputs.data_plane_execution.answer_cache,
    };
    let milp_error = |error| match error {
        SelectionMilpError::Infeasible => {
            excluded_by_deployment(&physical.pruned_candidates, None, &costs)
                .unwrap_or_else(|| infeasible(&costs))
        }
        SelectionMilpError::Solver(reason) => ErrorSelectingPlan::Solver(reason),
        SelectionMilpError::TargetBelowSolverPrecision {
            query,
            failure_probability_bound,
        } => ErrorSelectingPlan::AccuracyTargetBelowSolverPrecision {
            query: query.0,
            failure_probability_bound,
        },
    };
    // Each query's latency as cost model 1's latency rows count it, checked
    // below against `plan_cost`.
    #[cfg(debug_assertions)]
    let mut values_under_targets = None;
    let (
        solved,
        mean_latency_ms,
        latency_ms_per_query,
        pruned_by_latency_bound,
        root_lp,
        optimality_gap,
    ) = match cluster_limits {
        None if !any_latency_bound(entries, group_latency_bounds, cost_inputs) => (
            solve_selection_for(
                &selection_inputs,
                cost_inputs.latency_selection_checks.report_root_lp_bound,
                None,
            )
            .map_err(milp_error)?,
            None,
            None,
            0,
            None,
            None,
        ),
        // Cost model 1 with latency bounds.
        None => {
            let quantity = |quantity| {
                execution_quantities(physical, &selectable, entries, data, cost_inputs, quantity)
            };
            let (query_ms, query_cpu_ms, cpu) = (
                quantity(Quantity::QueryMsPerRun),
                quantity(Quantity::QueryCpuMsPerRun),
                quantity(Quantity::CpuCoreSecondsPerSecond),
            );
            let bounds = LatencyBoundInputs {
                query_ms: &query_ms,
                query_cpu_ms: &query_cpu_ms,
                cpu: &cpu,
                group_latency_bounds,
                query_dependencies,
                cost_inputs,
                data,
            };
            let selected = solve_within_latency_targets(
                &selection_inputs,
                &bounds,
                cost_inputs.latency_selection_checks.report_root_lp_bound,
            )
            .map_err(|error| match error {
                LatencySelectionError::Milp(error) => milp_error(error),
                LatencySelectionError::RoundsDoNotFit => no_plan_on_the_cores(
                    RejectionCause::LatencyOverRepeatInterval,
                    "no plan fits every round of its clock in its interval",
                    data,
                    cost_inputs,
                ),
                LatencySelectionError::NotSettled { stage, why } => {
                    ErrorSelectingPlan::LatencySearchNotSettled { stage, why }
                }
                LatencySelectionError::NoFreeCore => no_plan_on_the_cores(
                    RejectionCause::LatencyBoundExceeded,
                    "no plan leaves a core for a group with a latency bound",
                    data,
                    cost_inputs,
                ),
            })?;
            #[cfg(debug_assertions)]
            {
                values_under_targets = Some(selected.values);
            }
            (selected.solved, None, None, selected.pruned, None, None)
        }
        Some(limits) => {
            let quantity = |quantity| {
                execution_quantities(
                    physical,
                    &selectable,
                    entries,
                    data,
                    cost_inputs_for_structure,
                    quantity,
                )
            };
            let (query_ms, refresh_ms, cpu, memory, disk) = (
                quantity(Quantity::QueryMsPerRun),
                quantity(Quantity::RefreshWallMsPerWindow),
                quantity(Quantity::CpuCoreSecondsPerSecond),
                quantity(Quantity::PeakMemoryBytes),
                quantity(Quantity::DiskBytes),
            );
            // A feasible plan's executions for T8: cost model 1's
            // optimum (when it is solved), by position.
            let feasible_plan = solve_selection(&selection_inputs).ok().map(|solved| {
                let executions = selectable.executions();
                let position =
                    |execution: &Execution| executions.iter().position(|e| e == execution);
                FeasiblePlan {
                    executions: solved.executions.iter().filter_map(position).collect(),
                    edges: selectable
                        .edges()
                        .iter()
                        .enumerate()
                        .filter(|(_, edge)| {
                            solved.edges.iter().any(|selected| {
                                selected.edge == edge.edge
                                    && selected.consumer == executions[edge.consumer]
                                    && selected.producer == executions[edge.producer]
                            })
                        })
                        .map(|(position, _)| position)
                        .collect(),
                    answering: selectable
                        .answering()
                        .iter()
                        .zip(&solved.outputs)
                        .filter_map(|((query, _), output)| {
                            position(output).map(|index| (*query, index))
                        })
                        .collect(),
                }
            });
            let solved = solve_cluster_selection(&ClusterInputs {
                selection: selection_inputs,
                query_ms: &query_ms,
                refresh_ms: &refresh_ms,
                cpu: &cpu,
                memory: &memory,
                disk: &disk,
                limits,
                cost_inputs,
                data,
                group_latency_bounds,
                feasible_plan,
            })
            .map_err(|error| match error {
                ClusterSelectionError::Milp(error) => milp_error(error),
                ClusterSelectionError::OverLimits(shortfalls) => {
                    ErrorSelectingPlan::OverClusterLimits(shortfalls)
                }
            })?;
            let mut per_query = vec![0.0; entries.len()];
            for &(query, latency) in &solved.latency_ms_per_query {
                if let Some(slot) = per_query.get_mut(query) {
                    *slot = latency;
                }
            }
            (
                solved.solved,
                Some(solved.mean_latency_ms),
                Some(per_query),
                solved.pruned_by_latency_bound,
                solved.root_lp_mean_latency_ms,
                Some(OptimalityGap {
                    mean_latency_ms: solved.mean_latency_ms,
                    mean_latency_lower_bound_ms: solved.mean_latency_lower_bound_ms,
                    relative_gap: ((solved.mean_latency_ms - solved.mean_latency_lower_bound_ms)
                        / solved.mean_latency_ms.max(f64::MIN_POSITIVE))
                    .max(0.0),
                }),
            )
        }
    };
    let plan = plan_of(physical, &solved, &outputs).map_err(|error| {
        ErrorSelectingPlan::Solver(format!("the selected plan is invalid: {error}"))
    })?;
    // Selection = `plan_cost`: the MILP's optimum is what `plan_cost`
    // charges the plan it selected, to the solver's tolerances: under cost
    // model 1 its cost per second, under cost model 3 its mean query
    // latency weighted by each query's evaluations per second. A term
    // charged on one side only fails every test that selects a plan.
    // The selection does not model the window cache's byte bound
    // (`ViewWindowCache::max_bytes`, which `plan_cost` and the report
    // charge), so the check costs the plan without it.
    #[cfg(debug_assertions)]
    let unbounded_cache_inputs = {
        let mut inputs = cost_inputs.clone();
        if let Some(cache) = inputs.data_plane_execution.view_window_cache.as_mut() {
            cache.max_bytes = None;
        }
        inputs
    };
    #[cfg(debug_assertions)]
    if let Ok((cost, _)) = asap_cost::plan_cost(
        &plan,
        entries,
        data,
        &unbounded_cache_inputs,
        &physical
            .logical_candidates
            .memo
            .holes()
            .cloned()
            .collect::<Vec<_>>(),
    ) {
        if let Some(optimum) = solved.milp_optimum_per_second {
            let optimum = optimum + request_overhead_cost_per_second;
            let plan_cost = cost.cost_per_second.unwrap_or(f64::NAN);
            assert!(
                (optimum - plan_cost).abs() <= 1e-6 * plan_cost.abs().max(1e-9),
                "the MILP's optimum {optimum}/s is not plan_cost {plan_cost}/s of the selected plan"
            );
        }
        if let Some(values) = &values_under_targets {
            check_latency_values(
                values,
                &plan,
                &cost,
                (entries, group_latency_bounds, query_dependencies),
                data,
                cost_inputs,
            );
        }
        if let Some(milp_mean_ms) = mean_latency_ms {
            let latencies = &cost.usage.latency_per_query;
            let weights: f64 = latencies
                .iter()
                .map(|query| query.evaluations_per_second)
                .sum();
            let plan_cost_mean_ms = latencies
                .iter()
                .map(|query| query.latency_ms() * query.evaluations_per_second)
                .sum::<f64>()
                / weights.max(f64::MIN_POSITIVE);
            assert!(
                (milp_mean_ms - plan_cost_mean_ms).abs() <= 1e-6 * plan_cost_mean_ms.abs().max(1.0),
                "the MILP's mean latency {milp_mean_ms} ms is not plan_cost's \
                 {plan_cost_mean_ms} ms of the selected plan"
            );
        }
    }
    // A candidate none of whose executions could be costed.
    let mut costed = vec![None; physical.physical_candidates.len()];
    for (execution, cost) in selectable.executions().iter().zip(&costs.per_execution) {
        let known = costed[execution.candidate.0].get_or_insert(false);
        *known |= cost.is_ok();
    }
    let selection = Selection {
        accepted_accuracy_per_query: accepted_accuracy(physical, &plan),
        pruned_candidates: costed
            .iter()
            .zip(&physical.physical_candidates)
            .enumerate()
            .filter(|(_, (costed, _))| **costed == Some(false))
            .map(|(v, (_, &candidate))| PrunedCandidate {
                candidate,
                reason: match costs
                    .short_of_source_rows
                    .get(&asap_types::stages::PhysicalCandidateId(v))
                {
                    Some(short) => PruneReason::ReadsFewerSourceRowsThanItsRange {
                        rows: short.rows,
                        rows_in_range: short.rows_in_range,
                    },
                    None => PruneReason::UsageNotCostable,
                },
            })
            .collect(),
        selected_plan_cost_per_second: cluster_limits.is_none().then_some(
            solved.cost_per_second_without_request_overhead + request_overhead_cost_per_second,
        ),
        milp_variable_count: solved.variable_count,
        milp_constraint_count: solved.constraint_count,
        milp_construction_ms: solved.construction_ms,
        milp_solve_ms: solved.solve_ms,
        milp_solve_count: solved.solve_count,
        selected_plan_mean_latency_ms: mean_latency_ms,
        selected_plan_latency_ms_per_query: latency_ms_per_query,
        milp_root_lp_mean_latency_ms: root_lp,
        milp_upper_bound_cost_per_second: solved
            .upper_bound_per_second
            .map(|bound| bound + request_overhead_cost_per_second),
        milp_lp_bound_cost_per_second: solved
            .lp_bound_per_second
            .map(|bound| bound + request_overhead_cost_per_second),
        optimality_gap,
        executions_pruned_by_latency_bound: pruned_by_latency_bound,
    };
    Ok((plan, selection))
}

/// No plan is valid for `cause`, as `what` says, on the deployment's cores:
/// the error, with the cores that decoding arriving samples alone keeps busy.
fn no_plan_on_the_cores(
    cause: RejectionCause,
    what: &str,
    data: &DataWorkload,
    cost_inputs: &CostInputs,
) -> ErrorSelectingPlan {
    let cores = cost_inputs.data_plane_execution.cpu_cores.unwrap_or(0);
    let decode = asap_cost::ingest_decode_cpu_core_seconds_per_second(data, cost_inputs);
    let decoding = match decode > 0.0 {
        true => format!("; decoding arriving samples alone keeps {decode:.2} of them busy"),
        false => String::new(),
    };
    ErrorSelectingPlan::NoValidCandidate(vec![report::Rejection {
        id: "the plan".into(),
        cause,
        reason: format!("{what} on {cores} cores{decoding}"),
    }])
}

/// Debug check: the latencies and background cores the latency rows count
/// for the selected plan are those the report gives. With a window cache the
/// rows count the most a query may read from disk, the report the mean, so
/// they may only be above it.
#[cfg(debug_assertions)]
fn check_latency_values(
    values: &milp::model::latency_bounds::LatencyValues,
    plan: &PhysicalASAPDAG,
    cost: &asap_cost::PlanCost,
    (entries, groups, dependencies): (
        &[QueryWorkloadEntry],
        &[GroupLatencyBound],
        &[QueryDependency],
    ),
    data: &DataWorkload,
    cost_inputs: &CostInputs,
) {
    let cached = cost_inputs.data_plane_execution.view_window_cache.is_some();
    let check = |what: String, rows: f64, report: f64| {
        let slack = 1e-6 * report.abs().max(1.0);
        assert!(
            rows == report || rows >= report - slack && (cached || rows <= report + slack),
            "{what}: {rows} in the latency rows, {report} in the report"
        );
    };
    for (&query, &rows) in &values.query_ms {
        let report = cost.usage.latency_per_query[query].query_execution_ms;
        check(format!("query {query}, ms"), rows, report);
    }
    let at_ingestion = cost
        .per_node
        .values()
        .filter(|node| node.timing == asap_types::ir::properties::ExecutionTiming::IngestionTime);
    let background = at_ingestion
        .map(|node| node.cpu_core_seconds_per_second)
        .sum::<f64>()
        + asap_cost::ingest_decode_cpu_core_seconds_per_second(data, cost_inputs);
    check(
        "background cores".into(),
        values.background_cores,
        background,
    );
    // Every group's reported latency.
    let reported =
        asap_cost::group_latencies(plan, cost, entries, groups, dependencies, data, cost_inputs);
    for (group, predicted) in reported.into_iter().enumerate() {
        let rows = values.group_ms[group].min(f64::MAX);
        check(format!("group {group}, ms"), rows, predicted);
    }
}
