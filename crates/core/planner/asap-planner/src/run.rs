//! The facade's orchestration of the planning stages: Stage 0
//! (the memo of logical groups), Pass 1, Pass 2, Stage 2 and Stage 3, which
//! builds the selected plan. No stage calls another, and none has a
//! deadline: each runs to completion.

use std::rc::Rc;
use std::time::Instant;

use asap_memo::SearchSpacePruning;
use asap_memo::{
    CandidateError, InvariantViolation, LogicalASAPMemoCandidates, Memo, MemoGroupError,
    PhysicalASAPMemoCandidates,
};
use asap_stage1_pass1_per_computation_candidates::{pass1_memo, PerComputationCandidateError};
use asap_stage1_pass2_reuse_candidates::{generate_logical_asap_memo_candidates, Pass2RuleError};
use asap_stage2_physical_optimization::generate_physical_asap_memo_candidates;
use asap_stage3_plan_selection::{select_plan, ErrorSelectingPlan, LatencyTargets, Selection};
use asap_types::deployment_capabilities::DeploymentCapabilitiesError;
use asap_types::ir::operator::{AtModifier, TimeShift};
use asap_types::ir::schema::series_identity::{with_promql_series_identity, SeriesIdentityError};
use asap_types::ir::{NonASAPOp, OperatorNode, QueryRoot};
use asap_types::plan::physical_asap_dag::PhysicalASAPDAG;
use asap_types::workload::{
    parsed_workload::ParsedWorkload, DataWorkload, FreeVariable, GroupLatencyBound,
    QueryWorkloadEntry,
};

use crate::models::PlanningModels;
use crate::pass::{OptimizationInput, OptimizationPass, OptimizeError, PlanOutput};

/// How the facade searches.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PlanSearchSettings {
    /// Keep Stage 0's and Pass 1's output for inspection (`asap_planner`,
    /// the DAG viewer): [`PlanningRun::stage0_memo`] and
    /// [`PlanningRun::pass1_memo`]. Default off:
    /// production planning copies no memo.
    pub inspect: bool,
    /// The exact search-space pruning rules the stages apply; default
    /// every rule.
    pub search_space_pruning: SearchSpacePruning,
}

/// Why the facade selected no plan.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum SelectionError {
    /// Bad input: the deployment's capabilities contradict the data
    /// workload.
    #[error("deployment capabilities: {0}")]
    InvalidDeploymentCapabilities(DeploymentCapabilitiesError),
    /// Pass 1's memo candidates or Pass 2 failed.
    #[error("logical ASAP-aware optimization: {0}")]
    LogicalASAPCandidates(String),
    /// Stage 3 selected no plan.
    #[error("plan selection: {0}")]
    Selection(ErrorSelectingPlan),
    /// The output of Pass 2, Stage 2 or Stage 3 breaks one of the memo's
    /// invariants: a planner bug.
    #[error(transparent)]
    Invariant(#[from] InvariantViolation),
    /// The run stopped before plan selection ([`run_planning_until`]).
    #[error("plan selection did not run")]
    NotRun,
}

/// What the facade did: each stage's counts and time.
#[derive(Debug, Clone, Default, PartialEq, serde::Serialize)]
pub struct PlanningReport {
    /// Stage 0 and Pass 1, in milliseconds.
    pub pass1_ms: f64,
    /// Pass 2's output: memo groups and their candidates.
    pub memo_groups: usize,
    pub logical_candidates: usize,
    /// Stage 2's output: physical candidates and pruned candidates.
    pub physical_candidates: usize,
    pub stage2_pruned_candidates: usize,
    pub pass2_ms: f64,
    pub stage2_ms: f64,
    pub stage3_ms: f64,
}

/// The last stage a run runs ([`run_planning_until`]); the run's fields
/// for later stages are left empty.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum RunUntil {
    Stage0,
    Pass1,
    Pass2,
    Stage2,
    Stage3,
}

impl RunUntil {
    const ALL: [Self; 5] = [
        Self::Stage0,
        Self::Pass1,
        Self::Pass2,
        Self::Stage2,
        Self::Stage3,
    ];

    /// The stage's name: `asap_planner --run-until`'s value, also written
    /// as the JSON `run_until`.
    pub fn name(self) -> &'static str {
        match self {
            Self::Stage0 => "stage0",
            Self::Pass1 => "stage1_pass1",
            Self::Pass2 => "stage1_pass2",
            Self::Stage2 => "stage2",
            Self::Stage3 => "stage3",
        }
    }
}

impl std::str::FromStr for RunUntil {
    type Err = String;
    fn from_str(stage: &str) -> Result<Self, String> {
        Self::ALL
            .into_iter()
            .find(|until| until.name() == stage)
            .ok_or_else(|| format!("unknown stage {stage}"))
    }
}

/// Every stage's output for one workload ([`run_planning`]).
#[derive(Debug)]
pub struct PlanningRun {
    /// Stage 0's output: the memo groups (the roots hash-consed), without
    /// candidates. `None` without [`PlanSearchSettings::inspect`].
    pub stage0_memo: Option<Memo>,
    /// Stage 1, Pass 1's output: the memo groups with their per-computation
    /// candidates and the pruned candidates.
    /// `None` when Pass 1 did not run, when the deployment's capabilities
    /// contradict the data workload, or without
    /// [`PlanSearchSettings::inspect`].
    pub pass1_memo: Option<Memo>,
    /// Pass 2's output, when it ran.
    pub logical_asap_candidates: Option<LogicalASAPMemoCandidates>,
    /// Stage 2's output, when it ran: the catalog `selection`'s candidate
    /// ids index.
    pub physical_asap_candidates: Option<PhysicalASAPMemoCandidates>,
    /// Stage 3's plan and its report of the selection
    /// ([`SelectionError::NotRun`] when the run stopped before Stage 3).
    pub selection: Result<(PhysicalASAPDAG, Selection), SelectionError>,
    pub report: PlanningReport,
}

/// Run the planning stages over the frontends' `roots` (query `i` is
/// `roots[i]`, with workload entry `entries[i]`), Stage 3 under
/// `group_latency_bounds` (`QueryWorkload::group_latency_bounds`). Only a
/// Stage 0 or Pass 1 failure is an error; a failed selection is reported
/// in the run. Each stage's output is checked against the memo's invariants,
/// and a broken one is such a failure ([`InvariantViolation`]).
pub fn run_planning(
    roots: Vec<QueryRoot>,
    entries: &[QueryWorkloadEntry],
    group_latency_bounds: &[GroupLatencyBound],
    data: &DataWorkload,
    models: PlanningModels<'_>,
    settings: PlanSearchSettings,
) -> Result<PlanningRun, PerComputationCandidateError> {
    let latency_targets = LatencyTargets {
        group_latency_bounds,
        query_dependencies: &[],
    };
    run_stages(
        &roots,
        entries,
        &[],
        latency_targets,
        data,
        models,
        settings,
        RunUntil::Stage3,
    )
}

/// [`run_planning`] without group latency bounds, stopped after the stage
/// `until`: the stages after it do not run. The queries read no free variables and
/// have no dependencies; [`run_planning_over`] plans a workload that has them.
pub fn run_planning_until(
    roots: &[QueryRoot],
    entries: &[QueryWorkloadEntry],
    data: &DataWorkload,
    models: PlanningModels<'_>,
    settings: PlanSearchSettings,
    until: RunUntil,
) -> Result<PlanningRun, PerComputationCandidateError> {
    run_stages(
        roots,
        entries,
        &[],
        LatencyTargets::default(),
        data,
        models,
        settings,
        until,
    )
}

/// The planning stages over `workload` up to and including `until`, as the
/// workload pass runs them ([`Stage1ToStage3Pass`]): its roots, those of a
/// time-series language with each series' identity as a column; its free variable
/// table; Stage 3 under its group latency bounds and the dependencies its
/// free variables give (`ParsedWorkload::query_dependencies`).
pub fn run_planning_over(
    workload: &ParsedWorkload,
    models: PlanningModels<'_>,
    settings: PlanSearchSettings,
    until: RunUntil,
) -> Result<PlanningRun, OptimizeError> {
    // Time-series rows are keyed by each series' full label set: the
    // `PROMQL_SERIES_IDENTITY` column, added to every root before Stage
    // 0. `rate(requests_total[5m])` keeps one rate per series, each
    // series `{"__name__":"requests_total","instance":"a","job":"j1"}`
    // one identity. Table rows have no such identity.
    let series_identity = workload.query_workload().language.reads_time_series();
    let roots = workload.map_roots(|node| match series_identity {
        true => promql_root(node, with_promql_series_identity(node)),
        false => Ok(Rc::clone(node)),
    })?;
    let entries: Vec<_> = workload.query_workload().entries().collect();
    let data = workload.data_workload().cloned().unwrap_or_default();
    let query_dependencies = workload.query_dependencies();
    let latency_targets = LatencyTargets {
        group_latency_bounds: &workload.query_workload().group_latency_bounds,
        query_dependencies: &query_dependencies,
    };
    Ok(run_stages(
        &roots,
        &entries,
        &workload.query_workload().free_variables,
        latency_targets,
        &data,
        models,
        settings,
        until,
    )?)
}

/// Whether `root` holds a `TimeShift` anchored at `@ start()`. The stages
/// read an anchored shift's offset as its time back from the request's end
/// (`Operator::request_anchor`), so front ends lower `@ start()` as `@ end()
/// offset <span>` with the query's range-evaluation span, and a leftover
/// `@ start()` is refused.
fn anchors_at_request_start(root: &QueryRoot) -> bool {
    root.operator_refs()
        .into_iter()
        .flat_map(OperatorNode::reachable)
        .any(|node| {
            matches!(
                node.non_asap(),
                Some(NonASAPOp::TimeShift {
                    shift: TimeShift {
                        at: Some(AtModifier::Start),
                        ..
                    },
                    ..
                })
            )
        })
}

/// [`run_planning_until`] over queries that read the free variables `free_variables`
/// declares (`QueryWorkload::free_variables`), Stage 3 under `latency_targets`.
/// [`run_planning_over`] reads both from the workload.
#[allow(clippy::too_many_arguments)]
fn run_stages(
    roots: &[QueryRoot],
    entries: &[QueryWorkloadEntry],
    free_variables: &[FreeVariable],
    latency_targets: LatencyTargets<'_>,
    data: &DataWorkload,
    models: PlanningModels<'_>,
    settings: PlanSearchSettings,
    until: RunUntil,
) -> Result<PlanningRun, PerComputationCandidateError> {
    let started = Instant::now();
    for root in roots {
        root.validate_structure()?;
        if anchors_at_request_start(root) {
            return Err(PerComputationCandidateError::Unsupported(
                "a TimeShift at @ start(): front ends lower `@ start()` as `@ end() offset <span>`",
            ));
        }
    }
    // Stage 0: the memo of logical groups, each query with its accuracy
    // target, or none when accuracy is not enforced.
    let accuracy_targets: Vec<_> = entries
        .iter()
        .map(|entry| {
            (!models.ignore_accuracy_guarantees).then(|| entry.requirements.accuracy.clone())
        })
        .collect();
    let initial = Memo::from_queries(roots, &accuracy_targets, data, free_variables)?;
    initial.check_consistency(RunUntil::Stage0.name())?;
    let mut run = PlanningRun {
        stage0_memo: settings.inspect.then(|| initial.clone()),
        pass1_memo: None,
        logical_asap_candidates: None,
        physical_asap_candidates: None,
        selection: Err(SelectionError::NotRun),
        report: PlanningReport::default(),
    };
    if until == RunUntil::Stage0 {
        return Ok(run);
    }
    // The deployment's capabilities as exclusions, expanded once for Pass 1
    // and Stage 2.
    let exclusions = models.deployment_capabilities.exclusions();
    // Pass 1: the initial candidates, without the summaries the deployment
    // excludes outright (Stage 2 prunes the rest it cannot run). A query
    // Pass 1 cannot plan is an input error.
    let stage0_size = initial.size();
    let pass1 = pass1_memo(initial, &exclusions)?;
    run.report.pass1_ms = elapsed_ms(started);
    pass1.check_stage_only_added(&stage0_size, RunUntil::Pass1.name())?;
    pass1.check_consistency(RunUntil::Pass1.name())?;
    let report = &mut run.report;
    let kept_pass1_memo = &mut run.pass1_memo;
    let logical_asap_candidates = &mut run.logical_asap_candidates;
    let physical_asap_candidates = &mut run.physical_asap_candidates;
    run.selection = (|| {
        // A query Pass 1 cannot plan is reported before contradictory
        // deployment capabilities.
        models
            .deployment_capabilities
            .validate(data)
            .map_err(SelectionError::InvalidDeploymentCapabilities)?;
        if settings.inspect {
            *kept_pass1_memo = Some(pass1.clone());
        }
        if until == RunUntil::Pass1 {
            return Err(SelectionError::NotRun);
        }
        // Pass 2: the reuse rules, readout requirements and logical edges.
        let started = Instant::now();
        let pass1_size = pass1.size();
        let logical = generate_logical_asap_memo_candidates(
            pass1,
            entries,
            models.evidence,
            &exclusions,
            settings.search_space_pruning,
            models.free_variable_serving,
        );
        report.pass2_ms = elapsed_ms(started);
        let logical = logical_asap_candidates.insert(logical.map_err(pass2_error)?);
        let pass2 = RunUntil::Pass2.name();
        logical.memo.check_stage_only_added(&pass1_size, pass2)?;
        logical.memo.check_consistency(pass2)?;
        report.memo_groups = logical.memo.groups().len();
        report.logical_candidates = logical
            .memo
            .groups()
            .iter()
            .map(|group| group.candidates.len())
            .sum();
        if until == RunUntil::Pass2 {
            return Err(SelectionError::NotRun);
        }
        // Stage 2.
        let started = Instant::now();
        let physical = generate_physical_asap_memo_candidates(
            logical,
            data,
            &exclusions,
            settings.search_space_pruning,
        );
        report.stage2_ms = elapsed_ms(started);
        let physical = physical_asap_candidates.insert(physical);
        // Stages 2 and 3 only read the memo, so only their own output is
        // checked.
        let memo = &physical.logical_candidates.memo;
        let pruned = physical.pruned_candidates.iter().map(|p| &p.candidate);
        memo.check_candidates_exist(
            (physical.physical_candidates.iter().chain(pruned)).map(|c| c.logical_candidate_id),
            RunUntil::Stage2.name(),
        )?;
        report.physical_candidates = physical.physical_candidates.len();
        report.stage2_pruned_candidates = physical.pruned_candidates.len();
        if until == RunUntil::Stage2 {
            return Err(SelectionError::NotRun);
        }
        // Stage 3: the selection and the plan it builds.
        let started = Instant::now();
        let selection = select_plan(
            physical,
            entries,
            latency_targets,
            data,
            models.cost_inputs,
            models.deployment_capabilities.final_results_cache(),
        );
        report.stage3_ms = elapsed_ms(started);
        let (plan, selection) = selection.map_err(SelectionError::Selection)?;
        memo.check_plan_output_schemas(&plan, RunUntil::Stage3.name())?;
        Ok((plan, selection))
    })();
    Ok(run)
}

/// Pass 2's failure: the memo invariant a rule broke when it added a group
/// or candidate, or the text of any other error.
fn pass2_error(error: Pass2RuleError) -> SelectionError {
    match error {
        Pass2RuleError::Group(MemoGroupError::Invariant(violation))
        | Pass2RuleError::Candidate(CandidateError::Invariant(violation)) => {
            SelectionError::Invariant(violation)
        }
        error => SelectionError::LogicalASAPCandidates(error.to_string()),
    }
}

fn elapsed_ms(started: Instant) -> f64 {
    started.elapsed().as_secs_f64() * 1000.0
}

/// The planner pipeline behind the optimization-pass interface: the
/// workload's roots in entry order, those of a time-series language
/// ([`asap_types::workload::QueryLanguage::reads_time_series`]: PromQL and
/// MetricsQL) with each series' full identity as a column (the row
/// representation per-series state needs at runtime; a root with no such
/// representation is planned over its labels alone), through
/// [`run_planning`] with every entry's accuracy target. The output is the
/// plan Stage 3 built; its `Selection` report is [`run_planning`]'s.
#[derive(Debug, Default, Clone, Copy)]
pub struct Stage1ToStage3Pass;

impl OptimizationPass for Stage1ToStage3Pass {
    fn name(&self) -> &'static str {
        "stage1-to-stage3"
    }

    fn optimize(&self, input: OptimizationInput<'_>) -> Result<PlanOutput, OptimizeError> {
        let settings = PlanSearchSettings::default();
        let run = run_planning_over(input.workload, input.models, settings, RunUntil::Stage3)?;
        let (plan, selection) = run.selection?;
        let mut output = PlanOutput::new(plan);
        output.optimality_gap = selection.optimality_gap;
        Ok(output)
    }
}

/// The PromQL or MetricsQL root `node` planned: `realized`, its series identity
/// realization (`with_promql_series_identity`), or `node` itself, over its
/// label columns, when the realization does not apply to one of its
/// operators (`info(m)`'s `PromqlInfoEnrich`). A realization defect is a
/// planning error, since falling back would hide it: one that drops a
/// column an operator reads (`DroppedColumn`) or rebuilds an operator whose
/// schema no longer derives (`InvalidRealizedOperator`).
fn promql_root(
    node: &Rc<OperatorNode>,
    realized: Result<Rc<OperatorNode>, SeriesIdentityError>,
) -> Result<Rc<OperatorNode>, OptimizeError> {
    match realized {
        Ok(realized) => Ok(realized),
        Err(SeriesIdentityError::NotApplicable(_)) => Ok(Rc::clone(node)),
        Err(error) => Err(OptimizeError::SeriesIdentity(error)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use asap_types::ir::scalar::ScalarExpr;
    use asap_types::ir::{NonASAPOp, Operator};

    fn vector_one() -> Rc<OperatorNode> {
        OperatorNode::new_shared(Operator::NonASAP(NonASAPOp::PromqlVectorFromScalar(
            ScalarExpr::Literal(asap_types::ir::scalar::ScalarValue::Float64(1.0)),
        )))
        .unwrap()
    }

    /// A realization that does not apply plans the root as it is.
    #[test]
    fn a_promql_root_realization_does_not_apply_to_is_planned_as_is() {
        let node = vector_one();
        let realized = Err(SeriesIdentityError::NotApplicable(
            "PromqlSeriesSample has no dynamic series-identity realization".into(),
        ));
        assert!(Rc::ptr_eq(&promql_root(&node, realized).unwrap(), &node));
    }

    /// A realization that drops a column an operator reads fails planning
    /// rather than plan the unrealized root.
    #[test]
    fn a_realization_that_drops_a_read_column_fails_planning() {
        let error = SeriesIdentityError::DroppedColumn {
            operator: "Sort",
            column: 1,
        };
        assert!(matches!(
            promql_root(&vector_one(), Err(error.clone())),
            Err(OptimizeError::SeriesIdentity(dropped)) if dropped == error
        ));
    }

    /// A realization that rebuilds an operator whose schema no longer
    /// derives fails planning rather than plan the unrealized root.
    #[test]
    fn a_realization_that_builds_an_invalid_operator_fails_planning() {
        let error = SeriesIdentityError::InvalidRealizedOperator(
            asap_types::ir::schema::error::SchemaDerivationError::EmptyConcat,
        );
        assert!(matches!(
            promql_root(&vector_one(), Err(error.clone())),
            Err(OptimizeError::SeriesIdentity(invalid)) if invalid == error
        ));
    }

    /// A root holding a `TimeShift` at `@ start()` is refused before Stage
    /// 0: the stages read an anchored shift's offset back from the request's
    /// end, so front ends lower `@ start()` as `@ end() offset <span>`
    /// (ProjectASAP/ASAPPlanner#1294).
    #[test]
    fn a_time_shift_at_start_is_refused() {
        let at_start = OperatorNode::new_shared(Operator::NonASAP(NonASAPOp::TimeShift {
            shift: TimeShift {
                offset_ms: 0,
                at: Some(AtModifier::Start),
            },
            child: vector_one(),
        }))
        .unwrap();
        let refused = run_planning_until(
            &[QueryRoot::Operator(at_start)],
            &[],
            &DataWorkload::default(),
            PlanningModels::builtin(),
            PlanSearchSettings::default(),
            RunUntil::Stage0,
        );
        assert!(matches!(
            refused,
            Err(PerComputationCandidateError::Unsupported(message)) if message.contains("@ end() offset <span>")
        ));
    }
}
