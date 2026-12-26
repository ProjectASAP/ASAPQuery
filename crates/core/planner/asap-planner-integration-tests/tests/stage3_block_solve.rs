//! Stage 3 solves the selection MILP block by block (its independent
//! blocks share no variable and no row). On workloads planned through the
//! production stages, the split must find the whole MILP's optimum: the
//! same objective as solving it as one HiGHS problem. The plans are
//! equal on these workloads because none has two plans of equal cost; with
//! ties, HiGHS may pick a different one of the tied plans in a block than
//! in the whole model.
//!
//! The workloads mix queries that share computation (their candidates are
//! linked by rows, so they stay in one block) with queries over other
//! sources (no row links them, so they are blocks of their own).
use crate::planning_common::{fuzz_workload, with_queries};
use asap_cost::CostInputs;
use asap_devtools::planner_fuzz::{FuzzSettings, FuzzWorkload, Planner};
use asap_planner::{PlanSearchSettings, PlanningModels};
use asap_planner_cli::planning_stages::run_search_over;
use asap_stage3_plan_selection::{
    last_selection_milp_blocks_over_one_column, with_selection_milp_solved_whole, Selection,
};
use asap_types::accuracy::AccuracyTarget;
use asap_types::plan::physical_asap_dag::PhysicalASAPDAG;

/// The plan and selection report the production stages give for `w`.
fn plan(w: &FuzzWorkload) -> (PhysicalASAPDAG, Selection) {
    let roots = Planner::new(FuzzSettings::default()).lower(w).unwrap();
    let planning = w.planning_workload();
    let entries: Vec<_> = planning.query_workload.entries().collect();
    let deployment = w.deployment();
    let cost_inputs = CostInputs::default();
    let models = PlanningModels::builtin()
        .with_cost_inputs(&cost_inputs)
        .with_deployment_capabilities(&deployment);
    let stages = run_search_over(
        roots,
        &entries,
        &w.data,
        models,
        PlanSearchSettings::default(),
    )
    .unwrap();
    stages.run.selection.unwrap()
}

/// Solved block by block (into `blocks_over_one_column` blocks of more
/// than one column) and solved whole, `w` has the same optimum and the
/// same plan.
fn assert_block_solve_matches_whole_solve(
    name: &str,
    w: &FuzzWorkload,
    blocks_over_one_column: usize,
) {
    let (split_plan, split) = plan(w);
    assert_eq!(
        last_selection_milp_blocks_over_one_column(),
        blocks_over_one_column,
        "{name}: blocks of more than one column"
    );
    let (whole_plan, whole) = with_selection_milp_solved_whole(|| plan(w));
    assert_eq!(
        split.milp_variable_count, whole.milp_variable_count,
        "{name}: the same MILP"
    );
    let (split_cost, whole_cost) = (
        split.selected_plan_cost_per_second.unwrap(),
        whole.selected_plan_cost_per_second.unwrap(),
    );
    assert!(
        (split_cost - whole_cost).abs() <= 1e-9 * split_cost.abs().max(whole_cost.abs()),
        "{name}: by blocks {split_cost}/s, whole {whole_cost}/s"
    );
    assert_eq!(split_plan, whole_plan, "{name}: the same plan");
}

/// `w` with query `index`'s accuracy target `target`.
fn with_target(mut w: FuzzWorkload, index: usize, target: AccuracyTarget) -> FuzzWorkload {
    w.queries[index].entry.requirements.accuracy = target;
    w
}

/// Workloads whose sharing queries make blocks of more than one column beside
/// blocks of their own: each with how many blocks have more than one column.
#[test]
fn block_solve_matches_whole_solve() {
    let over_two_metrics = |name: &str, queries: &[&str]| {
        let queries: Vec<String> = queries.iter().map(|q| q.to_string()).collect();
        with_queries(fuzz_workload(name, false), &queries)
    };
    // Two sums over `m_gauge` that may share one state, a rate and an increase
    // over `m_counter` that may share another.
    let sharing = over_two_metrics(
        "avg_sum_by_instance_region_and_instance",
        &[
            "sum by (instance, region) (avg_over_time(m_gauge[1m]))",
            "sum by (instance) (avg_over_time(m_gauge[1m]))",
            "rate(m_counter[1h])",
            "increase(m_counter[1h])",
        ],
    );
    // Nested sums over `m_gauge` reading one chain (no raw data kept).
    let mut shared_chain = over_two_metrics(
        "nested_exact_sum",
        &[
            "sum (sum_over_time(m_gauge[2m]))",
            "sum (sum_over_time(m_gauge[1m]))",
            "sum (rate(m_counter[5m]))",
        ],
    );
    shared_chain.raw_data_retained = false;
    // Approximate quantiles (accuracy rows) beside exact rates.
    let quantiles = over_two_metrics(
        "avg_sum_by_instance_region_and_instance",
        &[
            "quantile_over_time(0.99, m_gauge[5m])",
            "quantile_over_time(0.9, m_gauge[5m])",
            "rate(m_counter[1h])",
            "sum by (instance) (rate(m_counter[5m]))",
        ],
    );
    let target = AccuracyTarget::max_error(0.01).failure_probability(0.01);
    let quantiles = with_target(with_target(quantiles, 0, target.clone()), 1, target);
    // Per-series states over `queue_depth` beside a rate over `requests_total`.
    let per_series = over_two_metrics(
        "per_series_states_over_different_labels",
        &[
            "sum by (region) (max by (region, service) (max_over_time(queue_depth[1h])))",
            "max by (region) (max_over_time(queue_depth[1h]))",
            "sum (rate(requests_total[5m]))",
        ],
    );
    for (name, w, blocks) in [
        ("sharing_queries_over_two_metrics", sharing, 2),
        ("shared_chain_beside_another_metric", shared_chain, 2),
        ("approximate_quantiles_beside_exact_rates", quantiles, 2),
        // SQL percentiles over one table that may share one state.
        (
            "sql_percentiles_sharing_one_table",
            fuzz_workload("percentile_filtered_and_by_city", false),
            1,
        ),
        ("per_series_states_beside_a_rate", per_series, 2),
    ] {
        assert_block_solve_matches_whole_solve(name, &w, blocks);
    }
}
