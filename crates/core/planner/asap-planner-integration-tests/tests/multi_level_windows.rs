//! A long range read on a short grid plans wider tumbling-window levels
//! (design doc `multi-level-window-chains.md`): the measured workload,
//! `quantile_over_time(0.99, data[1h])` as a 241-step range request every
//! 15 s over 10,000 series at 10 Hz.
use asap_cost::{plan_cost, CostInputs};
use asap_planner::{
    plan_installable, FrontendInput, InstallablePlan, PlanningModels, PlanningWorkload, UserInput,
};
use asap_types::ir::{ASAPOp, NonASAPOp, Operator};

use crate::lowest_mean_latency_common::planned_with;
use crate::planning_common::without_wider_levels;

/// Main's plan for this workload: one 15 s chain, 240 windows merged per
/// step, at this cost per second (cost model 1, default inputs).
const SINGLE_LEVEL_COST_PER_SECOND: f64 = 9.896383e4;

fn workload() -> PlanningWorkload {
    serde_json::from_str(
        r#"{"data_workload": {"arrival": {"ingesting": {"rows_per_second": 100000.0}},
              "sources": {"data": {"column_signs": {"value": "non_negative"},
                "metric_type": "gauge", "sample_interval": 100, "series_count": 10000}}},
            "query_workload": {"language": "promql", "query_batch": null, "repeating_queries": [
              {"demand": {"fixed_interval_at": {"evaluation_phase": 0, "interval": 15000}},
               "predictability": {"predictable": {"known_at": null}},
               "query": "quantile_over_time(0.99, data[1h])",
               "range_evaluation": {"span_ms": 3600000, "step_ms": 15000},
               "requirements": {"accuracy": {"failure_probability": 0.3, "max_error": 0.05},
                 "max_latency_ms": null}}]}}"#,
    )
    .unwrap()
}

async fn planned() -> InstallablePlan {
    let workload = workload();
    let models = PlanningModels::builtin();
    plan_installable(UserInput::new(&workload, FrontendInput::Promql, models))
        .await
        .unwrap()
        .0
}

/// The plan's cost, node by node, under the default cost inputs.
fn cost_of(plan: &InstallablePlan) -> asap_cost::PlanCost {
    let workload = workload();
    let entries: Vec<_> = workload.query_workload.entries().collect();
    plan_cost(
        &plan.dag,
        &entries,
        &workload.data_workload.clone().unwrap(),
        &CostInputs::default(),
        &[],
    )
    .unwrap()
    .0
}

fn nodes_where(plan: &InstallablePlan, f: impl Fn(&Operator<usize>) -> bool) -> Vec<usize> {
    plan.dag
        .nodes
        .iter()
        .filter(|node| f(&node.payload))
        .map(|node| node.id)
        .collect()
}

/// T6. The cover's merge is charged per state it reads at each of the
/// request's 241 steps every 15 s: 12.02 windows per series on average
/// (15 min, 5 min, 1 min and 15 s levels: 3.02 + 2 + 4 + 3), 120,167
/// states, at 16.0667 per second; each wider level is charged the narrower
/// states it merges per second at ingestion time.
#[tokio::test]
async fn cover_merge_is_charged_its_mean_windows() {
    let plan = planned().await;
    let cost = cost_of(&plan);
    let merge_over_cover = nodes_where(&plan, |operator| {
        matches!(operator, Operator::ASAP(ASAPOp::SummaryMerge { .. }))
    });
    let [merge] = merge_over_cover.as_slice() else {
        panic!("one merge: {merge_over_cover:?}");
    };
    let detail = &cost.per_node[merge].detail;
    assert!(
        detail.starts_with("merge 120167 states into 10000") && detail.contains("x 16.0667/s"),
        "{detail}"
    );
    for level in nodes_where(&plan, |operator| {
        matches!(operator, Operator::ASAP(ASAPOp::SummaryMergeWindows { .. }))
    }) {
        let detail = &cost.per_node[&level].detail;
        assert!(
            detail.contains("states merged") && detail.contains("x 1.0000/s"),
            "{detail}"
        );
    }
}

/// T7. Stage 3 selects wider levels, each built from the next narrower
/// one, and a cover: cheaper than the single 15 s chain, its merge
/// reading at most 31 windows per series per step.
#[tokio::test]
async fn stage3_picks_levels_for_a_long_range() {
    let plan = planned().await;
    let covers = nodes_where(&plan, |operator| {
        matches!(
            operator,
            Operator::NonASAP(NonASAPOp::TimeRangeCover { .. })
        )
    });
    assert_eq!(covers.len(), 1);
    assert!(!nodes_where(&plan, |operator| {
        matches!(operator, Operator::ASAP(ASAPOp::SummaryMergeWindows { .. }))
    })
    .is_empty());
    let cost = cost_of(&plan);
    let total = cost.cost_per_second.unwrap();
    assert!(total < SINGLE_LEVEL_COST_PER_SECOND, "{total}");
    let merge = nodes_where(&plan, |operator| {
        matches!(operator, Operator::ASAP(ASAPOp::SummaryMerge { .. }))
    })[0];
    let states: u64 = cost.per_node[&merge]
        .detail
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    assert!(states <= 31 * 10_000, "{states}");
}

/// T8. Each level is a view kept for its readers' longest read: the 15 s
/// chain still 2 h (1 h range + 1 h span) and as many bytes as in the
/// single-chain plan, and each wider level its own retention.
#[tokio::test]
async fn levels_cost_memory() {
    let plan = planned().await;
    for node in &plan.dag.nodes {
        if let Some(width) = node.payload.chain_tumbling_window_width_ms() {
            assert_eq!(node.retention_ms, Some(7_200_000), "{width} ms");
        }
    }
    let cost = cost_of(&plan);
    let narrowest = nodes_where(&plan, |operator| {
        matches!(
            operator,
            Operator::ASAP(ASAPOp::SummaryTumblingWindowChain { .. })
        )
    })[0];
    // The 15 s chain keeps what the single-chain plan's does: the levels
    // add their own windows, not the chain's.
    let kept = |detail: &str| {
        detail
            .split("keeps ")
            .nth(1)
            .and_then(|rest| rest.split(' ').next())
            .map(str::to_owned)
    };
    let single = {
        let workload = workload();
        let capabilities = asap_planner::DeploymentCapabilities {
            excluded_candidates: without_wider_levels(),
            ..Default::default()
        };
        let models = PlanningModels::builtin().with_deployment_capabilities(&capabilities);
        plan_installable(UserInput::new(&workload, FrontendInput::Promql, models))
            .await
            .unwrap()
            .0
    };
    let single_cost = cost_of(&single);
    let single_chain = nodes_where(&single, |operator| {
        matches!(
            operator,
            Operator::ASAP(ASAPOp::SummaryTumblingWindowChain { .. })
        )
    })[0];
    let with_levels = kept(&cost.per_node[&narrowest].detail);
    assert!(with_levels.is_some());
    assert_eq!(
        with_levels,
        kept(&single_cost.per_node[&single_chain].detail)
    );
}

/// T11. The plan file with both new operators reads back as written, and
/// the Planner's executor compiles it.
#[tokio::test]
async fn installable_plan_round_trips_levels() {
    let plan = planned().await;
    let text = serde_json::to_string(&plan).unwrap();
    let read = InstallablePlan::from_json(&text).unwrap();
    // The file carries no planning-only field (each node's selected
    // candidate), so the plan read back writes the same file.
    assert_eq!(serde_json::to_string(&read).unwrap(), text);
    assert!(text.contains("SummaryMergeWindows") && text.contains("TimeRangeCover"));
    asap_planner::check_plan_compiles(&read).unwrap();
}

/// A deployment that runs neither operator excludes both; its plans then
/// read no wider level and no cover, even where a coarser chain built from
/// the rows exists. `quantile_over_time(0.99, data[1h])` every 15 s and
/// every 60 s has a 60 s chain from the rows besides the 15 s one.
#[tokio::test]
async fn excluding_both_operators_plans_single_chains() {
    let mut workload = workload();
    let queries = workload.query_workload.repeating_queries.as_mut().unwrap();
    let mut every_60_s = queries[0].clone();
    every_60_s.demand = serde_json::from_str(
        r#"{"fixed_interval_at": {"evaluation_phase": 0, "interval": 60000}}"#,
    )
    .unwrap();
    queries.push(every_60_s);
    let capabilities = asap_planner::DeploymentCapabilities {
        excluded_candidates: without_wider_levels(),
        ..Default::default()
    };
    let models = PlanningModels::builtin().with_deployment_capabilities(&capabilities);
    let (plan, _) = plan_installable(UserInput::new(&workload, FrontendInput::Promql, models))
        .await
        .unwrap();
    assert!(
        nodes_where(&plan, |operator| matches!(
            operator,
            Operator::ASAP(ASAPOp::SummaryMergeWindows { .. })
                | Operator::NonASAP(NonASAPOp::TimeRangeCover { .. })
        ))
        .is_empty(),
        "{:?}",
        plan.dag.nodes
    );
}

/// A cover reads its wider levels only as windows stored at ingestion time,
/// anchored at the epoch: a chain built at query time (kept across
/// evaluations where the deployment keeps query-time results) ends its
/// windows at the evaluation time instead. Over data at rest, read every
/// 15 s and every 60 s (a 60 s chain exists), no cover reads a query-time
/// wider level.
#[tokio::test]
async fn a_cover_reads_wider_levels_only_from_ingestion_time() {
    let mut workload = workload();
    workload.data_workload.as_mut().unwrap().arrival =
        serde_json::from_str(r#""at_rest""#).unwrap();
    let queries = workload.query_workload.repeating_queries.as_mut().unwrap();
    let mut every_60_s = queries[0].clone();
    every_60_s.demand = serde_json::from_str(
        r#"{"fixed_interval_at": {"evaluation_phase": 0, "interval": 60000}}"#,
    )
    .unwrap();
    queries.push(every_60_s);
    let capabilities = asap_planner::DeploymentCapabilities {
        query_time_results_retained: true,
        ..Default::default()
    };
    let models = PlanningModels::builtin().with_deployment_capabilities(&capabilities);
    let (plan, _) = plan_installable(UserInput::new(&workload, FrontendInput::Promql, models))
        .await
        .unwrap();
    // Nothing is stored at ingestion time over data at rest, so no cover
    // can read a wider level: the plan has none, though a 60 s chain built
    // at query time and kept across evaluations is offered.
    assert!(
        nodes_where(&plan, |operator| matches!(
            operator,
            Operator::NonASAP(NonASAPOp::TimeRangeCover { .. })
        ))
        .is_empty(),
        "{:?}",
        plan.dag.nodes
    );
    for node in &plan.dag.nodes {
        let Operator::NonASAP(NonASAPOp::TimeRangeCover { levels, .. }) = &node.payload else {
            continue;
        };
        for wider in &levels[..levels.len() - 1] {
            let level = plan.dag.nodes.iter().find(|n| n.id == *wider).unwrap();
            assert_eq!(
                level.output_state.timing,
                asap_planner::ExecutionTiming::IngestionTime,
                "{level:?}"
            );
        }
    }
}

/// A cover is charged its windows on the grid of the reader it runs for,
/// and Stage 3's objective is the plan's cost. `quantile_over_time(0.99,
/// data[1h])` as a range request every 15 s (step 15 s) and every 60 s
/// (step 60 s): the 15 s reader's cover takes 3.02 + 2 + 4 + 3 = 12.02
/// windows per step, the 60 s reader's 3.07 + 2 + 4 + 0 = 9.07.
#[tokio::test]
async fn a_cover_is_charged_on_its_readers_grid() {
    let mut workload = workload();
    let queries = workload.query_workload.repeating_queries.as_mut().unwrap();
    let mut every_60_s: serde_json::Value = serde_json::to_value(&queries[0]).unwrap();
    every_60_s["demand"] =
        serde_json::json!({"fixed_interval_at": {"evaluation_phase": 0, "interval": 60000}});
    every_60_s["range_evaluation"] = serde_json::json!({"span_ms": 3600000, "step_ms": 60000});
    queries.push(serde_json::from_value(every_60_s).unwrap());
    let entries: Vec<_> = workload.query_workload.entries().collect();
    let data = workload.data_workload.clone().unwrap();
    let run = asap_planner_cli::planning_stages::run_planning_stages_over(
        asap_planner_cli::planning_stages::lower_promql_roots(&workload).unwrap(),
        &entries,
        &data,
        PlanningModels::builtin(),
    )
    .unwrap()
    .run;
    let (dag, selection) = run.selection.as_ref().expect("a plan is selected");
    let plan = InstallablePlan {
        wire_version: asap_planner::INSTALLABLE_PLAN_WIRE_VERSION,
        dag: dag.clone(),
        query_texts: vec![],
        evaluation_intervals_ms: vec![],
        free_variables: vec![],
        metric_signs: vec![],
    };
    let cost = plan_cost(&plan.dag, &entries, &data, &CostInputs::default(), &[])
        .unwrap()
        .0;
    let mut charged: Vec<&str> = nodes_where(&plan, |operator| {
        matches!(
            operator,
            Operator::NonASAP(NonASAPOp::TimeRangeCover { .. })
        )
    })
    .into_iter()
    .map(|id| cost.per_node[&id].detail.as_str())
    .collect();
    charged.sort();
    assert_eq!(charged.len(), 2, "{charged:?}");
    assert!(
        charged
            .iter()
            .any(|detail| detail.contains("3.02 + 2.00 + 4.00 + 3.00")),
        "{charged:?}"
    );
    assert!(
        charged
            .iter()
            .any(|detail| detail.contains("3.07 + 2.00 + 4.00 + 0.00")),
        "{charged:?}"
    );
    // Stage 3's objective charges each context's cover as the plan's cost
    // does.
    let plan_cost_per_second = cost.cost_per_second.unwrap();
    let objective = selection
        .selected_plan_cost_per_second
        .expect("cost model 1 prices the plan");
    assert!(
        (plan_cost_per_second - objective).abs() <= 1e-6 * objective,
        "{plan_cost_per_second} vs {objective}"
    );
}

/// `max by (job) (max_over_time(queue_depth[1h])) > max by (job)
/// (max_over_time(queue_depth[1h] offset 1h))` every 15 s over 1,000
/// series sampled every 15 s, raw data not retained. The left side reads a
/// cover over wider
/// levels; the `offset 1h` side read a plain `TimeRange(1h)` over the 15 s
/// chain through its `TimeShift`, 240 windows per series per evaluation.
/// A 1 h offset is a multiple of every level width, so the offset side
/// reads a cover too, an hour back (`TimeRangeCover::offset_ms`), and no
/// `TimeRange` reads a chain through a `TimeShift`. Every level that cover
/// reads retains its range and offset, 2 h; Stage 3's objective is the
/// plan's cost (the debug check in `select_plan`).
#[tokio::test]
async fn an_offset_range_reads_wider_levels_under_its_offset() {
    let workload: PlanningWorkload = serde_json::from_value(serde_json::json!({
        "query_workload": {"language": "promql", "query_batch": null, "repeating_queries": [{
            "query": "max by (job) (max_over_time(queue_depth[1h])) \
                      > max by (job) (max_over_time(queue_depth[1h] offset 1h))",
            "demand": {"fixed_interval_at": {"interval": 15000, "evaluation_phase": 0}},
            "requirements": {"accuracy": {"max_error": 0.01, "failure_probability": 0.01},
                             "max_latency_ms": null},
            "predictability": {"predictable": {"known_at": null}},
        }]},
        "data_workload": {
            "arrival": {"ingesting": {"rows_per_second": 66.67}},
            "sources": {"queue_depth": {"series_count": 1000, "metric_type": "gauge",
                                        "sample_interval": 15000,
                                        "column_signs": {"value": "non_negative"}}},
        },
    }))
    .unwrap();
    // Raw data not retained, as the measured data plane: windows of states.
    let capabilities = asap_planner::DeploymentCapabilities {
        raw_data_retained: false,
        ..Default::default()
    };
    let models = PlanningModels::builtin().with_deployment_capabilities(&capabilities);
    let (plan, _) = plan_installable(UserInput::new(&workload, FrontendInput::Promql, models))
        .await
        .unwrap();
    let node = |id: usize| plan.dag.nodes.iter().find(|node| node.id == id).unwrap();
    let is_shift = |id: usize| {
        matches!(
            node(id).payload,
            Operator::NonASAP(NonASAPOp::TimeShift { .. })
        )
    };
    let offset_covers: Vec<(usize, &Vec<usize>)> = plan
        .dag
        .nodes
        .iter()
        .filter_map(|candidate| match &candidate.payload {
            Operator::NonASAP(NonASAPOp::TimeRangeCover {
                offset_ms: 3_600_000,
                levels,
                ..
            }) => Some((candidate.id, levels)),
            _ => None,
        })
        .collect();
    let summary: Vec<String> = plan
        .dag
        .nodes
        .iter()
        .map(|node| {
            let inputs: Vec<usize> = plan
                .dag
                .edges
                .iter()
                .filter(|edge| edge.consumer == node.id)
                .map(|edge| edge.producer)
                .collect();
            format!(
                "{} {} {:?} {:?}",
                node.id,
                node.payload.kind_name(),
                inputs,
                node.retention_ms
            )
        })
        .collect();
    assert_eq!(
        offset_covers.len(),
        1,
        "one cover an hour back: {summary:#?}"
    );
    let range_over_shift = nodes_where(
        &plan,
        |operator| matches!(operator, Operator::NonASAP(NonASAPOp::TimeRange { child, .. }) if is_shift(*child)),
    );
    assert!(range_over_shift.is_empty(), "{range_over_shift:?}");
    // Each level the offset cover reads retains its range and the offset.
    for &level in offset_covers[0].1 {
        let level = node(level);
        assert!(
            level.retention_ms >= Some(2 * 3_600_000),
            "level {} retains {:?}",
            level.id,
            level.retention_ms
        );
    }
}

/// Under cost model 3 (`lowest_mean_latency`) a long range reads wider
/// levels too. `avg_over_time(m[7d])` every 60 s over 1,000 series: with
/// the 1 min chain alone each step merges 10,080 windows per series of its
/// sum-and-count state; with levels (5 min, 1 h, 1 d) the
/// cover takes 6 + 23 + 11 + 4 = 44, and the predicted latency falls with
/// it, under the repository's cost model 3 inputs.
#[tokio::test]
async fn lowest_mean_latency_reads_wider_levels_for_a_seven_day_range() {
    let workload: PlanningWorkload = serde_json::from_str(
        r#"{"data_workload": {"arrival": {"ingesting": {"rows_per_second": 1000.0}},
              "sources": {"m": {"metric_type": "gauge", "sample_interval": 15000, "series_count": 1000}}},
            "query_workload": {"language": "promql", "repeating_queries": [
              {"demand": {"fixed_interval_at": {"evaluation_phase": 0, "interval": 60000}},
               "predictability": {"predictable": {"known_at": null}},
               "query": "avg_over_time(m[7d])", "requirements": {}}]}}"#,
    )
    .unwrap();
    let cost_inputs: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../../tools/planner/dag-viewer/cost-inputs/cluster-lowest-mean-latency.json"
    ))
    .unwrap();
    let with_levels = asap_planner::DeploymentCapabilities::default();
    let single_chains = asap_planner::DeploymentCapabilities {
        excluded_candidates: without_wider_levels(),
        ..Default::default()
    };
    let selected = planned_with(&workload, &cost_inputs, &with_levels)
        .await
        .unwrap();
    let single_chain = planned_with(&workload, &cost_inputs, &single_chains)
        .await
        .unwrap();
    let (latency_ms, single_chain_latency_ms) = (
        selected.query_ms(0, "latency_ms"),
        single_chain.query_ms(0, "latency_ms"),
    );
    let plan = &selected.plan;
    // One cover of the sum-and-count state, over an hourly level.
    let covers = nodes_where(plan, |operator| {
        matches!(
            operator,
            Operator::NonASAP(NonASAPOp::TimeRangeCover { .. })
        )
    });
    assert_eq!(covers.len(), 1);
    assert_eq!(
        nodes_where(plan, |operator| matches!(
            operator,
            Operator::ASAP(ASAPOp::SummaryMergeWindows {
                tumbling_window_width_ms: 3_600_000,
                ..
            })
        ))
        .len(),
        1
    );
    // Each merge over a cover reads 44 windows per series, not 10,080.
    let cost = plan_cost(
        &plan.dag,
        &workload.query_workload.entries().collect::<Vec<_>>(),
        workload.data_workload.as_ref().unwrap(),
        &serde_json::from_value(cost_inputs).unwrap(),
        &[],
    )
    .unwrap()
    .0;
    for merge in nodes_where(plan, |operator| {
        matches!(operator, Operator::ASAP(ASAPOp::SummaryMerge { .. }))
    }) {
        let detail = &cost.per_node[&merge].detail;
        assert!(
            detail.starts_with("merge 44001 states into 1000"),
            "{detail}"
        );
    }
    assert!(
        latency_ms * 10.0 < single_chain_latency_ms,
        "{latency_ms} ms with levels, {single_chain_latency_ms} ms without"
    );
}

/// `increase(m[90d])` over one counter series sampled every 70 s, read
/// every 10 minutes within relative error 0.05, on a deployment that keeps
/// no raw data.
fn ninety_day_increase_workload() -> PlanningWorkload {
    serde_json::from_str(
        r#"{"data_workload": {"arrival": {"ingesting": {"rows_per_second": 0.0142857}},
              "sources": {"m": {"metric_type": "counter", "sample_interval": 70000, "series_count": 1}}},
            "query_workload": {"language": "promql", "repeating_queries": [
              {"demand": {"fixed_interval_at": {"evaluation_phase": 0, "interval": 600000}},
               "predictability": {"predictable": {"known_at": null}},
               "query": "increase(m[90d])",
               "requirements": {"accuracy": {"max_error": 0.05, "failure_probability": 0.01}}}]}}"#,
    )
    .unwrap()
}

/// [`ninety_day_increase_workload`] planned under `cost_inputs`, with
/// wider levels or without.
async fn ninety_day_increase_planned(
    cost_inputs: &serde_json::Value,
    levels: bool,
) -> crate::lowest_mean_latency_common::Planned {
    let capabilities = asap_planner::DeploymentCapabilities {
        raw_data_retained: false,
        excluded_candidates: match levels {
            true => Vec::new(),
            false => without_wider_levels(),
        },
        ..Default::default()
    };
    planned_with(&ninety_day_increase_workload(), cost_inputs, &capabilities)
        .await
        .unwrap()
}

/// The chain widths of `plan`, narrowest first.
fn chain_widths(plan: &InstallablePlan) -> Vec<u64> {
    plan.dag
        .nodes
        .iter()
        .filter_map(|node| node.payload.chain_tumbling_window_width_ms())
        .collect()
}

/// [`ninety_day_increase_workload`] under cost model 1. Each window a time
/// range reads from a chain's store is charged its own read, not only its
/// states: with one series per window, the 12,960 windows of the 10 min
/// chain cost about 2.4 µs each per evaluation (31 ms), which outweighs
/// keeping 1 h, 6 h and 1 d levels for 90 days, so the plan reads a cover
/// over them.
#[tokio::test]
async fn a_ninety_day_range_read_every_ten_minutes_reads_wider_levels() {
    let workload = ninety_day_increase_workload();
    let cost_of = |plan: &InstallablePlan| {
        plan_cost(
            &plan.dag,
            &workload.query_workload.entries().collect::<Vec<_>>(),
            workload.data_workload.as_ref().unwrap(),
            &CostInputs::default(),
            &[],
        )
        .unwrap()
        .0
    };
    let selected = ninety_day_increase_planned(&serde_json::json!({}), true)
        .await
        .plan;
    let single_chain = ninety_day_increase_planned(&serde_json::json!({}), false)
        .await
        .plan;
    // The single chain's time range reads 12,960 windows per evaluation,
    // each charged its read and its one state's: 31 ms of CPU.
    let single_chain_cost = cost_of(&single_chain);
    let time_range = nodes_where(&single_chain, |operator| {
        matches!(operator, Operator::NonASAP(NonASAPOp::TimeRange { .. }))
    })[0];
    let time_range = &single_chain_cost.per_node[&time_range];
    assert!(
        time_range.detail.contains("12960 tumbling windows"),
        "{}",
        time_range.detail
    );
    let cpu_ms_per_evaluation = time_range.cpu_core_seconds_per_second * 600.0 * 1e3;
    assert!(
        (30.0..33.0).contains(&cpu_ms_per_evaluation),
        "{cpu_ms_per_evaluation} ms"
    );
    // The plan reads a cover over the 1 h, 6 h and 1 d levels, cheaper.
    assert_eq!(
        chain_widths(&selected),
        [600_000, 3_600_000, 21_600_000, 86_400_000]
    );
    let selected_cost = cost_of(&selected);
    // The merge's states, as the other tests here read them.
    let merge = nodes_where(&selected, |operator| {
        matches!(operator, Operator::ASAP(ASAPOp::SummaryMerge { .. }))
    })[0];
    let states: u64 = selected_cost.per_node[&merge]
        .detail
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    assert!(states < 200, "{states}");
    assert!(
        selected_cost.cost_per_second.unwrap() < single_chain_cost.cost_per_second.unwrap(),
        "{:?} vs {:?}",
        selected_cost.cost_per_second,
        single_chain_cost.cost_per_second
    );
}

/// [`ninety_day_increase_workload`] under cost model 1 with a measured
/// time range entry, priced per state at 0 ns as the shipped
/// measured-cost files price it: the windows read from the chain's store
/// keep the formula's charge beside the entry, and the plan still reads a
/// cover over the levels.
#[tokio::test]
async fn a_measured_time_range_entry_keeps_the_window_read_charge() {
    let cost_inputs = serde_json::json!({"measured_operation_costs": {"operators": [
        {"operator": "TimeRange", "phase": "query_time", "ns_per_unit": 0.0}]}});
    let single_chain = ninety_day_increase_planned(&cost_inputs, false).await.plan;
    let workload = ninety_day_increase_workload();
    let cost = plan_cost(
        &single_chain.dag,
        &workload.query_workload.entries().collect::<Vec<_>>(),
        workload.data_workload.as_ref().unwrap(),
        &serde_json::from_value(cost_inputs.clone()).unwrap(),
        &[],
    )
    .unwrap()
    .0;
    let time_range = nodes_where(&single_chain, |operator| {
        matches!(operator, Operator::NonASAP(NonASAPOp::TimeRange { .. }))
    })[0];
    let detail = &cost.per_node[&time_range].detail;
    assert!(
        detail.contains("12960.00 windows read (formula)"),
        "{detail}"
    );
    let selected = ninety_day_increase_planned(&cost_inputs, true).await.plan;
    assert_eq!(
        chain_widths(&selected),
        [600_000, 3_600_000, 21_600_000, 86_400_000]
    );
}
