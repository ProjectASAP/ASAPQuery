//! The parallelism phase (`plan_parallelism`): how the engines parallelize
//! a selected plan for the deployment's threads. The plans are planned
//! through the facade with the data plane's capabilities.

use std::collections::BTreeSet;

use asap_planner::{
    plan_parallelism, BuildTiming, DataParallelism, InstallablePlan, ParallelismError,
    ParallelismInputs, PhysicalASAPNodeId,
};
use asap_types::ir::operator::parallel_execution::computes_each_series_alone;
use asap_types::ir::operator::{
    mergeability, FinalStep, MergeClass, Mergeability, NotMergeableReason, PartitionKey,
};
use asap_types::ir::schema::needs_consecutive_samples;
use asap_types::ir::{ASAPOp, NonASAPOp, Operator};
use asap_types::plan::physical_asap_dag::shareable_at_query_time;

use super::{data_plane_capabilities, plan_workload};

/// The plan of PromQL `queries`, each evaluated every 10 s, over
/// `metrics` (`*_total` counters, the others gauges) of 16 series
/// sampled every second, for a deployment that keeps no raw data.
fn plan(queries: &[&str], metrics: &[&str]) -> InstallablePlan {
    let sources: serde_json::Map<String, serde_json::Value> = metrics
        .iter()
        .map(|metric| {
            let kind = if metric.ends_with("_total") {
                "counter"
            } else {
                "gauge"
            };
            let source = serde_json::json!({"series_count": 16, "sample_interval": 1000,
                "metric_type": kind, "column_signs": {"value": "non_negative"}});
            (metric.to_string(), source)
        })
        .collect();
    let queries: Vec<serde_json::Value> = queries
        .iter()
        .map(|query| {
            serde_json::json!({
                "query": query,
                "demand": {"fixed_interval_at": {"interval": 10000, "evaluation_phase": 0}},
                "requirements": {"accuracy": {"max_error": 0.05, "failure_probability": 0.01,
                    "accuracy_scope": "whole_result"}},
                "predictability": {"predictable": {"known_at": null}},
            })
        })
        .collect();
    let workload = serde_json::from_value(serde_json::json!({
        "query_workload": {"language": "promql", "repeating_queries": queries},
        "data_workload": {"arrival": {"ingesting": {"rows_per_second": 16.0 * metrics.len() as f64}},
          "sources": sources},
    }))
    .unwrap();
    let mut capabilities = data_plane_capabilities();
    capabilities.raw_data_retained = false;
    plan_workload(&workload, &capabilities)
}

/// 4 shards and 4 close-time workers, building as samples arrive
/// allowed.
fn four_threads() -> ParallelismInputs {
    ParallelismInputs {
        ingest_shards: 4,
        close_time_workers: 4,
        build_as_samples_arrive: true,
        source_views: BTreeSet::new(),
        query_workers: 4,
        share_one_evaluation_results: true,
    }
}

/// ProjectASAP/ASAPPlanner#509 Example 1 with raw data kept: `sum by (job) (rate(m[1m]))` and
/// `topk by (job) (10, sum_over_time(m[1m]))`, both reading one
/// query-time `OneEvaluation` `TimeRange` over the scan of `m`.
fn example1() -> InstallablePlan {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../../../docs/examples/planner-layering-example1.json"
    );
    let workload = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    plan_workload(&workload, &data_plane_capabilities())
}

/// Two queries reading one query-time `OneEvaluation` node: it is a
/// shared task of its own, first; each root's task leaves it out of its
/// nodes and waits for it. The workers and range steps in flight are
/// the query workers.
#[test]
fn a_node_two_queries_read_is_a_shared_task_they_wait_for() {
    let plan = example1();
    let query = plan_parallelism(&plan, &four_threads()).unwrap().query;
    assert_eq!((query.workers, query.range_steps_in_flight), (4, 4));
    let [shared, first, second] = query.tasks.as_slice() else {
        panic!("{query:?}");
    };
    assert!(
        shared.shared && !first.shared && !second.shared,
        "{query:?}"
    );
    assert_eq!([first.output, second.output], plan.dag.roots.as_slice());
    let node = plan
        .dag
        .nodes
        .iter()
        .find(|node| node.id == shared.output)
        .unwrap();
    assert!(shareable_at_query_time(node));
    assert!(shared.nodes.contains(&shared.output));
    for root in [first, second] {
        assert_eq!(root.waits_for, [0]);
        assert!(!root.nodes.contains(&shared.output), "{root:?}");
        assert!(root.nodes.contains(&root.output), "{root:?}");
    }
    // No node but a `Scan` is computed by two tasks.
    for id in &shared.nodes {
        let scan = matches!(
            plan.dag.nodes.iter().find(|n| n.id == *id).unwrap().payload,
            Operator::NonASAP(NonASAPOp::Scan { .. })
        );
        assert!(scan || !first.nodes.contains(id), "node {id}");
    }
}

/// The threads one aggregate may use: the query workers for every query;
/// the close-time workers for an ingest task that runs as one copy when its
/// window closes (here a wider level reading a narrower one's view), and
/// one thread for a task whose copies or shards already run at once.
#[test]
fn an_aggregate_may_use_its_pools_threads_unless_the_task_is_split() {
    let plan = plan(&["quantile_over_time(0.99, lat[1h])"], &["lat"]);
    let inputs = ParallelismInputs {
        close_time_workers: 3,
        query_workers: 8,
        ..four_threads()
    };
    let parallelism = plan_parallelism(&plan, &inputs).unwrap();
    assert_eq!(parallelism.query.aggregate_threads, 8);
    let threads: Vec<_> = parallelism
        .ingest
        .tasks
        .iter()
        .map(|task| (task.waits_for.is_empty(), task.aggregate_threads))
        .collect();
    assert!(
        threads.contains(&(true, 1)) && threads.contains(&(false, 3)),
        "{threads:?}"
    );
    assert!(
        !threads.contains(&(true, 3)) && !threads.contains(&(false, 1)),
        "{threads:?}"
    );
}

/// Sharing off: no shared task, each root's run computes the node both
/// read, and no task waits.
#[test]
fn with_sharing_off_every_run_computes_the_nodes_it_reads() {
    let plan = example1();
    let inputs = ParallelismInputs {
        share_one_evaluation_results: false,
        ..four_threads()
    };
    let query = plan_parallelism(&plan, &inputs).unwrap().query;
    assert_eq!(query.tasks.len(), plan.dag.roots.len());
    let shared = plan_parallelism(&plan, &four_threads())
        .unwrap()
        .query
        .tasks[0]
        .output;
    for task in &query.tasks {
        assert!(!task.shared && task.waits_for.is_empty(), "{task:?}");
        assert!(task.nodes.contains(&shared), "{task:?}");
    }
}

/// A node two queries' runs would compute that the plan computes per
/// run (`Lifetime::None`) contradicts the plan: refused with sharing
/// on, computed twice with it off.
#[test]
fn a_node_two_runs_compute_that_the_plan_does_not_share_is_refused() {
    let mut plan = example1();
    let shared = plan_parallelism(&plan, &four_threads())
        .unwrap()
        .query
        .tasks[0]
        .output;
    let node = plan.dag.nodes.iter_mut().find(|n| n.id == shared).unwrap();
    node.lifetime = asap_types::plan::Lifetime::None;
    let error = plan_parallelism(&plan, &four_threads()).unwrap_err();
    assert!(
        error
            .0
            .starts_with(&format!("node {shared} (QueryTime, None)"))
            && error
                .0
                .contains("shares only query-time OneEvaluation nodes"),
        "{error}"
    );
    let off = ParallelismInputs {
        share_one_evaluation_results: false,
        ..four_threads()
    };
    assert!(plan_parallelism(&plan, &off).is_ok());
}

/// A query over views only: its one task computes the nodes above the
/// views and reads the views, which are in no task's nodes.
#[test]
fn a_query_task_stops_at_the_views() {
    let plan = plan(&["quantile_over_time(0.99, lat[1m])"], &["lat"]);
    let views: BTreeSet<PhysicalASAPNodeId> = plan
        .materialized_views()
        .unwrap()
        .iter()
        .map(|view| view.node_id)
        .collect();
    let query = plan_parallelism(&plan, &four_threads()).unwrap().query;
    let [task] = query.tasks.as_slice() else {
        panic!("{query:?}");
    };
    assert!(!task.shared && task.waits_for.is_empty());
    assert!(
        task.nodes.iter().all(|node| !views.contains(node)),
        "{task:?}"
    );
    assert!(!task.nodes.is_empty());
}

/// A per-series quantile sketch: every node computes each series alone,
/// so its one task is split by series, one copy per shard, and built as
/// samples arrive; with building as samples arrive off, one copy per
/// close-time worker, built when the window closes.
#[test]
fn a_per_series_task_is_split_by_series_and_built_as_samples_arrive() {
    let plan = plan(&["quantile_over_time(0.99, lat[1m])"], &["lat"]);
    let parallelism = plan_parallelism(&plan, &four_threads()).unwrap().ingest;
    assert_eq!((parallelism.shards, parallelism.close_time_workers), (4, 4));
    let [task] = parallelism.tasks.as_slice() else {
        panic!("{parallelism:?}");
    };
    assert_eq!(
        task.data_parallelism,
        DataParallelism::BySeries { copies: 4 }
    );
    assert_eq!(task.built, BuildTiming::AsSamplesArrive);
    assert!(task.waits_for.is_empty() && !task.one_window_at_a_time);
    assert!(task.nodes.len() > task.views.len(), "{task:?}");

    let off = ParallelismInputs {
        ingest_shards: 2,
        close_time_workers: 3,
        build_as_samples_arrive: false,
        ..four_threads()
    };
    let task = &plan_parallelism(&plan, &off).unwrap().ingest.tasks[0];
    assert_eq!(
        task.data_parallelism,
        DataParallelism::BySeries { copies: 3 }
    );
    assert_eq!(task.built, BuildTiming::WhenWindowCloses);
}

/// A long quantile over a chain of windows: each wider level reads the
/// narrower level's views, so it waits for that task, runs as one copy,
/// and (a `SummaryMergeWindows`, not classified) one window at a time.
#[test]
fn a_task_reading_another_waits_for_it_and_is_not_split() {
    let plan = plan(&["quantile_over_time(0.99, lat[1h])"], &["lat"]);
    let tasks = plan_parallelism(&plan, &four_threads())
        .unwrap()
        .ingest
        .tasks;
    assert!(tasks.len() > 1, "{tasks:?}");
    assert_eq!(tasks[0].built, BuildTiming::AsSamplesArrive);
    for (index, task) in tasks.iter().enumerate().skip(1) {
        assert_eq!(task.waits_for, [index - 1], "{task:?}");
        assert_eq!(task.data_parallelism, DataParallelism::None);
        assert_eq!(task.built, BuildTiming::WhenWindowCloses);
        assert!(task.one_window_at_a_time);
        assert_eq!(
            task.reason,
            "not a candidate to build as samples arrive: reads other views"
        );
        // Its nodes stop at the views it reads.
        assert!(task
            .nodes
            .iter()
            .all(|node| !tasks[index - 1].views.contains(node)));
    }
}

/// A counter's rate and a plain sum planned in one refresh group: the
/// order-sensitive rate is cut into a task of its own, built when the
/// window closes, so the sum can be built as samples arrive.
#[test]
fn an_order_sensitive_view_is_cut_into_a_task_of_its_own() {
    let plan = plan(
        &["sum_over_time(data[30s])", "rate(data_total[30s])"],
        &["data", "data_total"],
    );
    assert_eq!(plan.ingestion_refresh_groups().unwrap().len(), 1);
    let tasks = plan_parallelism(&plan, &four_threads())
        .unwrap()
        .ingest
        .tasks;
    let built: Vec<BuildTiming> = tasks.iter().map(|task| task.built).collect();
    assert_eq!(
        built,
        [BuildTiming::AsSamplesArrive, BuildTiming::WhenWindowCloses]
    );
    assert_eq!(
        tasks[1].reason,
        "not a candidate to build as samples arrive: order-sensitive, computed again on late data"
    );
    assert_eq!(
        tasks[1].data_parallelism,
        DataParallelism::BySeries { copies: 4 }
    );
}

/// A counter's rate alone (#978): its counter-state views merge by time,
/// yet their task is still built when the window closes, because the
/// late-sample guard reads the state's kind (`needs_consecutive_samples`),
/// not mergeability by time (see `PartitionKey::ByTime`). Had it kept
/// reading mergeability, this task would be built as samples arrive, and
/// the ingest engine would refuse the plan at install.
#[test]
fn a_counter_state_merges_by_time_but_is_still_computed_again_on_late_data() {
    let plan = plan(&["rate(data_total[30s])"], &["data_total"]);
    let views = plan.materialized_views().unwrap();
    assert!(!views.is_empty());
    for view in &views {
        let node = plan
            .dag
            .nodes
            .iter()
            .find(|node| node.id == view.node_id)
            .unwrap();
        assert!(
            needs_consecutive_samples(&node.output_schema),
            "{:?}",
            node.payload
        );
        assert_eq!(
            mergeability(&node.payload, &node.output_schema, PartitionKey::ByTime),
            Mergeability::Merge {
                class: MergeClass::Algebraic,
                final_step: FinalStep::SummaryMerge,
            },
            "{:?}",
            node.payload
        );
    }
    let [task] = plan_parallelism(&plan, &four_threads())
        .unwrap()
        .ingest
        .tasks
        .try_into()
        .unwrap();
    assert_eq!(task.built, BuildTiming::WhenWindowCloses);
    assert_eq!(
        task.reason,
        "not a candidate to build as samples arrive: order-sensitive, computed again on late data"
    );
    assert_eq!(
        task.data_parallelism,
        DataParallelism::BySeries { copies: 4 }
    );
}

/// A collector view is a task of its own, built by the collector, as
/// one copy; a collector view the plan does not refresh at ingestion
/// is refused.
#[test]
fn a_collector_view_is_a_task_built_by_the_collector() {
    let plan = plan(&["quantile_over_time(0.99, lat[1m])"], &["lat"]);
    let view = plan.materialized_views().unwrap()[0].node_id;
    let inputs = ParallelismInputs {
        source_views: BTreeSet::from([view]),
        ..four_threads()
    };
    let tasks = plan_parallelism(&plan, &inputs).unwrap().ingest.tasks;
    assert_eq!(tasks[0].views, [view]);
    assert_eq!(tasks[0].built, BuildTiming::BySource);
    assert_eq!(tasks[0].data_parallelism, DataParallelism::None);

    let inputs = ParallelismInputs {
        source_views: BTreeSet::from([10_000]),
        ..four_threads()
    };
    assert_eq!(
        plan_parallelism(&plan, &inputs),
        Err(ParallelismError(
            "source view 10000 is not a materialized view refreshed at ingestion".into()
        ))
    );
}

/// Mergeability by series gives the same answer as the rule it
/// replaces for a summary build: per entity it concatenates, and its
/// state is not order-sensitive by time.
#[test]
fn a_per_entity_build_concatenates_by_series() {
    let plan = plan(&["quantile_over_time(0.99, lat[1m])"], &["lat"]);
    let node = plan
        .dag
        .nodes
        .iter()
        .find(|node| {
            matches!(
                node.payload,
                Operator::ASAP(
                    ASAPOp::SummaryAgg { .. } | ASAPOp::SummaryTumblingWindowChain { .. }
                )
            )
        })
        .unwrap();
    assert!(computes_each_series_alone(
        &node.payload,
        &node.output_schema
    ));
    assert!(!matches!(
        mergeability(&node.payload, &node.output_schema, PartitionKey::ByTime),
        Mergeability::NotMergeable {
            reason: NotMergeableReason::OrderSensitive
        }
    ));
}
