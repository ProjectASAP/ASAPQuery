//! Plan selection never commits a heap that needs the PromQL series identity
//! the query's rows do not carry: the planner pipeline plans the logical DAG
//! the frontend lowered, and a deployment prices heaps.
use crate::common;
use common::selected_dag;
use planner_types::ir::OperatorNode;

use asap_executor::physical_planner::promql_rows::SERIES_IDENTITY_COLUMN;
use planner_types::accuracy::AccuracyTarget;
use planner_types::workload::{
    BatchEntry, DataWorkload, DurationMs, PlanningWorkload, Predictability, Query, QueryLanguage,
    QueryRequirements, QueryWorkload,
};
use std::rc::Rc;

fn lower(query: &str, accuracy: &AccuracyTarget) -> Rc<OperatorNode> {
    let workload = PlanningWorkload {
        query_workload: QueryWorkload {
            language: QueryLanguage::PromQL,
            query_batch: Some(vec![BatchEntry {
                query: Query(query.into()),
                requirements: QueryRequirements {
                    accuracy: accuracy.clone(),
                    ..Default::default()
                },
                predictability: Predictability::Unknown,
                invocations: 1,
                execute_at: None,
                range_evaluation: None,
            }]),
            repeating_queries: None,
            group_latency_bounds: Vec::new(),
            optional_query_count: 0,
            holes: Vec::new(),
        },
        data_workload: Some(DataWorkload::sampled_every(
            asap_frontend_promql::promql_metric_names(query).unwrap_or_default(),
            DurationMs(1_000),
        )),
    };
    asap_frontend_promql::lower_promql_query_workload(&workload)
        .unwrap()
        .remove(0)
        .as_operator()
        .cloned()
        .expect("operator root")
}

fn carries_identity(root: &Rc<OperatorNode>) -> bool {
    planner_types::test_support::forwarders::physical_asap_dag_at_query_time(root)
        .unwrap()
        .nodes
        .iter()
        .any(|node| {
            node.output_schema
                .fields
                .iter()
                .any(|field| field.name == SERIES_IDENTITY_COLUMN)
        })
}

const CURRENT_SERIES_TOPK: &str = "topk by(job)(1, m)";

#[test]
fn selection_never_commits_a_series_identity_heap() {
    let accuracy = AccuracyTarget::max_error(0.1);
    let root = lower(CURRENT_SERIES_TOPK, &accuracy);
    assert!(!carries_identity(&selected_dag(root, accuracy)));
}
