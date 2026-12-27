//! A plan that streams one copy of a query-time result per reader (two
//! exclusive alternatives over one hour of raw rows, each with its own
//! `TimeRange` instead of one held for both) runs: each copy reads the raw
//! data on its own, and each query's answer equals its answer planned
//! alone.

use std::{collections::BTreeMap, sync::Arc};

use asap_executor::sources::InMemoryDataStore;
use asap_executor::{
    physical_planner::{compile, promql_rows},
    runtime::{Limits, RunContext, Scope},
    values::Batch,
};
use asap_planner::{e2e_plan, FrontendInput, PlanningModels, UserInput};
use futures::{executor::block_on, StreamExt};
use planner_types::ir::operator::Source;
use planner_types::ir::NonASAPOp;
use planner_types::plan::physical_asap_dag::{PhysicalASAPDAG, PhysicalASAPOperatorPayload};
use planner_types::stages::Lifetime;
use planner_types::workload::PlanningWorkload;

/// `queries` (each its text, requested fraction and exclusive choice)
/// every 60 s over the gauge `m`.
fn workload(queries: &[(&str, f64, Option<&str>)]) -> PlanningWorkload {
    let entries: Vec<serde_json::Value> = queries
        .iter()
        .map(|(query, fraction, group)| {
            let mut demand = serde_json::json!({"interval": 60_000, "evaluation_phase": 0,
                "requested_fraction": fraction});
            if let Some(group) = group {
                demand["exclusive_choice"] = serde_json::json!(group);
            }
            serde_json::json!({
                "query": query,
                "demand": {"fixed_interval_at": demand},
                "requirements": {"max_latency_ms": null},
                "predictability": {"predictable": {"known_at": null}},
            })
        })
        .collect();
    serde_json::from_value(serde_json::json!({
        "query_workload": {"language": "promql", "repeating_queries": entries},
        "data_workload": {
            "arrival": {"ingesting": {"rows_per_second": 1000.0}},
            "sources": {"m": {"series_count": 1000, "metric_type": "gauge", "sample_interval": 1000}},
        },
    }))
    .unwrap()
}

fn plan(workload: &PlanningWorkload) -> PhysicalASAPDAG {
    block_on(e2e_plan(UserInput::new(
        workload,
        FrontendInput::Promql,
        PlanningModels::builtin(),
    )))
    .expect("the workload plans")
    .plan
}

/// `(instance, ts, value)` samples of `m`.
const SAMPLES: &[(&str, i64, f64)] = &[
    ("a", 3_000_000, 4.),
    ("a", 3_100_000, 4.),
    ("a", 3_200_000, 1.),
    ("b", 3_300_000, 7.),
    ("b", 3_400_000, 2.),
    ("b", 3_500_000, 2.),
];
const END_MS: i64 = 3_600_000;

/// Each root's `(series, value)` rows in one query-time run of `dag` over
/// [`SAMPLES`], every raw data slot bound to them.
fn run_every_root(dag: &PhysicalASAPDAG) -> Vec<BTreeMap<String, String>> {
    let roots: Vec<u64> = dag.roots.iter().map(|&root| root as u64).collect();
    let program = compile(dag, &[], &roots).unwrap();
    let mut store = InMemoryDataStore::default();
    let mut bound: Vec<Source> = Vec::new();
    for node in &dag.nodes {
        let PhysicalASAPOperatorPayload::NonASAP(NonASAPOp::Scan { source, .. }) = &node.payload
        else {
            continue;
        };
        if bound.contains(source) {
            continue;
        }
        bound.push(source.clone());
        let schema = Arc::new(node.output_schema.clone());
        let rows = SAMPLES
            .iter()
            .map(|(instance, at, value)| {
                let labels = BTreeMap::from([
                    ("__name__".to_string(), "m".to_string()),
                    ("instance".to_string(), instance.to_string()),
                ]);
                promql_rows::series_row(&schema, &labels, *at, *value).unwrap()
            })
            .collect();
        let batch = Batch::try_new(schema.clone(), rows).unwrap();
        store = store
            .with_raw_data(source.clone(), schema, vec![batch])
            .unwrap();
    }
    let physical_dag = program.instantiate(Arc::new(store)).unwrap();
    let context = RunContext::new(
        Scope::Query {
            evaluation_time_ms: END_MS,
        },
        Limits::default(),
    )
    .unwrap();
    block_on(async {
        let mut answers = Vec::new();
        for mut stream in physical_dag.execute(program.roots(), context).unwrap() {
            let mut rows = BTreeMap::new();
            while let Some(batch) = stream.next().await {
                for row in batch.unwrap().to_rows() {
                    let (value, key) = row.split_last().unwrap();
                    rows.insert(format!("{key:?}"), format!("{value:?}"));
                }
            }
            answers.push(rows);
        }
        answers
    })
}

#[test]
fn streamed_copies_per_reader_run_and_answer_as_planned_alone() {
    let queries = ["entropy_over_time(m[1h])", "l2_over_time(m[1h])"];
    let joint = plan(&workload(&[
        (queries[0], 0.4, Some("q")),
        (queries[1], 0.6, Some("q")),
    ]));
    let time_ranges: Vec<Lifetime> = joint
        .nodes
        .iter()
        .filter(|node| {
            matches!(
                node.payload,
                PhysicalASAPOperatorPayload::NonASAP(NonASAPOp::TimeRange { .. })
            )
        })
        .map(|node| node.lifetime)
        .collect();
    assert_eq!(time_ranges, [Lifetime::None, Lifetime::None], "{joint:#?}");
    let answers = run_every_root(&joint);
    for (index, query) in queries.iter().enumerate() {
        let alone = run_every_root(&plan(&workload(&[(query, 1.0, None)])));
        assert!(!answers[index].is_empty(), "{query}");
        assert_eq!(answers[index], alone[0], "{query}");
    }
}
