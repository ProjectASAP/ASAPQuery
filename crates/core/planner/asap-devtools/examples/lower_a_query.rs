//! Lowers one PromQL query into the Pre-ASAP IR with the PromQL frontend and
//! prints the DAG. The developer guide
//! (`docs/developer-guide/planner/lower-a-query.md`) quotes this file, and CI
//! runs it:
//!
//! `cargo run -p asap-devtools --example lower_a_query`

use asap_frontend_promql::lower_promql_query_workload;
use asap_types::accuracy::AccuracyTarget;
use asap_types::workload::{
    BatchEntry, DataWorkload, DurationMs, PlanningWorkload, Query, QueryLanguage,
    QueryRequirements, QueryWorkload,
};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let workload = PlanningWorkload {
        query_workload: QueryWorkload {
            language: QueryLanguage::PromQL,
            query_batch: Some(vec![BatchEntry {
                query: Query("sum(latency)".into()),
                requirements: QueryRequirements {
                    accuracy: AccuracyTarget::exact(),
                    ..Default::default()
                },
                predictability: Default::default(),
                invocations: 1,
                execute_at: None,
                range_evaluation: None,
            }]),
            repeating_queries: None,
            group_latency_bounds: Vec::new(),
            free_variables: Vec::new(),
        },
        // `latency` is sampled every second.
        data_workload: Some(DataWorkload::sampled_every(
            ["latency".to_string()],
            DurationMs(1_000),
        )),
    };
    let pre_asap = lower_promql_query_workload(&workload)?;
    println!("{pre_asap:#?}");
    Ok(())
}
