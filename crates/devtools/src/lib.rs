//! Developer tools over the planner: corpus coverage and inspection bins,
//! the planner fuzzer and the benchmark lane. The `asap_planner` command
//! line is `asap-planner-cli`.
//!
//! [`corpora`] splits the checked-in
//! query corpora and holds their SQL catalogs. [`rqe_atomic_costs`] converts
//! sketch-bench's measured per-operation costs into plan selection's
//! measured table. [`planner_fuzz`] is the metamorphic fuzz tester for
//! missed reuse and sharing behind the `planner_fuzz` bin. [`asap_lane`] is
//! the in-process ASAP lane of the engine comparison behind the `asap_run`
//! bin.

pub mod asap_lane;
pub mod corpora;
pub mod planner_fuzz;
pub mod rqe_atomic_costs;

use asap_frontend_promql::lower_promql_query_workload;
pub use asap_frontend_promql::PromqlError;
pub use asap_frontend_sql::{lower_sql, SqlCatalog, SqlError};

/// Lower one developer-supplied PromQL query whose metrics are each sampled
/// every `interval_ms`, declared on each metric's source facts. Tools
/// intentionally require the sample interval rather than choosing a
/// default.
pub fn lower_promql_with_sample_interval(
    query: &str,
    interval_ms: u64,
) -> Result<std::rc::Rc<asap_types::ir::OperatorNode>, PromqlError> {
    use asap_types::workload::{
        BatchEntry, DataWorkload, DurationMs, PlanningWorkload, Predictability, Query,
        QueryRequirements, QueryWorkload,
    };

    let workload = PlanningWorkload {
        query_workload: QueryWorkload {
            language: asap_types::workload::QueryLanguage::PromQL,
            query_batch: Some(vec![BatchEntry {
                query: Query(query.into()),
                requirements: QueryRequirements::default(),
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
            asap_frontend_promql::promql_metric_names(query)?,
            DurationMs(interval_ms),
        )),
    };
    // One workload entry lowers to one root.
    lower_promql_query_workload(&workload)?
        .remove(0)
        .as_operator()
        .cloned()
        .ok_or_else(|| {
            PromqlError::UnsupportedFeature("scalar root: use lower_promql_query_workload".into())
        })
}
