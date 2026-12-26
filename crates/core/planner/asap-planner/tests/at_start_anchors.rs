//! `@ start()` in range queries of different spans, planned together and
//! run with the Planner's executor: each query's answer equals the answer
//! of the same query planned alone (ProjectASAP/ASAPPlanner#1294).

use asap_executor::runtime::{Limits, RunContext, Scope};
use asap_planner::{
    plan_installable, FrontendInput, InstallablePlan, PlanningModels, PlanningWorkload, UserInput,
};

use crate::time_series::{answers, sample, time_series_tables, try_run, Answer, RawDataSample};

/// The end of every request.
const REQUEST_END_MS: i64 = 1_800_000_000_000;

/// `query` once per span of `spans_ms`, each a range query every 120 s at
/// phase 0 with 60 s steps over that span, exact, over the gauge `m`: one
/// series sampled every second.
fn workload(query: &str, spans_ms: &[u64]) -> PlanningWorkload {
    let entries: Vec<String> = spans_ms
        .iter()
        .map(|span_ms| {
            format!(
                r#"{{"query": {query:?},
                    "demand": {{"fixed_interval_at": {{"interval": 120000, "evaluation_phase": 0}}}},
                    "requirements": {{"accuracy": {{"max_error": 0.0, "failure_probability": 0.0}}}},
                    "predictability": {{"predictable": {{"known_at": null}}}},
                    "range_evaluation": {{"step_ms": 60000, "span_ms": {span_ms}}}}}"#
            )
        })
        .collect();
    serde_json::from_str(&format!(
        r#"{{"query_workload": {{"language": "promql", "repeating_queries": [{}]}},
            "data_workload": {{"arrival": {{"ingesting": {{"rows_per_second": 1.0}}}},
              "sources": {{"m": {{"series_count": 1, "metric_type": "gauge", "sample_interval": 1000}}}}}}}}"#,
        entries.join(",")
    ))
    .unwrap()
}

async fn plan(query: &str, spans_ms: &[u64]) -> InstallablePlan {
    plan_installable(UserInput::new(
        &workload(query, spans_ms),
        FrontendInput::Promql,
        PlanningModels::builtin(),
    ))
    .await
    .unwrap_or_else(|error| panic!("{query}: {error}"))
    .0
}

/// `m{job="a"}`, one sample per second over the 20 minutes before the
/// request end, worth its age in seconds: `sum_over_time(m[1m])` 180 s
/// before the end sums ages 180..=239 (12,570), 420 s before ages
/// 420..=479 (26,970).
fn samples() -> Vec<RawDataSample> {
    (0..20 * 60)
        .map(|age_s| {
            let timestamp_ms = REQUEST_END_MS - age_s * 1000;
            sample("m", &[("job", "a")], timestamp_ms, age_s as f64)
        })
        .collect()
}

/// The answers of `plan`'s queries, all run in one query run at the
/// request end, in a request over `(REQUEST_END_MS - span_ms,
/// REQUEST_END_MS]`.
fn run_at_request_end(plan: &InstallablePlan, span_ms: u64) -> Vec<Vec<Answer>> {
    let context = RunContext::new(
        Scope::Query {
            evaluation_time_ms: REQUEST_END_MS,
        },
        Limits::default(),
    )
    .unwrap()
    .with_query_range(REQUEST_END_MS - span_ms as i64, REQUEST_END_MS)
    .unwrap();
    let roots: Vec<u64> = plan.dag.roots.iter().map(|&root| root as u64).collect();
    try_run(
        &plan.dag,
        time_series_tables(&plan.dag, &samples()),
        &[],
        &roots,
        context,
    )
    .expect("the run succeeds")
    .iter()
    .map(|batches| answers(batches))
    .collect()
}

/// `sum_over_time(m[1m] @ start())` over spans 180 s and 420 s, both
/// requested every 120 s: at each request end T the first is
/// `sum_over_time(m[1m])` at T − 180 s, the second at T − 420 s. Planned
/// together, both requests at T are answered in one run, which has one
/// request end; each answer equals the query's answer planned alone, in a
/// request of its own span: 12,570 and 26,970. Sharing one `@ start()` node
/// gave both queries one anchor's value (12,570 twice, run in a request
/// over 180 s).
#[tokio::test]
async fn at_start_queries_of_two_spans_planned_together_answer_as_alone() {
    let query = "sum_over_time(m[1m] @ start())";
    let spans_ms = [180_000, 420_000];
    let mut alone: Vec<Vec<Answer>> = Vec::new();
    for span_ms in spans_ms {
        alone.push(run_at_request_end(&plan(query, &[span_ms]).await, span_ms).remove(0));
    }
    let job_a = |sum: f64| vec![(crate::time_series::labels(&[("job", "a")]), sum)];
    assert_eq!(alone, [job_a(12_570.0), job_a(26_970.0)]);
    let together = plan(query, &spans_ms).await;
    for span_ms in spans_ms {
        assert_eq!(
            run_at_request_end(&together, span_ms),
            alone,
            "planned together, run in a request over {span_ms} ms: {:#?}",
            together.dag
        );
    }
}
