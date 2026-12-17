//! MetricsQL lowering semantics: counts, rollup ranges, instant lookback.
use asap_types::ir::Slot;
use std::time::Duration;

use asap_frontend_metricsql::{lower_metricsql_query_workload, MetricsqlError};
use asap_types::ir::operator::AggIntent;
use asap_types::ir::{NonASAPOp, OperatorNode, QueryRoot, TimeRangeKind};
use asap_types::workload::{
    BatchEntry, DataArrival, DataWorkload, DurationMs, PlanningWorkload, Query, QueryLanguage,
    QueryRequirements, QueryWorkload, SourceFacts, WorkloadError,
};

const INTERVAL: Duration = Duration::from_secs(15);

fn lower_metricsql(query: &str) -> Result<std::rc::Rc<OperatorNode>, MetricsqlError> {
    asap_frontend_metricsql::test_support::lower_metricsql(query, INTERVAL)
}

fn workload(language: QueryLanguage, query: &str) -> PlanningWorkload {
    PlanningWorkload {
        query_workload: QueryWorkload {
            language,
            query_batch: Some(vec![BatchEntry {
                query: Query(query.into()),
                requirements: QueryRequirements::default(),
                predictability: Default::default(),
                invocations: 1,
                execute_at: None,
                range_evaluation: None,
            }]),
            repeating_queries: None,
            group_latency_bounds: Vec::new(),
            optional_query_count: 0,
            holes: Vec::new(),
        },
        data_workload: Some(DataWorkload {
            arrival: DataArrival::Unknown,
            sources: [(
                "up".to_string(),
                SourceFacts {
                    sample_interval: Some(DurationMs(15_000)),
                    ..SourceFacts::default()
                },
            )]
            .into(),
            heaviest_value_placeholders: Vec::new(),
        }),
    }
}

/// The `TimeRange` directly under the first aggregate.
fn time_range_under_aggregate(node: &OperatorNode) -> (Duration, TimeRangeKind) {
    let NonASAPOp::Aggregate { child, .. } = node.expect_non_asap() else {
        panic!("expected an aggregate, got {node:?}");
    };
    let NonASAPOp::TimeRange { range, kind, child } = child.expect_non_asap() else {
        panic!("expected a TimeRange, got {child:?}");
    };
    assert!(matches!(child.expect_non_asap(), NonASAPOp::Scan { .. }));
    (*range.expect_value(), *kind)
}

/// `count(v)` counts series; it is not a distinct count of sample values.
#[test]
fn count_counts_series() {
    let node = lower_metricsql("count(up)").unwrap();
    let NonASAPOp::Aggregate { measures, .. } = node.expect_non_asap() else {
        panic!("expected an aggregate, got {node:?}");
    };
    assert!(
        matches!(measures.as_slice(), [Slot::Value(AggIntent::Count)]),
        "{measures:?}"
    );
}

/// The implicit rollup window is the evaluation step, which lowering does not
/// know, so a rollup without an explicit range is rejected.
#[test]
fn rollups_without_an_explicit_range_are_rejected() {
    for query in [
        "rate(m)",
        "increase(m)",
        "max_over_time(m)",
        "default_rollup(m)",
    ] {
        let error = lower_metricsql(query).unwrap_err();
        assert!(
            matches!(&error, MetricsqlError::UnsupportedFeature(message) if message.contains("evaluation step")),
            "{query}: {error:?}"
        );
    }
    assert!(lower_metricsql("rate(m[5m])").is_ok());
}

/// A bare instant selector reads the latest sample within the sample
/// interval, as in PromQL; an explicit range keeps its own window.
#[test]
fn instant_selectors_look_back_one_sample_interval() {
    let node = lower_metricsql("sum(up)").unwrap();
    assert_eq!(
        time_range_under_aggregate(&node),
        (INTERVAL, TimeRangeKind::Instant)
    );
    let node = lower_metricsql("rate(m[5m])").unwrap();
    assert_eq!(
        time_range_under_aggregate(&node),
        (Duration::from_secs(300), TimeRangeKind::Range)
    );
}

/// The workload entry takes each selector's interval from its metric's
/// source facts and checks its language, as `lower_promql_query_workload`
/// does; a metric without an interval fails, whatever the arrival.
#[test]
fn workload_lowering_uses_the_declared_sample_interval() {
    let roots =
        lower_metricsql_query_workload(&workload(QueryLanguage::MetricsQL, "sum(up)")).unwrap();
    let [QueryRoot::Operator(node)] = roots.as_slice() else {
        panic!("expected one operator root, got {roots:?}");
    };
    assert_eq!(
        time_range_under_aggregate(node),
        (INTERVAL, TimeRangeKind::Instant)
    );

    assert!(matches!(
        lower_metricsql_query_workload(&workload(QueryLanguage::PromQL, "sum(up)")),
        Err(MetricsqlError::WrongLanguage(_))
    ));
    let mut missing = workload(QueryLanguage::MetricsQL, "sum(up)");
    missing.data_workload = Some(DataWorkload::default());
    let mut other_metric = workload(QueryLanguage::MetricsQL, "sum(up) + sum(down)");
    other_metric.data_workload.as_mut().unwrap().arrival = DataArrival::Ingesting {
        rows_per_second: 1.0,
        max_out_of_order_ms: None,
    };
    for workload in [missing, other_metric] {
        assert!(matches!(
            lower_metricsql_query_workload(&workload),
            Err(MetricsqlError::InvalidWorkload(
                WorkloadError::MissingSampleInterval
            ))
        ));
    }
    // A rollup over an explicit range needs no sample interval.
    let mut at_rest = workload(QueryLanguage::MetricsQL, "sum(rate(up[5m]))");
    at_rest.data_workload = Some(DataWorkload {
        arrival: DataArrival::AtRest,
        ..Default::default()
    });
    lower_metricsql_query_workload(&at_rest).unwrap();
}
