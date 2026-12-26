//! `NonASAPOp::TimeRange` — range / streaming function tests.
//!
//! All range functions lower to `Aggregate { child: TimeRange { range, kind: Range, child: Scan } }`.
//! The temporal range lives on the `TimeRange` node, not in the `AggIntent`.
//! `rate` / `increase` use `AggIntent::Rate` / `AggIntent::Increase` (no window field).
//! `*_over_time` functions reuse the corresponding cross-series intents
//! (`Count`, `Sum`, `Quantile`, …) — the `Range` selector child is what marks
//! them as per-series reductions.

use asap_types::ir::Slot;
use std::rc::Rc;
use std::time::Duration;

use asap_planner_integration_tests::fixtures::lower_promql;
use asap_planner_integration_tests::fixtures::metric_schema;
use asap_types::accuracy::AccuracyTarget;
use asap_types::ir::operator::{AggIntent, Reduction, Source};
use asap_types::ir::{NonASAPOp, OperatorNode, TimeRangeKind};

fn lower(q: &str) -> Rc<OperatorNode> {
    lower_promql(q, AccuracyTarget::exact())
        .unwrap_or_else(|e| panic!("lower failed for {q:?}: {e}"))
}

fn node(op: NonASAPOp) -> Rc<OperatorNode> {
    OperatorNode::new_shared(asap_types::ir::Operator::NonASAP(op))
        .expect("fixture node derives its schema")
}

fn scan(metric: &str) -> Rc<OperatorNode> {
    node(NonASAPOp::Scan {
        source: Source::TimeSeries {
            metric: metric.into(),
        },
        predicates: vec![],
        schema: metric_schema(&[]),
    })
}

fn range_agg(range_secs: u64, intent: AggIntent, metric: &str) -> Rc<OperatorNode> {
    node(NonASAPOp::Aggregate {
        reduction: Slot::Value(Reduction::PerEntity),
        measures: vec![Slot::Value(intent)],
        output_names: vec!["".into()],
        filters: vec![],
        having: None,
        child: node(NonASAPOp::TimeRange {
            range: Slot::Value(Duration::from_secs(range_secs)),
            kind: TimeRangeKind::Range,
            child: scan(metric),
        }),
    })
}

// #13 — rate: counter-reset-aware per-second rate; range on TimeRange node
#[test]
fn q13_rate() {
    assert_eq!(
        lower("rate(http_requests_total[5m])"),
        range_agg(300, AggIntent::Rate, "http_requests_total"),
    );
}

// #14 — increase: cumulative increase over the range window
#[test]
fn q14_increase() {
    assert_eq!(
        lower("increase(http_requests_total[1h])"),
        range_agg(3600, AggIntent::Increase, "http_requests_total"),
    );
}

// #15 — count_over_time: sample count per series over the window
#[test]
fn q15_count_over_time() {
    assert_eq!(
        lower("count_over_time(http_requests_total[5m])"),
        range_agg(300, AggIntent::Count, "http_requests_total"),
    );
}

// #16 — sum_over_time: sum of samples per series over the window
#[test]
fn q16_sum_over_time() {
    assert_eq!(
        lower("sum_over_time(http_requests_total[5m])"),
        range_agg(300, AggIntent::Sum { col: None }, "http_requests_total"),
    );
}

// avg_over_time: per-series mean over the window
#[test]
fn q_avg_over_time() {
    assert_eq!(
        lower("avg_over_time(http_requests_total[5m])"),
        range_agg(300, AggIntent::Avg { col: None }, "http_requests_total"),
    );
}

// min_over_time: per-series minimum over the window
#[test]
fn q_min_over_time() {
    assert_eq!(
        lower("min_over_time(http_requests_total[5m])"),
        range_agg(300, AggIntent::Min { col: None }, "http_requests_total"),
    );
}

// max_over_time: per-series maximum over the window
#[test]
fn q_max_over_time() {
    assert_eq!(
        lower("max_over_time(http_requests_total[5m])"),
        range_agg(300, AggIntent::Max { col: None }, "http_requests_total"),
    );
}

// stddev_over_time: per-series standard deviation over the window; population=false per lowering
#[test]
fn q_stddev_over_time() {
    assert_eq!(
        lower("stddev_over_time(http_requests_total[5m])"),
        range_agg(
            300,
            AggIntent::StdDev {
                col: None,
                population: true
            },
            "http_requests_total"
        ),
    );
}

// stdvar_over_time: per-series variance over the window
#[test]
fn q_stdvar_over_time() {
    assert_eq!(
        lower("stdvar_over_time(http_requests_total[5m])"),
        range_agg(
            300,
            AggIntent::Variance {
                col: None,
                population: true
            },
            "http_requests_total"
        ),
    );
}

// #17 — quantile_over_time: per-series quantile over the window
#[test]
fn q17_quantile_over_time() {
    assert_eq!(
        lower("quantile_over_time(0.99, http_requests_total[5m])"),
        range_agg(
            300,
            AggIntent::Quantile {
                col: None,
                q: Slot::Value(0.99)
            },
            "http_requests_total",
        ),
    );
}
