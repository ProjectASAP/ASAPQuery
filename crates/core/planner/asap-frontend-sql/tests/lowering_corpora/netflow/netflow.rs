//! Netflow SQL corpus test.
//!
//! This is a plain SQL corpus test for the netflow query families: one
//! aggregate over a netflow table, a time predicate, optional grouping,
//! optional `ORDER BY`/`LIMIT`, plus the nested aggregate shape.

use asap_types::ir::Slot;
use std::rc::Rc;

use asap_frontend_sql::{lower_sql, SqlCatalog};
use asap_types::ir::operator::{AggIntent, AtModifier, GroupKeys};
use asap_types::ir::schema::{DataType, Field, Schema};
use asap_types::ir::{NonASAPOp, OperatorNode};

const CORPUS: &str = include_str!("data/netflow.sql");

/// 2018-05-17 13:10:01 and 13:10:11 UTC in ms since the epoch: the bounds
/// the corpus's time predicates read.
const MAY_17_2018_13_10_01_MS: i64 = 1_526_562_601_000;
const MAY_17_2018_13_10_11_MS: i64 = 1_526_562_611_000;

fn col(name: &str, dtype: DataType) -> Field {
    Field::plain(name, dtype, false)
}

fn catalog() -> SqlCatalog {
    SqlCatalog::new().with_table(
        "netflow_table",
        Schema::with_time_index(
            vec![
                col("time", DataType::Timestamp),
                col("srcip", DataType::Utf8),
                col("dstip", DataType::Utf8),
                col("srcport", DataType::Int64),
                col("dstport", DataType::Int64),
                col("proto", DataType::Utf8),
                col("pkt_len", DataType::Int64),
            ],
            0,
            vec![],
        ),
    )
}

fn queries() -> Vec<String> {
    let sql: String = CORPUS
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.starts_with("--") && !line.starts_with('#'))
        .collect::<Vec<_>>()
        .join("\n");
    sql.split(';')
        .map(|stmt| stmt.trim().to_string())
        .filter(|stmt| !stmt.is_empty())
        .collect()
}

#[derive(Clone, Copy)]
enum Expected {
    Quantile {
        q: f64,
        by: &'static [usize],
    },
    CountTopK {
        k: usize,
        inner_by: &'static [usize],
    },
    Aggregate {
        kind: AggKind,
        by: &'static [usize],
    },
    Nested {
        outer: AggKind,
        inner: AggKind,
    },
}

#[derive(Clone, Copy)]
enum AggKind {
    Sum,
    Max,
    Cardinality,
}

const EXPECTED: &[Expected] = &[
    Expected::Quantile { q: 0.95, by: &[1] },
    Expected::Quantile { q: 0.95, by: &[2] },
    Expected::CountTopK {
        k: 10,
        inner_by: &[1],
    },
    Expected::Aggregate {
        kind: AggKind::Sum,
        by: &[2],
    },
    Expected::Aggregate {
        kind: AggKind::Cardinality,
        by: &[1],
    },
    Expected::Aggregate {
        kind: AggKind::Max,
        by: &[1],
    },
    Expected::Nested {
        outer: AggKind::Max,
        inner: AggKind::Sum,
    },
];

#[tokio::test]
async fn netflow_sql_corpus_lowers_to_expected_intents() {
    let queries = queries();
    assert_eq!(
        queries.len(),
        EXPECTED.len(),
        "corpus fixture and expectation table drifted"
    );

    for (idx, (query, expected)) in queries.iter().zip(EXPECTED).enumerate() {
        // A successful `lower_sql` already derived every node's schema.
        let qe = lower_sql(query, &catalog())
            .await
            .unwrap_or_else(|err| panic!("q{} failed to lower:\n{query}\n{err}", idx + 1));
        // `time >= 13:10:01 AND time < 13:10:11` keeps 13:10:01 and drops
        // 13:10:11: `(13:10:01 - 1 ms, 13:10:11 - 1 ms]`, 10 s wide.
        // `BETWEEN 13:10:00 AND 13:10:01` keeps both: 1,001 ms ending at
        // 13:10:01.
        let expected_range = match query.contains("BETWEEN") {
            true => (1_001, MAY_17_2018_13_10_01_MS),
            false => (10_000, MAY_17_2018_13_10_11_MS - 1),
        };
        assert_eq!(
            fixed_range(&qe),
            Some(expected_range),
            "q{} should read the netflow time bounds as that fixed range: {qe:?}",
            idx + 1
        );
        assert_expected(&qe, *expected, idx + 1);
    }
}

fn assert_expected(qe: &Rc<OperatorNode>, expected: Expected, case_no: usize) {
    match expected {
        Expected::Quantile { q, by } => {
            let (actual_by, measures) = first_aggregate(qe).expect("expected Aggregate");
            assert_eq!(
                actual_by,
                &GroupKeys::by(by.to_vec()),
                "q{case_no} GROUP BY"
            );
            assert!(
                measures.iter()
                    .any(|agg| matches!(agg, Slot::Value(AggIntent::Quantile { q: actual, .. }) if (*actual.expect_value() - q).abs() < 1e-9)),
                "q{case_no} expected Quantile({q}), got {measures:?}"
            );
        }
        Expected::CountTopK { k, inner_by } => {
            assert!(
                has_topk(qe, k),
                "q{case_no} expected count-ranked TopK({k}), got {qe:?}"
            );
            assert!(
                aggregate_by_with(qe, inner_by, |agg| matches!(agg, AggIntent::Count)),
                "q{case_no} expected inner Count grouped by {inner_by:?}, got {qe:?}"
            );
        }
        Expected::Aggregate { kind, by } => {
            assert!(
                aggregate_by_with(qe, by, |agg| matches_kind(agg, kind)),
                "q{case_no} expected aggregate {} grouped by {by:?}, got {qe:?}",
                kind.name()
            );
        }
        Expected::Nested { outer, inner } => {
            let intents = all_intents(qe);
            assert!(
                intents.iter().any(|agg| matches_kind(agg, outer)),
                "q{case_no} expected outer {}, got {intents:?}",
                outer.name()
            );
            assert!(
                intents.iter().any(|agg| matches_kind(agg, inner)),
                "q{case_no} expected inner {}, got {intents:?}",
                inner.name()
            );
        }
    }
}

fn matches_kind(agg: &AggIntent, kind: AggKind) -> bool {
    matches!(
        (kind, agg),
        (AggKind::Sum, AggIntent::Sum { .. })
            | (AggKind::Max, AggIntent::Max { .. })
            | (AggKind::Cardinality, AggIntent::Cardinality { .. })
    )
}

impl AggKind {
    fn name(self) -> &'static str {
        match self {
            AggKind::Sum => "Sum",
            AggKind::Max => "Max",
            AggKind::Cardinality => "Cardinality",
        }
    }
}

/// The operator of a front-end node: a front-end DAG never holds an ASAP node.
fn op(node: &OperatorNode) -> &NonASAPOp {
    node.expect_non_asap()
}

fn first_aggregate(node: &OperatorNode) -> Option<(&GroupKeys, &Vec<Slot<AggIntent>>)> {
    match op(node) {
        NonASAPOp::Aggregate {
            reduction,
            measures,
            ..
        } => Some((reduction.expect_value().expect_reduce(), measures)),
        NonASAPOp::Project { child, .. }
        | NonASAPOp::Filter { child, .. }
        | NonASAPOp::Dedup { child, .. }
        | NonASAPOp::Sort { child, .. }
        | NonASAPOp::Limit { child, .. }
        | NonASAPOp::PromqlSubquery { child, .. } => first_aggregate(child),
        _ => None,
    }
}

/// The fixed range the query reads, as `(width, end)` in ms: a `TimeRange`
/// over a `TimeShift` anchored at a timestamp, two constant bounds on the
/// time column lowered as `m[w] @ T`; `None` without one.
fn fixed_range(qe: &Rc<OperatorNode>) -> Option<(u128, i64)> {
    if let NonASAPOp::TimeRange { range, child, .. } = op(qe) {
        if let NonASAPOp::TimeShift { shift, .. } = op(child) {
            if let Some(AtModifier::Timestamp(end_ms)) = shift.at {
                return Some((range.expect_value().as_millis(), end_ms));
            }
        }
    }
    qe.children().into_iter().find_map(fixed_range)
}

fn has_topk(qe: &Rc<OperatorNode>, k: usize) -> bool {
    any_node(qe, |node| {
        matches!(
            op(node),
            NonASAPOp::Aggregate { measures, .. }
                if measures.iter().any(|agg| matches!(agg, Slot::Value(AggIntent::TopK { k: actual, .. }) if *actual == k))
        )
    })
}

fn aggregate_by_with(
    qe: &Rc<OperatorNode>,
    by: &'static [usize],
    pred: impl Fn(&AggIntent) -> bool,
) -> bool {
    let expected_by = GroupKeys::by(by.to_vec());
    let mut found = false;
    visit(qe, &mut |node| {
        if let NonASAPOp::Aggregate {
            reduction,
            measures,
            ..
        } = op(node)
        {
            found |= *reduction.expect_value().expect_reduce() == expected_by
                && measures.iter().any(|m| pred(m.expect_value()));
        }
    });
    found
}

fn all_intents(qe: &Rc<OperatorNode>) -> Vec<AggIntent> {
    let mut intents = Vec::new();
    visit(qe, &mut |node| {
        if let NonASAPOp::Aggregate { measures, .. } = op(node) {
            intents.extend(measures.iter().map(|m| m.expect_value().clone()));
        }
    });
    intents
}

fn any_node(qe: &Rc<OperatorNode>, pred: impl Fn(&OperatorNode) -> bool) -> bool {
    let mut found = false;
    visit(qe, &mut |node| found |= pred(node));
    found
}

/// Every reachable operator node, parents before children — including the
/// operators referenced from scalar positions (subqueries).
fn visit(qe: &Rc<OperatorNode>, f: &mut impl FnMut(&OperatorNode)) {
    for node in OperatorNode::reachable(qe) {
        f(&node);
    }
}
