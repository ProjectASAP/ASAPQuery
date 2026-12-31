//! Filtered aggregates (`FILTER (WHERE …)`, a per-measure filter, or a
//! filtered `SummaryAgg`) execute with SQL semantics: a row that fails the
//! filter contributes nothing, but its group is kept.

use std::rc::Rc;
use std::sync::Arc;

use asap_executor::{
    physical_planner::compile,
    runtime::{Limits, RunContext, Scope},
    sources::InMemoryDataStore,
    values::Value,
    Batch,
};
use asap_frontend_sql::{lower_sql, SqlCatalog};
use asap_planner_integration_tests::planning::{
    logical_candidates_ignoring_guarantees, logical_candidates_ignoring_guarantees_on, selected_dag,
};
use asap_types::accuracy::AccuracyTarget;
use asap_types::deployment_capabilities::DeploymentCapabilities;
use asap_types::ir::schema::FieldDataType;
use asap_types::ir::schema::{DataType, Field, Schema};
use asap_types::ir::{ASAPOp, NonASAPOp, Operator, OperatorNode, Predicate};
use asap_types::plan::physical_asap_dag::PhysicalASAPOperatorPayload;
use asap_types::summary_type::{ExactKind, SketchAlgorithm};
use futures::StreamExt;

fn catalog() -> SqlCatalog {
    SqlCatalog::new().with_table(
        "events",
        Schema::new(vec![
            Field::plain("ts", DataType::Timestamp, false),
            Field::plain("g", DataType::Utf8, false),
            Field::plain("x", DataType::Float64, false),
            Field::plain("y", DataType::Float64, true),
        ]),
    )
}

/// Group `b` has rows but none with `x > 0`, and no non-NULL `y`.
fn rows() -> Vec<Vec<Value>> {
    [
        ("a", 1.0, Some(1.0)),
        ("a", -1.0, None),
        ("a", 2.0, None),
        ("b", -3.0, None),
        ("b", 0.0, None),
        ("c", 5.0, Some(7.0)),
    ]
    .into_iter()
    .map(|(g, x, y)| {
        vec![
            Value::Timestamp(0),
            Value::Utf8(g.into()),
            Value::Float64(x),
            y.map_or(Value::Null, Value::Float64),
        ]
    })
    .collect()
}

/// Run the logical DAG `root` over [`rows`]; rows come back shown and sorted.
fn execute(root: &Rc<OperatorNode>) -> Vec<String> {
    let mut dag =
        asap_types::test_support::forwarders::physical_asap_dag_at_query_time(root).unwrap();
    asap_executor::physical_planner::test_support::set_build_parameters(&mut dag.nodes, None);
    let scan = dag
        .nodes
        .iter()
        .find(|node| {
            matches!(
                &node.payload,
                PhysicalASAPOperatorPayload::NonASAP(NonASAPOp::Scan { .. })
            )
        })
        .expect("one scan");
    let PhysicalASAPOperatorPayload::NonASAP(NonASAPOp::Scan { source, .. }) = &scan.payload else {
        unreachable!()
    };
    let schema = Arc::new(scan.output_schema.clone());
    let plan = compile(&dag, &[], &[dag.roots[0] as u64]).unwrap();
    let store = InMemoryDataStore::default()
        .with_raw_data(
            source.clone(),
            schema.clone(),
            vec![Batch::try_new(schema.clone(), rows()).unwrap()],
        )
        .unwrap();
    let bound = plan.instantiate(Arc::new(store)).unwrap();
    let context = RunContext::new(
        Scope::Query {
            evaluation_time_ms: 0,
        },
        Limits::default(),
    )
    .unwrap();
    let show = |value: &Value| match value {
        Value::Null => "NULL".to_string(),
        Value::Int64(value) => value.to_string(),
        Value::Float64(value) => format!("{value:?}"),
        Value::Utf8(value) => value.to_string(),
        other => format!("{other:?}"),
    };
    let mut out: Vec<String> = futures::executor::block_on(async {
        let mut stream = bound.execute(plan.roots(), context).unwrap().remove(0);
        let mut rows = Vec::new();
        while let Some(batch) = stream.next().await {
            rows.extend(
                batch
                    .unwrap()
                    .to_rows()
                    .iter()
                    .map(|row| row.iter().map(show).collect::<Vec<_>>().join(" ")),
            );
        }
        rows
    });
    out.sort();
    out
}

async fn lower(sql: &str) -> Rc<OperatorNode> {
    lower_sql(sql, &catalog()).await.unwrap()
}

/// The selected plan for an exact `sql`, through all three stages.
async fn exact_plan(sql: &str) -> Rc<OperatorNode> {
    selected_dag(lower(sql).await, AccuracyTarget::exact())
}

/// `COUNT(*) FILTER (WHERE x > 0) GROUP BY g` counts the matching rows per
/// group, and a group without one reports 0.
#[tokio::test]
async fn exact_filtered_count_keeps_groups_without_matches() {
    let root =
        exact_plan("SELECT g, COUNT(*) FILTER (WHERE x > 0) AS c FROM events GROUP BY g").await;
    assert_eq!(execute(&root), ["a 2", "b 0", "c 1"]);
}

/// `SUM(x) FILTER (WHERE x > 0) GROUP BY g` sums the matching rows; a group
/// without one reports NULL, as SQL's SUM over no rows does.
#[tokio::test]
async fn exact_filtered_sum_is_null_for_groups_without_matches() {
    let root =
        exact_plan("SELECT g, SUM(x) FILTER (WHERE x > 0) AS s FROM events GROUP BY g").await;
    assert_eq!(execute(&root), ["a 3.0", "b NULL", "c 5.0"]);
}

/// `COUNT(y)` over a nullable `y` is lowered as a count filtered by
/// `y IS NOT NULL`, so it executes the same way.
#[tokio::test]
async fn exact_count_of_nullable_column_skips_nulls() {
    let root = exact_plan("SELECT g, COUNT(y) AS c FROM events GROUP BY g").await;
    assert_eq!(execute(&root), ["a 1", "b 0", "c 1"]);
}

/// `root` with each unfiltered `SummaryAgg`'s filter set to `filter`.
fn with_summary_filter(root: &Rc<OperatorNode>, filter: &Predicate) -> Rc<OperatorNode> {
    if let Operator::ASAP(ASAPOp::SummaryAgg {
        child,
        summary_type: family,
        input,
        reduction,
        filter: None,
    }) = &root.operator
    {
        return Rc::new(
            OperatorNode::new(Operator::ASAP(ASAPOp::SummaryAgg {
                child: child.clone(),
                summary_type: family.clone(),
                input: input.clone(),
                reduction: reduction.clone(),
                filter: Some(filter.clone()),
            }))
            .unwrap(),
        );
    }
    Rc::new(
        root.with_new_children(|c| with_summary_filter(c, filter))
            .unwrap(),
    )
}

/// The predicate of the filtered aggregate in `sql`, and its input schema.
async fn measure_filter(sql: &str) -> (Predicate, Schema) {
    OperatorNode::reachable(&lower(sql).await)
        .into_iter()
        .find_map(|n| match n.non_asap() {
            Some(NonASAPOp::Aggregate { filters, child, .. }) => {
                Some((filters[0].clone()?, child.schema.clone()))
            }
            _ => None,
        })
        .expect("filtered aggregate")
}

/// The logical candidates for `sql` whose single `SummaryAgg` has a family
/// matching `family`, with that `SummaryAgg`'s filter set by hand. Every
/// guarantee is accepted: a grouped quantile's per-value guarantee meets no
/// whole-result target over groups the data does not bound, so Pass 1
/// would prune the sketch these execution tests run.
async fn hand_filtered(
    sql: &str,
    family: impl Fn(&FieldDataType) -> bool,
    filter: &(Predicate, Schema),
) -> Vec<Rc<OperatorNode>> {
    let target = AccuracyTarget::max_error(0.01).failure_probability(0.01);
    let mut result = vec![];
    for root in logical_candidates_ignoring_guarantees(lower(sql).await, target) {
        let builds: Vec<_> = OperatorNode::reachable(&root)
            .into_iter()
            .filter(|n| matches!(n.asap(), Some(ASAPOp::SummaryAgg { .. })))
            .collect();
        let [build] = builds.as_slice() else {
            continue;
        };
        let Some(ASAPOp::SummaryAgg {
            summary_type: actual,
            child,
            ..
        }) = build.asap()
        else {
            unreachable!()
        };
        if family(actual) {
            // The filter's column indices refer to the same input relation.
            assert_eq!(child.schema, filter.1);
            result.push(with_summary_filter(&root, &filter.0));
        }
    }
    result
}

/// A hand-filtered exact `Count` accumulator counts only `x > 0` per `g`
/// but keeps every group: `b`, with no matching row, reads 0.
#[tokio::test]
async fn hand_filtered_exact_count_compiles_and_executes() {
    let filter =
        measure_filter("SELECT g, COUNT(*) FILTER (WHERE x > 0) AS c FROM events GROUP BY g").await;
    let roots = hand_filtered(
        "SELECT g, COUNT(*) AS c FROM events GROUP BY g",
        |f| matches!(f, FieldDataType::ExactAggregate(ExactKind::Count, _)),
        &filter,
    )
    .await;
    assert!(!roots.is_empty());
    for root in roots {
        assert_eq!(execute(&root), ["a 2", "b 0", "c 1"]);
    }
}

/// A hand-filtered KLL sketch holds only the `x >= 0` values of each `g`
/// and keeps every group. (The unfiltered plan declares a non-null result,
/// so no group is left empty here; `physical_semantics` covers NULL.)
#[tokio::test]
async fn hand_filtered_kll_compiles_and_executes() {
    let filter = measure_filter(
        "SELECT g, approx_percentile_cont(x, 0.5) FILTER (WHERE x >= 0) AS q FROM events GROUP BY g",
    )
    .await;
    let roots = hand_filtered(
        "SELECT g, approx_percentile_cont(x, 0.5) AS q FROM events GROUP BY g",
        |f| matches!(f, FieldDataType::Sketch(kind) if kind == &SketchAlgorithm::KLL),
        &filter,
    )
    .await;
    assert!(!roots.is_empty());
    for root in roots {
        assert_eq!(execute(&root), ["a 1.0", "b 0.0", "c 5.0"]);
    }
}

/// The KLL candidates of `sql`, unchanged, every guarantee accepted (as
/// [`hand_filtered`]), on an executor that builds only KLL.
async fn kll_candidates(sql: &str) -> Vec<Rc<OperatorNode>> {
    let target = AccuracyTarget::max_error(0.01).failure_probability(0.01);
    let kll_only = DeploymentCapabilities {
        supported_summaries: Some(
            asap_executor::supported_summary_families()
                .into_iter()
                .filter(|family| family.summary_type == SketchAlgorithm::KLL)
                .collect(),
        ),
        ..DeploymentCapabilities::default()
    };
    let roots: Vec<_> =
        logical_candidates_ignoring_guarantees_on(lower(sql).await, target, &kll_only)
            .into_iter()
            .filter(|root| {
                OperatorNode::reachable(root).iter().any(|n| {
            matches!(n.asap(), Some(ASAPOp::SummaryAgg { summary_type: FieldDataType::Sketch(kind), .. })
                    if kind == &SketchAlgorithm::KLL)
        })
            })
            .collect();
    assert!(!roots.is_empty(), "no KLL candidate for {sql}");
    roots
}

/// A KLL quantile of a nullable column is NULL for a group whose values are
/// all NULL (`b`), as SQL's quantile over no value is, instead of failing
/// the query.
#[tokio::test]
async fn kll_quantile_of_all_null_group_is_null() {
    for root in
        kll_candidates("SELECT g, approx_percentile_cont(y, 0.5) AS q FROM events GROUP BY g").await
    {
        assert_eq!(execute(&root), ["a 1.0", "b NULL", "c 7.0"]);
    }
}

/// An ungrouped KLL quantile over no row is one NULL row.
#[tokio::test]
async fn global_kll_quantile_over_no_row_is_null() {
    for root in
        kll_candidates("SELECT approx_percentile_cont(x, 0.5) AS q FROM events WHERE x > 100").await
    {
        assert_eq!(execute(&root), ["NULL"]);
    }
}
