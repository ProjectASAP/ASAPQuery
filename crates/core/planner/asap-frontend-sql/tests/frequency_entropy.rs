//! The SQL frontend names the natural-log entropy idiom as a
//! `FrequencyEntropy` intent (ProjectASAP/ASAPPlanner#509 Example 2's Q2).
use asap_frontend_common::resolve_root;
use asap_frontend_sql::test_support::lower_unresolved;
use asap_frontend_sql::{lower_sql, SqlCatalog};
use asap_types::ir::operator::AggIntent;
use asap_types::ir::schema::{DataType, Field, Schema};
use asap_types::ir::Slot;
use asap_types::ir::{NonASAPOp, OperatorNode};

fn catalog(nullable: bool) -> SqlCatalog {
    SqlCatalog::new().with_table(
        "flows",
        Schema::new(vec![Field::plain("src_ip", DataType::Utf8, nullable)]),
    )
}

fn has_entropy(node: &OperatorNode) -> bool {
    if let Some(NonASAPOp::Aggregate { measures, .. }) = node.non_asap() {
        if measures
            .iter()
            .any(|m| matches!(m, Slot::Value(AggIntent::FrequencyEntropy { .. })))
        {
            return true;
        }
    }
    node.children().iter().any(|child| has_entropy(child))
}

/// The natural-log idiom lowers to an entropy intent with the original
/// output schema; the relational form before recognition has none.
#[tokio::test]
async fn recognizes_sql_entropy_in_nats() {
    let sql = "SELECT -SUM(p * LN(p)) AS entropy FROM (SELECT COUNT(*) * 1.0 / SUM(COUNT(*)) OVER () AS p FROM flows GROUP BY src_ip) f";
    let rewritten = lower_sql(sql, &catalog(false)).await.unwrap();
    let original = resolve_root(&lower_unresolved(sql, &catalog(false)).await.unwrap()).unwrap();
    assert!(has_entropy(&rewritten));
    assert_eq!(original.schema, rewritten.schema);
    assert!(!has_entropy(&original));
}

/// Other units, normalizations, window frames or counted populations are
/// not entropy: scaled probabilities, `LOG2`, partitioned or ordered
/// windows, `HAVING` and a nullable key stay relational.
#[tokio::test]
async fn declines_non_equivalent_entropy_shapes() {
    for (sql, nullable) in [
        ("SELECT -SUM(p*LN(p)) FROM (SELECT COUNT(*)*2.0/SUM(COUNT(*)) OVER () AS p FROM flows GROUP BY src_ip) f", false),
        ("SELECT -SUM(p*LOG2(p)) FROM (SELECT COUNT(*)*1.0/SUM(COUNT(*)) OVER () AS p FROM flows GROUP BY src_ip) f", false),
        ("SELECT -SUM(p*LN(p)) FROM (SELECT COUNT(*)*1.0/SUM(COUNT(*)) OVER (PARTITION BY src_ip) AS p FROM flows GROUP BY src_ip) f", false),
        ("SELECT -SUM(p*LN(p)) FROM (SELECT COUNT(*)*1.0/SUM(COUNT(*)) OVER (ORDER BY src_ip) AS p FROM flows GROUP BY src_ip) f", false),
        ("SELECT -SUM(p*LN(p)) FROM (SELECT COUNT(*)*1.0/SUM(COUNT(*)) OVER () AS p FROM flows GROUP BY src_ip HAVING COUNT(*) > 1) f", false),
        ("SELECT -SUM(p*LN(p)) FROM (SELECT COUNT(*)*1.0/SUM(COUNT(*)) OVER () AS p FROM flows GROUP BY src_ip) f", true),
    ] {
        let root = lower_sql(sql, &catalog(nullable))
            .await
            .unwrap();
        assert!(!has_entropy(&root), "{sql}");
    }
}

/// Entropy carries the query's accuracy target; its empty-population guard
/// is an exact count.
#[tokio::test]
async fn entropy_accuracy_and_population_guard_are_separate() {
    let node = lower_sql("SELECT -SUM(p*LN(p)) FROM (SELECT COUNT(*)*1.0/SUM(COUNT(*)) OVER () AS p FROM flows GROUP BY src_ip) f", &catalog(false)).await.unwrap();
    let NonASAPOp::Project { child, .. } = node.expect_non_asap() else {
        panic!("project");
    };
    let NonASAPOp::Join { left, right, .. } = child.expect_non_asap() else {
        panic!("guarded statistic");
    };
    let NonASAPOp::Aggregate { measures, .. } = left.expect_non_asap() else {
        panic!("entropy");
    };
    assert!(matches!(
        &measures[0],
        Slot::Value(AggIntent::FrequencyEntropy { .. })
    ));
    let NonASAPOp::Aggregate { measures, .. } = right.expect_non_asap() else {
        panic!("count");
    };
    assert!(matches!(
        measures.as_slice(),
        [Slot::Value(AggIntent::Count)]
    ));
}

// ── `entropy(col)`: the native aggregate function ─────────────────────────

use asap_types::ir::operator::Reduction;

/// `packets(src_ip Int64, src_p24 Int64, dst_port Int64, proto Utf8)`.
fn packets() -> SqlCatalog {
    SqlCatalog::new().with_table(
        "packets",
        Schema::new(vec![
            Field::plain("src_ip", DataType::Int64, false),
            Field::plain("src_p24", DataType::Int64, false),
            Field::plain("dst_port", DataType::Int64, true),
            Field::plain("proto", DataType::Utf8, false),
        ]),
    )
}

/// The first entropy aggregate under `node`: its grouping key names and the
/// name of the column whose values it counts.
fn entropy_aggregate(node: &OperatorNode) -> Option<(Vec<String>, String)> {
    if let Some(NonASAPOp::Aggregate {
        reduction: Slot::Value(Reduction::Reduce(keys)),
        measures,
        child,
        ..
    }) = node.non_asap()
    {
        for measure in measures {
            if let Slot::Value(AggIntent::FrequencyEntropy { col: Some(col) }) = measure {
                let name = |i: &usize| child.schema.fields[*i].name.clone();
                return Some((keys.keys().iter().map(name).collect(), name(col)));
            }
        }
    }
    node.children()
        .iter()
        .find_map(|child| entropy_aggregate(child))
}

/// `entropy(dst_port)` grouped by `src_p24` is one frequency-entropy
/// aggregate keyed by `src_p24`; its output is a Float64 (bits).
#[tokio::test]
async fn entropy_function_lowers_grouped() {
    let root = lower_sql(
        "SELECT src_p24, entropy(dst_port) AS h FROM packets GROUP BY src_p24",
        &packets(),
    )
    .await
    .unwrap();
    assert_eq!(
        entropy_aggregate(&root),
        Some((vec!["src_p24".into()], "dst_port".into()))
    );
    let fields: Vec<_> = root
        .schema
        .fields
        .iter()
        .map(|f| (f.name.as_str(), f.plain_dtype().cloned()))
        .collect();
    assert_eq!(
        fields,
        [
            ("src_p24", Some(DataType::Int64)),
            ("h", Some(DataType::Float64))
        ]
    );
}

/// Ungrouped, and grouped with a HAVING on the entropy, both lower.
#[tokio::test]
async fn entropy_function_lowers_ungrouped_and_in_having() {
    let ungrouped = lower_sql("SELECT entropy(dst_port) FROM packets", &packets())
        .await
        .unwrap();
    assert_eq!(
        entropy_aggregate(&ungrouped),
        Some((vec![], "dst_port".into()))
    );
    let having = lower_sql(
        "SELECT src_p24, entropy(dst_port) AS h FROM packets \
         GROUP BY src_p24 HAVING entropy(dst_port) < 2.0 ORDER BY h ASC LIMIT 10",
        &packets(),
    )
    .await
    .unwrap();
    assert_eq!(
        entropy_aggregate(&having),
        Some((vec!["src_p24".into()], "dst_port".into()))
    );
}

/// An expression argument is counted as a derived column, not dropped.
#[tokio::test]
async fn entropy_function_over_an_expression_materializes_it() {
    let root = lower_sql(
        "SELECT proto, entropy(src_ip / 256) FROM packets GROUP BY proto",
        &packets(),
    )
    .await
    .unwrap();
    let (keys, col) = entropy_aggregate(&root).expect("an entropy aggregate");
    assert_eq!(keys, ["proto"]);
    assert_ne!(col, "src_ip", "the identity is src_ip / 256, not src_ip");
}

/// `DISTINCT` would make every frequency 1; other arities have no meaning.
#[tokio::test]
async fn entropy_function_refuses_distinct_and_other_arities() {
    for sql in [
        "SELECT entropy(DISTINCT dst_port) FROM packets",
        "SELECT entropy(dst_port, src_ip) FROM packets",
        "SELECT entropy() FROM packets",
    ] {
        assert!(lower_sql(sql, &packets()).await.is_err(), "{sql}");
    }
}
