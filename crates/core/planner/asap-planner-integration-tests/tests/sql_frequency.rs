//! The SQL entropy and L2 idioms, recognized by the SQL frontend, execute
//! natively and exactly: entropy in nats (SQL's `LN`), L2 of the
//! per-source counts, and NULL on empty input, decided by an exact count.
use crate::physical_common;
use asap_executor::values::Value;
use asap_frontend_sql::{lower_sql, SqlCatalog};
use asap_types::ir::schema::{DataType, Field, Schema};

const ENTROPY: &str = "SELECT -SUM(p * LN(p)) FROM (\
    SELECT COUNT(*) * 1.0 / SUM(COUNT(*)) OVER () AS p FROM flows GROUP BY src_ip)";
const L2: &str = "SELECT SQRT(SUM(CAST(c AS DOUBLE) * CAST(c AS DOUBLE))) FROM (\
    SELECT src_ip, COUNT(*) AS c FROM flows GROUP BY src_ip)";

fn catalog() -> SqlCatalog {
    SqlCatalog::new().with_table(
        "flows",
        Schema::new(vec![Field::plain("src_ip", DataType::Utf8, false)]),
    )
}

fn rows(sources: &[&str]) -> Vec<Vec<Value>> {
    sources
        .iter()
        .map(|s| vec![Value::Utf8((*s).into())])
        .collect()
}

async fn run(sql: &str, sources: &[&str]) -> Option<f64> {
    let root = lower_sql(sql, &catalog()).await.unwrap();
    let result = physical_common::execute_raw_rows(&root, rows(sources));
    match result.as_slice() {
        [row] => match row.as_slice() {
            [Value::Float64(v)] => Some(*v),
            [Value::Null] => None,
            other => panic!("{other:?}"),
        },
        other => panic!("{other:?}"),
    }
}

/// Counts 3 and 1 over four rows: entropy −0.75 ln 0.75 − 0.25 ln 0.25
/// nats; one source gives −0.0; no rows give NULL.
#[tokio::test]
async fn recognized_sql_entropy_executes_in_nats() {
    let expected = -0.75f64 * 0.75f64.ln() - 0.25 * 0.25f64.ln();
    let got = run(ENTROPY, &["a", "a", "a", "b"]).await.unwrap();
    assert!((got - expected).abs() < 1e-12, "{got} vs {expected}");
    let single = run(ENTROPY, &["a", "a"]).await.unwrap();
    assert_eq!(single, 0.0);
    assert!(single.is_sign_negative(), "SQL's -SUM(1 * LN 1) is -0.0");
    assert_eq!(run(ENTROPY, &[]).await, None);
}

/// Counts 2 and 1: L2 √5; no rows give NULL.
#[tokio::test]
async fn recognized_sql_l2_executes_exactly() {
    let got = run(L2, &["a", "a", "b"]).await.unwrap();
    assert!((got - 5f64.sqrt()).abs() < 1e-12, "{got}");
    assert_eq!(run(L2, &[]).await, None);
}

// ── `entropy(col)`: the native aggregate function ─────────────────────────

/// `packets(src Utf8, dst Int64 nullable)`.
fn packets() -> SqlCatalog {
    SqlCatalog::new().with_table(
        "packets",
        Schema::new(vec![
            Field::plain("src", DataType::Utf8, false),
            Field::plain("dst", DataType::Int64, true),
        ]),
    )
}

/// a: ports 80 ×3, 443 ×1; b: port 22 ×2 and one NULL; c: one NULL.
fn packet_rows() -> Vec<Vec<Value>> {
    let row = |src: &str, dst: Option<i64>| {
        vec![
            Value::Utf8(src.into()),
            dst.map_or(Value::Null, Value::Int64),
        ]
    };
    vec![
        row("a", Some(80)),
        row("a", Some(443)),
        row("a", Some(80)),
        row("a", Some(80)),
        row("b", Some(22)),
        row("b", None),
        row("b", Some(22)),
        row("c", None),
    ]
}

/// `(src, entropy)` rows of `sql` over [`packet_rows`].
async fn entropy_per_source(sql: &str) -> Vec<(String, f64)> {
    let root = lower_sql(sql, &packets()).await.unwrap();
    physical_common::execute_raw_rows(&root, packet_rows())
        .into_iter()
        .map(|row| match row.as_slice() {
            [Value::Utf8(src), Value::Float64(h)] => (src.to_string(), *h),
            other => panic!("{other:?}"),
        })
        .collect()
}

/// Bits, per group, NULL values skipped: a = H(0.75, 0.25) = 0.8113 bits;
/// b (one value and a NULL) and c (only a NULL) = 0.
#[tokio::test]
async fn entropy_function_executes_in_bits_per_group() {
    let a = -0.75f64 * 0.75f64.log2() - 0.25 * 0.25f64.log2();
    let got =
        entropy_per_source("SELECT src, entropy(dst) AS h FROM packets GROUP BY src ORDER BY src")
            .await;
    let names: Vec<_> = got.iter().map(|(s, _)| s.as_str()).collect();
    assert_eq!(names, ["a", "b", "c"]);
    assert!((got[0].1 - a).abs() < 1e-12, "{got:?}");
    assert_eq!(got[1].1, 0.0);
    assert_eq!(got[2].1, 0.0);
}

/// `HAVING entropy(dst) < 0.5` keeps the single-valued sources b and c.
#[tokio::test]
async fn entropy_function_having_filters_groups() {
    let got = entropy_per_source(
        "SELECT src, entropy(dst) AS h FROM packets GROUP BY src \
         HAVING entropy(dst) < 0.5 ORDER BY src",
    )
    .await;
    let names: Vec<_> = got.iter().map(|(s, _)| s.as_str()).collect();
    assert_eq!(names, ["b", "c"], "{got:?}");
}

/// Two equally frequent ports: 1 bit. No rows: 0 bits.
#[tokio::test]
async fn ungrouped_entropy_function_executes() {
    let root = lower_sql("SELECT entropy(dst) FROM packets", &packets())
        .await
        .unwrap();
    let rows = |ports: &[i64]| {
        ports
            .iter()
            .map(|p| vec![Value::Utf8("a".into()), Value::Int64(*p)])
            .collect::<Vec<_>>()
    };
    for (ports, expected) in [(&[80i64, 80, 443, 443][..], 1.0), (&[][..], 0.0)] {
        let result = physical_common::execute_raw_rows(&root, rows(ports));
        assert!(
            matches!(result.as_slice(), [row] if matches!(row.as_slice(), [Value::Float64(v)] if (*v - expected).abs() < 1e-12)),
            "{ports:?}: {result:?}"
        );
    }
}
