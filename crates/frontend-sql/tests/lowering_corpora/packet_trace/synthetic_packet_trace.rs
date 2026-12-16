//! Real-world **SQL** conformance over the DQC synthetic-packet-trace
//! evaluation queries.
//!
//! Source: the `metrics.py` fidelity benchmark for synthetic network-trace
//! generation — every registered evaluation query (`eval_metrics`), grouped as
//! packet level (29), flow level stateless (21), flow level stateful (20) = 70
//! queries (`tests/data/synthetic_packet_trace_queries.sql`). Each is run on a
//! real trace and a synthetic trace and the two result sets are compared to
//! score fidelity; here we only *lower* them.
//!
//! This is the SQL counterpart of `awesome_prometheus_alerts.rs`: a real-world
//! query corpus that pins the front end against regressions. Two guarantees:
//!   1. **Totality** — every query returns `Ok` or a clean `LoweringError`,
//!      never panics.
//!   2. **Coverage ratchet** — 61 queries lower; nine composite
//!      COUNT(DISTINCT) queries are rejected because the IR cannot represent
//!      tuple cardinality. Successful lowering must not silently drop keys.
//!
//! Schema: `packets(srcip, dstip, srcport, dstport, proto, time, pkt_len)`;
//! flow / 5-tuple = `(srcip, dstip, srcport, dstport, proto)`.

use asap_types::ir::Slot;
use std::rc::Rc;

use asap_frontend_sql::{lower_sql, SqlCatalog, SqlError as LoweringError};
use asap_types::ir::operator::{AggIntent, GroupKeys};
use asap_types::ir::schema::{DataType, Field, Schema};
use asap_types::ir::{NonASAPOp, OperatorNode};

const CORPUS: &str = include_str!("data/synthetic_packet_trace_queries.sql");

fn col(name: &str, dtype: DataType) -> Field {
    Field::plain(name, dtype, false)
}

/// `packets(srcip, dstip, srcport, dstport, proto, time, pkt_len)`. IPs and
/// proto are strings; ports and length are integers; `time` is a float epoch
/// (the stateful queries do `MAX(time) - MIN(time)` / `time - LAG(time)` and
/// divide bytes by it, so it must be numeric, not a `Timestamp`).
fn catalog() -> SqlCatalog {
    SqlCatalog::new().with_table(
        "packets",
        Schema::new(vec![
            col("srcip", DataType::Utf8),
            col("dstip", DataType::Utf8),
            col("srcport", DataType::Int64),
            col("dstport", DataType::Int64),
            col("proto", DataType::Utf8),
            col("time", DataType::Float64),
            col("pkt_len", DataType::Int64),
        ]),
    )
}

/// The corpus statements. Comment (`#` / `--`) and blank lines are stripped
/// **before** splitting on `;` — the descriptions contain semicolons
/// (e.g. "> 1 packet; zero duration"), so splitting first would fragment them.
fn queries() -> Vec<String> {
    let sql: String = CORPUS
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with("--") && !l.starts_with('#'))
        .collect::<Vec<_>>()
        .join("\n");
    sql.split(';')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect()
}

// ── DAG helpers ──────────────────────────────────────────────────────────────

/// The operator of a front-end node: a front-end DAG never holds an ASAP node.
fn op(node: &OperatorNode) -> &NonASAPOp {
    node.expect_non_asap()
}

/// Every `AggIntent` in the DAG, root-to-leaf (every reachable node —
/// `AggIntent` only ever lives in `Aggregate.measures`).
fn intents(e: &Rc<OperatorNode>) -> Vec<AggIntent> {
    OperatorNode::reachable(e)
        .iter()
        .filter_map(|node| match op(node) {
            NonASAPOp::Aggregate { measures, .. } => Some(
                measures
                    .iter()
                    .map(|m| m.expect_value().clone())
                    .collect::<Vec<_>>(),
            ),
            _ => None,
        })
        .flatten()
        .collect()
}

/// The first `Aggregate`'s `(by, measures)` along the single-child spine. SQL
/// never lowers to `Reduction::PerEntity` (it has no per-series concept), so
/// `expect_reduce()` here is a safe, load-bearing assumption for these tests.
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
        | NonASAPOp::SQLWindowFunc { child, .. }
        | NonASAPOp::PromqlSubquery { child, .. } => first_aggregate(child),
        _ => None,
    }
}

/// Whether a `SQLWindowFunc` (analytic `OVER (…)`) node appears anywhere.
fn has_window_func(node: &OperatorNode) -> bool {
    match op(node) {
        NonASAPOp::SQLWindowFunc { .. } => true,
        NonASAPOp::Project { child, .. }
        | NonASAPOp::Filter { child, .. }
        | NonASAPOp::Aggregate { child, .. }
        | NonASAPOp::Dedup { child, .. }
        | NonASAPOp::Sort { child, .. }
        | NonASAPOp::Limit { child, .. }
        | NonASAPOp::PromqlSubquery { child, .. } => has_window_func(child),
        _ => false,
    }
}

async fn lower(q: &str) -> Rc<OperatorNode> {
    lower_sql(q, &catalog())
        .await
        .unwrap_or_else(|e| panic!("expected {q:?} to lower, got error: {e}"))
}

// ── corpus-wide invariant ─────────────────────────────────────────────────────

#[derive(Default, Debug)]
struct Tally {
    lowered: usize,
    rejected: usize,
    unparseable: usize,
}

#[tokio::test]
async fn corpus_lowering_covers_every_query() {
    let cat = catalog();
    let mut t = Tally::default();
    for q in queries() {
        // A panic here (not an `Err`) fails the test — the totality guarantee.
        match lower_sql(&q, &cat).await {
            Ok(_) => t.lowered += 1,
            // DataFusion surfaces parse/plan failures as `DataFusion(_)`.
            Err(LoweringError::DataFusion(_)) => t.unparseable += 1,
            Err(error) => panic!("unexpected lowering failure for {q}: {error}"),
        }
    }
    eprintln!("synthetic-packet-trace SQL corpus: {t:?}");

    // The document enumerates exactly 70 queries.
    assert_eq!(t.total(), 70, "expected 70 DQC queries, got {t:?}");

    // Parse/plan every one — the front end accepts 100% of the benchmark SQL.
    assert_eq!(
        t.unparseable, 0,
        "some DQC queries failed to parse/plan: {t:?}"
    );

    // The nine tuple counts lower since `COUNT(DISTINCT a, b, ...)` became
    // a multi-column `AggIntent::Cardinality`.
    assert_eq!(t.rejected, 0, "no query is rejected: {t:?}");
    assert_eq!(t.lowered, 70, "SQL lowering coverage changed: {t:?}");
}

impl Tally {
    fn total(&self) -> usize {
        self.lowered + self.rejected + self.unparseable
    }
}

// ── shape tests (verbatim corpus queries) ─────────────────────────────────────

#[tokio::test]
async fn packet_count_is_count_intent() {
    // P-COUNT — `SELECT COUNT(*) FROM packets`.
    let qe = lower("SELECT COUNT(*) AS total_packets FROM packets").await;
    let (by, measures) = first_aggregate(&qe).expect("expected an Aggregate");
    assert!(by.is_empty(), "global count has no grouping");
    assert!(matches!(
        measures.as_slice(),
        [Slot::Value(AggIntent::Count)]
    ));
}

#[tokio::test]
async fn distinct_source_ips_is_cardinality() {
    // P-SRCIP-CD — `COUNT(DISTINCT srcip)` → the `Cardinality` intent.
    let qe = lower("SELECT COUNT(DISTINCT srcip) AS n_src_ips FROM packets").await;
    let (_, measures) = first_aggregate(&qe).expect("expected an Aggregate");
    assert!(matches!(
        measures.as_slice(),
        [Slot::Value(AggIntent::Cardinality { .. })]
    ));
}

#[tokio::test]
async fn multi_arg_count_distinct_flow_counts_the_whole_tuple() {
    // Every leg of the distinct 5-tuple reaches the intent, in argument order —
    // the whole flow identity is counted, not its first column.
    let qe = lower(
        "SELECT srcport, COUNT(DISTINCT srcip, dstip, srcport, dstport, proto) AS n \
         FROM packets GROUP BY srcport ORDER BY n DESC",
    )
    .await;
    let (_, measures) = first_aggregate(&qe).expect("expected an Aggregate");
    let [Slot::Value(AggIntent::Cardinality { cols, .. })] = measures.as_slice() else {
        panic!("expected one Cardinality measure, got {measures:?}");
    };
    assert_eq!(cols, &[0, 1, 2, 3, 4]);
}

#[tokio::test]
async fn five_tuple_flow_group_by_binds_five_keys() {
    // FT-PKT — packets per 5-tuple flow. GROUP BY of the whole flow → five
    // positional group keys with a plain `Count`.
    let qe = lower(
        "SELECT srcip, dstip, srcport, dstport, proto, COUNT(*) AS pkts \
         FROM packets GROUP BY srcip, dstip, srcport, dstport, proto ORDER BY pkts DESC",
    )
    .await;
    let (by, measures) = first_aggregate(&qe).expect("expected an Aggregate");
    assert_eq!(by.len(), 5, "grouped by the 5-tuple");
    assert!(matches!(
        measures.as_slice(),
        [Slot::Value(AggIntent::Count)]
    ));
}

#[tokio::test]
async fn bytes_per_source_ip_is_sum() {
    // SI-BYTE — `SUM(pkt_len)` per source IP.
    let qe = lower("SELECT srcip, SUM(pkt_len) AS bytes FROM packets GROUP BY srcip").await;
    let (by, measures) = first_aggregate(&qe).expect("expected an Aggregate");
    assert_eq!(by.len(), 1);
    assert!(matches!(
        measures.as_slice(),
        [Slot::Value(AggIntent::Sum { .. })]
    ));
}

#[tokio::test]
async fn stateful_interarrival_uses_a_window_function() {
    // SI-AINT — the inter-arrival CTE uses `LAG(time) OVER (PARTITION BY srcip
    // ORDER BY time)`, which lowers to an analytic `SQLWindowFunc` node.
    let qe = lower(
        "WITH gaps AS (\
            SELECT srcip, time - LAG(time) OVER (PARTITION BY srcip ORDER BY time) AS gap \
            FROM packets\
         ) \
         SELECT srcip, AVG(gap) AS avg_interval \
         FROM gaps GROUP BY srcip HAVING COUNT(*) > 10 ORDER BY avg_interval DESC",
    )
    .await;
    assert!(
        has_window_func(&qe),
        "the LAG(...) OVER (...) inter-arrival gap must lower to a SQLWindowFunc, got {qe:?}"
    );
}

#[tokio::test]
async fn stddev_pop_of_gaps_is_population_stddev() {
    // SI-SINT — `STDDEV_POP(gap)` over the inter-arrival CTE → population stddev.
    let qe = lower(
        "WITH gaps AS (\
            SELECT srcip, time - LAG(time) OVER (PARTITION BY srcip ORDER BY time) AS gap \
            FROM packets\
         ) \
         SELECT srcip, STDDEV_POP(gap) AS std_iat FROM gaps WHERE gap IS NOT NULL GROUP BY srcip",
    )
    .await;
    assert!(
        intents(&qe).iter().any(|i| matches!(
            i,
            AggIntent::StdDev {
                population: true,
                ..
            }
        )),
        "STDDEV_POP must lower to a population StdDev intent, got {:?}",
        intents(&qe)
    );
}
