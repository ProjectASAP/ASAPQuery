// cargo run -p asap-devtools --bin sketch_coverage -- --sample-interval-ms <ms>
//
// Lowers every query in every corpus we have (mirrors `variant_coverage`'s
// corpus list exactly, so the two reports are directly comparable), runs
// Pass 1 of logical ASAP-aware optimization (`pass1_memo`, every summary
// supported) over each query, and
// reports which summary candidates Pass 1 offers for it, plus the fraction of
// lowered queries with at least one.
//
// `--sample-interval-ms <ms>` is the sample interval declared for every
// metric a query reads, which its bare instant selectors look back.

use asap_devtools::corpora::{
    bgp_catalog, dqc_catalog, netflow_catalog, parse_sample_interval, promql_lines, sql_statements,
};
use asap_devtools::{lower_promql_with_sample_interval, SqlCatalog};
use asap_frontend_sql::lower_sql_dialect;
use asap_stage0_memo::memo_of_queries;
use asap_stage1_pass1_per_computation_candidates::pass1_memo;
use asap_types::ir::schema::FieldDataType;
use asap_types::ir::{ASAPOp, Operator, OperatorNode, QueryRoot};
use asap_types::workload::SqlDialect;
use std::collections::BTreeSet;
use std::rc::Rc;

struct CorpusCoverage {
    name: &'static str,
    lowered: usize,
    failed: usize,
    /// Lowered queries Pass 1 rejected.
    rejected: usize,
    /// Per lowered query Pass 1 accepted, the summary candidates it offers.
    summaries: Vec<(String, BTreeSet<String>)>,
}

fn pct(n: usize, total: usize) -> String {
    if total == 0 {
        "n/a".to_string()
    } else {
        format!("{:.1}%", 100.0 * n as f64 / total as f64)
    }
}

/// Run Pass 1 over each of one corpus's already-lowered queries and collect the summary candidates it offers
/// for any of the query's targets.
fn analyze_corpus(
    name: &'static str,
    roots: Vec<(String, Rc<OperatorNode>)>,
    failed: usize,
) -> CorpusCoverage {
    let lowered = roots.len();
    let mut rejected = 0;
    let mut summaries = Vec::new();
    for (id, root) in roots {
        let Ok(memo) = memo_of_queries(
            &[QueryRoot::Operator(root)],
            &[None],
            &Default::default(),
            &[],
        ) else {
            rejected += 1;
            continue;
        };
        let Ok(pass1) = pass1_memo(memo, &[]) else {
            rejected += 1;
            continue;
        };
        // The summary families of the Pass 1 candidates attached to the memo,
        // fused computations (which compute several groups together)
        // excluded. A way to compute a measure that Pass 1 offers but cannot
        // compose into a candidate is not counted.
        let mut offered = BTreeSet::new();
        for candidate in pass1.groups().iter().flat_map(|group| &group.candidates) {
            if candidate.fused_groups.is_empty() {
                summary_family(&candidate.expression.operator, &mut offered);
            }
        }
        summaries.push((id, offered));
    }
    CorpusCoverage {
        name,
        lowered,
        failed,
        rejected,
        summaries,
    }
}

/// Adds the family of the summary `operator` builds, if any, to `families`.
fn summary_family<C>(operator: &Operator<C>, families: &mut BTreeSet<String>) {
    if let Operator::ASAP(
        ASAPOp::SummaryAgg { summary_type, .. }
        | ASAPOp::SummaryTumblingWindowChain { summary_type, .. },
    ) = operator
    {
        if let FieldDataType::Sketch(kind) = summary_type {
            families.insert(format!("{:?}", kind));
        }
    }
}

fn covered(r: &CorpusCoverage) -> usize {
    r.summaries.iter().filter(|(_, s)| !s.is_empty()).count()
}

fn report(r: &CorpusCoverage) {
    println!("--- {} ---", r.name);
    println!(
        "lowered: {}, failed: {}, rejected by Pass 1: {}",
        r.lowered, r.failed, r.rejected
    );
    for (id, offered) in &r.summaries {
        if !offered.is_empty() {
            let offered: Vec<_> = offered.iter().map(String::as_str).collect();
            println!("  {id}: {}", offered.join(", "));
        }
    }
    println!(
        "summary-approximable: {}/{} ({})",
        covered(r),
        r.lowered,
        pct(covered(r), r.lowered)
    );
    println!();
}

#[tokio::main]
async fn main() {
    let interval_ms = parse_sample_interval();
    let mut results = Vec::new();

    // ── PromQL corpora — same set as `variant_coverage` ──
    let promql_corpora: &[(&str, &str)] = &[
        (
            "promql/docs",
            include_str!(
                "../../../asap-frontend-promql/tests/lowering_corpora/promql_corpus/data/promql_corpus_docs.txt"
            ),
        ),
        (
            "promql/testdata",
            include_str!(
                "../../../asap-frontend-promql/tests/lowering_corpora/promql_corpus/data/promql_corpus_testdata.txt"
            ),
        ),
        (
            "promql/o11y_bench",
            include_str!("../../../asap-frontend-promql/tests/lowering_corpora/o11y_bench/data/o11y_bench_promql.txt"),
        ),
        (
            "promql/awesome_alerts",
            include_str!(
                "../../../asap-frontend-promql/tests/lowering_corpora/awesome_prometheus_alerts/data/awesome_prometheus_alerts.txt"
            ),
        ),
    ];
    for (name, corpus) in promql_corpora {
        let mut roots = Vec::new();
        let mut failed = 0;
        for (i, q) in promql_lines(corpus).enumerate() {
            match lower_promql_with_sample_interval(q, interval_ms) {
                Ok(qe) => roots.push((format!("q{i}"), qe)),
                Err(_) => failed += 1,
            }
        }
        results.push(analyze_corpus(name, roots, failed));
    }

    // ── SQL corpora ──
    #[allow(clippy::type_complexity)]
    let sql_corpora: &[(&str, &str, fn() -> SqlCatalog, SqlDialect)] = &[
        (
            "sql/dqc_packet_trace",
            include_str!("../../../asap-frontend-sql/tests/lowering_corpora/packet_trace/data/synthetic_packet_trace_queries.sql"),
            dqc_catalog,
            SqlDialect::DataFusionSQL,
        ),
        (
            "sql/netflow",
            include_str!("../../../asap-frontend-sql/tests/lowering_corpora/netflow/data/netflow.sql"),
            netflow_catalog,
            SqlDialect::DataFusionSQL,
        ),
        (
            "sql/bgp_analytics",
            include_str!("../../../asap-frontend-sql/tests/lowering_corpora/bgp_analytics/data/bgp_analytics.sql"),
            bgp_catalog,
            SqlDialect::ClickhouseSQL,
        ),
    ];
    for (name, corpus, catalog_fn, dialect) in sql_corpora {
        let catalog = catalog_fn();
        let mut roots = Vec::new();
        let mut failed = 0;
        for (i, q) in sql_statements(corpus).into_iter().enumerate() {
            match lower_sql_dialect(&q, &catalog, dialect.clone()).await {
                Ok(qe) => roots.push((format!("q{i}"), qe)),
                Err(_) => failed += 1,
            }
        }
        results.push(analyze_corpus(name, roots, failed));
    }

    for r in &results {
        report(r);
    }

    let total_lowered: usize = results.iter().map(|r| r.lowered).sum();
    let total_failed: usize = results.iter().map(|r| r.failed).sum();
    let total_rejected: usize = results.iter().map(|r| r.rejected).sum();
    let total_covered: usize = results.iter().map(covered).sum();

    println!("=== global ===");
    println!(
        "total lowered: {total_lowered}, total failed: {total_failed}, rejected by Pass 1: {total_rejected}"
    );
    println!(
        "summary-approximable: {total_covered}/{total_lowered} ({})",
        pct(total_covered, total_lowered)
    );
}
