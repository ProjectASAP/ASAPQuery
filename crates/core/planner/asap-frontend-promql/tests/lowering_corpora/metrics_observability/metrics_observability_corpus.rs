//! Lowers every query of the metrics-observability corpus through the PromQL
//! frontend.
//!
//! The corpus is the `*.txt` files next to this test, one deduplicated query
//! per line, written by `tools/planner/metrics_observability/extract_promql.py`
//! from public dashboards, rules and query logs (see that folder's README).
//!
//! We lower, we do not execute. Every query must return `Ok` or a clean
//! error; a panic fails the test and names the query. The extractor keeps
//! Grafana variable entries (`label_values(...)`, `$var`), which are not
//! standalone PromQL, so those are counted apart. Each file's counts are
//! pinned in `EXPECTED`: a query that stops lowering, or starts to, changes
//! them, and the PR that changes them updates the table.

use std::collections::BTreeMap;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::Path;

use asap_frontend_promql::PromqlError as LoweringError;
#[path = "../../support.rs"]
mod support;
use asap_types::accuracy::AccuracyTarget;

/// The lowering error of a selector with no metric name (`{job="a"}`).
const NO_METRIC_NAME: &str = "selector without one exact metric name";

#[derive(Default, Debug, PartialEq, Eq, Clone, Copy)]
struct Tally {
    lowered: usize,
    /// A Grafana variable or template entry: not standalone PromQL.
    template: usize,
    /// A selector names no metric; a `Source::TimeSeries` names exactly one.
    no_metric_name: usize,
    /// Parsed, but a feature the frontend does not lower.
    rejected: usize,
    /// The parser refused it.
    unparseable: usize,
}

const fn tally(
    lowered: usize,
    template: usize,
    no_metric_name: usize,
    rejected: usize,
    unparseable: usize,
) -> Tally {
    Tally {
        lowered,
        template,
        no_metric_name,
        rejected,
        unparseable,
    }
}

/// Each corpus file's counts today. The frontend rejections (25) are 15
/// `__name__` matchers other than equality, 9 group or match labels the
/// selector's schema lacks and 1 bare string literal. Most parser refusals
/// are truncated or ill-typed in the source (an unclosed parenthesis, a range
/// over a function result).
const EXPECTED: [(&str, Tally); 9] = [
    ("cluster_monitoring_dashboards.txt", tally(7, 498, 0, 0, 1)),
    ("cluster_monitoring_logs.txt", tally(211, 6, 0, 1, 0)),
    ("cluster_monitoring_rules.txt", tally(274, 6, 0, 1, 104)),
    ("generated_query_logs.txt", tally(124, 1, 0, 0, 3)),
    ("grafana_dashboards.txt", tally(6, 513, 0, 0, 3)),
    ("kubernetes_mixin_alerts.txt", tally(59, 1, 0, 0, 0)),
    ("kubernetes_mixin_dashboards.txt", tally(1, 415, 0, 0, 0)),
    ("kubernetes_mixin_rules.txt", tally(62, 8, 0, 1, 0)),
    ("promset.txt", tally(2260, 127, 31, 22, 386)),
];

fn is_template(query: &str) -> bool {
    query.contains('$') || query.contains("label_values(") || query.contains("[[")
}

/// Each corpus file's queries (non-blank lines that are not `#` comments).
fn corpus() -> BTreeMap<String, Vec<String>> {
    let dir =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/lowering_corpora/metrics_observability");
    let mut files = BTreeMap::new();
    for entry in std::fs::read_dir(&dir).expect("the corpus folder") {
        let path = entry.expect("a corpus entry").path();
        if path.extension().is_some_and(|e| e == "txt") {
            let text = std::fs::read_to_string(&path).expect("a corpus file");
            let queries = text
                .lines()
                .map(str::trim)
                .filter(|l| !l.is_empty() && !l.starts_with('#'))
                .map(String::from)
                .collect();
            files.insert(
                path.file_name().unwrap().to_string_lossy().into_owned(),
                queries,
            );
        }
    }
    files
}

#[test]
fn every_metrics_observability_query_lowers_or_fails_cleanly() {
    let mut actual = BTreeMap::new();
    let mut panicked = Vec::new();
    for (file, queries) in corpus() {
        let mut t = Tally::default();
        for q in &queries {
            if is_template(q) {
                t.template += 1;
                continue;
            }
            let lowered = catch_unwind(AssertUnwindSafe(|| {
                asap_frontend_promql::lower_promql_query_workload(&support::workload(
                    q,
                    AccuracyTarget::exact(),
                ))
            }));
            match lowered {
                Err(_) => panicked.push(format!("{file}: {q}")),
                Ok(Ok(_)) => t.lowered += 1,
                Ok(Err(LoweringError::Parse(_))) => t.unparseable += 1,
                Ok(Err(e)) if e.to_string().contains(NO_METRIC_NAME) => t.no_metric_name += 1,
                Ok(Err(_)) => t.rejected += 1,
            }
        }
        actual.insert(file, t);
    }

    assert!(
        panicked.is_empty(),
        "lowering panicked on {} queries:\n{}",
        panicked.len(),
        panicked.join("\n")
    );
    let expected: BTreeMap<String, Tally> =
        EXPECTED.iter().map(|(f, t)| (f.to_string(), *t)).collect();
    assert_eq!(
        actual, expected,
        "a corpus file's counts changed; update EXPECTED"
    );
}
