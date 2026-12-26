//! Lowers every query of the metrics-observability corpus through the PromQL
//! frontend.
//!
//! The corpus is the `*.txt` files next to this test, one deduplicated query
//! per line, written by `tools/planner/metrics_observability/extract_promql.py`
//! from public dashboards, rules and query logs (see that folder's README).
//!
//! We lower, we do not execute. Every query must return `Ok` or a clean
//! error and never panic. The extractor keeps Grafana variable entries
//! (`label_values(...)`, `$var`), which are not standalone PromQL, so those
//! are counted apart. The counts below are a tripwire: a query that stops
//! lowering lowers the `lowered` count and fails the test; a change that
//! lowers more queries raises it, and the floor is raised in the same PR.

use std::collections::BTreeMap;
use std::path::Path;

use asap_frontend_promql::PromqlError as LoweringError;
#[path = "../../support.rs"]
mod support;
use asap_types::accuracy::AccuracyTarget;

/// The lowering error of a selector with no metric name (`{job="a"}`).
const NO_METRIC_NAME: &str = "selector without one exact metric name";

#[derive(Default, Debug)]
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

impl Tally {
    fn total(&self) -> usize {
        self.lowered + self.template + self.no_metric_name + self.rejected + self.unparseable
    }
}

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
    let mut all = Tally::default();
    for (file, queries) in corpus() {
        let mut t = Tally::default();
        for q in &queries {
            if is_template(q) {
                t.template += 1;
                continue;
            }
            match asap_frontend_promql::lower_promql_query_workload(&support::workload(
                q,
                AccuracyTarget::exact(),
            )) {
                Ok(_) => t.lowered += 1,
                Err(LoweringError::Parse(_)) => t.unparseable += 1,
                Err(e) if e.to_string().contains(NO_METRIC_NAME) => t.no_metric_name += 1,
                Err(_) => t.rejected += 1,
            }
        }
        eprintln!("{file}: {t:?}");
        all.lowered += t.lowered;
        all.template += t.template;
        all.no_metric_name += t.no_metric_name;
        all.rejected += t.rejected;
        all.unparseable += t.unparseable;
    }
    eprintln!("all: {all:?}");

    assert_eq!(all.total(), TOTAL, "corpus size changed: {all:?}");
    assert!(
        all.lowered >= LOWERED,
        "lowering coverage regressed: {all:?}"
    );
}

/// Queries in the corpus (9 files).
const TOTAL: usize = 5132;
/// Queries that lower today. Of the other 2128: 1575 Grafana variable or
/// template entries, 497 the parser refuses (most are truncated or ill-typed
/// in the source: an unclosed parenthesis, a range over a function result),
/// 31 selectors with no metric name and 25 rejected by the frontend (15
/// `__name__` matchers other than equality, 9 group or match labels the
/// selector's schema lacks, 1 bare string literal).
const LOWERED: usize = 3004;
