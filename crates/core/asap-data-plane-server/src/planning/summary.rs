//! A selected plan in a few lines for a person: what `asapdb plan` prints.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;

use anyhow::Context;
use asap_executor::planner::ir::operator::asap::ASAPOp;
use asap_executor::planner::ir::operator::node::Operator;
use asap_executor::planner::ir::schema::{Field, FieldDataType, Schema, PROMQL_SERIES_IDENTITY};
use asap_executor::planner::plan::physical_asap_dag::PhysicalASAPDAGNode;
use asap_executor::planner::plan::Lifetime;
use asap_executor::planner::summary_type::ExactKind;
use asap_planner::{
    IngestionRefresh, InstallablePlan, MaterializedView, MaterializedViewRefresh, PhysicalASAPDAG,
    PhysicalASAPNodeId, SelectedPlanReport, SketchAlgorithm, ViewRetention,
};
use asap_storage_engine::scanned_metrics;

/// What `plan` keeps and how it answers each query, with Stage 3's `report`
/// of its cost and of the facts it assumed.
pub fn plan_summary(plan: &InstallablePlan, report: &SelectedPlanReport) -> anyhow::Result<String> {
    let dag = &plan.dag;
    let mut out = String::new();
    let views = dag.materialized_views()?;
    let is_view = |id| views.iter().any(|view| view.node_id == id);
    writeln!(out, "stored views: {}", views.len())?;
    for view in &views {
        let id = view.node_id;
        let usage = report
            .predicted_usage
            .per_node
            .iter()
            .find(|usage| usage.node_id == id)
            .with_context(|| format!("the report has no view {id}"))?;
        let (views_read, metrics) = reads(dag, id, is_view);
        let kept = match view.retention() {
            ViewRetention::BackFromNewestEvaluationMs(ms) => format!("stored for {}", seconds(ms)),
            ViewRetention::UntilPlanRemoved => "stored until the plan changes".to_owned(),
        };
        writeln!(
            out,
            "  view {id}: computed from {} {}, {kept}, {:.1} MB in memory",
            source_names(views_read.iter().map(|id| format!("view {id}")), &metrics),
            refresh(dag, view),
            megabytes(usage.average_memory_bytes),
        )?;
    }
    writeln!(out, "\nqueries: {}", plan.query_texts.len())?;
    for (query, from) in plan
        .query_texts
        .iter()
        .zip(query_sources(dag, &BTreeSet::new())?)
    {
        writeln!(out, "  {query}\n    from {from}")?;
    }
    let usage = &report.predicted_usage;
    // Under cost models 2 and 3 a plan has no cost, only its usage.
    let cost = report.cost_per_second.map_or(String::new(), |cost| {
        format!("{cost:.2} per second (a number for comparing plans); ")
    });
    writeln!(
        out,
        "\npredicted cost: {cost}{:.3} CPU cores, {:.1} MB of memory at the peak, \
         {:.1} MB on disk",
        usage.cpu_core_seconds_per_second,
        megabytes(usage.peak_memory_bytes as f64),
        megabytes(usage.disk_bytes as f64),
    )?;
    for fact in &report.assumed_data_facts {
        writeln!(out, "\n{fact}")?;
    }
    Ok(out)
}

/// Something that an answer is computed from.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum AnswerSource {
    /// A view, or a summary built at query time directly over raw samples.
    Node(PhysicalASAPNodeId),
    /// The metric whose raw samples are read without such a summary.
    RawSamples(String),
}

/// The text for each query on where its answer comes from, in root order: the
/// views, the summaries built at query time and the raw samples that it reads,
/// and how many other queries share each of them. `asapdb plan` prints the
/// texts, and a running server's status has them. A collector sends
/// `collector_views`; AsapDB computes the other views.
pub(crate) fn query_sources(
    dag: &PhysicalASAPDAG,
    collector_views: &BTreeSet<PhysicalASAPNodeId>,
) -> anyhow::Result<Vec<String>> {
    let views = dag.materialized_views()?;
    let is_view = |id| views.iter().any(|view| view.node_id == id);
    let describe = |source: &AnswerSource| {
        let id = match source {
            AnswerSource::RawSamples(metric) => return format!("raw samples of {metric}"),
            AnswerSource::Node(id) => *id,
        };
        let summary = summary_name(&node(dag, id).output_schema);
        let (views_read, metrics) = reads(dag, id, is_view);
        let input = source_names(views_read.iter().map(|id| format!("view {id}")), &metrics);
        let Some(view) = views.iter().find(|view| view.node_id == id) else {
            return format!("{summary}, built at query time from {input}");
        };
        let when = refresh(dag, view);
        if collector_views.contains(&id) {
            return format!("view {id}: {summary}, received from the collector {when}");
        }
        let ahead = match view.refresh() {
            MaterializedViewRefresh::OnFirstRead => "",
            _ => "ahead of time ",
        };
        format!("view {id}: {summary}, computed {ahead}{when} from {input}")
    };
    let queries: Vec<_> = dag
        .roots
        .iter()
        .map(|&root| answer_sources(dag, root))
        .collect();
    let text = |query: &BTreeMap<AnswerSource, BTreeSet<_>>| {
        let texts = query.iter().map(|(source, kept)| {
            // The queries that share `source`, with `query` itself. Another
            // query may build a summary from the raw samples that this one
            // reads, so all its kept nodes count for raw samples.
            let sharing = queries.iter().filter(|other| match source {
                AnswerSource::RawSamples(_) => other.values().any(|other| !other.is_disjoint(kept)),
                AnswerSource::Node(_) => {
                    let other = other.get(source);
                    other.is_some_and(|other| !other.is_disjoint(kept))
                }
            });
            let shared = match sharing.count() {
                1 => String::new(),
                2 => ", shared with 1 other query".to_owned(),
                queries => format!(", shared with {} other queries", queries - 1),
            };
            describe(source) + &shared
        });
        match query.is_empty() {
            true => "no stored data".to_owned(),
            false => texts.collect::<Vec<_>>().join("; "),
        }
    };
    Ok(queries.iter().map(text).collect())
}

/// What the answer `root` is computed from. With each source, the nodes from
/// it up to `root` whose output is kept for other queries: two queries share a
/// source when they read it through one of the same nodes.
fn answer_sources(
    dag: &PhysicalASAPDAG,
    root: PhysicalASAPNodeId,
) -> BTreeMap<AnswerSource, BTreeSet<PhysicalASAPNodeId>> {
    let mut sources: BTreeMap<_, BTreeSet<_>> = BTreeMap::new();
    // Each node to visit, with the lowest summary built above it and the kept
    // nodes above it. Equal queries have one root, which is computed once.
    let mut pending = vec![(root, None, BTreeSet::from([root]))];
    while let Some((id, mut build, mut kept)) = pending.pop() {
        let node = node(dag, id);
        if node.is_view() || matches!(node.lifetime, Lifetime::OneEvaluation(_)) {
            kept.insert(id);
        }
        if node.is_view() {
            sources
                .entry(AnswerSource::Node(id))
                .or_default()
                .extend(kept);
            continue;
        }
        if matches!(
            node.payload,
            Operator::ASAP(ASAPOp::SummaryAgg { .. } | ASAPOp::SummaryTumblingWindowChain { .. })
        ) {
            build = Some(id);
        }
        for metric in scanned_metrics([node]) {
            let source = build.map_or(AnswerSource::RawSamples(metric), AnswerSource::Node);
            sources.entry(source).or_default().extend(&kept);
        }
        for edge in dag.edges.iter().filter(|edge| edge.consumer == id) {
            pending.push((edge.producer, build, kept.clone()));
        }
    }
    sources
}

fn node(dag: &PhysicalASAPDAG, id: PhysicalASAPNodeId) -> &PhysicalASAPDAGNode {
    let node = dag.nodes.iter().find(|node| node.id == id);
    node.expect("a validated plan has the node of every root and edge")
}

/// What the rows of `schema` hold, and for which labels: `DDSketch by
/// (region)`, or `sum per series`.
fn summary_name(schema: &Schema) -> String {
    let is_plain = |field: &&Field| matches!(field.dtype, FieldDataType::Plain(_));
    let state = schema.fields.iter().find(|field| !is_plain(field));
    let summary = match state.map(|field| &field.dtype) {
        Some(FieldDataType::Sketch(algorithm)) => match algorithm {
            SketchAlgorithm::KLL => "KLL sketch".to_owned(),
            SketchAlgorithm::HLL | SketchAlgorithm::HLLHip => "HyperLogLog sketch".to_owned(),
            SketchAlgorithm::KMV => "KMV sketch".to_owned(),
            SketchAlgorithm::CountMinSketch => "Count-Min sketch".to_owned(),
            SketchAlgorithm::CountMinSketchWithHeap => "Count-Min sketch with heap".to_owned(),
            SketchAlgorithm::CountSketch => "Count sketch".to_owned(),
            SketchAlgorithm::CountSketchWithHeap => "Count sketch with heap".to_owned(),
            SketchAlgorithm::UnivMon => "UnivMon sketch".to_owned(),
            other => format!("{other:?}"),
        },
        Some(FieldDataType::ExactAggregate(kind, _)) => match kind {
            ExactKind::Sum => "sum",
            ExactKind::Count => "count",
            ExactKind::Min => "minimum",
            ExactKind::Max => "maximum",
            ExactKind::Avg => "average",
            ExactKind::Counter => "counter increase",
            ExactKind::IRate => "last two samples",
            ExactKind::Last | ExactKind::LastOrStaleMarker => "last sample",
        }
        .to_owned(),
        Some(_) => "summary".to_owned(),
        // A view of finished values, whose columns are not all labels.
        None => return "values".to_owned(),
    };
    let time = schema.time_index.map(|index| &schema.fields[index].name);
    let labels = schema
        .fields
        .iter()
        .filter(is_plain)
        .map(|field| &field.name);
    let labels: Vec<&str> = labels
        .filter(|name| Some(*name) != time)
        .map(String::as_str)
        .collect();
    if labels.contains(&PROMQL_SERIES_IDENTITY) {
        format!("{summary} per series")
    } else if labels.is_empty() {
        format!("{summary} over all series")
    } else {
        format!("{summary} by ({})", labels.join(", "))
    }
}

/// The views that `node` reads directly and the metrics that it scans: found
/// from it down, not past a node for which `is_view` holds.
fn reads(
    dag: &PhysicalASAPDAG,
    node: PhysicalASAPNodeId,
    is_view: impl Fn(PhysicalASAPNodeId) -> bool,
) -> (BTreeSet<PhysicalASAPNodeId>, BTreeSet<String>) {
    let (mut views, mut metrics) = (BTreeSet::new(), BTreeSet::new());
    let mut above = vec![node];
    while let Some(id) = above.pop() {
        metrics.extend(scanned_metrics(
            dag.nodes.iter().filter(|node| node.id == id),
        ));
        for edge in dag.edges.iter().filter(|edge| edge.consumer == id) {
            if is_view(edge.producer) {
                views.insert(edge.producer);
            } else {
                above.push(edge.producer);
            }
        }
    }
    (views, metrics)
}

fn source_names(views: impl Iterator<Item = String>, metrics: &BTreeSet<String>) -> String {
    let metrics = metrics
        .iter()
        .map(|metric| format!("raw samples of {metric}"));
    views.chain(metrics).collect::<Vec<_>>().join(", ")
}

/// When `view` is computed.
fn refresh(dag: &PhysicalASAPDAG, view: &MaterializedView) -> String {
    match dag.ingestion_refresh(view.node_id) {
        _ if view.refresh() == MaterializedViewRefresh::OnFirstRead => "when first read".to_owned(),
        IngestionRefresh::Periodic(window) => format!("every {}", seconds(window.width_ms)),
        IngestionRefresh::Once(_) => "once".to_owned(),
        IngestionRefresh::NoWindow => "over all samples".to_owned(),
    }
}

fn seconds(ms: u64) -> String {
    format!("{} s", ms as f64 / 1_000.0)
}

fn megabytes(bytes: f64) -> f64 {
    bytes / 1e6
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::planning::{plan_workload, DeploymentInputs};

    /// The summary names each view, what answers each query, the cost and
    /// the facts the planner assumed.
    #[test]
    fn the_summary_names_views_queries_cost_and_assumptions() {
        let workload = serde_json::from_str(include_str!(
            "../../../../../asap-integration-tests/tests/workloads/sketch-plan-quantile-single.json"
        ))
        .unwrap();
        let (plan, report) = plan_workload(&workload, &DeploymentInputs::default()).unwrap();
        let summary = plan_summary(&plan, &report).unwrap();
        for expected in [
            "stored views: 2\n  view 1: computed from raw samples of data every ",
            "  view 2: computed from view 1 every ",
            "queries: 1\n  quantile_over_time(0.99, data[5m])\n    from view 1: DDSketch per series, \
             computed ahead of time every ",
            "; view 2: DDSketch per series, computed ahead of time every 60 s from view 1\n",
            "predicted cost: ",
            "\nassumed data fact: source data declares no column_magnitudes",
        ] {
            assert!(summary.contains(expected), "no {expected:?} in\n{summary}");
        }
    }

    /// The sources of `queries` over the gauges `g` and `h`, asked every 10 s.
    fn sources_of(queries: &[&str]) -> Vec<String> {
        let queries = queries.iter().map(|query| {
            serde_json::json!({
                "query": query,
                "demand": {"fixed_interval_at": {"interval": 10000, "evaluation_phase": 0}},
                "requirements": {"accuracy": {"max_error": 0.01, "failure_probability": 0.01,
                    "accuracy_metric": "relative"}},
                "predictability": {"predictable": {"known_at": null}},
            })
        });
        let gauge = serde_json::json!({"series_count": 27000, "sample_interval": 1000,
            "metric_type": "gauge", "distinct_values_per_label": {"region": 30},
            "column_signs": {"value": "non_negative"},
            "column_magnitudes": {"value": {"min_abs": 1.0, "max_abs": 1000.0}}});
        sources_of_workload(serde_json::json!({
            "query_workload": {"language": "promql",
                "repeating_queries": queries.collect::<Vec<_>>()},
            "data_workload": {"arrival": {"ingesting": {"rows_per_second": 54000.0}},
                "sources": {"g": gauge, "h": gauge}},
        }))
    }

    fn sources_of_workload(workload: serde_json::Value) -> Vec<String> {
        let workload = serde_json::from_value(workload).unwrap();
        let (plan, _) = plan_workload(&workload, &DeploymentInputs::default()).unwrap();
        query_sources(&plan.dag, &BTreeSet::new()).unwrap()
    }

    /// Quantiles of the same samples read one sketch, and each says so.
    #[test]
    fn queries_that_share_a_sketch_say_so() {
        let quantiles = [0.99, 0.95, 0.5].map(|q| format!("quantile by (region) ({q}, g)"));
        let shared = "DDSketch by (region), built at query time from raw samples of g, \
                      shared with 2 other queries";
        assert_eq!(
            sources_of(&quantiles.each_ref().map(|q| q.as_str())),
            [shared; 3]
        );
    }

    /// The plan keeps a step above the summary for two queries, so they also
    /// share the summary: that of the requests, not that of the errors.
    #[test]
    fn queries_that_share_a_later_step_say_so() {
        let sources = sources_of_workload(
            serde_json::from_str(include_str!(
                "../../../../../asap-integration-tests/tests/workloads/complex-shapes.json"
            ))
            .unwrap(),
        );
        let requests = "counter increase per series, built at query time from raw samples of \
                        http_requests_total, shared with 1 other query";
        let errors = "counter increase per series, built at query time from raw samples of \
                      http_errors_total";
        // `topk(3, increase(http_requests_total[10m]))`, and the ratio of the
        // errors' increase to the requests'.
        assert_eq!(sources[3], requests);
        assert_eq!(sources[6], format!("{requests}; {errors}"));
    }

    /// Queries also share what is computed from raw samples without a summary.
    #[test]
    fn queries_that_share_raw_samples_say_so() {
        let sum = "sum by (job) (g)";
        let shared = "raw samples of g, shared with 1 other query";
        assert_eq!(
            sources_of(&[sum, "sum by (job) (g) / sum by (job) (h)"]),
            [shared, &format!("{shared}; raw samples of h")]
        );
        assert_eq!(sources_of(&[sum, sum]), [shared; 2]);
        // Two queries build a sketch from the same samples.
        let sketch = "DDSketch by (region), built at query time from raw samples of g, \
                      shared with 1 other query";
        let raw = "raw samples of g, shared with 3 other queries";
        let quantiles = [
            "quantile by (region) (0.9, g)",
            "quantile by (region) (0.5, g)",
        ];
        assert_eq!(
            sources_of(&[quantiles[0], quantiles[1], "sum by (region) (g)", "sum(g)"]),
            [sketch, sketch, raw, raw]
        );
        assert_eq!(
            sources_of(&[sum, "max by (job) (h)"]),
            ["raw samples of g", "raw samples of h"]
        );
    }

    #[test]
    fn a_query_without_data_says_so() {
        assert_eq!(sources_of(&["vector(1)"]), ["no stored data"]);
    }
}
