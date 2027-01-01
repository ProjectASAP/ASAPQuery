//! A selected plan in a few lines for a person: what `asapdb plan` prints.

use std::collections::BTreeSet;
use std::fmt::Write;

use anyhow::Context;
use asap_executor::planner::ir::operator::asap::ASAPOp;
use asap_executor::planner::ir::operator::node::Operator;
use asap_executor::planner::ir::schema::{Field, FieldDataType, Schema, PROMQL_SERIES_IDENTITY};
use asap_executor::planner::plan::physical_asap_dag::PhysicalASAPDAGNode;
use asap_executor::planner::plan::Lifetime;
use asap_planner::{
    IngestionRefresh, InstallablePlan, MaterializedView, MaterializedViewRefresh, PhysicalASAPDAG,
    PhysicalASAPNodeId, SelectedPlanReport, ViewRetention,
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
    for (query, from) in plan.query_texts.iter().zip(query_sources(dag)?) {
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

/// Where the answer of each query comes from, in root order: the views, the
/// summaries built at query time and the raw samples that it reads, each
/// readable on its own. `asapdb plan` prints this, and a running server's
/// status has it.
pub(crate) fn query_sources(dag: &PhysicalASAPDAG) -> anyhow::Result<Vec<String>> {
    let views = dag.materialized_views()?;
    let sources: Vec<_> = dag
        .roots
        .iter()
        .map(|&root| answer_sources(dag, root))
        .collect();
    let describe = |node: &PhysicalASAPDAGNode| {
        let view = views.iter().find(|view| view.node_id == node.id);
        let (name, built) = match view {
            Some(view) => {
                let ahead = match view.refresh() {
                    MaterializedViewRefresh::OnFirstRead => "",
                    _ => "ahead of time ",
                };
                let when = refresh(dag, view);
                (
                    format!("view {}: ", node.id),
                    format!("computed {ahead}{when}"),
                )
            }
            None => (String::new(), "built at query time".to_owned()),
        };
        // All metrics below the node, also through other views.
        let (_, metrics) = reads(dag, node.id, |_| false);
        let metrics = Vec::from_iter(metrics).join(", ");
        // A summary that only one evaluation of one query holds is built
        // again for each query.
        let readers = match node.lifetime {
            Lifetime::None => 1,
            _ => sources
                .iter()
                .filter(|(nodes, _)| nodes.contains(&node.id))
                .count(),
        };
        let shared = match readers - 1 {
            0 => String::new(),
            1 => ", shared with 1 other query".to_owned(),
            others => format!(", shared with {others} other queries"),
        };
        let held = held_by(&node.output_schema);
        format!("{name}{held}, {built} from raw samples of {metrics}{shared}")
    };
    let texts = sources.iter().map(|(nodes, metrics)| {
        let nodes = dag.nodes.iter().filter(|node| nodes.contains(&node.id));
        let metrics = metrics
            .iter()
            .map(|metric| format!("raw samples of {metric}"));
        nodes
            .map(describe)
            .chain(metrics)
            .collect::<Vec<_>>()
            .join("; ")
    });
    Ok(texts.collect())
}

/// What the answer `root` is computed from: the views, the summaries built
/// at query time directly over raw samples, and the metrics that it scans
/// without building one.
fn answer_sources(
    dag: &PhysicalASAPDAG,
    root: PhysicalASAPNodeId,
) -> (BTreeSet<PhysicalASAPNodeId>, BTreeSet<String>) {
    let (mut nodes, mut metrics) = (BTreeSet::new(), BTreeSet::new());
    // Each node to visit, with the lowest summary built above it.
    let mut pending = vec![(root, None)];
    while let Some((id, mut build)) = pending.pop() {
        let node = dag.nodes.iter().find(|node| node.id == id);
        let node = node.expect("a validated plan has the node of every edge");
        if node.is_view() {
            nodes.insert(id);
            continue;
        }
        if matches!(
            node.payload,
            Operator::ASAP(ASAPOp::SummaryAgg { .. } | ASAPOp::SummaryTumblingWindowChain { .. })
        ) {
            build = Some(id);
        }
        let scanned = scanned_metrics([node]);
        match build {
            Some(build) if !scanned.is_empty() => _ = nodes.insert(build),
            _ => metrics.extend(scanned),
        }
        let inputs = dag.edges.iter().filter(|edge| edge.consumer == id);
        pending.extend(inputs.map(|edge| (edge.producer, build)));
    }
    (nodes, metrics)
}

/// What the rows of `schema` hold, and for which labels: `DDSketch by
/// region`, or `exact Sum per series`.
fn held_by(schema: &Schema) -> String {
    let is_plain = |field: &&Field| matches!(field.dtype, FieldDataType::Plain(_));
    let state = schema.fields.iter().find(|field| !is_plain(field));
    let held = match state.map(|field| &field.dtype) {
        Some(FieldDataType::Sketch(algorithm)) => format!("{algorithm:?}"),
        Some(FieldDataType::ExactAggregate(kind, _)) => format!("exact {kind:?}"),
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
        format!("{held} per series")
    } else if labels.is_empty() {
        format!("one {held}")
    } else {
        format!("{held} by {}", labels.join(", "))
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
            "; view 2: DDSketch per series, computed ahead of time every ",
            "predicted cost: ",
            "\nassumed data fact: source data declares no column_magnitudes",
        ] {
            assert!(summary.contains(expected), "no {expected:?} in\n{summary}");
        }
    }

    /// Quantiles of the same samples read one sketch, and each says so.
    #[test]
    fn queries_that_share_a_sketch_say_so() {
        let query = |quantile: f64| {
            serde_json::json!({
                "query": format!("quantile by (region) ({quantile}, sensor_reading)"),
                "demand": {"fixed_interval_at": {"interval": 10000, "evaluation_phase": 0}},
                "requirements": {"accuracy": {"max_error": 0.01, "failure_probability": 0.01,
                    "accuracy_metric": "relative"}},
                "predictability": {"predictable": {"known_at": null}},
            })
        };
        let workload = serde_json::from_value(serde_json::json!({
            "query_workload": {"language": "promql",
                "repeating_queries": [query(0.99), query(0.95), query(0.5)]},
            "data_workload": {"arrival": {"ingesting": {"rows_per_second": 27000.0}},
                "sources": {"sensor_reading": {"series_count": 27000, "sample_interval": 1000,
                    "metric_type": "gauge", "distinct_values_per_label": {"region": 30},
                    "column_signs": {"value": "non_negative"},
                    "column_magnitudes": {"value": {"min_abs": 1.0, "max_abs": 1000.0}}}}},
        }))
        .unwrap();
        let (plan, _) = plan_workload(&workload, &DeploymentInputs::default()).unwrap();
        let shared = "DDSketch by region, built at query time from raw samples of \
                      sensor_reading, shared with 2 other queries";
        assert_eq!(query_sources(&plan.dag).unwrap(), [shared; 3]);
    }
}
