//! A selected plan in a few lines for a person: what `asapdb plan` prints.

use std::collections::BTreeSet;
use std::fmt::Write;

use anyhow::Context;
use asap_planner::{
    IngestionRefresh, InstallablePlan, MaterializedViewRefresh, PhysicalASAPNodeId,
    SelectedPlanReport, ViewRetention,
};
use asap_storage_engine::scanned_metrics;

/// What `plan` keeps and how it answers each query, with Stage 3's `report`
/// of its cost and of the facts it assumed.
pub fn plan_summary(plan: &InstallablePlan, report: &SelectedPlanReport) -> anyhow::Result<String> {
    let dag = &plan.dag;
    let mut out = String::new();
    let views = dag.materialized_views()?;
    let is_view = |id| views.iter().any(|view| view.node_id == id);
    // The views, and the metrics scanned, that `node` reads directly: found
    // from it down, not past a view.
    let reads = |node: PhysicalASAPNodeId| {
        let (mut views, mut metrics) = (BTreeSet::new(), BTreeSet::new());
        let mut above = vec![node];
        while let Some(id) = above.pop() {
            let node = dag.nodes.iter().filter(|node| node.id == id);
            metrics.extend(scanned_metrics(node));
            for edge in dag.edges.iter().filter(|edge| edge.consumer == id) {
                if is_view(edge.producer) {
                    views.insert(edge.producer);
                } else {
                    above.push(edge.producer);
                }
            }
        }
        let mut names: Vec<String> = views.iter().map(|id| format!("view {id}")).collect();
        names.extend(
            metrics
                .iter()
                .map(|metric| format!("raw samples of {metric}")),
        );
        names.join(", ")
    };
    writeln!(out, "stored views: {}", views.len())?;
    for view in &views {
        let id = view.node_id;
        let usage = report
            .predicted_usage
            .per_node
            .iter()
            .find(|usage| usage.node_id == id)
            .with_context(|| format!("the report has no view {id}"))?;
        let refresh = match dag.ingestion_refresh(id) {
            _ if view.refresh() == MaterializedViewRefresh::OnFirstRead => {
                "when first read".to_owned()
            }
            IngestionRefresh::Periodic(window) => {
                format!("every {}", seconds(window.width_ms))
            }
            IngestionRefresh::Once(_) => "once".to_owned(),
            IngestionRefresh::NoWindow => "over all samples".to_owned(),
        };
        let kept = match view.retention() {
            ViewRetention::BackFromNewestEvaluationMs(ms) => format!("stored for {}", seconds(ms)),
            ViewRetention::UntilPlanRemoved => "stored until the plan changes".to_owned(),
        };
        writeln!(
            out,
            "  view {id}: computed from {} {refresh}, {kept}, {:.1} MB in memory",
            reads(id),
            megabytes(usage.average_memory_bytes),
        )?;
    }
    writeln!(out, "\nqueries: {}", plan.query_texts.len())?;
    for (query, &root) in plan.query_texts.iter().zip(&dag.roots) {
        let from = match is_view(root) {
            true => format!("view {root}"),
            false => reads(root),
        };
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
            "queries: 1\n  quantile_over_time(0.99, data[5m])\n    from view 1, view 2\n",
            "predicted cost: ",
            "\nassumed data fact: source data declares no column_magnitudes",
        ] {
            assert!(summary.contains(expected), "no {expected:?} in\n{summary}");
        }
    }
}
