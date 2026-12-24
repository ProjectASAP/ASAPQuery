//! The parallelism viewer over the example workload of the parallelism
//! design (`tests/data/parallelism-example.json`): `q1`, a p99 of
//! `latency_seconds` over 1 h, and `q2`, its max by job where the job's
//! request rate is above 10.
//!
//! `UPDATE_PARALLELISM_VIEW=1` rewrites the snapshots instead of comparing.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use asap_planner::{InstallablePlan, PlanningWorkload};
use asap_types::ir::operator::{mergeability, Mergeability, PartitionKey};
use common::DataParallelism;
use planner::parallelism_view::{BuiltView, DataParallelismView, EdgeKind, SCHEMA};
use planner::{
    parallelism_view, plan_parallelism, plan_workload, DeploymentInputs, ParallelismInputs,
    ParallelismView,
};

fn data(file: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/data")
        .join(file)
}

fn example_plan() -> InstallablePlan {
    let text = std::fs::read_to_string(data("parallelism-example.json")).unwrap();
    let workload: PlanningWorkload = serde_json::from_str(&text).unwrap();
    plan_workload(&workload, &DeploymentInputs::default())
        .unwrap()
        .0
}

/// The example at the server's defaults on 16 cores: 4 shards, 4
/// close-time workers, 16 query workers, building as samples arrive allowed.
fn example_view(inputs: &ParallelismInputs) -> ParallelismView {
    let plan = example_plan();
    parallelism_view(&plan, &plan_parallelism(&plan, inputs).unwrap())
}

/// Compares `actual` with the file `name` (or rewrites it).
fn check_snapshot(name: &str, actual: &str) {
    let path = data(name);
    if std::env::var_os("UPDATE_PARALLELISM_VIEW").is_some() {
        std::fs::write(&path, actual).unwrap();
        return;
    }
    let expected = std::fs::read_to_string(&path).unwrap_or_default();
    assert!(
        actual == expected,
        "{} differs (UPDATE_PARALLELISM_VIEW=1 rewrites it):\n--- expected\n{expected}\n+++ actual\n{actual}",
        path.display()
    );
}

/// The text the viewer prints for the example, pinned.
#[test]
fn text_of_the_example_matches_its_snapshot() {
    let view = example_view(&ParallelismInputs::defaults_for_cores(16));
    check_snapshot("parallelism-example.txt", &view.to_text());
}

/// The JSON document reads back to the same view, names its schema, and
/// is the fixture the page's script test (`viewer.test.js`) colors.
#[test]
fn json_round_trips_and_names_its_schema() {
    let view = example_view(&ParallelismInputs::defaults_for_cores(16));
    let json = serde_json::to_string_pretty(&view).unwrap();
    let back: ParallelismView = serde_json::from_str(&json).unwrap();
    assert_eq!(back, view);
    assert_eq!(view.schema, SCHEMA);
    check_snapshot("parallelism-example.view.json", &format!("{json}\n"));
}

/// The page is one file that opens offline: no URL at all (so no external
/// script or style), no `<script src>` or `<link>`, every placeholder
/// filled, and the view inline.
#[test]
fn the_html_page_has_no_external_url() {
    let view = example_view(&ParallelismInputs::defaults_for_cores(16));
    let html = view.to_html();
    for forbidden in [
        "http://",
        "https://",
        "<script src",
        "<link",
        "@import",
        "/*VIEW_JSON*/",
        "/*LEGEND_JSON*/",
        "/*VIEWER_JS*/",
    ] {
        assert!(!html.contains(forbidden), "the page holds {forbidden:?}");
    }
    assert!(html.contains(&format!("\"schema\":\"{SCHEMA}\"")));
    assert!(html.contains("function render("));
}

/// Building when the window closes, each copy of a task split by series
/// scans every sample of the window and keeps 1/N: its `Scan` reads all
/// ×4, and the task's views are merge points (concatenate).
#[test]
fn built_when_the_window_closes_a_split_tasks_scan_is_duplicated() {
    let inputs = ParallelismInputs {
        build_as_samples_arrive: false,
        ..ParallelismInputs::defaults_for_cores(16)
    };
    let view = example_view(&inputs);
    let split: Vec<_> = view
        .ingest
        .tasks
        .iter()
        .filter(|task| task.data_parallelism == DataParallelismView::BySeries { copies: 4 })
        .collect();
    assert!(!split.is_empty(), "{}", view.to_text());
    for task in split {
        for placement in &task.nodes {
            let node = view.nodes.iter().find(|n| n.id == placement.node).unwrap();
            let scan = node.operator == "Scan";
            assert_eq!(placement.reads_all, scan.then_some(4), "{task:?}");
            assert_eq!(
                placement.merge_point.as_deref(),
                task.outputs
                    .contains(&placement.node)
                    .then_some("concatenate"),
                "{task:?}"
            );
        }
    }
}

/// #509 Example 1 with raw data kept (`docs/examples`): its two queries
/// read one query-time `OneEvaluation` node.
fn example1_view(inputs: &ParallelismInputs) -> ParallelismView {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../../docs/examples/planner-layering-example1.json");
    let workload: PlanningWorkload =
        serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let plan = plan_workload(&workload, &DeploymentInputs::default())
        .unwrap()
        .0;
    parallelism_view(&plan, &plan_parallelism(&plan, inputs).unwrap())
}

/// A node two queries read is a shared task both wait for (`waits`
/// edges); with query-time sharing off, it is computed in each of their
/// runs: duplicated, with an edge between its copies, and no task waits.
#[test]
fn with_sharing_off_a_node_two_queries_read_is_duplicated() {
    let on = example1_view(&ParallelismInputs::defaults_for_cores(16));
    let Some(shared) = on.query.tasks.iter().find(|task| task.shared) else {
        panic!("the example shares a node:\n{}", on.to_text());
    };
    assert!(on.edges.iter().any(|e| e.kind == EdgeKind::Waits
        && e.from.task == shared.id
        && e.from.node == shared.outputs[0]));

    let off = example1_view(&ParallelismInputs {
        share_one_evaluation_results: false,
        ..ParallelismInputs::defaults_for_cores(16)
    });
    assert!(off.query.tasks.iter().all(|task| task.waits_for.is_empty()));
    let node = shared.outputs[0];
    let copies: Vec<_> = off
        .query
        .tasks
        .iter()
        .filter_map(|task| task.nodes.iter().find(|p| p.node == node))
        .collect();
    assert!(copies.len() > 1, "{}", off.to_text());
    for copy in copies {
        assert_eq!(
            copy.duplicated.as_ref().map(|d| d.times),
            Some(2),
            "{copy:?}"
        );
    }
    assert!(off
        .edges
        .iter()
        .any(|e| e.kind == EdgeKind::Duplicates && e.from.node == node));
}

/// A view the collector builds: its task's nodes are "on the collector",
/// not serial, and the task is built by the collector.
#[test]
fn a_collector_tasks_nodes_are_on_the_collector() {
    let plan = example_plan();
    let first = plan_parallelism(&plan, &ParallelismInputs::defaults_for_cores(16)).unwrap();
    let view = first.ingest.tasks[0].views[0];
    let inputs = ParallelismInputs {
        collector_views: BTreeSet::from([view]),
        ..ParallelismInputs::defaults_for_cores(16)
    };
    let view_of = parallelism_view(&plan, &plan_parallelism(&plan, &inputs).unwrap());
    let task = view_of
        .ingest
        .tasks
        .iter()
        .find(|task| task.outputs == [view])
        .unwrap();
    assert_eq!(task.built, Some(BuiltView::ByCollector));
    assert!(task
        .nodes
        .iter()
        .all(|p| p.data == DataParallelismView::OnCollector));
}

// ── Over the corpus ─────────────────────────────────────────────────────

/// Every corpus workload (`docs/examples`, `integration-tests/tests/workloads`)
/// that plans, for a deployment keeping raw data and one that does not.
fn corpus_plans() -> Vec<(String, InstallablePlan)> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..");
    let mut files: Vec<PathBuf> = ["docs/examples", "integration-tests/tests/workloads"]
        .iter()
        .flat_map(|dir| std::fs::read_dir(root.join(dir)).unwrap())
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|e| e == "json"))
        .collect();
    files.sort();
    let mut plans = Vec::new();
    for file in files {
        let workload: PlanningWorkload =
            serde_json::from_str(&std::fs::read_to_string(&file).unwrap()).unwrap();
        for raw_data_retained in [true, false] {
            let mut inputs = DeploymentInputs::default();
            inputs.deployment_capabilities.raw_data_retained = raw_data_retained;
            if let Ok((plan, _)) = plan_workload(&workload, &inputs) {
                plans.push((format!("{} raw {raw_data_retained}", file.display()), plan));
            }
        }
    }
    assert!(plans.len() > 20, "{} plans", plans.len());
    plans
}

/// 16 cores, building as samples arrive allowed and off, sharing on and off.
fn corpus_inputs() -> Vec<ParallelismInputs> {
    let mut all = Vec::new();
    for build_as_samples_arrive in [true, false] {
        for share_one_evaluation_results in [true, false] {
            all.push(ParallelismInputs {
                build_as_samples_arrive,
                share_one_evaluation_results,
                ..ParallelismInputs::defaults_for_cores(16)
            });
        }
    }
    all
}

/// A node placed in several tasks of one lane is marked duplicated, as
/// many times as the tasks holding it; a node in one task is not.
#[test]
fn a_node_in_several_tasks_is_always_duplicated() {
    for (name, plan) in corpus_plans() {
        for inputs in corpus_inputs() {
            let Ok(parallelism) = plan_parallelism(&plan, &inputs) else {
                continue;
            };
            let view = parallelism_view(&plan, &parallelism);
            for tasks in [&view.ingest.tasks, &view.query.tasks] {
                let mut holders: BTreeMap<usize, u32> = BTreeMap::new();
                for task in tasks {
                    for placement in &task.nodes {
                        *holders.entry(placement.node).or_default() += 1;
                    }
                }
                for task in tasks {
                    for placement in &task.nodes {
                        let times = holders[&placement.node];
                        assert_eq!(
                            placement.duplicated.as_ref().map(|d| d.times),
                            (times > 1).then_some(times),
                            "{name}: {} node {}",
                            task.id,
                            placement.node
                        );
                    }
                }
            }
        }
    }
}

/// Every node of an ingest task split by series concatenates by series
/// per ASAPPlanner's mergeability: the backend's split rule never splits
/// a node ASAPPlanner would merge or refuse, so the merge rule the viewer
/// prints at the views is `concatenate`.
#[test]
fn every_node_of_a_task_split_by_series_concatenates_per_asapplanner() {
    let mut split = 0;
    for (name, plan) in corpus_plans() {
        let nodes: BTreeMap<usize, _> = plan.dag.nodes.iter().map(|n| (n.id, n)).collect();
        for inputs in corpus_inputs() {
            let Ok(parallelism) = plan_parallelism(&plan, &inputs) else {
                continue;
            };
            for task in &parallelism.ingest.tasks {
                if !matches!(task.data_parallelism, DataParallelism::BySeries { .. }) {
                    continue;
                }
                split += 1;
                for id in &task.nodes {
                    let node = nodes[id];
                    assert_eq!(
                        mergeability(&node.payload, &node.output_schema, PartitionKey::BySeries),
                        Mergeability::Concatenate,
                        "{name}: node {id} ({})",
                        node.payload.kind_name()
                    );
                }
            }
        }
    }
    assert!(split > 0);
}
