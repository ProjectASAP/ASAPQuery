//! The parallelism viewer over the example workload of the parallelism
//! design (`tests/data/parallelism-example.json`): `q1`, a p99 of
//! `latency_seconds` over 1 h, and `q2`, its max by job where the job's
//! request rate is above 10.
//!
//! `UPDATE_PARALLELISM_VIEW=1` rewrites the snapshots instead of comparing.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use asap_parallelism_planner::parallelism_view::timeline::{
    ArrowKind, BarKind, CommitTick, ThreadPool, TimelineArrow, TimelineBar,
};
use asap_parallelism_planner::parallelism_view::{
    BuiltView, DataParallelismView, EdgeKind, TaskView, SCHEMA,
};
use asap_parallelism_planner::{
    parallelism_view, plan_parallelism, plan_workload, DeploymentInputs, ParallelismInputs,
    ParallelismView,
};
use asap_planner::{InstallablePlan, PlanningWorkload};
use asap_types::ir::operator::{mergeability, Mergeability, PartitionKey};
use asap_types::plan::parallelism_plan::DataParallelism;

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

/// Every corpus workload (`docs/examples`, `asap-integration-tests/tests/workloads`)
/// that plans, for a deployment keeping raw data and one that does not.
fn corpus_plans() -> Vec<(String, InstallablePlan)> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..");
    let mut files: Vec<PathBuf> = ["docs/examples", "asap-integration-tests/tests/workloads"]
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

// ── The timeline ────────────────────────────────────────────────────────

/// The example's timeline as text, pinned: T0's 4 copies side by side on
/// the shards for each window, T1's 4 copies after each close, the queries'
/// runs reading the last windows via store, and a range request of q1.
#[test]
fn timeline_of_the_example_matches_its_snapshot() {
    let view = example_view(&ParallelismInputs::defaults_for_cores(16));
    check_snapshot("parallelism-example.timeline.txt", &view.timeline.to_text());
}

/// Example 1's timeline as text, pinned: the shared node computed by the
/// first run reading it, the other run blocked until it is ready.
#[test]
fn timeline_of_example1_matches_its_snapshot() {
    let view = example1_view(&ParallelismInputs::defaults_for_cores(16));
    check_snapshot(
        "parallelism-example1.timeline.txt",
        &view.timeline.to_text(),
    );
    let timeline = &view.timeline;
    let waits: Vec<_> = timeline
        .arrows
        .iter()
        .filter(|a| a.kind == ArrowKind::Waits)
        .collect();
    assert!(!waits.is_empty(), "{}", timeline.to_text());
    for arrow in waits {
        let to = timeline.bars.iter().find(|b| b.id == arrow.to).unwrap();
        let from = timeline.bars.iter().find(|b| b.id == arrow.from).unwrap();
        assert_ne!(from.lane, to.lane, "{arrow:?}");
        assert!(from.end < to.start, "{arrow:?}");
    }
}

/// The thread settings the timeline is checked under: the server's
/// defaults on 16 cores and on 1 core, and 2 shards with 3 close-time
/// workers; each built as samples arrive and not, sharing on and off.
fn timeline_inputs() -> Vec<ParallelismInputs> {
    let mut all = Vec::new();
    for base in [
        ParallelismInputs::defaults_for_cores(16),
        ParallelismInputs::defaults_for_cores(1),
        ParallelismInputs {
            ingest_shards: 2,
            close_time_workers: 3,
            ..ParallelismInputs::defaults_for_cores(16)
        },
    ] {
        for build_as_samples_arrive in [true, false] {
            for share_one_evaluation_results in [true, false] {
                all.push(ParallelismInputs {
                    build_as_samples_arrive,
                    share_one_evaluation_results,
                    ..base.clone()
                });
            }
        }
    }
    all
}

/// Over the corpus and [`timeline_inputs`], the timeline agrees with its
/// own Tasks view:
///
/// - each pool's lanes cover exactly its threads, `0..pool size`;
/// - every bar sits on a lane of its kind's pool, copy `k` on thread `k`,
///   and every run draws each of its task's copies `0..N`;
/// - no two bars overlap on one lane and row; every arrow's receiver starts
///   at or after its sender ends;
/// - `waits` arrows are exactly the plan's `waits_for` (a close-time run
///   has one per producer; a query run has one per dependency computed on
///   another thread, and runs after a dependency computed on its own);
/// - `via store` arrows carry exactly the Tasks view's view → reader edges,
///   each from the producer's latest commit before the reader starts;
/// - `reads all` marks equal the Tasks view's;
/// - a task with one window at a time keeps one thread, and its next
///   window runs after its last drawn one, joined by an arrow;
/// - every copy says its slice, every copy group its split and merge.
#[test]
fn the_timeline_agrees_with_its_tasks_view() {
    let mut views = 0;
    for (name, plan) in corpus_plans() {
        for inputs in timeline_inputs() {
            let Ok(parallelism) = plan_parallelism(&plan, &inputs) else {
                continue;
            };
            views += 1;
            let view = parallelism_view(&plan, &parallelism);
            check_timeline(&name, &view);
        }
    }
    assert!(views > 200, "{views} views");
}

fn check_timeline(name: &str, view: &ParallelismView) {
    let timeline = &view.timeline;
    let text = || format!("{name}\n{}", timeline.to_text());
    let tasks: BTreeMap<&str, &TaskView> = view
        .ingest
        .tasks
        .iter()
        .chain(&view.query.tasks)
        .map(|t| (t.id.as_str(), t))
        .collect();
    let bars: BTreeMap<&str, &TimelineBar> =
        timeline.bars.iter().map(|b| (b.id.as_str(), b)).collect();
    let commits: BTreeMap<&str, &CommitTick> = timeline
        .commits
        .iter()
        .map(|c| (c.id.as_str(), c))
        .collect();
    let task_of = |id: &str| -> &str {
        bars.get(id)
            .map(|b| b.task.as_str())
            .or_else(|| commits.get(id).map(|c| c.task.as_str()))
            .unwrap_or_else(|| panic!("no bar or commit {id}\n{}", text()))
    };
    let end_of = |id: &str| {
        bars.get(id)
            .map(|b| b.end)
            .or_else(|| commits.get(id).map(|c| c.at))
            .unwrap()
    };

    // Lanes cover each pool's threads exactly.
    let mut pools = vec![
        (ThreadPool::IngestShards, view.ingest.shards),
        (ThreadPool::CloseTimeWorkers, view.ingest.close_time_workers),
        (ThreadPool::QueryWorkers, view.query.workers),
    ];
    if timeline
        .lanes
        .iter()
        .any(|l| l.pool == ThreadPool::Collector)
    {
        pools.push((ThreadPool::Collector, 1));
    }
    for (pool, size) in pools {
        let threads: Vec<u32> = timeline
            .lanes
            .iter()
            .filter(|l| l.pool == pool)
            .flat_map(|l| {
                assert_eq!(l.pool_size, size, "{l:?}\n{}", text());
                l.first..=l.last
            })
            .collect();
        assert_eq!(
            threads,
            (0..size.max(1)).collect::<Vec<_>>(),
            "{pool:?}\n{}",
            text()
        );
    }

    // Bars: on their pool's lanes, copy k on thread k, every copy drawn.
    let pool_of = |kind: BarKind| match kind {
        BarKind::AsSamplesArrive => ThreadPool::IngestShards,
        BarKind::ByCollector => ThreadPool::Collector,
        BarKind::WhenWindowCloses | BarKind::NextWindowRun => ThreadPool::CloseTimeWorkers,
        _ => ThreadPool::QueryWorkers,
    };
    let mut runs: BTreeMap<&str, Vec<&TimelineBar>> = BTreeMap::new();
    for bar in &timeline.bars {
        assert!(
            bar.start < bar.end && bar.end <= timeline.end,
            "{bar:?}\n{}",
            text()
        );
        for lane in &timeline.lanes[bar.lane..bar.lane + bar.lanes] {
            assert_eq!(lane.pool, pool_of(bar.kind), "{bar:?}\n{}", text());
        }
        if let Some(copy) = bar.copy {
            let lane = &timeline.lanes[bar.lane];
            assert!(
                (lane.first..=lane.last).contains(&copy.first),
                "{bar:?} on {}\n{}",
                lane.label,
                text()
            );
            assert!(bar.slice.is_some(), "{bar:?}\n{}", text());
        }
        let run = bar.id.split('#').next().unwrap();
        runs.entry(run).or_default().push(bar);
    }
    for (run, bars) in &runs {
        let task = tasks[bars[0].task.as_str()];
        let expect = match bars[0].kind {
            BarKind::RangeSteps | BarKind::QueuedSteps => {
                view.query.range_steps_in_flight.min(view.query.workers)
            }
            BarKind::Waiting | BarKind::QueryRun | BarKind::SharedRun => continue,
            _ => match task.data_parallelism {
                DataParallelismView::BySeries { copies } => copies,
                _ => 1,
            },
        };
        let mut drawn = BTreeSet::new();
        for bar in bars {
            match bar.copy {
                Some(c) => {
                    assert_eq!(c.of, expect, "{run}\n{}", text());
                    drawn.extend(c.first..=c.last);
                }
                None => {
                    drawn.insert(0);
                }
            }
        }
        assert_eq!(drawn, (0..expect).collect(), "{run}\n{}", text());
    }
    for (i, a) in timeline.bars.iter().enumerate() {
        for b in &timeline.bars[i + 1..] {
            let rows = |bar: &TimelineBar| bar.lane..bar.lane + bar.lanes;
            let same_row = a.track == b.track && rows(a).any(|lane| rows(b).contains(&lane));
            assert!(
                !same_row || a.end <= b.start || b.end <= a.start,
                "{a:?} overlaps {b:?}\n{}",
                text()
            );
        }
    }
    for arrow in &timeline.arrows {
        let to = bars
            .get(arrow.to.as_str())
            .unwrap_or_else(|| panic!("{arrow:?}\n{}", text()));
        assert!(end_of(&arrow.from) <= to.start, "{arrow:?}\n{}", text());
    }

    // Waits arrows are exactly the plan's waits_for.
    let waits: Vec<&TimelineArrow> = timeline
        .arrows
        .iter()
        .filter(|a| a.kind == ArrowKind::Waits)
        .collect();
    for arrow in &waits {
        let (from, to) = (task_of(&arrow.from), task_of(&arrow.to));
        assert!(
            tasks[to].waits_for.iter().any(|p| p == from),
            "{arrow:?}: {from} not in {to}.waits_for\n{}",
            text()
        );
    }
    for (run, bars) in &runs {
        let first = bars
            .iter()
            .min_by_key(|b| b.copy.map_or(0, |c| c.first))
            .unwrap();
        if first.kind != BarKind::WhenWindowCloses {
            continue;
        }
        for producer in &tasks[first.task.as_str()].waits_for {
            assert!(
                waits
                    .iter()
                    .any(|a| a.to == first.id && task_of(&a.from) == producer),
                "{run} waits for {producer}: no arrow\n{}",
                text()
            );
        }
    }
    for task in &view.query.tasks {
        let run = bars[format!("{}@eval", task.id).as_str()];
        for dep in &task.waits_for {
            let dep_run = bars[format!("{dep}@eval").as_str()];
            let arrow = waits.iter().any(|a| a.from == dep_run.id && a.to == run.id);
            assert!(
                arrow || (dep_run.lane == run.lane && dep_run.end <= run.start),
                "{} waits for {dep}: no arrow, not before it on its thread\n{}",
                task.id,
                text()
            );
        }
    }

    // Via-store arrows carry exactly the view -> reader edges.
    let mut want: BTreeMap<(&str, &str), BTreeSet<usize>> = BTreeMap::new();
    for edge in view.edges.iter().filter(|e| e.kind == EdgeKind::ViaStore) {
        want.entry((edge.from.task.as_str(), edge.to.task.as_str()))
            .or_default()
            .insert(edge.from.node);
    }
    let mut got: BTreeMap<(&str, &str), BTreeSet<usize>> = BTreeMap::new();
    for arrow in timeline
        .arrows
        .iter()
        .filter(|a| a.kind == ArrowKind::ViaStore)
    {
        let commit = commits
            .get(arrow.from.as_str())
            .unwrap_or_else(|| panic!("{arrow:?} not from a commit\n{}", text()));
        let reader = bars[arrow.to.as_str()];
        assert!(
            arrow.views.iter().all(|v| commit.views.contains(v)),
            "{arrow:?}\n{}",
            text()
        );
        assert!(
            !timeline
                .commits
                .iter()
                .any(|c| c.task == commit.task && commit.at < c.at && c.at <= reader.start),
            "{arrow:?}: a later commit exists\n{}",
            text()
        );
        got.entry((commit.task.as_str(), reader.task.as_str()))
            .or_default()
            .extend(arrow.views.iter().copied());
    }
    assert_eq!(got, want, "{}", text());

    // Reads all as the Tasks view marks it.
    for bar in &timeline.bars {
        let marked = tasks[bar.task.as_str()]
            .nodes
            .iter()
            .find_map(|p| p.reads_all);
        match bar.kind {
            BarKind::WhenWindowCloses => assert_eq!(bar.reads_all, marked, "{bar:?}\n{}", text()),
            _ => assert!(bar.reads_all.is_none(), "{bar:?}\n{}", text()),
        }
    }

    // One window at a time: one thread, and a next window after the last.
    for task in view.ingest.tasks.iter().filter(|t| t.one_window_at_a_time) {
        let runs: Vec<&TimelineBar> = timeline
            .bars
            .iter()
            .filter(|b| b.task == task.id && b.copy.is_none_or(|c| c.first == 0))
            .collect();
        let lanes: BTreeSet<usize> = runs.iter().map(|b| b.lane).collect();
        assert_eq!(lanes.len(), 1, "{}\n{}", task.id, text());
        if task.built == Some(BuiltView::WhenWindowCloses)
            && task.data_parallelism == DataParallelismView::None
        {
            let next = runs
                .iter()
                .find(|b| b.kind == BarKind::NextWindowRun)
                .unwrap_or_else(|| panic!("{}: no next window\n{}", task.id, text()));
            assert!(
                timeline
                    .arrows
                    .iter()
                    .any(|a| a.kind == ArrowKind::NextWindow && a.to == next.id),
                "{}\n{}",
                task.id,
                text()
            );
        }
    }
    for bracket in &timeline.brackets {
        assert!(
            !bracket.split.is_empty() && !bracket.merge.is_empty(),
            "{bracket:?}\n{}",
            text()
        );
    }
}
