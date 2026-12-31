//! Planner snapshots over workloads that select sketches.
//!
//! The corpus snapshots are single queries without an accuracy target, so
//! their plans are exact. These workloads carry accuracy targets and select
//! sketches (KLL, DDSketch, a CMS heap), share a sketch tumbling-window chain between
//! queries or nested windows, answer a ratio of two quantiles from one tumbling window
//! chain, and materialize tumbling windows, under the MVP deployment (raw data not
//! retained) and raw data retained. Any change fails under
//! `STRICT_SNAPSHOTS=1` (the nightly workflow and every PR's
//! `sketch-plan-snapshots` job). Without it, a change to
//! cost, accuracy, warnings or errors fails, and a change to sketch kinds,
//! parameters, sizes, sharing, timing or lifetime alone, at the committed
//! plan's cost, passes (see the corpus snapshot module docs).
//!
//! Small multi-query workloads (ProjectASAP/ASAPPlanner#1278) each exercise one planner behavior:
//! rollup across label sets, top-k reuse, chain widths and sharing, avg as
//! Sum / Count, and which sketches an accuracy target or a declared value
//! sign admits. Their `covers` line says what the workload exercises, not
//! which plan is selected.
//!
//! `tests/sketch_plan_snapshots/manifest.json` lists each workload by id:
//! its `workload` file relative to the repository root, SQL `tables`,
//! `deployment` (the `asap_planner` arguments of its deployment
//! capabilities and cost inputs, files in `deployments/`), and whether
//! accuracy guarantees are `ignored` (enforced otherwise). `<id>.json` beside it is its snapshot,
//! the corpus snapshot of the selected plan plus every query's text. Workloads copied from elsewhere live in `workloads/`.
//! Regenerate with
//! `UPDATE_SNAPSHOTS=1 cargo test --release -p asap-planner-cli --test corpus_snapshots -- --ignored sketch_plans_match_snapshots`.
//!
//! Each workload is planned by `asap_planner --run-until stage3`, with no
//! time limit. A workload whose selection fails records its error, as a
//! corpus query does.

use std::path::PathBuf;

use serde_json::{json, Value};

use super::{
    asap_planner, asap_planner_with_env, changed_snapshot_passes, first_difference,
    first_differing_path, plan_snapshot, strict_snapshots,
};

fn repository_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../../..")
}

fn snapshots_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/sketch_plan_snapshots")
}

/// The `asap_planner` arguments for `entry` under `manifest`'s deployments.
fn arguments(manifest: &Value, entry: &Value) -> Vec<String> {
    let path = |key: &str| repository_root().join(entry[key].as_str().unwrap());
    let mut args = Vec::new();
    args.extend([
        "--workload".to_owned(),
        path("workload").display().to_string(),
    ]);
    if entry.get("tables").is_some() {
        let tables: Vec<Value> =
            serde_json::from_str(&std::fs::read_to_string(path("tables")).unwrap()).unwrap();
        for table in tables {
            args.extend(["--sql-catalog-table".to_owned(), table.to_string()]);
        }
    }
    let deployment = entry["deployment"].as_str().unwrap();
    let deployment: Vec<String> =
        serde_json::from_value(manifest["deployments"][deployment].clone())
            .unwrap_or_else(|_| panic!("{entry}: unknown deployment {deployment}"));
    args.extend(deployment);
    match entry["accuracy_guarantees"].as_str() {
        None | Some("enforced") => {}
        Some("ignored") => args.push("--ignore-accuracy-guarantees".to_owned()),
        Some(other) => {
            panic!("{entry}: accuracy_guarantees must be enforced or ignored, not {other}")
        }
    }
    args
}

/// The stable part of an `asap_planner` document: every query's text and
/// the selected plan (see [`plan_snapshot`]).
fn snapshot_of(document: &Value) -> Value {
    let mut snapshot = plan_snapshot(document);
    let queries: Vec<Value> = document["workload"]["queries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|query| query["text"].clone())
        .collect();
    snapshot.insert("queries".into(), Value::Array(queries));
    Value::Object(snapshot)
}

/// Every manifest workload's plan matches its committed snapshot.
#[test]
#[ignore = "runs the release planner over the sketch workloads: see the module docs"]
fn sketch_plans_match_snapshots() {
    let _serial = super::SERIAL
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let update = std::env::var_os("UPDATE_SNAPSHOTS").is_some();
    let strict = strict_snapshots();
    // Beside the corpus snapshots' regenerated files, which CI uploads.
    let regenerated = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join("corpus_snapshots")
        .join("sketch_plans");
    let _ = std::fs::remove_dir_all(&regenerated);
    let scratch =
        std::env::temp_dir().join(format!("sketch_plan_snapshots_{}", std::process::id()));
    std::fs::create_dir_all(&scratch).unwrap();
    let dir = snapshots_dir();
    let manifest: Value =
        serde_json::from_str(&std::fs::read_to_string(dir.join("manifest.json")).unwrap()).unwrap();
    let entries = manifest["workloads"].as_array().unwrap();
    let ids: Vec<&str> = entries.iter().map(|e| e["id"].as_str().unwrap()).collect();
    let mut failures = Vec::new();

    // A snapshot whose workload left the manifest would otherwise go stale.
    for entry in std::fs::read_dir(&dir).unwrap() {
        let file = entry.unwrap().file_name().to_string_lossy().into_owned();
        if let Some(id) = file.strip_suffix(".json") {
            if id != "manifest" && !ids.contains(&id) {
                failures.push(format!("{file}: no manifest workload with id {id}"));
            }
        }
    }

    for entry in entries {
        let id = entry["id"].as_str().unwrap();
        let document = asap_planner(&arguments(&manifest, entry), &scratch);
        let actual_text = serde_json::to_string_pretty(&snapshot_of(&document)).unwrap() + "\n";
        let path = dir.join(format!("{id}.json"));
        if update {
            std::fs::write(&path, &actual_text).unwrap();
            continue;
        }
        // Both sides go through the parser: it does not round-trip every
        // float exactly, so the snapshot is compared with the reparsed text.
        let difference = match std::fs::read_to_string(&path) {
            Err(_) => Some("no snapshot".to_owned()),
            Ok(expected) if expected == actual_text => None,
            Ok(expected) if changed_snapshot_passes(&expected, &actual_text, strict) => {
                eprintln!(
                    "{id}: plan changed at the committed plan's cost; \
                     passes (fails with STRICT_SNAPSHOTS=1)"
                );
                None
            }
            Ok(expected) => Some(
                first_differing_path(
                    &serde_json::from_str(&expected).unwrap(),
                    &serde_json::from_str(&actual_text).unwrap(),
                )
                .unwrap_or_else(|| first_difference(&expected, &actual_text)),
            ),
        };
        if let Some(difference) = difference {
            std::fs::create_dir_all(&regenerated).unwrap();
            std::fs::write(regenerated.join(format!("{id}.json")), &actual_text).unwrap();
            std::fs::write(
                regenerated.join(format!("{id}.document.json")),
                serde_json::to_string_pretty(&document).unwrap(),
            )
            .unwrap();
            failures.push(format!("{id}: plan changed at {difference}"));
        }
    }
    std::fs::remove_dir_all(&scratch).unwrap();
    assert!(
        failures.is_empty(),
        "{} sketch plan snapshot(s) differ; regenerated ones are in {}.\n\
         If the change is intended, run with UPDATE_SNAPSHOTS=1 and explain it \
         under \"Snapshot changes\" in the PR.\n\n{}",
        failures.len(),
        regenerated.display(),
        failures.join("\n\n")
    );
}

/// The search-space pruning rules and Stage 3's θ-family dominance keep
/// every optimum: each manifest workload, planned with every rule on (the
/// default), with every rule off (`--search-space-pruning all=off`) and
/// with the dominance off (`ASAP_STAGE3_THETA_DOMINANCE=off`), selects
/// plans of the same cost (to 1e-9 relative, read from the `--report-file`,
/// whose numbers are not rounded), or fails the same way.
#[test]
#[ignore = "runs the release planner three times over the sketch workloads: see the module docs"]
fn pruning_keeps_every_snapshot_optimum() {
    let _serial = super::SERIAL
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let scratch = std::env::temp_dir().join(format!("pruning_equality_{}", std::process::id()));
    std::fs::create_dir_all(&scratch).unwrap();
    let dir = snapshots_dir();
    let manifest: Value =
        serde_json::from_str(&std::fs::read_to_string(dir.join("manifest.json")).unwrap()).unwrap();
    let report_file = scratch.join("report.json");
    // The error, and the unrounded cost when a plan was selected.
    let plan = |args: &[String], env: &[(&str, &str)]| -> (Value, Option<f64>) {
        let _ = std::fs::remove_file(&report_file);
        let mut args = args.to_vec();
        args.extend(["--report-file".into(), report_file.display().to_string()]);
        let document = asap_planner_with_env(&args, env, &scratch);
        let cost = std::fs::read_to_string(&report_file).ok().map(|text| {
            let report: Value = serde_json::from_str(&text).unwrap();
            report["cost_per_second"].as_f64().expect("a priced plan")
        });
        (document["stage3_plan_selection"]["error"].clone(), cost)
    };
    let mut failures = Vec::new();
    for entry in manifest["workloads"].as_array().unwrap() {
        let id = entry["id"].as_str().unwrap();
        let args = arguments(&manifest, entry);
        let pruned = plan(&args, &[]);
        let mut off = args.clone();
        off.extend(["--search-space-pruning".to_owned(), "all=off".to_owned()]);
        let unpruned = plan(&off, &[]);
        let undominated = plan(&args, &[("ASAP_STAGE3_THETA_DOMINANCE", "off")]);
        for (without, other) in [
            ("the rules", &unpruned),
            ("θ-family dominance", &undominated),
        ] {
            match (pruned.1, other.1) {
                (Some(a), Some(b)) if (a - b).abs() <= 1e-9 * a.abs().max(b.abs()) => {}
                (None, None) if pruned.0 == other.0 => {}
                (a, b) => failures.push(format!("{id}: {a:?}/s, {b:?}/s without {without}")),
            }
        }
    }
    std::fs::remove_dir_all(&scratch).unwrap();
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// Each manifest entry names a known deployment and an existing input, and
/// builds its arguments.
#[test]
fn manifest_entries_build_their_arguments() {
    let manifest: Value = serde_json::from_str(
        &std::fs::read_to_string(snapshots_dir().join("manifest.json")).unwrap(),
    )
    .unwrap();
    for entry in manifest["workloads"].as_array().unwrap() {
        for key in ["workload", "tables"] {
            if let Some(path) = entry[key].as_str() {
                assert!(repository_root().join(path).is_file(), "{entry}: no {path}");
            }
        }
        let args = arguments(&manifest, entry);
        for path in args.iter().skip(2).filter(|arg| arg.ends_with(".json")) {
            assert!(repository_root().join(path).is_file(), "{entry}: no {path}");
        }
        assert_eq!(
            args.iter().any(|a| a == "--ignore-accuracy-guarantees"),
            entry["accuracy_guarantees"] == json!("ignored")
        );
    }
}

/// A snapshot keeps every query's text.
#[test]
fn snapshot_keeps_the_queries() {
    let document = json!({
        "accuracy_guarantees": "enforced",
        "workload": {"queries": [{"text": "q1"}, {"text": "q2"}]},
        "stage3_plan_selection": {
            "plan": {"nodes": [1]},
            "cost": {"cost_per_second": 0.3},
            "accepted_accuracy_per_query": [],
        },
    });
    let snapshot = snapshot_of(&document);
    assert_eq!(snapshot["queries"], json!(["q1", "q2"]));
    assert_eq!(
        snapshot["selected"]["cost"],
        json!({"cost_per_second": 0.3})
    );
}
