//! `asapdb plan`: the plan and the summary it prints, and the
//! collector-views files it writes, which are the golden ones
//! ([`collector_views_file_matches_the_golden_file`]).

use std::path::{Path, PathBuf};

mod common;
use common::{arg, asapdb, exits_with, plan_file, repo, text};

/// The parallelism viewer's example workload: two PromQL queries over a
/// gauge and a counter, the golden collector-views file's workload.
const PARALLELISM_EXAMPLE: &str = "asap-integration-tests/tests/data/parallelism-example.json";
/// Today's collector's capabilities: the data plane's copy, shared with the
/// integration tests (the planner's tests keep their own).
const COLLECTOR_CAPABILITIES: &str =
    "asap-integration-tests/tests/data/collector-capabilities.json";

/// Without `-o`, `plan` prints the summary and writes nothing. The
/// configuration file's `planning` settings reach the planner, and a flag
/// overrides them.
#[test]
fn plan_prints_a_summary_for_the_configuration() {
    let dir = tempfile::tempdir().unwrap();
    let workload = repo("docs/examples/planner-layering-example1.json");
    let (summary, _) = exits_with(0, &["plan", "--workload", arg(&workload)]);
    // Raw data is kept by default, and the plan reads it.
    assert!(summary.starts_with("stored views: 0\n"), "{summary}");
    assert!(summary.contains("\npredicted cost: "), "{summary}");

    let config = dir.path().join("asapdb.yaml");
    std::fs::write(&config, "planning: {deployment_capabilities: caps.json}\n").unwrap();
    let capabilities = |file: &str, retained: bool| {
        let path = dir.path().join(file);
        std::fs::write(&path, format!("{{\"raw_data_retained\": {retained}}}")).unwrap();
        path
    };
    capabilities("caps.json", false);
    let retained = capabilities("retained.json", true);
    let args = [
        "plan",
        "--workload",
        arg(&workload),
        "--config",
        arg(&config),
    ];
    let (configured, _) = exits_with(0, &args);
    assert!(!configured.starts_with("stored views: 0\n"), "{configured}");
    let flag = ["--deployment-capabilities", arg(&retained)];
    assert_eq!(exits_with(0, &[&args[..], &flag].concat()).0, summary);
}

/// The planner counts on cached final answers only when the server keeps
/// them: without, the plan keeps a range request's whole span. A capability
/// the deployment-capabilities file names wins.
#[test]
fn planning_follows_the_result_cache_setting() {
    let dir = tempfile::tempdir().unwrap();
    let workload = dir.path().join("workload.json");
    let example = repo("docs/examples/planner-layering-example1.json");
    let mut json: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(example).unwrap()).unwrap();
    let queries = &mut json["query_workload"]["repeating_queries"];
    for query in queries.as_array_mut().unwrap() {
        query["range_evaluation"] = serde_json::json!({"step_ms": 10_000, "span_ms": 600_000});
    }
    std::fs::write(&workload, json.to_string()).unwrap();
    let capabilities = dir.path().join("caps.json");
    std::fs::write(&capabilities, r#"{"final_query_results_cached": true}"#).unwrap();
    let plan = |settings: &[&str]| {
        let out = dir.path().join("plan.json");
        let args = ["plan", "--workload", arg(&workload), "-o", arg(&out)];
        exits_with(0, &[&args[..], settings].concat());
        std::fs::read_to_string(out).unwrap()
    };
    let cached = plan(&[]);
    let no_cache = ["--set", "query.result_cache=false"];
    assert_ne!(plan(&no_cache), cached);
    let named = ["--deployment-capabilities", arg(&capabilities)];
    assert_eq!(plan(&[&no_cache[..], &named].concat()), cached);
}

/// `explain` takes its thread counts from the settings, and without them
/// from `--cores`.
#[test]
fn explain_takes_its_threads_from_the_settings() {
    let dir = tempfile::tempdir().unwrap();
    let plan = plan_file(dir.path(), &repo(PARALLELISM_EXAMPLE));
    let config = dir.path().join("asapdb.yaml");
    std::fs::write(&config, "threads: {ingest: 3, precompute: 2}\n").unwrap();
    let explain = ["explain", "--plan", arg(&plan), "--cores", "16"];
    let (defaults, _) = exits_with(0, &explain);
    assert!(
        defaults.contains("ingestion: 4 ingest threads, 4 precompute threads"),
        "{defaults}"
    );
    let settings = ["--config", arg(&config), "--set", "threads.query=5"];
    let (configured, _) = exits_with(0, &[&explain[..], &settings].concat());
    assert!(
        configured.contains("ingestion: 3 ingest threads, 2 precompute threads"),
        "{configured}"
    );
    assert!(
        configured.contains("queries: 5 query threads"),
        "{configured}"
    );
    assert_ne!(
        exits_with(
            0,
            &[&explain[..], &["--set", "precompute.mode=window"]].concat()
        )
        .0,
        defaults
    );
}

/// `asapdb plan --collector-views` writes the same
/// `collector-views.json`, byte for byte, as the golden file
/// `tests/data/collector-views.json`: [`PARALLELISM_EXAMPLE`] planned with
/// this backend's default deployment inputs, then its collector views for
/// [`COLLECTOR_CAPABILITIES`] with one promoted resource attribute. The file
/// carries the collector's sub-DAG with every node's operator, schema and
/// parameters and the plan id (a hash of the whole selected DAG), so it pins
/// the planner's whole selected plan for this workload, not only the
/// collector-view rule: a planner change that selects another plan fails it
/// too. `UPDATE_COLLECTOR_VIEWS_GOLDEN=1` rewrites the golden file instead of
/// comparing.
#[test]
fn collector_views_file_matches_the_golden_file() {
    let dir = tempfile::tempdir().unwrap();
    let plan = plan_file(dir.path(), &repo(PARALLELISM_EXAMPLE));
    let views = dir.path().join("collector-views.json");
    let capabilities = repo(COLLECTOR_CAPABILITIES);
    let args = [
        "plan",
        "--from-plan",
        arg(&plan),
        "--collector-capabilities",
        arg(&capabilities),
        "--collector-views",
        arg(&views),
        "--otlp-promote-resource-attributes",
        "deployment.environment",
    ];
    exits_with(0, &args);
    let golden = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/data/collector-views.json");
    assert_matches_golden(&std::fs::read(&views).unwrap(), &golden);
}

/// Asserts that `written` is the file at `golden`, byte for byte, printing
/// the first differing line; with `UPDATE_COLLECTOR_VIEWS_GOLDEN=1`, writes
/// `written` there instead.
fn assert_matches_golden(written: &[u8], golden: &Path) {
    if std::env::var("UPDATE_COLLECTOR_VIEWS_GOLDEN").as_deref() == Ok("1") {
        std::fs::create_dir_all(golden.parent().unwrap()).unwrap();
        std::fs::write(golden, written).unwrap();
        return;
    }
    let expected = std::fs::read(golden).unwrap_or_else(|e| {
        panic!(
            "{}: {e} (UPDATE_COLLECTOR_VIEWS_GOLDEN=1 writes it)",
            golden.display()
        )
    });
    if written == expected {
        return;
    }
    let (written, expected) = (text(written), text(&expected));
    let lines = written.lines().count().max(expected.lines().count());
    let end = std::iter::repeat("<end of file>");
    // Files that differ only in line endings have no differing line.
    let (line, (got, want)) = written
        .lines()
        .chain(end.clone())
        .zip(expected.lines().chain(end))
        .take(lines)
        .enumerate()
        .find(|(_, (got, want))| got != want)
        .unwrap_or((lines, ("<line endings>", "<line endings>")));
    panic!(
        "the collector-views file differs from {} at line {}:\n  written: {got}\n  golden:  {want}\n\
         rerun with UPDATE_COLLECTOR_VIEWS_GOLDEN=1 if the change is intended",
        golden.display(),
        line + 1
    );
}

/// The corpus: every workload in `docs/examples` and in
/// `asap-integration-tests/tests/workloads`.
fn corpus_workloads() -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = ["docs/examples", "asap-integration-tests/tests/workloads"]
        .iter()
        .flat_map(|dir| std::fs::read_dir(repo(dir)).unwrap())
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|e| e == "json"))
        .collect();
    files.sort();
    files
}

/// For every corpus workload, planned by `asapdb plan` for this backend
/// keeping raw data and not, the collector-views file `--collector-views`
/// writes is the golden one in `tests/data/collector-views-corpus/`
/// (`<workload>-raw-<true|false>.json`). A case with no golden file must not
/// produce a file: the cases that do not plan, or whose collector views are
/// refused, are left out (listed in the stack's pull requests), so a planner
/// change that makes one of them succeed, or makes a pinned one fail, shows
/// here. `UPDATE_COLLECTOR_VIEWS_GOLDEN=1` rewrites the golden files.
#[test]
fn corpus_collector_views_files_match_their_golden_files() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let golden_dir =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/data/collector-views-corpus");
    let without_raw_data = dir.join("without-raw-data.json");
    std::fs::write(&without_raw_data, r#"{"raw_data_retained": false}"#).unwrap();
    let update = std::env::var("UPDATE_COLLECTOR_VIEWS_GOLDEN").as_deref() == Ok("1");
    let (mut pinned, mut left_out) = (0, Vec::new());
    for workload in corpus_workloads() {
        for raw_data_retained in [true, false] {
            let stem = workload.file_stem().unwrap().to_str().unwrap();
            let case = format!("{stem}-raw-{raw_data_retained}");
            let plan = dir.join(format!("{case}.plan.json"));
            let views = dir.join(format!("{case}.views.json"));
            let mut plan_args = vec![
                "plan",
                "--workload",
                workload.to_str().unwrap(),
                "--out",
                plan.to_str().unwrap(),
            ];
            if !raw_data_retained {
                plan_args.extend([
                    "--deployment-capabilities",
                    without_raw_data.to_str().unwrap(),
                ]);
            }
            let capabilities = repo(COLLECTOR_CAPABILITIES);
            let output = asapdb(&plan_args);
            let output = if output.status.success() {
                asapdb(&[
                    "plan",
                    "--from-plan",
                    plan.to_str().unwrap(),
                    "--collector-capabilities",
                    capabilities.to_str().unwrap(),
                    "--collector-views",
                    views.to_str().unwrap(),
                ])
            } else {
                output
            };
            let golden = golden_dir.join(format!("{case}.json"));
            if output.status.success() {
                assert!(
                    update || golden.exists(),
                    "{case}: written, but no golden file"
                );
                assert_matches_golden(&std::fs::read(&views).unwrap(), &golden);
                pinned += 1;
            } else {
                let why = text(&output.stderr);
                assert!(!golden.exists(), "{case}: pinned, but refused now: {why}");
                left_out.push(format!(
                    "{case}: {}",
                    why.lines().last().unwrap_or_default()
                ));
            }
        }
    }
    eprintln!("{pinned} pinned; left out:\n{}", left_out.join("\n"));
    assert!(pinned > 0);
}
