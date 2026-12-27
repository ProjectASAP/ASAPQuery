//! `asapdb-cli check`: a command line the server starts with is accepted; the
//! refusals the server's startup makes (another plan's workload, a
//! hand-edited plan, a hand-edited collector-views file the parallelism
//! plan or the ingest engine refuses, the dry run, the view directory,
//! `--no-forward`) exit non-zero with the server's message, compared with
//! the server's own for the startup steps. And the collector-views file
//! `asapdb-cli plan --emit-collector-views` writes is the golden one
//! ([`collector_views_file_matches_the_golden_file`]).

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use asap_data_plane_server::server_args::ServerArgs;
use asap_data_plane_server::startup::serve;
use serde_json::Value;

/// The workload the plans below are planned from (a quantile, whose
/// DDSketch view the collector can build), and another workload.
const WORKLOAD: &str = "asap-integration-tests/tests/workloads/sketch-plan-quantile-single.json";
const OTHER_WORKLOAD: &str = "docs/examples/planner-layering-example1.json";
/// The parallelism viewer's example workload: two PromQL queries over a
/// gauge and a counter, the golden collector-views file's workload.
const PARALLELISM_EXAMPLE: &str = "asap-integration-tests/tests/data/parallelism-example.json";
/// Today's collector's capabilities: the data plane's copy, shared with the
/// integration tests (the planner's tests keep their own).
const COLLECTOR_CAPABILITIES: &str =
    "asap-integration-tests/tests/data/collector-capabilities.json";

/// `relative`, a path in the repository.
fn repo(relative: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(relative)
}

/// A new empty directory for one test's files.
fn scratch(test: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("asapdb-cli-{test}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn cli(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_asapdb-cli"))
        .args(args)
        .output()
        .expect("asapdb-cli runs")
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

/// `dir/plan.json`, planned from [`WORKLOAD`] by `asapdb-cli plan`.
fn plan_file(dir: &Path) -> PathBuf {
    plan_file_of(dir, WORKLOAD)
}

/// `dir/plan.json`, planned from the workload at `workload` (a repository
/// path) by `asapdb-cli plan`.
fn plan_file_of(dir: &Path, workload: &str) -> PathBuf {
    let plan = dir.join("plan.json");
    let output = cli(&[
        "plan",
        "--workload",
        repo(workload).to_str().unwrap(),
        "--out",
        plan.to_str().unwrap(),
    ]);
    assert!(output.status.success(), "{}", text(&output.stderr));
    plan
}

/// `dir/collector-views.json`, written for `plan` from
/// [`COLLECTOR_CAPABILITIES`] by `asapdb-cli plan --plan`.
fn collector_views_file(dir: &Path, plan: &Path) -> PathBuf {
    collector_views_file_with(dir, plan, &[])
}

/// [`collector_views_file`] with `more` arguments to `asapdb-cli plan`.
fn collector_views_file_with(dir: &Path, plan: &Path, more: &[&str]) -> PathBuf {
    let views = dir.join("collector-views.json");
    let capabilities = repo(COLLECTOR_CAPABILITIES);
    let args = [
        "plan",
        "--plan",
        plan.to_str().unwrap(),
        "--collector-capabilities",
        capabilities.to_str().unwrap(),
        "--emit-collector-views",
        views.to_str().unwrap(),
    ];
    let output = cli(&[&args[..], more].concat());
    assert!(output.status.success(), "{}", text(&output.stderr));
    views
}

/// The JSON file at `path`, changed by `edit` and written back.
fn edit_json(path: &Path, edit: impl FnOnce(&mut Value)) {
    let mut value: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    edit(&mut value);
    std::fs::write(path, serde_json::to_string_pretty(&value).unwrap()).unwrap();
}

/// `asapdb-cli check` with `args`; asserts it refused and returns its
/// standard error.
fn refused(args: &[&str]) -> String {
    let output = cli(&[&["check"], args].concat());
    assert!(
        !output.status.success(),
        "accepted: {}",
        text(&output.stdout)
    );
    let stderr = text(&output.stderr);
    // The server's own error output: anyhow's, as `main` returns it.
    assert!(stderr.starts_with("Error: "), "{stderr}");
    stderr
}

/// The plan with its workload and its collector views installs: `check`
/// exits 0 and lists the plan's queries.
#[test]
fn a_plan_the_server_installs_is_accepted() {
    let dir = scratch("accepted");
    let plan = plan_file(&dir);
    let views = collector_views_file(&dir, &plan);
    let output = cli(&[
        "check",
        "--plan",
        plan.to_str().unwrap(),
        "--workload",
        repo(WORKLOAD).to_str().unwrap(),
        "--collector-views",
        views.to_str().unwrap(),
    ]);
    assert!(output.status.success(), "{}", text(&output.stderr));
    let stdout = text(&output.stdout);
    assert!(
        stdout.starts_with("ok: the server starts with plan "),
        "{stdout}"
    );
    let plan: Value = serde_json::from_str(&std::fs::read_to_string(&plan).unwrap()).unwrap();
    for query in plan["query_texts"].as_array().unwrap() {
        assert!(stdout.contains(query.as_str().unwrap()), "{stdout}");
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// A plan the source phase pushes nothing of ([`OTHER_WORKLOAD`] with raw
/// data kept: no node goes to the collector) gets a collector-views file
/// with an empty sub-DAG. The server starts with it (`serve`, as its `main`
/// runs it) and `check` accepts it; the collector builds no view, the data
/// plane reads every metric raw, and the server saves the file in the view
/// directory.
#[test]
fn a_plan_with_nothing_on_the_collector_starts_the_server() {
    use asap_collector_contract::views_file::CollectorViewsFile;
    use clap::Parser;
    let dir = scratch("nothing-on-the-collector");
    let _removed = RemovedOnDrop(dir.clone());
    let plan = plan_file_of(&dir, OTHER_WORKLOAD);
    let views = collector_views_file(&dir, &plan);
    let file: CollectorViewsFile =
        serde_json::from_str(&std::fs::read_to_string(&views).unwrap()).unwrap();
    assert!(file.dag.nodes.is_empty() && file.dag.roots.is_empty());
    assert_eq!(file.views_by_match_key(), Ok(Vec::new()));
    assert!(asap_ingest_engine::CollectorViewOptions::from(&file)
        .views
        .is_empty());
    assert!(!file.backend_reads_raw.is_empty());
    assert!(file.backend_reads_raw.values().all(|read_raw| *read_raw));
    let view_dir = dir.join("views");
    let args = [
        "--plan",
        plan.to_str().unwrap(),
        "--view-dir",
        view_dir.to_str().unwrap(),
        "--collector-views",
        views.to_str().unwrap(),
    ];
    let output = cli(&[&["check"], &args[..]].concat());
    assert!(output.status.success(), "{}", text(&output.stderr));
    let parsed = ServerCommandLine::try_parse_from(
        std::iter::once("asapdb-server").chain(args.iter().copied()),
    )
    .expect("the server parses the flags");
    let started = serve(&parsed.args).expect("the server starts");
    started.state.engine.stop();
    let saved: CollectorViewsFile = serde_json::from_str(
        &std::fs::read_to_string(view_dir.join("collector-views.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(saved, file);
}

/// [`a_plan_with_nothing_on_the_collector_starts_the_server`]'s file edited
/// to mark its metric dropped: no view reads `http_requests_total`, so its
/// samples would be lost. The server refuses it with views kept in memory
/// only (`--no-view-persistence`, no view directory to compare with), and
/// `check` refuses it alike.
#[test]
fn a_file_dropping_a_metric_no_view_reads_is_refused_without_view_persistence() {
    let dir = scratch("drops-a-metric");
    let _removed = RemovedOnDrop(dir.clone());
    let plan = plan_file_of(&dir, OTHER_WORKLOAD);
    let views = collector_views_file(&dir, &plan);
    edit_json(&views, |file| {
        file["backend_reads_raw"]["http_requests_total"] = false.into();
    });
    let args = [
        "--plan",
        plan.to_str().unwrap(),
        "--no-view-persistence",
        "--collector-views",
        views.to_str().unwrap(),
    ];
    let server = server_refusal(&args);
    assert!(
        server.contains("marks metric http_requests_total false")
            && server.contains("--emit-collector-views"),
        "{server}"
    );
    let check = cli(&[&["check"], &args[..]].concat());
    assert!(!check.status.success());
    assert_eq!(error_of(&check), server);
}

/// A workload whose queries are not the plan's is refused, as the server
/// refuses its `--workload`.
#[test]
fn another_plans_workload_is_refused() {
    let dir = scratch("other-workload");
    let plan = plan_file(&dir);
    let stderr = refused(&[
        "--plan",
        plan.to_str().unwrap(),
        "--workload",
        repo(OTHER_WORKLOAD).to_str().unwrap(),
    ]);
    assert!(
        stderr.contains("the workload is not the one the plan was planned from"),
        "{stderr}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// A plan with a query added by hand fails the plan's own checks.
#[test]
fn a_hand_edited_plan_is_refused() {
    let dir = scratch("edited-plan");
    let plan = plan_file(&dir);
    edit_json(&plan, |plan| {
        plan["query_texts"]
            .as_array_mut()
            .unwrap()
            .push("up".into());
    });
    let stderr = refused(&["--plan", plan.to_str().unwrap()]);
    assert!(
        stderr.contains("query texts do not match the DAG's 1 roots"),
        "{stderr}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// A collector-views file edited to name a view the plan does not
/// materialize (its view renumbered): the parallelism plan has no task for it, and the install
/// is refused with the parallelism plan's reason.
#[test]
fn a_collector_view_the_plan_does_not_have_is_refused_by_the_parallelism_plan() {
    let dir = scratch("edited-views-node");
    let plan = plan_file(&dir);
    let views = collector_views_file(&dir, &plan);
    let unknown = 999_999;
    edit_json(&views, |file| {
        let root = file["dag"]["roots"][0].clone();
        for node in file["dag"]["nodes"].as_array_mut().unwrap() {
            if node["id"] == root {
                node["id"] = unknown.into();
            }
        }
        for edge in file["dag"]["edges"].as_array_mut().unwrap() {
            if edge["consumer"] == root {
                edge["consumer"] = unknown.into();
            }
        }
        file["dag"]["roots"][0] = unknown.into();
    });
    let stderr = refused(&[
        "--plan",
        plan.to_str().unwrap(),
        "--collector-views",
        views.to_str().unwrap(),
    ]);
    assert!(
        stderr.contains(&format!(
            "source view {unknown} is not a materialized view refreshed at ingestion"
        )),
        "{stderr}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// A collector-views file edited to another plan's id is refused by the
/// ingest engine's install.
#[test]
fn another_plans_collector_views_are_refused() {
    let dir = scratch("edited-views-plan");
    let plan = plan_file(&dir);
    let views = collector_views_file(&dir, &plan);
    edit_json(&views, |file| file["plan_id"] = "an earlier plan".into());
    let stderr = refused(&[
        "--plan",
        plan.to_str().unwrap(),
        "--collector-views",
        views.to_str().unwrap(),
    ]);
    assert!(
        stderr.contains("the collector views are of plan an earlier plan"),
        "{stderr}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// The error a run printed: its standard error from the first `Error: `
/// line on (the server also logs before it).
fn error_of(output: &Output) -> String {
    let stderr = text(&output.stderr);
    match stderr.find("Error: ") {
        Some(at) => stderr[at..].to_string(),
        None => panic!(
            "no error (exit {:?}): {stderr}{}",
            output.status,
            text(&output.stdout)
        ),
    }
}

/// The server's own command line (`asapdb-server`'s flags), for [`serve`].
#[derive(clap::Parser)]
#[command(name = "asapdb-server")]
struct ServerCommandLine {
    #[command(flatten)]
    args: ServerArgs,
}

/// What `asapdb-server` with `args` prints when its start fails: the
/// server's own start up to binding its ports (`startup::serve`, as its
/// `main` runs it), in this process, with `main`'s error output. It must
/// fail.
fn server_refusal(args: &[&str]) -> String {
    use clap::Parser;
    let parsed = ServerCommandLine::try_parse_from(
        std::iter::once("asapdb-server").chain(args.iter().copied()),
    )
    .expect("the server parses the flags");
    match serve(&parsed.args) {
        Ok(started) => {
            started.state.engine.stop();
            panic!("the server started with {args:?}: it should have refused");
        }
        // As `main` returning the error prints it.
        Err(error) => format!("Error: {error:?}\n"),
    }
}

/// `check` and the server, given the same command line, refuse it with the
/// same error, for refusals at each step of the startup: the listen
/// address, the `--ingest-file` (missing, or without its value column), the
/// dry run under `--run-memory-limit-bytes`, the view directory, the
/// collector views' match keys, and `--no-forward`'s install check. The
/// server's side is its start in this process (`serve`), so the test needs
/// no built server executable.
#[test]
fn check_and_the_server_refuse_a_command_line_alike() {
    let dir = scratch("alike");
    let plan = plan_file(&dir);
    let plan_flag = plan.to_str().unwrap().to_string();
    let views_dir = dir.join("views");
    std::fs::create_dir_all(&views_dir).unwrap();
    let views_flag = views_dir.to_str().unwrap().to_string();

    // A view directory that is a file.
    let not_a_dir = dir.join("not-a-dir");
    std::fs::write(&not_a_dir, "").unwrap();

    // A collector-views file with its view twice (a second node of the same
    // definition): two views, one match key.
    let duplicated = collector_views_file(&dir, &plan);
    edit_json(&duplicated, |file| {
        let root = file["dag"]["roots"][0].clone();
        let mut copy = file["dag"]["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|node| node["id"] == root)
            .unwrap()
            .clone();
        copy["id"] = 999_999.into();
        file["dag"]["nodes"].as_array_mut().unwrap().push(copy);
        let mut edge = file["dag"]["edges"]
            .as_array()
            .unwrap()
            .iter()
            .find(|edge| edge["consumer"] == root)
            .unwrap()
            .clone();
        edge["consumer"] = 999_999.into();
        file["dag"]["edges"].as_array_mut().unwrap().push(edge);
        file["dag"]["roots"]
            .as_array_mut()
            .unwrap()
            .push(999_999.into());
    });

    // Example 1's plan (its `Scan` read at query time) with a predicate on a
    // column the `Scan` does not have: its queries do not compile, which
    // `--no-forward` refuses at install (the fixture of
    // asap-integration-tests/tests/no_forward.rs).
    let uncompilable = dir.join("uncompilable.json");
    let output = cli(&[
        "plan",
        "--workload",
        repo(OTHER_WORKLOAD).to_str().unwrap(),
        "--out",
        uncompilable.to_str().unwrap(),
    ]);
    assert!(output.status.success(), "{}", text(&output.stderr));
    edit_json(&uncompilable, |plan| {
        for node in plan["dag"]["nodes"].as_array_mut().unwrap() {
            // `get_mut`, not indexing, which would add the keys to the
            // other nodes.
            let scan = node
                .get_mut("payload")
                .and_then(|payload| payload.get_mut("NonASAP"))
                .and_then(|op| op.get_mut("Scan"))
                .and_then(Value::as_object_mut);
            if let Some(scan) = scan {
                scan["predicates"]
                    .as_array_mut()
                    .unwrap()
                    .push(serde_json::json!({"Column": 99}));
            }
        }
    });

    // A CSV without the value column `--ingest-value-col` names.
    let no_value_column = dir.join("no-value-column.csv");
    std::fs::write(&no_value_column, "x,ts\n1,1000\n").unwrap();
    let ingest = |path: &Path| -> Vec<String> {
        [
            "--ingest-file",
            path.to_str().unwrap(),
            "--ingest-metric-name",
            "data",
            "--ingest-value-col",
            "v",
            "--ingest-timestamp-col",
            "ts",
        ]
        .map(String::from)
        .to_vec()
    };

    let cases: Vec<(&str, Vec<String>, &str)> = vec![
        (
            "an --ingest-file that does not exist",
            [
                vec![
                    "--plan".into(),
                    plan_flag.clone(),
                    "--view-dir".into(),
                    views_flag.clone(),
                ],
                ingest(&dir.join("missing.csv")),
            ]
            .concat(),
            "missing.csv",
        ),
        (
            "an --ingest-file without the value column",
            [
                vec![
                    "--plan".into(),
                    plan_flag.clone(),
                    "--view-dir".into(),
                    views_flag.clone(),
                ],
                ingest(&no_value_column),
            ]
            .concat(),
            "no column \"v\" in the CSV header",
        ),
        (
            "a --listen that is not an address",
            vec![
                "--plan".into(),
                plan_flag.clone(),
                "--view-dir".into(),
                views_flag.clone(),
                "--listen".into(),
                "not-an-address".into(),
            ],
            "--listen not-an-address: not an address to listen on",
        ),
        (
            "the dry run under a run memory limit of 0",
            vec![
                "--plan".into(),
                plan_flag.clone(),
                "--view-dir".into(),
                views_flag.clone(),
                "--run-memory-limit-bytes".into(),
                "0".into(),
            ],
            "",
        ),
        (
            "a view directory that is a file",
            vec![
                "--plan".into(),
                plan_flag.clone(),
                "--view-dir".into(),
                not_a_dir.to_str().unwrap().into(),
            ],
            "is not a directory",
        ),
        (
            "two collector views with one match key",
            vec![
                "--plan".into(),
                plan_flag.clone(),
                "--view-dir".into(),
                views_flag.clone(),
                "--collector-views".into(),
                duplicated.to_str().unwrap().into(),
            ],
            "could not be told apart",
        ),
        (
            "--no-forward with a query the data plane cannot run",
            vec![
                "--plan".into(),
                uncompilable.to_str().unwrap().into(),
                "--view-dir".into(),
                views_flag.clone(),
                "--no-forward".into(),
            ],
            "--no-forward refuses a plan with queries the data plane cannot run",
        ),
    ];
    for (case, args, expected) in cases {
        let args: Vec<&str> = args.iter().map(String::as_str).collect();
        let check = cli(&[&["check"], args.as_slice()].concat());
        assert!(!check.status.success(), "{case}: check accepted it");
        // `check` writes nothing in the view directory.
        assert_eq!(std::fs::read_dir(&views_dir).unwrap().count(), 0, "{case}");
        let server = server_refusal(&args);
        assert_eq!(error_of(&check), server, "{case}");
        assert!(server.contains(expected), "{case}: {server}");
        // The next case starts from an empty view directory again.
        std::fs::remove_dir_all(&views_dir).unwrap();
        std::fs::create_dir_all(&views_dir).unwrap();
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// Removes its directory when dropped, so a test's scratch files go even
/// when an assertion fails first.
struct RemovedOnDrop(PathBuf);

impl Drop for RemovedOnDrop {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// `asapdb-cli plan --emit-collector-views` writes the same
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
    let dir = scratch("collector-views-golden");
    let _removed = RemovedOnDrop(dir.clone());
    let plan = plan_file_of(&dir, PARALLELISM_EXAMPLE);
    let views = collector_views_file_with(
        &dir,
        &plan,
        &[
            "--otlp-promote-resource-attributes",
            "deployment.environment",
        ],
    );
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

/// For every corpus workload, planned by `asapdb-cli plan` for this backend
/// keeping raw data and not, the collector-views file `--emit-collector-views`
/// writes is the golden one in `tests/data/collector-views-corpus/`
/// (`<workload>-raw-<true|false>.json`). Every case plans and writes a file;
/// a plan the source phase pushes nothing of writes a file with an empty
/// sub-DAG (no collector views). `UPDATE_COLLECTOR_VIEWS_GOLDEN=1` rewrites
/// the golden files.
#[test]
fn corpus_collector_views_files_match_their_golden_files() {
    let dir = scratch("collector-views-corpus");
    let _removed = RemovedOnDrop(dir.clone());
    let golden_dir =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/data/collector-views-corpus");
    let without_raw_data = dir.join("without-raw-data.json");
    std::fs::write(&without_raw_data, r#"{"raw_data_retained": false}"#).unwrap();
    let update = std::env::var("UPDATE_COLLECTOR_VIEWS_GOLDEN").as_deref() == Ok("1");
    let workloads = corpus_workloads();
    let mut pinned = 0;
    for workload in &workloads {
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
            let output = cli(&plan_args);
            assert!(
                output.status.success(),
                "{case}: plan: {}",
                text(&output.stderr)
            );
            let output = cli(&[
                "plan",
                "--plan",
                plan.to_str().unwrap(),
                "--collector-capabilities",
                capabilities.to_str().unwrap(),
                "--emit-collector-views",
                views.to_str().unwrap(),
            ]);
            assert!(
                output.status.success(),
                "{case}: --emit-collector-views: {}",
                text(&output.stderr)
            );
            let golden = golden_dir.join(format!("{case}.json"));
            assert!(
                update || golden.exists(),
                "{case}: written, but no golden file"
            );
            assert_matches_golden(&std::fs::read(&views).unwrap(), &golden);
            pinned += 1;
        }
    }
    assert_eq!(pinned, 2 * workloads.len());
}
