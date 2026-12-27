//! The user guide's examples, planned by `asapdb-cli plan` as a user runs
//! it, so a page cannot drift from what the planner does:
//!
//! - docs/user-guide/workload/supported-queries.md: every example in its
//!   tables plans exactly, and is answered with a sketch for exactly the
//!   error metrics its "Approximate with" cell names
//!   ([`supported_queries_tables_match_the_planner`]); the patterns it says
//!   are refused are refused with the error it quotes.
//! - docs/user-guide/accuracy-and-cost.md: its table of memory and cost at
//!   each accuracy target is what planning its workload gives
//!   ([`accuracy_and_cost_table_matches_the_planner`]).
//! - docs/user-guide/workload/writing-a-workload.md: its example workloads
//!   plan and pass `asapdb-cli check`, and each common mistake fails with
//!   the message the page quotes
//!   ([`writing_a_workload_mistakes_fail_with_the_quoted_messages`]).
//!
//! The pages quote the example files with `<!-- include: ... -->`, which
//! scripts/ci/check_docs.py compares with the files.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use serde_json::{json, Value};

const SUPPORTED_QUERIES: &str = "docs/user-guide/workload/supported-queries.md";
const ACCURACY_AND_COST: &str = "docs/user-guide/accuracy-and-cost.md";
const WRITING_A_WORKLOAD: &str = "docs/user-guide/workload/writing-a-workload.md";
const WRITE_A_WORKLOAD_PROMPT: &str = "docs/prompts/write-a-workload.md";
/// The data workload the supported-queries tables are planned against.
const SUPPORTED_QUERIES_DATA: &str = "docs/examples/user-guide/supported-queries-data.json";
const SQL_TABLES: &str = "docs/examples/user-guide/sql-tables.json";
const MINIMAL_WORKLOAD: &str = "docs/examples/user-guide/minimal-workload.json";
const WEB_SERVICE_WORKLOAD: &str = "docs/examples/user-guide/web-service-workload.json";
const P99_WORKLOAD: &str = "docs/examples/user-guide/p99-latency-workload.json";
/// The error metrics a supported-queries row is planned in.
const ERROR_METRICS: [&str; 3] = ["absolute", "relative", "rank"];
/// A range query's `range_evaluation` in the supported-queries tables:
/// the last hour at 1 min steps, as the page says.
const RANGE_EVALUATION: &str = r#"{"step_ms": 60000, "span_ms": 3600000}"#;

/// `relative`, a path in the repository.
fn repo(relative: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(relative)
}

fn read(relative: &str) -> String {
    std::fs::read_to_string(repo(relative)).unwrap_or_else(|e| panic!("reading {relative}: {e}"))
}

fn read_json(relative: &str) -> Value {
    serde_json::from_str(&read(relative)).unwrap_or_else(|e| panic!("parsing {relative}: {e}"))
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

/// What one `asapdb-cli plan` run wrote: the plan file and the report.
struct Planned {
    plan: String,
    report: Value,
    stdout: String,
}

/// Plans `workload` with `asapdb-cli plan` and `extra` flags, in `dir`:
/// the plan and report it wrote, or its error output.
fn plan(dir: &Path, workload: &Value, extra: &[&str]) -> Result<Planned, String> {
    let workload_path = dir.join("workload.json");
    std::fs::write(&workload_path, workload.to_string()).unwrap();
    plan_file(dir, &workload_path, extra)
}

/// [`plan`] of the workload file at `workload_path`.
fn plan_file(dir: &Path, workload_path: &Path, extra: &[&str]) -> Result<Planned, String> {
    let (plan_path, report_path) = (dir.join("plan.json"), dir.join("report.json"));
    let mut args = vec![
        "plan",
        "--workload",
        workload_path.to_str().unwrap(),
        "--out",
        plan_path.to_str().unwrap(),
        "--report",
        report_path.to_str().unwrap(),
    ];
    args.extend_from_slice(extra);
    let output = cli(&args);
    if !output.status.success() {
        return Err(text(&output.stderr));
    }
    Ok(Planned {
        plan: std::fs::read_to_string(&plan_path).unwrap(),
        report: serde_json::from_str(&std::fs::read_to_string(&report_path).unwrap()).unwrap(),
        stdout: text(&output.stdout),
    })
}

/// The sketches a plan file keeps: each `"Sketch": "<name>"` in it.
fn sketches(plan: &str) -> BTreeSet<String> {
    const MARK: &str = r#""Sketch": ""#;
    plan.match_indices(MARK)
        .filter_map(|(at, _)| {
            let rest = &plan[at + MARK.len()..];
            rest.find('"').map(|end| rest[..end].to_string())
        })
        .collect()
}

/// A one-query workload in `language` over `data`, asked every minute,
/// with `accuracy`, as a range query when `range` is set.
fn one_query(language: &Value, query: &str, accuracy: Value, range: bool, data: &Value) -> Value {
    let mut entry = json!({
        "query": query,
        "demand": {"fixed_interval_at": {"interval": 60000, "evaluation_phase": 0}},
        "requirements": {"accuracy": accuracy},
        "predictability": {"predictable": {"known_at": null}},
    });
    if range {
        entry["range_evaluation"] = serde_json::from_str(RANGE_EVALUATION).unwrap();
    }
    json!({
        "query_workload": {"language": language, "repeating_queries": [entry]},
        "data_workload": data,
    })
}

/// One Markdown table of a page: its header cells and its rows' cells.
struct Table {
    header: Vec<String>,
    rows: Vec<Vec<String>>,
}

fn cells(line: &str) -> Vec<String> {
    let line = line.trim().trim_start_matches('|').trim_end_matches('|');
    line.split('|')
        .map(|cell| cell.trim().to_string())
        .collect()
}

/// Every table of `page`: a header line, a `|---|` line, then rows.
fn tables(page: &str) -> Vec<Table> {
    let lines: Vec<&str> = page.lines().collect();
    let mut found = Vec::new();
    let mut i = 0;
    while i + 1 < lines.len() {
        if lines[i].starts_with('|') && lines[i + 1].starts_with("|---") {
            let header = cells(lines[i]);
            let mut rows = Vec::new();
            i += 2;
            while i < lines.len() && lines[i].starts_with('|') {
                rows.push(cells(lines[i]));
                i += 1;
            }
            found.push(Table { header, rows });
        } else {
            i += 1;
        }
    }
    found
}

/// The text inside a cell's one code span.
fn code(cell: &str) -> &str {
    cell.strip_prefix('`')
        .and_then(|cell| cell.strip_suffix('`'))
        .unwrap_or_else(|| panic!("{cell:?} is not one code span"))
}

/// An "Approximate with" cell as (error metric, sketch) pairs: `—` is
/// none, else `relative (DDSketch), rank (KLL)`.
fn approximate_with(cell: &str) -> Vec<(String, String)> {
    if cell == "—" {
        return Vec::new();
    }
    cell.split(", ")
        .map(|item| {
            let (metric, sketch) = item
                .strip_suffix(')')
                .and_then(|item| item.split_once(" ("))
                .unwrap_or_else(|| panic!("{item:?} is not `metric (Sketch)`"));
            assert!(ERROR_METRICS.contains(&metric), "unknown metric {metric:?}");
            (metric.to_string(), sketch.to_string())
        })
        .collect()
}

/// Every example in supported-queries.md's tables plans exactly, and with
/// a target in each error metric it keeps the sketch its "Approximate
/// with" cell names for that metric, and no sketch for a metric the cell
/// leaves out.
#[test]
fn supported_queries_tables_match_the_planner() {
    let dir = scratch("supported-queries");
    let page = read(SUPPORTED_QUERIES);
    let data = read_json(SUPPORTED_QUERIES_DATA);
    let sql_tables = repo(SQL_TABLES);
    let mut checked = 0;
    let mut problems = Vec::new();
    for table in tables(&page) {
        let column = |name: &str| table.header.iter().position(|h| h == name);
        let (example, language, extra): (usize, Value, Vec<&str>) =
            if let Some(at) = column("Example (PromQL)") {
                (at, json!("promql"), vec![])
            } else if let Some(at) = column("Example (ClickHouse SQL)") {
                (
                    at,
                    json!({"sql": "clickhouse_sql"}),
                    vec!["--sql-tables", sql_tables.to_str().unwrap()],
                )
            } else {
                continue;
            };
        let approximate = column("Approximate with").expect("an Approximate with column");
        let asked_as = column("Asked as");
        for row in &table.rows {
            let query = code(&row[example]);
            let range = asked_as.is_some_and(|at| row[at] == "range");
            let expected = approximate_with(&row[approximate]);
            let exact = json!({"max_error": 0.0, "failure_probability": 0.0});
            if let Err(error) = plan(
                &dir,
                &one_query(&language, query, exact, range, &data),
                &extra,
            ) {
                problems.push(format!("{query}: exact target refused: {error}"));
                continue;
            }
            for metric in ERROR_METRICS {
                let accuracy = json!({"max_error": 0.05, "failure_probability": 0.05,
                                      "accuracy_metric": metric});
                let workload = one_query(&language, query, accuracy, range, &data);
                let kept = match plan(&dir, &workload, &extra) {
                    Ok(planned) => sketches(&planned.plan),
                    Err(error) => {
                        problems.push(format!("{query}: {metric} target refused: {error}"));
                        continue;
                    }
                };
                let want: BTreeSet<String> = expected
                    .iter()
                    .filter(|(m, _)| m == metric)
                    .map(|(_, sketch)| sketch.clone())
                    .collect();
                if kept != want {
                    problems.push(format!(
                        "{query}: with a {metric} target the plan keeps {kept:?}, the page says {want:?}"
                    ));
                }
            }
            checked += 1;
        }
    }
    assert!(
        checked >= 40,
        "only {checked} examples found in {SUPPORTED_QUERIES}"
    );
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

/// supported-queries.md's refused patterns are refused with the error it
/// quotes, and a dashboard variable in a label value plans as literal text.
#[test]
fn supported_queries_refusals_match_the_planner() {
    let dir = scratch("supported-queries-refusals");
    let page = read(SUPPORTED_QUERIES);
    let minimal = read_json(MINIMAL_WORKLOAD);

    let mut native = minimal.clone();
    native["data_workload"]["sources"]["http_requests_total"]["metric_type"] =
        json!("native_histogram");
    let mut grafana_range = minimal.clone();
    grafana_range["query_workload"]["repeating_queries"][0]["query"] =
        json!("sum by (job) (rate(http_requests_total[$__rate_interval]))");
    for (workload, message) in [
        (
            native,
            "unsupported feature: native histogram samples have no IR representation",
        ),
        (
            grafana_range,
            "PromQL parse error: unexpected character inside brackets: '$'",
        ),
    ] {
        let error = match plan(&dir, &workload, &[]) {
            Ok(_) => panic!("{workload} planned; the page says it is refused with {message:?}"),
            Err(error) => error,
        };
        assert!(error.contains(message), "{error}");
        assert!(
            page.contains(&format!("`{message}`")),
            "the page does not quote {message:?}"
        );
    }

    let mut label_variable = minimal;
    let query = r#"sum by (job) (rate(http_requests_total{service="$service"}[5m]))"#;
    label_variable["query_workload"]["repeating_queries"][0]["query"] = json!(query);
    let planned = plan(&dir, &label_variable, &[]).expect("a label variable plans as text");
    assert!(planned.plan.contains(r#"$service"#));
}

/// Megabytes (10^6 bytes) with one decimal, as the accuracy page writes
/// memory.
fn megabytes(bytes: f64) -> String {
    format!("{:.1} MB", bytes / 1e6)
}

/// accuracy-and-cost.md's table: planning its workload at each target
/// gives the summary, memory and cost its rows say. Also: without raw
/// samples, an exact target fails with the error the page quotes.
#[test]
fn accuracy_and_cost_table_matches_the_planner() {
    let dir = scratch("accuracy-and-cost");
    let page = read(ACCURACY_AND_COST);
    let workload = read_json(P99_WORKLOAD);
    let with_target = |metric: Option<&str>, max_error: f64| {
        let mut workload = workload.clone();
        let accuracy =
            &mut workload["query_workload"]["repeating_queries"][0]["requirements"]["accuracy"];
        *accuracy = match metric {
            Some(metric) => json!({"max_error": max_error, "failure_probability": 0.01,
                                   "accuracy_metric": metric}),
            None => json!({"max_error": 0.0, "failure_probability": 0.0}),
        };
        workload
    };
    // The file as written is the first row's target.
    assert_eq!(with_target(Some("relative"), 0.05), workload);
    let mut summaries = BTreeSet::new();
    let mut missing = Vec::new();
    for (metric, max_error) in [
        (Some("relative"), 0.05),
        (Some("relative"), 0.01),
        (Some("rank"), 0.05),
        (Some("rank"), 0.01),
        (Some("rank"), 0.001),
        (None, 0.0),
    ] {
        let planned = plan(&dir, &with_target(metric, max_error), &[]).unwrap();
        let kept = sketches(&planned.plan);
        assert!(kept.len() <= 1, "{kept:?}");
        let summary = kept
            .into_iter()
            .next()
            .unwrap_or_else(|| "none (raw samples)".to_string());
        summaries.insert(summary.clone());
        let usage = &planned.report["predicted_usage"];
        let row = format!(
            "| {} | {} | {} | {} | {} | {:.2} |",
            metric.map_or("exact".to_string(), |m| format!("`{m}`")),
            max_error,
            summary,
            megabytes(usage["average_memory_bytes"].as_f64().unwrap()),
            megabytes(usage["peak_memory_bytes"].as_f64().unwrap()),
            planned.report["cost_per_second"].as_f64().unwrap(),
        );
        if !page.contains(&row) {
            missing.push(row);
        }
    }
    assert!(
        missing.is_empty(),
        "{ACCURACY_AND_COST} lacks the rows the planner gives:\n{}",
        missing.join("\n")
    );
    // The table shows both sketches and the exact answer.
    assert_eq!(summaries.len(), 3, "{summaries:?}");

    // No plan meets an exact target on a deployment that keeps no raw
    // samples.
    let capabilities = r#"{"raw_data_retained": false}"#;
    assert!(page.contains(capabilities));
    let capabilities_path = dir.join("deployment.json");
    std::fs::write(&capabilities_path, capabilities).unwrap();
    let error = plan(
        &dir,
        &with_target(None, 0.0),
        &[
            "--deployment-capabilities",
            capabilities_path.to_str().unwrap(),
        ],
    )
    .err()
    .expect("an exact target without raw samples fails");
    for quoted in ["no valid candidate", "raw_data_not_retained"] {
        assert!(error.contains(quoted), "{error}");
        assert!(page.contains(quoted), "the page does not quote {quoted:?}");
    }
}

/// writing-a-workload.md's example workloads plan and pass
/// `asapdb-cli check`, with the output the page and the coding-agent
/// prompt call success; and the unknown-sign effect the page describes.
#[test]
fn writing_a_workload_examples_plan_and_check() {
    let dir = scratch("writing-a-workload");
    let prompt = read(WRITE_A_WORKLOAD_PROMPT);
    let page = read(WRITING_A_WORKLOAD);
    for (workload, queries) in [(MINIMAL_WORKLOAD, 1), (WEB_SERVICE_WORKLOAD, 3)] {
        let planned = plan_file(&dir, &repo(workload), &[]).unwrap_or_else(|e| panic!("{e}"));
        let wrote = format!("({queries} queries, ");
        assert!(planned.stdout.contains(&wrote), "{}", planned.stdout);
        let output = cli(&[
            "check",
            "--plan",
            dir.join("plan.json").to_str().unwrap(),
            "--workload",
            repo(workload).to_str().unwrap(),
        ]);
        assert!(output.status.success(), "{}", text(&output.stderr));
        assert!(text(&output.stdout).starts_with("ok: the server starts with plan "));
    }
    for success in ["ok: the server starts with plan", "wrote plan.json ("] {
        assert!(
            prompt.contains(success),
            "the prompt does not name {success:?}"
        );
        assert!(page.contains(success), "the page does not name {success:?}");
    }

    // The relative-error p99 is answered from a DDSketch with the sign
    // declared, and exactly without it.
    let workload = read_json(WEB_SERVICE_WORKLOAD);
    let with_sign = plan(&dir, &workload, &[]).unwrap();
    assert!(sketches(&with_sign.plan).contains("DDSketch"));
    let mut without_sign = workload;
    without_sign["data_workload"]["sources"]["request_latency_seconds"]
        .as_object_mut()
        .unwrap()
        .remove("column_signs");
    let without = plan(&dir, &without_sign, &[]).unwrap();
    assert!(
        sketches(&without.plan).is_empty(),
        "{:?}",
        sketches(&without.plan)
    );
}

/// Each common mistake on writing-a-workload.md fails with the message the
/// page quotes.
#[test]
fn writing_a_workload_mistakes_fail_with_the_quoted_messages() {
    let dir = scratch("writing-a-workload-mistakes");
    let page = read(WRITING_A_WORKLOAD);
    let minimal = read_json(MINIMAL_WORKLOAD);
    type Edit = fn(&mut Value);
    let mistakes: [(Edit, &str); 6] = [
        (
            |w| {
                let source = &mut w["data_workload"]["sources"]["http_requests_total"];
                let fact = source.as_object_mut().unwrap().remove("metric_type").unwrap();
                source["metric_typ"] = fact;
            },
            "unknown field `metric_typ`, expected one of",
        ),
        (
            |w| {
                w["query_workload"]["repeating_queries"][0]
                    .as_object_mut()
                    .unwrap()
                    .remove("predictability");
            },
            "missing field `predictability`",
        ),
        (
            |w| {
                w["data_workload"]["sources"]["http_requests_total"]["metric_type"] =
                    json!("Counter");
            },
            "unknown variant `Counter`, expected one of `counter`, `gauge`, `histogram`, `native_histogram`, `summary`",
        ),
        (
            |w| {
                w["query_workload"]["repeating_queries"][0]["demand"]["fixed_interval_at"]
                    ["interval"] = json!("30s");
            },
            r#"invalid type: string "30s", expected u32"#,
        ),
        (
            |w| {
                w["query_workload"]["repeating_queries"][0]["requirements"]["accuracy"]
                    ["accuracy_metric"] = json!("percent");
            },
            "unknown variant `percent`, expected one of `absolute`, `absolute_stream_l1`, `absolute_stream_l2`, `relative`, `rank`",
        ),
        (
            |w| {
                w["query_workload"]["repeating_queries"][0]["query"] =
                    json!("sum by (job) (rate(http_requests_total[$__rate_interval]))");
            },
            "PromQL parse error: unexpected character inside brackets: '$'",
        ),
    ];
    for (edit, message) in mistakes {
        let mut workload = minimal.clone();
        edit(&mut workload);
        let error = match plan(&dir, &workload, &[]) {
            Ok(_) => panic!("{workload} planned; the page says it fails with {message:?}"),
            Err(error) => error,
        };
        assert!(error.contains(message), "{error}");
        assert!(
            page.contains(message),
            "the page does not quote {message:?}"
        );
    }

    // A SQL workload planned without --sql-tables.
    let sql = json!({
        "query_workload": {"language": {"sql": "clickhouse_sql"}, "repeating_queries": [{
            "query": "SELECT job, SUM(value) FROM http_requests WHERE time BETWEEN DATEADD(s, -60, NOW()) AND NOW() GROUP BY job",
            "demand": {"fixed_interval_at": {"interval": 60000, "evaluation_phase": 0}},
            "requirements": {},
            "predictability": {"predictable": {"known_at": null}},
        }]},
        "data_workload": {"arrival": {"ingesting": {"rows_per_second": 1000.0}}},
    });
    let error = plan(&dir, &sql, &[]).err().expect("no tables, no plan");
    let message = "table 'datafusion.public.http_requests' not found";
    assert!(error.contains(message), "{error}");
    assert!(
        page.contains(message),
        "the page does not quote {message:?}"
    );

    // `asapdb-cli check` with another workload than the plan's.
    plan_file(&dir, &repo(MINIMAL_WORKLOAD), &[]).unwrap();
    let output = cli(&[
        "check",
        "--plan",
        dir.join("plan.json").to_str().unwrap(),
        "--workload",
        repo(WEB_SERVICE_WORKLOAD).to_str().unwrap(),
    ]);
    assert!(!output.status.success());
    let message = "the workload is not the one the plan was planned from";
    assert!(
        text(&output.stderr).contains(message),
        "{}",
        text(&output.stderr)
    );
    assert!(
        page.contains(message),
        "the page does not quote {message:?}"
    );
}
