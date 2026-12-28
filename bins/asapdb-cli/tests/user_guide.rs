//! The user guide's examples, planned by `asapdb-cli plan` as a user runs
//! it, so a page cannot drift from what the planner does. Each test reads
//! its page's tables and checks every row:
//!
//! - docs/user-guide/workload/supported-queries.md: every example in its
//!   tables plans exactly, and is answered with a sketch for exactly the
//!   error metrics its "Approximate with" cell names; every SQL example
//!   carries the boundary-row accuracy note the page describes; the
//!   patterns it says are refused are refused with the error it quotes.
//! - docs/user-guide/accuracy-and-cost.md: its table of memory and cost at
//!   each accuracy target is what planning its workload gives, and the
//!   comparisons the page draws from it hold.
//! - docs/user-guide/workload/writing-a-workload.md: its example workloads
//!   plan and pass `asapdb-cli check` with the output the page and the
//!   coding-agent prompt describe, and each common mistake in its table
//!   fails with the message the table quotes.
//!
//! The pages quote the example files with `<!-- include: ... -->`, which
//! scripts/ci/check_docs.py compares with the files.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use serde_json::{json, Value};

const SUPPORTED_QUERIES: &str = "docs/user-guide/workload/supported-queries.md";
const ACCURACY_AND_COST: &str = "docs/user-guide/accuracy-and-cost.md";
const WRITING_A_WORKLOAD: &str = "docs/user-guide/workload/writing-a-workload.md";
const WRITE_A_WORKLOAD_PROMPT: &str = "docs/_includes/prompts/write-a-workload.txt";
/// The data workload the supported-queries tables are planned against.
const SUPPORTED_QUERIES_DATA: &str = "docs/examples/user-guide/supported-queries-data.json";
const SQL_TABLES: &str = "docs/examples/user-guide/sql-tables.json";
const MINIMAL_WORKLOAD: &str = "docs/examples/user-guide/minimal-workload.json";
const WEB_SERVICE_WORKLOAD: &str = "docs/examples/user-guide/web-service-workload.json";
const P99_WORKLOAD: &str = "docs/examples/user-guide/p99-latency-workload.json";
/// The number of examples in the supported-queries tables.
const SUPPORTED_QUERY_ROWS: usize = 43;
/// The error metrics a supported-queries row is planned in.
const ERROR_METRICS: [&str; 3] = ["absolute", "relative", "rank"];
/// A range query's `range_evaluation` in the supported-queries tables:
/// the last hour at 1 min steps, as the page says.
const RANGE_EVALUATION: &str = r#"{"step_ms": 60000, "span_ms": 3600000}"#;
/// The accuracy note of a SQL trailing window read as `(T - w, T]`.
const BOUNDARY_ROWS_NOTE: &str = "trailing_window_boundary_rows";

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

/// A new empty directory for one test's files, removed when dropped.
struct Scratch(PathBuf);

impl Scratch {
    fn new(test: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("asapdb-cli-{test}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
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

/// What one `asapdb-cli plan` run wrote: the plan file, the report and
/// what it printed.
struct Planned {
    plan: Value,
    report: Value,
    stdout: String,
}

/// Plans `workload` with `asapdb-cli plan` and `extra` flags, in `dir`:
/// what it wrote, or its error output.
fn plan(dir: &Scratch, workload: &Value, extra: &[&str]) -> Result<Planned, String> {
    let workload_path = dir.path("workload.json");
    std::fs::write(&workload_path, workload.to_string()).unwrap();
    plan_file(dir, &workload_path, extra)
}

/// [`plan`] of the workload file at `workload_path`.
fn plan_file(dir: &Scratch, workload_path: &Path, extra: &[&str]) -> Result<Planned, String> {
    let (plan_path, report_path) = (dir.path("plan.json"), dir.path("report.json"));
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
    let json = |path: &Path| serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    Ok(Planned {
        plan: json(&plan_path),
        report: json(&report_path),
        stdout: text(&output.stdout),
    })
}

/// The sketches a plan keeps: every `{"Sketch": "<name>"}` in its JSON.
fn sketches(plan: &Value) -> BTreeSet<String> {
    fn walk(value: &Value, found: &mut BTreeSet<String>) {
        match value {
            Value::Object(fields) => {
                for (key, field) in fields {
                    match (key.as_str(), field) {
                        ("Sketch", Value::String(name)) => {
                            found.insert(name.clone());
                        }
                        _ => walk(field, found),
                    }
                }
            }
            Value::Array(items) => items.iter().for_each(|item| walk(item, found)),
            _ => {}
        }
    }
    let mut found = BTreeSet::new();
    walk(plan, &mut found);
    found
}

/// The accuracy notes a report lists, as `(query index, note)`.
fn accuracy_notes(report: &Value) -> Vec<(u64, String)> {
    report["accuracy_notes"]
        .as_array()
        .map(|notes| {
            notes
                .iter()
                .map(|note| {
                    (
                        note["query_index"].as_u64().unwrap(),
                        note["note"].as_str().unwrap().to_string(),
                    )
                })
                .collect()
        })
        .unwrap_or_default()
}

/// A one-query workload in `language` over `data`, asked every minute,
/// with `requirements`, as a range query when `range` is set.
fn one_query(
    language: &Value,
    query: &str,
    requirements: Value,
    range: bool,
    data: &Value,
) -> Value {
    let mut entry = json!({
        "query": query,
        "demand": {"fixed_interval_at": {"interval": 60000, "evaluation_phase": 0}},
        "requirements": requirements,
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

/// The one table of `page` whose header is `header`.
fn table<'a>(tables: &'a [Table], header: &[&str]) -> &'a Table {
    let mut matching = tables.iter().filter(|table| table.header == header);
    let found = matching
        .next()
        .unwrap_or_else(|| panic!("no table with header {header:?}"));
    assert!(
        matching.next().is_none(),
        "two tables with header {header:?}"
    );
    found
}

/// The code spans of a cell, in order: `` `a` `` and ``` ``a `b` `` ```
/// (one space of padding on each side of a double-backtick span dropped).
fn code_spans(cell: &str) -> Vec<String> {
    let mut spans = Vec::new();
    let mut rest = cell;
    while let Some(start) = rest.find('`') {
        let ticks = rest[start..].len() - rest[start..].trim_start_matches('`').len();
        let fence = "`".repeat(ticks);
        let after = &rest[start + ticks..];
        let Some(end) = after.find(&fence) else {
            break;
        };
        let span = &after[..end];
        let span = match (
            ticks,
            span.strip_prefix(' ').and_then(|s| s.strip_suffix(' ')),
        ) {
            (2.., Some(padded)) => padded,
            _ => span,
        };
        spans.push(span.to_string());
        rest = &after[end + ticks..];
    }
    spans
}

/// The text inside a cell that is one code span.
fn code(cell: &str) -> String {
    match code_spans(cell).as_slice() {
        [one] if cell.starts_with('`') && cell.ends_with('`') => one.clone(),
        _ => panic!("{cell:?} is not one code span"),
    }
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

/// How a supported-queries table's examples are planned.
struct QueryTable {
    /// The column of the examples.
    example: usize,
    /// The workload's `language`.
    language: Value,
    /// Whether its examples are SQL.
    sql: bool,
    /// The column saying whether the example is asked as a range query.
    asked_as: Option<usize>,
}

/// The supported-queries tables of examples, by header. Every other table
/// header fails the test, so a new table is never silently skipped.
fn query_table(header: &[String]) -> Option<QueryTable> {
    let header: Vec<&str> = header.iter().map(String::as_str).collect();
    match header.as_slice() {
        ["Query shape", "Example (PromQL)", "Approximate with"] => Some(QueryTable {
            example: 1,
            language: json!("promql"),
            sql: false,
            asked_as: None,
        }),
        ["Asked as", "Example (PromQL)", "Approximate with"] => Some(QueryTable {
            example: 1,
            language: json!("promql"),
            sql: false,
            asked_as: Some(0),
        }),
        ["Query shape", "Example (ClickHouse SQL)", "Approximate with"] => Some(QueryTable {
            example: 1,
            language: json!({"sql": "clickhouse_sql"}),
            sql: true,
            asked_as: None,
        }),
        ["Pattern", "The error says"] => None,
        other => panic!("{SUPPORTED_QUERIES}: unrecognised table header {other:?}"),
    }
}

/// Every example in supported-queries.md's tables plans exactly, and with
/// a target in each error metric it keeps the sketch its "Approximate
/// with" cell names for that metric, and no sketch for a metric the cell
/// leaves out. Every SQL example's plan carries the boundary-row note, and
/// none with `exact_bounds`.
#[test]
fn supported_queries_tables_match_the_planner() {
    let dir = Scratch::new("supported-queries");
    let page = read(SUPPORTED_QUERIES);
    let data = read_json(SUPPORTED_QUERIES_DATA);
    let sql_tables = repo(SQL_TABLES);
    let sql_flags = ["--sql-tables", sql_tables.to_str().unwrap()];
    let mut checked = 0;
    let mut problems = Vec::new();
    for table in tables(&page) {
        let Some(kind) = query_table(&table.header) else {
            continue;
        };
        let extra: &[&str] = if kind.sql { &sql_flags } else { &[] };
        let expected_notes: Vec<(u64, String)> = if kind.sql {
            vec![(0, BOUNDARY_ROWS_NOTE.to_string())]
        } else {
            vec![]
        };
        for row in &table.rows {
            let query = code(&row[kind.example]);
            let range = match kind.asked_as.map(|at| row[at].as_str()) {
                None => false,
                Some("range") => true,
                Some(other) => panic!("{query}: unknown Asked as {other:?}"),
            };
            let expected = approximate_with(&row[2]);
            let exact = json!({"accuracy": {"max_error": 0.0, "failure_probability": 0.0}});
            let workload = one_query(&kind.language, &query, exact, range, &data);
            match plan(&dir, &workload, extra) {
                Ok(planned) => {
                    if !sketches(&planned.plan).is_empty() {
                        problems.push(format!(
                            "{query}: the exact plan keeps {:?}",
                            sketches(&planned.plan)
                        ));
                    }
                    let notes = accuracy_notes(&planned.report);
                    if notes != expected_notes {
                        problems.push(format!(
                            "{query}: accuracy notes {notes:?}, expected {expected_notes:?}"
                        ));
                    }
                }
                Err(error) => {
                    problems.push(format!("{query}: exact target refused: {error}"));
                    continue;
                }
            }
            for metric in ERROR_METRICS {
                let requirements = json!({"accuracy": {"max_error": 0.05,
                                                       "failure_probability": 0.05,
                                                       "accuracy_metric": metric}});
                let workload = one_query(&kind.language, &query, requirements, range, &data);
                let kept = match plan(&dir, &workload, extra) {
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
            // With `exact_bounds`, the note goes away, and the window no
            // longer lines up with the views kept per window: the exact plan
            // costs more.
            if kind.sql {
                let exact = |exact_bounds: bool| {
                    let requirements = json!({"accuracy": {"max_error": 0.0,
                                                           "failure_probability": 0.0},
                                              "exact_bounds": exact_bounds});
                    let workload = one_query(&kind.language, &query, requirements, range, &data);
                    plan(&dir, &workload, extra)
                };
                match (exact(false), exact(true)) {
                    (Ok(read_as_window), Ok(exact_bounds)) => {
                        let cost =
                            |planned: &Planned| planned.report["cost_per_second"].as_f64().unwrap();
                        if !accuracy_notes(&exact_bounds.report).is_empty()
                            || cost(&exact_bounds) <= cost(&read_as_window)
                        {
                            problems.push(format!(
                                "{query}: with exact_bounds, notes {:?} and cost {} (without: {})",
                                accuracy_notes(&exact_bounds.report),
                                cost(&exact_bounds),
                                cost(&read_as_window)
                            ));
                        }
                    }
                    (Err(error), _) | (_, Err(error)) => {
                        problems.push(format!("{query}: exact_bounds refused: {error}"))
                    }
                }
                // Read from raw samples: no plan on a deployment that keeps
                // none.
                let requirements = json!({"accuracy": {"max_error": 0.05,
                                                       "failure_probability": 0.05},
                                          "exact_bounds": true});
                let workload = one_query(&kind.language, &query, requirements, range, &data);
                let mut flags = extra.to_vec();
                let capabilities = dir.path("no-raw-samples.json");
                std::fs::write(&capabilities, r#"{"raw_data_retained": false}"#).unwrap();
                flags.extend(["--deployment-capabilities", capabilities.to_str().unwrap()]);
                if plan(&dir, &workload, &flags).is_ok() {
                    problems.push(format!(
                        "{query}: with exact_bounds, planned without raw samples"
                    ));
                }
            }
            checked += 1;
        }
    }
    assert!(problems.is_empty(), "{}", problems.join("\n"));
    assert_eq!(
        checked, SUPPORTED_QUERY_ROWS,
        "examples in {SUPPORTED_QUERIES}"
    );
    assert!(page.contains(&format!("`{BOUNDARY_ROWS_NOTE}`")));
}

/// supported-queries.md's refused patterns, keyed by the pattern cell's
/// code span: the edit to the minimal workload that makes it.
fn refused_pattern(key: &str) -> fn(&mut Value) {
    match key {
        r#""metric_type": "native_histogram""# => |w| {
            w["data_workload"]["sources"]["http_requests_total"]["metric_type"] =
                json!("native_histogram");
        },
        "[$__rate_interval]" => |w| {
            w["query_workload"]["repeating_queries"][0]["query"] =
                json!("sum by (job) (rate(http_requests_total[$__rate_interval]))");
        },
        other => panic!("{SUPPORTED_QUERIES}: no test for the refused pattern {other:?}"),
    }
}

/// Each row of supported-queries.md's refusals table is refused with the
/// error it quotes, and a dashboard variable in a label value plans as
/// literal text.
#[test]
fn supported_queries_refusals_match_the_planner() {
    let dir = Scratch::new("supported-queries-refusals");
    let page = read(SUPPORTED_QUERIES);
    let minimal = read_json(MINIMAL_WORKLOAD);
    let tables = tables(&page);
    let refusals = table(&tables, &["Pattern", "The error says"]);
    assert_eq!(refusals.rows.len(), 2);
    for row in &refusals.rows {
        let key = code_spans(&row[0]).into_iter().next().expect("a pattern");
        let message = code(&row[1]);
        let mut workload = minimal.clone();
        refused_pattern(&key)(&mut workload);
        match plan(&dir, &workload, &[]) {
            Ok(_) => panic!("{key} planned; the page says it is refused with {message:?}"),
            Err(error) => assert!(error.contains(&message), "{key}: {error}"),
        }
    }

    let mut label_variable = minimal;
    let query = r#"sum by (job) (rate(http_requests_total{service="$service"}[5m]))"#;
    label_variable["query_workload"]["repeating_queries"][0]["query"] = json!(query);
    let planned = plan(&dir, &label_variable, &[]).expect("a label variable plans as text");
    assert_eq!(planned.plan["query_texts"], json!([query]));
}

/// Megabytes (10^6 bytes) with one decimal, as the accuracy page writes
/// memory.
fn megabytes(bytes: f64) -> String {
    format!("{:.1} MB", bytes / 1e6)
}

/// accuracy-and-cost.md's table is exactly what planning its workload at
/// each row's target gives, and the comparisons the page draws from it
/// hold. Also: without raw samples, an exact target fails with the error
/// the page quotes.
#[test]
fn accuracy_and_cost_table_matches_the_planner() {
    let dir = Scratch::new("accuracy-and-cost");
    let page = read(ACCURACY_AND_COST);
    let workload = read_json(P99_WORKLOAD);
    let with_target = |metric: Option<&str>, max_error: f64| {
        let mut workload = workload.clone();
        workload["query_workload"]["repeating_queries"][0]["requirements"]["accuracy"] =
            match metric {
                Some(metric) => json!({"max_error": max_error, "failure_probability": 0.01,
                                       "accuracy_metric": metric}),
                None => json!({"max_error": 0.0, "failure_probability": 0.0}),
            };
        workload
    };
    // The file as written is the table's first row.
    assert_eq!(with_target(Some("relative"), 0.05), workload);

    let tables = tables(&page);
    let header = [
        "`accuracy_metric`",
        "`max_error`",
        "Sketch kept",
        "Average memory",
        "Peak memory",
        "Cost per second",
    ];
    let table = table(&tables, &header);
    let mut computed = Vec::new();
    // (metric, max_error) -> (sketch, average memory, cost) for the
    // comparisons below.
    let mut planned_at = BTreeMap::new();
    for row in &table.rows {
        let metric = match row[0].as_str() {
            "exact" => None,
            cell => Some(code(cell)),
        };
        let max_error: f64 = row[1].parse().expect("a max_error");
        let planned = plan(&dir, &with_target(metric.as_deref(), max_error), &[]).unwrap();
        assert!(
            !planned.stdout.contains("column_magnitudes"),
            "the workload declares its magnitudes: {}",
            planned.stdout
        );
        let kept = sketches(&planned.plan);
        assert!(kept.len() <= 1, "{kept:?}");
        let sketch = kept
            .into_iter()
            .next()
            .unwrap_or_else(|| "none (raw samples)".to_string());
        let usage = &planned.report["predicted_usage"];
        let average = usage["average_memory_bytes"].as_f64().unwrap();
        let cost = planned.report["cost_per_second"].as_f64().unwrap();
        computed.push(vec![
            metric
                .as_ref()
                .map_or("exact".to_string(), |m| format!("`{m}`")),
            max_error.to_string(),
            sketch.clone(),
            megabytes(average),
            megabytes(usage["peak_memory_bytes"].as_f64().unwrap()),
            format!("{cost:.2}"),
        ]);
        planned_at.insert(
            (metric.unwrap_or_default(), row[1].clone()),
            (sketch, average, cost),
        );
    }
    let render = |rows: &[Vec<String>]| {
        rows.iter()
            .map(|row| format!("| {} |", row.join(" | ")))
            .collect::<Vec<_>>()
            .join("\n")
    };
    assert_eq!(
        render(&table.rows),
        render(&computed),
        "{ACCURACY_AND_COST}'s table differs from the planner's (right)"
    );

    // The comparisons the page draws: 1 % relative keeps a bigger DDSketch
    // than 5 %; a KLL needs more memory than a DDSketch at the same ε; at
    // 0.1 % rank the answer is exact; the exact plan costs the most.
    let at = |metric: &str, max_error: &str| &planned_at[&(metric.to_string(), max_error.into())];
    let (relative_5, relative_1) = (at("relative", "0.05"), at("relative", "0.01"));
    let (rank_5, rank_1) = (at("rank", "0.05"), at("rank", "0.01"));
    assert_eq!(
        (relative_5.0.as_str(), relative_1.0.as_str()),
        ("DDSketch", "DDSketch")
    );
    assert!(relative_1.1 > relative_5.1 && relative_1.2 > relative_5.2);
    assert_eq!((rank_5.0.as_str(), rank_1.0.as_str()), ("KLL", "KLL"));
    assert!(rank_5.1 > relative_5.1 && rank_1.1 > relative_1.1);
    assert_eq!(at("rank", "0.001").0, "none (raw samples)");
    let exact_cost = at("", "0").2;
    assert!(planned_at.values().all(|(_, _, cost)| *cost <= exact_cost));

    // No plan meets an exact target on a deployment that keeps no raw
    // samples.
    let capabilities = r#"{"raw_data_retained": false}"#;
    assert!(page.contains(capabilities));
    let capabilities_path = dir.path("deployment.json");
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

/// Whether `stdout` has the line `asapdb-cli plan` ends with:
/// `wrote <path> (<N> queries, <M> nodes)`, with N `queries`.
fn wrote_line(stdout: &str, queries: usize) -> bool {
    stdout.lines().any(|line| {
        line.strip_prefix("wrote ")
            .and_then(|rest| rest.split_once(&format!(" ({queries} queries, ")))
            .and_then(|(_, nodes)| nodes.strip_suffix(" nodes)"))
            .is_some_and(|nodes| nodes.parse::<usize>().is_ok())
    })
}

/// writing-a-workload.md's example workloads plan and pass
/// `asapdb-cli check`, with the output the page and the coding-agent
/// prompt call success; and the source facts' effects the page describes.
#[test]
fn writing_a_workload_examples_plan_and_check() {
    let dir = Scratch::new("writing-a-workload");
    let prompt = read(WRITE_A_WORKLOAD_PROMPT);
    let page = read(WRITING_A_WORKLOAD);
    for (workload, queries) in [(MINIMAL_WORKLOAD, 1), (WEB_SERVICE_WORKLOAD, 3)] {
        let planned = plan_file(&dir, &repo(workload), &[]).unwrap_or_else(|e| panic!("{e}"));
        assert!(wrote_line(&planned.stdout, queries), "{}", planned.stdout);
        let output = cli(&[
            "check",
            "--plan",
            dir.path("plan.json").to_str().unwrap(),
            "--workload",
            repo(workload).to_str().unwrap(),
        ]);
        assert!(output.status.success(), "{}", text(&output.stderr));
        assert!(text(&output.stdout).starts_with("ok: the server starts with plan "));
    }
    for named in [
        "ok: the server starts with plan",
        "queries, M nodes)",
        "assumed data fact:",
    ] {
        assert!(prompt.contains(named), "the prompt does not name {named:?}");
        assert!(page.contains(named), "the page does not name {named:?}");
    }

    // The relative-error p99 is answered from a DDSketch with the sign
    // declared, and exactly without it.
    let workload = read_json(WEB_SERVICE_WORKLOAD);
    let with_sign = plan(&dir, &workload, &[]).unwrap();
    assert!(sketches(&with_sign.plan).contains("DDSketch"));
    let mut without_sign = workload.clone();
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

    // Without column_magnitudes, the assumed range the page names is
    // printed as an assumed data fact.
    let mut without_magnitudes = workload;
    without_magnitudes["data_workload"]["sources"]["request_latency_seconds"]
        .as_object_mut()
        .unwrap()
        .remove("column_magnitudes");
    let without = plan(&dir, &without_magnitudes, &[]).unwrap();
    assert!(
        without
            .stdout
            .lines()
            .any(|line| line.starts_with("assumed data fact: ")
                && line.contains("column_magnitudes")
                && line.contains("[1, 1000000000]")),
        "{}",
        without.stdout
    );
}

/// A common mistake on writing-a-workload.md, keyed by the first code span
/// of its Mistake cell (or the whole cell when it has none).
enum Mistake {
    /// An edit to the minimal workload that `asapdb-cli plan` refuses.
    Edit(fn(&mut Value)),
    /// A SQL workload planned without `--sql-tables`.
    SqlWithoutTables,
    /// `asapdb-cli check` with another workload than the plan's.
    CheckWithOtherWorkload,
}

fn mistake(key: &str) -> Mistake {
    match key {
        "metric_typ" => Mistake::Edit(|w| {
            let source = &mut w["data_workload"]["sources"]["http_requests_total"];
            let fact = source
                .as_object_mut()
                .unwrap()
                .remove("metric_type")
                .unwrap();
            source["metric_typ"] = fact;
        }),
        "predictability" => Mistake::Edit(|w| {
            w["query_workload"]["repeating_queries"][0]
                .as_object_mut()
                .unwrap()
                .remove("predictability");
        }),
        r#""Counter""# => Mistake::Edit(|w| {
            w["data_workload"]["sources"]["http_requests_total"]["metric_type"] = json!("Counter");
        }),
        r#""30s""# => Mistake::Edit(|w| {
            w["query_workload"]["repeating_queries"][0]["demand"]["fixed_interval_at"]
                ["interval"] = json!("30s");
        }),
        r#""percent""# => Mistake::Edit(|w| {
            w["query_workload"]["repeating_queries"][0]["requirements"]["accuracy"]
                ["accuracy_metric"] = json!("percent");
        }),
        "[$__rate_interval]" => Mistake::Edit(|w| {
            w["query_workload"]["repeating_queries"][0]["query"] =
                json!("sum by (job) (rate(http_requests_total[$__rate_interval]))");
        }),
        "A SQL workload planned without its tables" => Mistake::SqlWithoutTables,
        "asapdb-cli check" => Mistake::CheckWithOtherWorkload,
        other => panic!("{WRITING_A_WORKLOAD}: no test for the mistake {other:?}"),
    }
}

/// Each row of writing-a-workload.md's common-mistakes table fails with
/// the message its "The error says" cell quotes.
#[test]
fn writing_a_workload_mistakes_fail_with_the_quoted_messages() {
    let dir = Scratch::new("writing-a-workload-mistakes");
    let page = read(WRITING_A_WORKLOAD);
    let minimal = read_json(MINIMAL_WORKLOAD);
    let tables = tables(&page);
    let mistakes = table(&tables, &["Mistake", "The error says", "Fix"]);
    assert_eq!(mistakes.rows.len(), 8);
    for row in &mistakes.rows {
        let key = code_spans(&row[0])
            .into_iter()
            .next()
            .unwrap_or_else(|| row[0].clone());
        let message = code_spans(&row[1])
            .into_iter()
            .next()
            .unwrap_or_else(|| panic!("{key}: no quoted message"));
        let error = match mistake(&key) {
            Mistake::Edit(edit) => {
                let mut workload = minimal.clone();
                edit(&mut workload);
                match plan(&dir, &workload, &[]) {
                    Ok(_) => panic!("{key}: planned; the page says it fails with {message:?}"),
                    Err(error) => error,
                }
            }
            Mistake::SqlWithoutTables => {
                let sql = json!({
                    "query_workload": {"language": {"sql": "clickhouse_sql"}, "repeating_queries": [{
                        "query": "SELECT job, SUM(value) FROM http_requests WHERE time BETWEEN DATEADD(s, -60, NOW()) AND NOW() GROUP BY job",
                        "demand": {"fixed_interval_at": {"interval": 60000, "evaluation_phase": 0}},
                        "requirements": {},
                        "predictability": {"predictable": {"known_at": null}},
                    }]},
                    "data_workload": {"arrival": {"ingesting": {"rows_per_second": 1000.0}}},
                });
                plan(&dir, &sql, &[]).err().expect("no tables, no plan")
            }
            Mistake::CheckWithOtherWorkload => {
                plan_file(&dir, &repo(MINIMAL_WORKLOAD), &[]).unwrap();
                let output = cli(&[
                    "check",
                    "--plan",
                    dir.path("plan.json").to_str().unwrap(),
                    "--workload",
                    repo(WEB_SERVICE_WORKLOAD).to_str().unwrap(),
                ]);
                assert!(!output.status.success(), "{key}: check passed");
                text(&output.stderr)
            }
        };
        assert!(error.contains(&message), "{key}: {error}");
    }
}
