//! The client subcommands against a data plane served in this process on a
//! local port (as asap-integration-tests/tests/server.rs serves one): `import`
//! sends a CSV's rows over Remote Write and reports what the server did
//! with them (a row breaking its metric's declared sign refused, the others
//! accepted; the same rows again dropped as duplicates), `query` reads them
//! back from the plan, and `status` reports the plan and the same counts.

use std::path::{Path, PathBuf};
use std::process::Output;
use std::sync::Arc;

use asap_data_plane_server::engine::EngineOptions;
use asap_data_plane_server::{router, DataPlane};
use asap_ingest_engine::{IngestionOptions, WallClock};
use serde_json::json;

const QUERY: &str = "sum by (job) (sum_over_time(data[1m]))";
const SERIES: usize = 3;
/// One row a second per series, to `END_S`.
const END_S: i64 = 120;

/// The workload: [`QUERY`] over `data`, declared non-negative.
fn workload() -> serde_json::Value {
    json!({
        "query_workload": {"language": "promql", "repeating_queries": [{
            "query": QUERY,
            "demand": {"fixed_interval_at": {"interval": 10000, "evaluation_phase": 0}},
            "requirements": {},
            "predictability": {"predictable": {"known_at": null}},
        }]},
        "data_workload": data_workload(),
    })
}

fn data_workload() -> serde_json::Value {
    json!({
        "arrival": {"ingesting": {"rows_per_second": SERIES as f64}},
        "sources": {"data": {"series_count": SERIES, "sample_interval": 1000,
            "metric_type": "gauge", "column_signs": {"value": "non_negative"}}},
    })
}

fn cli(args: &[&str]) -> Output {
    std::process::Command::new(env!("CARGO_BIN_EXE_asapdb-cli"))
        .args(args)
        .output()
        .expect("asapdb-cli runs")
}

/// `asapdb-cli` with `args`, run off the runtime's threads (the server runs on
/// them); its standard output, asserting it succeeded.
async fn cli_ok(args: Vec<String>) -> String {
    let shown = args.join(" ");
    let output = tokio::task::spawn_blocking(move || {
        cli(&args.iter().map(String::as_str).collect::<Vec<_>>())
    })
    .await
    .unwrap();
    assert!(
        output.status.success(),
        "asapdb-cli {shown}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

/// The plan of [`workload`], written by `asapdb-cli plan` in `dir`.
fn plan_json(dir: &Path) -> String {
    let workload_path = dir.join("workload.json");
    std::fs::write(&workload_path, workload().to_string()).unwrap();
    let plan_path = dir.join("plan.json");
    let output = cli(&[
        "plan",
        "--workload",
        workload_path.to_str().unwrap(),
        "--out",
        plan_path.to_str().unwrap(),
    ]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    std::fs::read_to_string(plan_path).unwrap()
}

/// A data plane for `plan_json` that never forwards and checks the declared
/// signs, served on a local port; its base URL.
async fn server(plan_json: String) -> (Arc<DataPlane>, String) {
    let options = EngineOptions {
        clock: WallClock::stopped(),
        no_forward: true,
        ingestion: IngestionOptions {
            allowed_lateness_ms: 0,
            stream_start_ms: Some(0),
            ..IngestionOptions::default()
        },
        data_workload: Some(serde_json::from_value(data_workload()).unwrap()),
        ..EngineOptions::default()
    };
    let state =
        Arc::new(DataPlane::with_options(plan_json, "http://127.0.0.1:1".into(), options).unwrap());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let app = router(state.clone());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (state, url)
}

/// A CSV of `job,v,ts` rows: series `job` has `job + 1` every second; one
/// more row, negative, breaks `data`'s declared non-negative sign.
fn csv(dir: &Path) -> (PathBuf, u64) {
    let mut text = String::from("job,v,ts\n");
    let mut rows = 0;
    for second in 1..=END_S {
        for job in 0..SERIES {
            text.push_str(&format!("{job},{},{}\n", job + 1, second * 1000));
            rows += 1;
        }
    }
    text.push_str(&format!("0,-1,{}\n", END_S * 1000 + 500));
    let path = dir.join("rows.csv");
    std::fs::write(&path, text).unwrap();
    (path, rows)
}

#[tokio::test(flavor = "multi_thread")]
async fn import_then_query_and_status_agree() {
    let dir = std::env::temp_dir().join(format!("asapdb-cli-client-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (state, url) = server(plan_json(&dir)).await;
    let (path, rows) = csv(&dir);
    let import = |advance_watermark: bool| {
        let mut args: Vec<String> = [
            "import",
            "--server",
            &url,
            "--ingest-file",
            path.to_str().unwrap(),
            "--ingest-metric-name",
            "data",
            "--ingest-value-col",
            "v",
            "--ingest-label-cols",
            "job",
            "--ingest-timestamp-col",
            "ts",
            "--ingest-batch-size",
            "100",
        ]
        .map(String::from)
        .to_vec();
        if advance_watermark {
            args.push("--ingest-file-advance-watermark".into());
        }
        cli_ok(args)
    };

    let first = import(true).await;
    let requests = (rows + 1).div_ceil(100);
    let lines: Vec<&str> = first.lines().collect();
    assert_eq!(
        lines[0],
        format!("sent {} samples in {requests} requests", rows + 1),
        "{first}"
    );
    assert_eq!(
        lines[1],
        format!("server counted: accepted {rows}, rejected_sign 1"),
        "{first}"
    );
    assert!(
        lines[2].starts_with("refused in reply: 1 (first: 1 samples were not ingested"),
        "{first}"
    );
    assert_eq!(
        lines[3],
        format!("event-time barrier: {} ms", END_S * 1000 + 500)
    );
    assert_eq!(state.engine.stats().samples_accepted, rows);

    // The same rows again: the server keeps the first of each, so none is
    // accepted, though every request is answered 204.
    let again = import(false).await;
    let counted = again.lines().nth(1).unwrap();
    assert!(!counted.contains("accepted"), "{again}");
    assert!(counted.contains("dropped_"), "{again}");
    assert_eq!(state.engine.stats().samples_accepted, rows);

    // The last minute's sum per job, from the plan: job j has j + 1 at
    // every second of (END_S - 60, END_S]. The server writes an evaluation
    // time as a JSON float.
    let time = END_S.to_string();
    let output = tokio::task::spawn_blocking({
        let url = url.clone();
        let time = time.clone();
        move || cli(&["query", QUERY, "--time", &time, "--server", &url])
    })
    .await
    .unwrap();
    assert!(output.status.success());
    assert_eq!(String::from_utf8_lossy(&output.stderr), "execution: plan\n");
    let table = String::from_utf8(output.stdout).unwrap();
    let mut expected = String::from("job  time   value\n");
    for job in 0..SERIES {
        expected.push_str(&format!("{job}    {time}.0  {}\n", 60 * (job + 1)));
    }
    let mut lines: Vec<&str> = table.lines().collect();
    lines[1..].sort();
    assert_eq!(lines.join("\n") + "\n", expected, "{table}");

    // A query the plan has no data for at that time: no series.
    let empty = cli_ok(
        ["query", QUERY, "--time", "100000", "--server", &url]
            .map(String::from)
            .to_vec(),
    )
    .await;
    assert_eq!(empty, "(no series)\n");

    let status = cli_ok(["status", "--server", &url].map(String::from).to_vec()).await;
    assert!(
        status.contains(&format!("plan                {}\n", state.engine.plan_id())),
        "{status}"
    );
    assert!(status.contains(&format!("  {QUERY}\n")), "{status}");
    assert!(
        status.contains(&format!("  accepted          {rows}\n")),
        "{status}"
    );
    // The negative row, refused at each of the two imports.
    assert!(status.contains("  rejected_sign     2\n"), "{status}");
    assert!(
        status.contains(&format!("watermark           {} ms\n", END_S * 1000 + 500)),
        "{status}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// With no server listening, a client subcommand says so and asks whether
/// one listens there.
#[test]
fn a_missing_server_is_named() {
    let output = cli(&["status", "--server", "http://127.0.0.1:1"]);
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("is a server listening at http://127.0.0.1:1?"),
        "{stderr}"
    );
}

/// An import whose every request the server refuses whole (here a label
/// named twice, `--ingest-label-cols job,job`) reports it at once, without
/// waiting for counts that never come, and exits non-zero.
#[tokio::test(flavor = "multi_thread")]
async fn an_import_refused_whole_fails_without_waiting() {
    let dir = std::env::temp_dir().join(format!("asapdb-cli-refused-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (state, url) = server(plan_json(&dir)).await;
    let (path, rows) = csv(&dir);
    let started = std::time::Instant::now();
    let output = tokio::task::spawn_blocking(move || {
        cli(&[
            "import",
            "--server",
            &url,
            "--ingest-file",
            path.to_str().unwrap(),
            "--ingest-metric-name",
            "data",
            "--ingest-value-col",
            "v",
            "--ingest-label-cols",
            "job,job",
            "--ingest-timestamp-col",
            "ts",
            "--ingest-batch-size",
            "100",
        ])
    })
    .await
    .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{stdout}");
    assert!(
        started.elapsed() < std::time::Duration::from_secs(5),
        "waited {:?}",
        started.elapsed()
    );
    assert!(
        stdout.contains(&format!("sent {} samples", rows + 1)),
        "{stdout}"
    );
    assert!(stdout.contains("server counted: nothing\n"), "{stdout}");
    assert!(
        stderr.contains("the server refused every sample"),
        "{stderr}"
    );
    assert_eq!(state.engine.stats().samples_accepted, 0);
    let _ = std::fs::remove_dir_all(&dir);
}
