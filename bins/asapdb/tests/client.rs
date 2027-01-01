//! `asapdb query` and `asapdb status` against a data plane served in this
//! process on a local port, and against no server and another server.

use std::path::Path;
use std::process::Output;
use std::sync::Arc;

use asap_data_plane_server::engine::EngineOptions;
use asap_data_plane_server::{router, DataPlane};
use asap_ingest_engine::{IngestionOptions, WallClock};
use asap_ingest_file::{CsvTimestamps, FileFormat, FileSource};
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
    std::process::Command::new(env!("CARGO_BIN_EXE_asapdb"))
        .args(args)
        .output()
        .expect("asapdb runs")
}

/// [`cli`] off the runtime's threads: the server runs on them.
async fn run(args: &[&str]) -> Output {
    let args: Vec<String> = args.iter().map(|arg| arg.to_string()).collect();
    tokio::task::spawn_blocking(move || cli(&args.iter().map(String::as_str).collect::<Vec<_>>()))
        .await
        .unwrap()
}

/// The exit code, standard output and standard error of [`run`].
async fn outcome(args: &[&str]) -> (Option<i32>, String, String) {
    let output = run(args).await;
    let text = |bytes| String::from_utf8(bytes).unwrap();
    (
        output.status.code(),
        text(output.stdout),
        text(output.stderr),
    )
}

/// The plan of [`workload`], written by `asapdb plan` in `dir`.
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
        ingestion: IngestionOptions {
            allowed_lateness_ms: 0,
            stream_start_ms: Some(0),
            ..IngestionOptions::default()
        },
        ..EngineOptions::default()
    };
    let state = Arc::new(DataPlane::install(plan_json, options, None).unwrap());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let app = router(state.clone());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (state, url)
}

/// Ingests one row a second per series into `state`, series `job` at
/// `job + 1`, and one negative row, which breaks `data`'s declared sign;
/// returns the rows accepted.
async fn ingest(state: &DataPlane, dir: &Path) -> u64 {
    let mut text = String::from("job,v,ts\n");
    for second in 1..=END_S {
        for job in 0..SERIES {
            text.push_str(&format!("{job},{},{}\n", job + 1, second * 1000));
        }
    }
    text.push_str(&format!("0,-1,{}\n", END_S * 1000 + 500));
    let path = dir.join("rows.csv");
    std::fs::write(&path, text).unwrap();
    let source = FileSource {
        path,
        format: FileFormat::Csv {
            timestamps: CsvTimestamps::Column("ts".into()),
        },
        metric_name: "data".into(),
        value_col: "v".into(),
        label_cols: vec!["job".into()],
        batch_size: 100,
    };
    asap_ingest_file::ingest_file(state.engine.ingest().clone(), source, true)
        .await
        .unwrap();
    END_S as u64 * SERIES as u64
}

/// `query` prints the plan's answer as a table and says the plan gave it;
/// a query outside the plan fails with exit code 1 and says it was refused.
/// `status` prints the state, then the plan and the counters.
#[tokio::test(flavor = "multi_thread")]
async fn query_and_status_read_a_running_server() {
    let dir = tempfile::tempdir().unwrap();
    let (state, url) = server(plan_json(dir.path())).await;
    let rows = ingest(&state, dir.path()).await;

    // The last minute's sum per job: job j has j + 1 at every second. The
    // server writes an evaluation time as a JSON float.
    let time = END_S.to_string();
    let query = ["query", "--server", &url, "--query-string"];
    let (code, table, stderr) = outcome(&[&query[..], &[QUERY, "--time", &time]].concat()).await;
    assert_eq!((code, stderr.as_str()), (Some(0), "answered by AsapDB\n"));
    let mut expected = String::from("job  time   value\n");
    for job in 0..SERIES {
        expected.push_str(&format!("{job}    {time}.0  {}\n", 60 * (job + 1)));
    }
    let mut lines: Vec<&str> = table.lines().collect();
    lines[1..].sort();
    assert_eq!(lines.join("\n") + "\n", expected, "{table}");

    // A later time is answered at the last one that is ready, and the command
    // says which.
    let (code, later, stderr) = outcome(&[&query[..], &[QUERY, "--time", "100000"]].concat()).await;
    assert_eq!(code, Some(0));
    assert_eq!(
        stderr,
        format!(
            "answered by AsapDB\nfor the time {time}, the last one ready at or before the time \
             you asked for\n"
        )
    );
    let mut later: Vec<&str> = later.lines().collect();
    later[1..].sort();
    assert_eq!(later, lines);
    let times = ["--start", "95", "--end", "1000", "--step", "10"];
    let (code, _, stderr) = outcome(&[&query[..], &[QUERY], &times[..]].concat()).await;
    assert_eq!(code, Some(0));
    assert!(stderr.contains("for the times 90 to 120, "), "{stderr}");
    let (code, _, stderr) = outcome(&[&query[..], &["up"]].concat()).await;
    assert_eq!(code, Some(1));
    assert!(stderr.starts_with("query not answered\n"), "{stderr}");
    // SQL names its own times.
    let sql = [
        &query[..],
        &["SELECT 1", "--language", "sql", "--time", "1"],
    ]
    .concat();
    assert_eq!(outcome(&sql).await.0, Some(2));

    let (code, status, _) = outcome(&["status", "--server", &url]).await;
    assert_eq!(code, Some(0));
    assert!(status.starts_with("running\nplan "), "{status}");
    for expected in [
        format!("plan                {}\n", state.engine.plan_id()),
        format!("  {QUERY}\n"),
        format!("  {rows:>12}  accepted\n"),
        "             1  refused: the value has a sign that the workload rules out\n".into(),
        format!("watermark           {} ms\n", END_S * 1000 + 500),
    ] {
        assert!(status.contains(&expected), "no {expected:?} in\n{status}");
    }

    // A server whose engine has stopped.
    state.engine.stop();
    assert!(state
        .engine
        .wait_stopped(std::time::Duration::from_secs(10)));
    let (code, status, _) = outcome(&["status", "--server", &url]).await;
    assert_eq!(code, Some(3), "{status}");
    assert!(status.starts_with("not ready\nplan "), "{status}");
}

/// Without an HTTP answer the state is `unreachable`; a server that is not
/// AsapDB is an error.
#[tokio::test(flavor = "multi_thread")]
async fn status_tells_no_server_from_another_server() {
    let (code, status, stderr) = outcome(&["status", "--server", "http://127.0.0.1:1"]).await;
    assert_eq!((code, status.as_str()), (Some(4), "unreachable\n"));
    assert!(
        stderr.contains("is a server listening at http://127.0.0.1:1?"),
        "{stderr}"
    );
    // Accepts the connection and closes it without an answer.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        while let Ok(connection) = listener.accept().await {
            drop(connection);
        }
    });
    let (code, status, _) = outcome(&["status", "--server", &url]).await;
    assert_eq!((code, status.as_str()), (Some(4), "unreachable\n"));
    // Sends the headers of an answer, then closes or stays silent.
    for hangs in [false, true] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let (mut connection, _) = listener.accept().await.unwrap();
            let headers = b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n{";
            tokio::io::AsyncWriteExt::write_all(&mut connection, headers)
                .await
                .unwrap();
            if hangs {
                std::future::pending::<()>().await;
            }
        });
        let args = ["status", "--server", &url, "--timeout", "1"];
        let (code, status, stderr) = outcome(&args).await;
        assert_eq!(
            (code, status.as_str()),
            (Some(4), "unreachable\n"),
            "{stderr}"
        );
    }
    let (code, _, stderr) = outcome(&["status", "--server", "not a URL"]).await;
    assert_eq!(code, Some(1), "{stderr}");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, axum::Router::new()).await.unwrap() });
    let (code, _, stderr) = outcome(&["status", "--server", &url]).await;
    assert_eq!(code, Some(1));
    assert!(stderr.contains("is not an AsapDB server"), "{stderr}");
}
