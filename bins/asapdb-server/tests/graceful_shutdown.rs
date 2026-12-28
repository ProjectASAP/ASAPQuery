//! The `asapdb-server` binary on SIGTERM: it refuses writes with 503, writes
//! every refreshed window still queued for the persist threads, and exits
//! 0; a data plane restarted over the same view files answers from them.
//! When the windows cannot all be written in time, it exits 1.

use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::time::{Duration, Instant};

use asap_ingest_prometheus_remote_write::{encode, Label, Sample, TimeSeries, WriteRequest};
use serde_json::{json, Value};

const SUM: &str = "sum by (job) (sum_over_time(data[30s]))";

/// The binary serving `plan` on `port` over the views in `view_dir`, the
/// stream starting at `stream_start_s`, each window's write delayed by
/// `persist_delay_ms`, the shutdown taking at most `shutdown_timeout_s`;
/// its log goes to `log`.
fn start(
    plan: &Path,
    view_dir: &Path,
    port: u16,
    stream_start_s: i64,
    persist_delay_ms: u64,
    shutdown_timeout_s: u64,
    log: &Path,
) -> Child {
    Command::new(env!("CARGO_BIN_EXE_asapdb-server"))
        .arg("--plan")
        .arg(plan)
        .arg("--view-dir")
        .arg(view_dir)
        .args(["--listen", &format!("127.0.0.1:{port}")])
        .args(["--no-forward", "--allowed-lateness-ms", "0"])
        .args(["--stream-start-ms", &(stream_start_s * 1000).to_string()])
        .args(["--persist-threads", "1"])
        .args([
            "--shutdown-timeout-seconds",
            &shutdown_timeout_s.to_string(),
        ])
        .env("ASAP_TEST_PERSIST_DELAY_MS", persist_delay_ms.to_string())
        .env("RUST_LOG", "info")
        .env("NO_COLOR", "1")
        .stdout(std::fs::File::create(log).unwrap())
        .spawn()
        .unwrap()
}

/// The instant query `query` at `time_s` (Unix seconds).
fn instant_uri(query: &str, time_s: i64) -> String {
    format!(
        "/api/v1/query?query={}&time={time_s}",
        form_urlencoded::byte_serialize(query.as_bytes()).collect::<String>()
    )
}

/// The plan file of `query`, evaluated every 10 s over the gauge `data`
/// (`series` series, one sample a second), for a deployment that keeps no
/// raw data. `extra` adds fields to the query.
fn one_query_plan_json(query: &str, series: usize, extra: Value) -> String {
    let mut entry = json!({
        "query": query,
        "demand": {"fixed_interval_at": {"interval": 10000, "evaluation_phase": 0}},
        "requirements": {},
        "predictability": {"predictable": {"known_at": null}},
    });
    if let Value::Object(extra) = extra {
        entry.as_object_mut().unwrap().extend(extra);
    }
    let workload = serde_json::from_value(json!({
        "query_workload": {"language": "promql", "repeating_queries": [entry]},
        "data_workload": {"arrival": {"ingesting": {"rows_per_second": series as f64}},
          "sources": {"data": {"series_count": series, "sample_interval": 1000,
            "metric_type": "gauge", "column_signs": {"value": "non_negative"}}}},
    }))
    .unwrap();
    let mut inputs = asap_data_plane_server::planning::DeploymentInputs::default();
    inputs.deployment_capabilities.raw_data_retained = false;
    serde_json::to_string(
        &asap_data_plane_server::planning::plan_workload(&workload, &inputs)
            .unwrap()
            .0,
    )
    .unwrap()
}

/// A port free when asked.
fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// Waits until the binary on `port` is ready.
async fn wait_ready(client: &reqwest::Client, port: u16) {
    let started = Instant::now();
    loop {
        let ready = client
            .get(format!("http://127.0.0.1:{port}/-/ready"))
            .send()
            .await;
        if ready.is_ok_and(|r| r.status().is_success()) {
            return;
        }
        assert!(started.elapsed() < Duration::from_secs(60), "not ready");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Remote Writes one sample per second in `(from_s, to_s]` for jobs `a`
/// and `b`; returns the status, `None` when the data plane is gone.
async fn write(client: &reqwest::Client, port: u16, from_s: i64, to_s: i64) -> Option<u16> {
    let timeseries = ["a", "b"]
        .iter()
        .map(|job| TimeSeries {
            labels: vec![
                Label {
                    name: "__name__".into(),
                    value: "data".into(),
                },
                Label {
                    name: "job".into(),
                    value: (*job).into(),
                },
            ],
            samples: (from_s + 1..=to_s)
                .map(|s| Sample {
                    timestamp: s * 1000,
                    value: (s % 97) as f64,
                })
                .collect(),
        })
        .collect();
    client
        .post(format!("http://127.0.0.1:{port}/api/v1/write"))
        .body(encode(&WriteRequest { timeseries }))
        .send()
        .await
        .ok()
        .map(|response| response.status().as_u16())
}

async fn query(client: &reqwest::Client, port: u16, time_s: i64) -> (u16, Value) {
    let response = client
        .get(format!(
            "http://127.0.0.1:{port}{}",
            instant_uri(SUM, time_s)
        ))
        .send()
        .await
        .unwrap();
    let status = response.status().as_u16();
    (status, response.json().await.unwrap_or(Value::Null))
}

/// The value of the first `/metrics` line starting with `prefix`.
async fn metric(client: &reqwest::Client, port: u16, prefix: &str) -> f64 {
    let text = client
        .get(format!("http://127.0.0.1:{port}/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    text.lines()
        .find(|l| l.starts_with(prefix))
        .unwrap_or_else(|| panic!("{prefix} missing"))
        .rsplit(' ')
        .next()
        .unwrap()
        .parse()
        .unwrap()
}

/// Waits up to `timeout` for `child` to exit.
fn wait_exit(child: &mut Child, timeout: Duration) -> std::process::ExitStatus {
    let started = Instant::now();
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            return status;
        }
        if started.elapsed() > timeout {
            let _ = child.kill();
            panic!("the data plane did not exit within {timeout:?}");
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// A plan file, view directory and log under a fresh directory for
/// `test`, and the start of a stream near the wall clock (so no sample is
/// too old or too far ahead; windows are 10 s wide).
struct Setup {
    dir: PathBuf,
    plan: PathBuf,
    view_dir: PathBuf,
    start_s: i64,
}

fn setup(test: &str) -> Setup {
    let dir = std::env::temp_dir().join(format!("asap-{test}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let plan = dir.join("plan.json");
    std::fs::write(&plan, one_query_plan_json(SUM, 2, json!({}))).unwrap();
    let now_s = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    Setup {
        view_dir: dir.join("views"),
        dir,
        plan,
        start_s: now_s / 10 * 10 - 120,
    }
}

/// Writes 61 s of samples, closing the windows through 60 s, and waits
/// until they answer; their writes then wait in the persist queue. Returns
/// the answer at 60 s.
async fn write_and_answer(client: &reqwest::Client, port: u16, start_s: i64) -> Value {
    assert_eq!(write(client, port, start_s, start_s + 61).await, Some(204));
    let started = Instant::now();
    let answer = loop {
        let (status, body) = query(client, port, start_s + 60).await;
        if status == 200 {
            break body;
        }
        assert!(started.elapsed() < Duration::from_secs(30), "{body}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert!(!answer["data"]["result"].as_array().unwrap().is_empty());
    assert!(metric(client, port, "asap_persist_backlog_windows").await > 0.0);
    answer
}

fn sigterm(child: &Child) {
    // SAFETY: a plain kill(2) of a child this test started.
    assert_eq!(unsafe { libc::kill(child.id() as i32, libc::SIGTERM) }, 0);
}

/// SIGTERM while refreshed windows wait in the persist queue (a slow disk):
/// writes get 503 from then on, the queued windows are written before the
/// binary exits 0, and a restart answers from them as before the stop.
#[tokio::test(flavor = "multi_thread")]
async fn sigterm_writes_the_queued_windows_before_exiting() {
    let Setup {
        dir,
        plan,
        view_dir,
        start_s,
    } = setup("graceful-shutdown");
    let log = dir.join("log");
    let client = reqwest::Client::new();
    let port = free_port();
    let mut server = start(&plan, &view_dir, port, start_s, 400, 30, &log);
    wait_ready(&client, port).await;
    let before = write_and_answer(&client, port, start_s).await;

    sigterm(&server);
    // Writes are refused while the queue is written.
    let started = Instant::now();
    loop {
        match write(&client, port, start_s + 60, start_s + 61).await {
            Some(503) => break,
            Some(204) => {
                assert!(started.elapsed() < Duration::from_secs(5), "writes taken");
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            Some(status) => panic!("write answered {status}"),
            None => panic!("the data plane exited without writing the queued windows"),
        }
    }
    let status = wait_exit(&mut server, Duration::from_secs(30));
    assert!(status.success(), "{status}");
    let logged = std::fs::read_to_string(&log).unwrap();
    assert!(
        logged.contains("every refreshed window is written and synced"),
        "{logged}"
    );

    let port = free_port();
    let mut server = start(&plan, &view_dir, port, start_s, 0, 30, &dir.join("log2"));
    wait_ready(&client, port).await;
    let (status, after) = query(&client, port, start_s + 60).await;
    server.kill().unwrap();
    let _ = server.wait();
    assert_eq!(status, 200, "{after}");
    assert_eq!(after, before);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// SIGTERM while a range query is in flight: the servers stop only once the
/// engine has drained, and the query workers only once the servers have
/// answered, so the query still gets its full answer. Its request's last
/// byte is sent only after the drain is logged, so it is still in flight
/// when the drain ends.
#[tokio::test(flavor = "multi_thread")]
async fn a_range_query_in_flight_at_sigterm_gets_its_full_answer() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let Setup {
        dir,
        plan,
        view_dir,
        start_s,
    } = setup("in-flight-range");
    let log = dir.join("log");
    let client = reqwest::Client::new();
    let port = free_port();
    let mut server = start(&plan, &view_dir, port, start_s, 400, 30, &log);
    wait_ready(&client, port).await;
    write_and_answer(&client, port, start_s).await;
    // Steps the result cache does not hold (the answer above is at 60 s),
    // so each runs on a query worker.
    let form = format!(
        "query={}&start={}&end={}&step=10",
        form_urlencoded::byte_serialize(SUM.as_bytes()).collect::<String>(),
        start_s + 30,
        start_s + 50
    );
    let mut request = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .unwrap();
    let head = format!(
        "POST /api/v1/query_range HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\
         Content-Type: application/x-www-form-urlencoded\r\nContent-Length: {}\r\n\r\n",
        form.len()
    );
    let (form, last_byte) = form.as_bytes().split_at(form.len() - 1);
    request.write_all(head.as_bytes()).await.unwrap();
    request.write_all(form).await.unwrap();

    sigterm(&server);
    let started = Instant::now();
    while !std::fs::read_to_string(&log)
        .unwrap()
        .contains("every refreshed window is written and synced")
    {
        assert!(started.elapsed() < Duration::from_secs(30), "no drain");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    request.write_all(last_byte).await.unwrap();
    let mut response = String::new();
    request.read_to_string(&mut response).await.unwrap();
    let status = wait_exit(&mut server, Duration::from_secs(30));
    assert!(status.success(), "{status}");
    let (head, body) = response.split_once("\r\n\r\n").unwrap();
    assert!(head.starts_with("HTTP/1.1 200"), "{response}");
    let body: Value = serde_json::from_str(body).unwrap();
    let series = body["data"]["result"].as_array().unwrap();
    assert_eq!(series.len(), 2, "{body}");
    for one in series {
        assert_eq!(one["values"].as_array().unwrap().len(), 3, "{body}");
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

/// When the queued windows cannot be written within the shutdown timeout,
/// the binary still stops its servers, says the windows are lost and exits
/// 1.
#[tokio::test(flavor = "multi_thread")]
async fn sigterm_past_the_shutdown_timeout_exits_1() {
    let Setup {
        dir,
        plan,
        view_dir,
        start_s,
    } = setup("shutdown-timeout");
    let log = dir.join("log");
    let client = reqwest::Client::new();
    let port = free_port();
    // Each window's write takes 3 s; the shutdown may take 1 s.
    let mut server = start(&plan, &view_dir, port, start_s, 3_000, 1, &log);
    wait_ready(&client, port).await;
    write_and_answer(&client, port, start_s).await;

    sigterm(&server);
    let status = wait_exit(&mut server, Duration::from_secs(30));
    assert_eq!(status.code(), Some(1), "{status}");
    let logged = std::fs::read_to_string(&log).unwrap();
    assert!(
        logged.contains("the refreshed windows were not all written and synced"),
        "{logged}"
    );
    // The persist thread may still hold the files open; the directory goes
    // with the next run's cleanup.
    let _ = std::fs::remove_dir_all(&dir);
}
