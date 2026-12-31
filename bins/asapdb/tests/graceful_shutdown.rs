//! `asapdb serve` on SIGTERM: it refuses writes with 503, writes every
//! refreshed window still queued for the persist threads, and exits 0; a
//! server restarted over the same view files answers from them. When the
//! windows cannot all be written in time, it exits 1.

use std::path::Path;
use std::time::{Duration, Instant};

mod common;
use common::{arg, exits_with, get, recent_s, workload_file, write, Server, QUERY};

/// A server that keeps no raw samples, over the stream starting at
/// `start_s`: each window's write takes `persist_delay_ms`, the shutdown at
/// most `shutdown_timeout_s`.
fn start(dir: &Path, start_s: i64, persist_delay_ms: u64, shutdown_timeout_s: u64) -> Server {
    let plan = dir.join("plan.json");
    if !plan.exists() {
        let capabilities = dir.join("capabilities.json");
        std::fs::write(&capabilities, r#"{"raw_data_retained": false}"#).unwrap();
        let workload = workload_file(dir);
        let to_plan = ["plan", "--workload", arg(&workload), "-o", arg(&plan)];
        let keeps = ["--deployment-capabilities", arg(&capabilities)];
        exits_with(0, &[&to_plan[..], &keeps].concat());
    }
    let settings = [
        "ingest.allowed_lateness_ms=0".to_owned(),
        format!("ingest.data_start_time_ms={}", start_s * 1000),
        "threads.persist=1".to_owned(),
        format!("shutdown_timeout_seconds={shutdown_timeout_s}"),
    ];
    let mut args = vec!["--plan", arg(&plan)];
    args.extend(
        settings
            .iter()
            .flat_map(|setting| ["--set", setting.as_str()]),
    );
    let delay = persist_delay_ms.to_string();
    let env = [("ASAP_TEST_PERSIST_DELAY_MS", delay.as_str())];
    let mut server = Server::start_with_env(dir, &args, &env);
    server.wait_ready();
    server
}

/// [`QUERY`]'s answer at `time_s`: the status and the body.
fn query(url: &str, time_s: i64) -> (u16, String) {
    let query: String = form_urlencoded::byte_serialize(QUERY.as_bytes()).collect();
    get(&format!("{url}/api/v1/query?query={query}&time={time_s}"))
}

/// Writes 61 s of samples, closing the windows through 60 s, and waits
/// until they answer; their writes then wait in the persist queue. Returns
/// the answer at 60 s.
fn write_and_answer(url: &str, start_s: i64) -> String {
    assert_eq!(write(url, 1.0, start_s, start_s + 61), 204);
    let started = Instant::now();
    let answer = loop {
        let (status, body) = query(url, start_s + 60);
        if status == 200 {
            break body;
        }
        assert!(started.elapsed() < Duration::from_secs(30), "{body}");
        std::thread::sleep(Duration::from_millis(20));
    };
    assert!(answer.contains(r#""job":"a""#), "{answer}");
    let (_, metrics) = get(&format!("{url}/metrics"));
    let backlog = metrics
        .lines()
        .find_map(|line| line.strip_prefix("asap_persist_backlog_windows "));
    assert_ne!(backlog.unwrap(), "0");
    answer
}

/// SIGTERM while refreshed windows wait in the persist queue (a slow disk):
/// writes get 503 and `asapdb status` says `not ready` (exit code 3) from
/// then on, the queued windows are written before the
/// binary exits 0, and a restart answers from them as before the stop.
#[test]
fn sigterm_writes_the_queued_windows_before_exiting() {
    let dir = tempfile::tempdir().unwrap();
    let start_s = recent_s();
    let mut server = start(dir.path(), start_s, 400, 30);
    let url = server.url();
    let before = write_and_answer(&url, start_s);

    server.sigterm();
    // Writes are refused while the queue is written.
    let started = Instant::now();
    loop {
        match write(&url, 1.0, start_s + 60, start_s + 61) {
            503 => break,
            204 => {
                assert!(started.elapsed() < Duration::from_secs(5), "writes taken");
                std::thread::sleep(Duration::from_millis(5));
            }
            status => panic!("write answered {status}"),
        }
    }
    let (status, _) = exits_with(3, &["status", "--server", &url]);
    assert!(status.starts_with("not ready\n"), "{status}");
    let (code, log) = server.wait_exit();
    assert_eq!(code, Some(0), "{log}");
    assert!(
        log.contains("every refreshed window is written and synced"),
        "{log}"
    );

    let mut server = start(dir.path(), start_s, 0, 30);
    assert_eq!(query(&server.url(), start_s + 60), (200, before));
}

/// When the queued windows cannot be written within the shutdown timeout,
/// the binary still stops its servers, says the windows are lost and exits
/// 1.
#[test]
fn sigterm_past_the_shutdown_timeout_exits_1() {
    let dir = tempfile::tempdir().unwrap();
    let start_s = recent_s();
    // Each window's write takes 3 s; the shutdown may take 1 s.
    let mut server = start(dir.path(), start_s, 3_000, 1);
    write_and_answer(&server.url(), start_s);
    let (code, log) = server.terminate();
    assert_eq!(code, Some(1), "{log}");
    assert!(
        log.contains("the refreshed windows were not all written and synced"),
        "{log}"
    );
}
