//! `asapdb serve`, run as a process: from a workload and from a plan, the
//! states `asapdb status` reports, the data sources and the existing
//! database its configuration names, and what stops its start.

use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use opentelemetry_proto::tonic::collector::metrics::v1::metrics_service_client::MetricsServiceClient;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::common::v1::{any_value, AnyValue, KeyValue};
use opentelemetry_proto::tonic::metrics::v1::{
    metric::Data, number_data_point, Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics,
};
use reqwest::Method;

mod common;
use common::{
    arg, asapdb, collector_views, edit_json, exits_with, get, plan_file, recent_s, repo, request,
    text, workload_file, write, Server, COLLECTED_WORKLOAD, QUERY,
};

const SLOW_PLANNING: [(&str, &str); 1] = [("ASAP_TEST_PLANNING_DELAY_MS", "2000")];

/// Asks [`QUERY`] at `time_s` with `asapdb query` until the plan answers
/// `value` for job `a`.
fn wait_for_answer(url: &str, time_s: i64, value: &str) {
    wait_for_answer_of(QUERY, url, time_s, value);
}

fn wait_for_answer_of(query: &str, url: &str, time_s: i64, value: &str) {
    let time = time_s.to_string();
    let args = [
        "query",
        "--server",
        url,
        "--query-string",
        query,
        "--time",
        &time,
    ];
    let started = Instant::now();
    loop {
        let output = asapdb(&args);
        let (stdout, stderr) = (text(&output.stdout), text(&output.stderr));
        if output.status.success() && stdout.contains(value) {
            assert!(stderr.contains("answered by AsapDB"), "{stderr}");
            return;
        }
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "{stdout}{stderr}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// The `plan` line of `asapdb status`, which must report `running`.
fn running_plan(url: &str) -> String {
    let (status, _) = exits_with(0, &["status", "--server", url]);
    let mut lines = status.lines();
    assert_eq!(lines.next(), Some("running"));
    lines.next().unwrap().to_owned()
}

/// Given a workload, the port opens first: while the server plans, `status`
/// says so with exit code 5, and writes and queries get 503. Then the same
/// write is accepted and the plan answers. A restart reuses the saved plan,
/// unless this build does not know its exact commit; another planning setting makes
/// a new one. The saved plan is a plan file,
/// and a server given it refuses the negative samples the workload rules
/// out, as the server that planned did.
#[test]
fn serve_plans_a_workload_and_a_restart_reuses_the_plan() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let workload = workload_file(dir);
    let start_s = recent_s();
    let stream_start = format!("ingest.first_sample_timestamp_ms={}", start_s * 1000);
    let from_workload = [
        "--workload",
        arg(&workload),
        "--set",
        "ingest.allowed_lateness_ms=0",
        "--set",
        &stream_start,
    ];

    let mut server = Server::start_with_env(dir, &from_workload, &SLOW_PLANNING);
    let url = server.url();
    let (status, _) = exits_with(5, &["status", "--server", &url]);
    assert_eq!(status, "planning\n");
    assert_eq!(get(&format!("{url}/-/ready")).0, 503);
    assert_eq!(write(&url, 1.0, start_s, start_s + 11), 503);
    let query = ["query", "--server", &url, "--query-string", "data"];
    let (_, stderr) = exits_with(1, &query);
    assert!(stderr.contains("503"), "{stderr}");
    server.wait_ready();
    assert_eq!(write(&url, 1.0, start_s, start_s + 11), 204);
    assert_eq!(write(&url, -1.0, start_s + 11, start_s + 12), 400);
    wait_for_answer(&url, start_s + 10, "10");
    let plan = running_plan(&url);
    let (code, log) = server.terminate();
    assert_eq!(code, Some(0), "{log}");
    assert!(log.contains("planning the workload"), "{log}");

    let mut server = Server::start(dir, &from_workload);
    server.wait_ready();
    assert_eq!(running_plan(&server.url()), plan);
    let (_, log) = server.terminate();
    let (version, _) = exits_with(0, &["--version"]);
    let plans_again = !version.contains('(') || version.contains("uncommitted changes");
    assert_eq!(log.contains("planning the workload"), plans_again, "{log}");
    assert_eq!(log.contains("not reusing the saved plan"), plans_again);

    let setting = ["--set", "planning.ignore_accuracy_guarantees=true"];
    let mut server = Server::start(dir, &[&from_workload[..], &setting].concat());
    server.wait_ready();
    let (_, log) = server.terminate();
    assert!(log.contains("planning the workload"), "{log}");

    let saved = dir.join("data/plan.json");
    let mut server = Server::start(dir, &["--plan", arg(&saved)]);
    server.wait_ready();
    let url = server.url();
    assert_eq!(running_plan(&url), plan);
    assert_eq!(write(&url, -1.0, start_s, start_s + 1), 400);
    let (_, log) = server.terminate();
    assert!(!log.contains("planning the workload"), "{log}");
}

/// An OTLP request of `value` for `data{job="a"}` at each second in
/// `(from_s, to_s]`.
fn otlp_request(value: f64, from_s: i64, to_s: i64) -> ExportMetricsServiceRequest {
    let job = AnyValue {
        value: Some(any_value::Value::StringValue("a".into())),
    };
    let point = |s: i64| NumberDataPoint {
        attributes: vec![KeyValue {
            key: "job".into(),
            value: Some(job.clone()),
        }],
        time_unix_nano: s as u64 * 1_000_000_000,
        value: Some(number_data_point::Value::AsDouble(value)),
        ..Default::default()
    };
    let metric = Metric {
        name: "data".into(),
        data: Some(Data::Gauge(Gauge {
            data_points: (from_s + 1..=to_s).map(point).collect(),
        })),
        ..Default::default()
    };
    ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            scope_metrics: vec![ScopeMetrics {
                metrics: vec![metric],
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
}

/// The OTLP gRPC port opens before planning too: an export gets
/// `Unavailable` while the server plans, and the same export on the same
/// channel is accepted once the plan is installed, which then answers from
/// it.
#[test]
fn otlp_over_grpc_is_refused_while_planning_and_accepted_after() {
    let dir = tempfile::tempdir().unwrap();
    let workload = workload_file(dir.path());
    let start_s = recent_s();
    let stream_start = format!("ingest.first_sample_timestamp_ms={}", start_s * 1000);
    let args = [
        "--workload",
        arg(&workload),
        "--set",
        "data_sources=[{type: otlp, grpc_listen: '127.0.0.1:0'}]",
        "--set",
        "ingest.allowed_lateness_ms=0",
        "--set",
        &stream_start,
    ];
    let mut server = Server::start_with_env(dir.path(), &args, &SLOW_PLANNING);
    let grpc_url = server.grpc_url();
    let request = otlp_request(1.0, start_s, start_s + 11);
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mut client = runtime
        .block_on(MetricsServiceClient::connect(grpc_url))
        .unwrap();
    let refused = runtime
        .block_on(client.export(request.clone()))
        .unwrap_err();
    assert_eq!(refused.code(), tonic::Code::Unavailable, "{refused}");
    assert!(refused.message().contains("planning"), "{refused}");
    let url = server.url();
    exits_with(5, &["status", "--server", &url]);

    server.wait_ready();
    let reply = runtime.block_on(client.export(request)).unwrap();
    assert_eq!(reply.into_inner().partial_success, None);
    wait_for_answer(&url, start_s + 10, "10");
    drop(client);
    let (code, log) = server.terminate();
    assert_eq!(code, Some(0), "{log}");
}

/// While a server installs its plan, given or saved, and reads the stored
/// views, `status` says `not ready` with exit code 3, and a write gets 503;
/// then the server runs and accepts the same write.
#[test]
fn a_server_that_loads_its_plan_says_so() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let workload = workload_file(dir);
    let from_workload = ["--workload", arg(&workload)];
    let mut server = Server::start(dir, &from_workload);
    server.wait_ready();
    server.terminate();
    let plan = dir.join("given.json");
    std::fs::copy(dir.join("data/plan.json"), &plan).unwrap();

    for args in [["--plan", arg(&plan)], from_workload] {
        let slow = [("ASAP_TEST_INSTALL_DELAY_MS", "2000")];
        let mut server = Server::start_with_env(dir, &args, &slow);
        let url = server.url();
        let status = || asapdb(&["status", "--server", &url]);
        let mut state = status();
        // A build that does not know its exact commit plans again first.
        while state.status.code() == Some(5) {
            state = status();
        }
        assert_eq!(text(&state.stdout), "not ready\n", "{args:?}");
        assert_eq!(state.status.code(), Some(3), "{args:?}");
        let now_s = recent_s();
        let refused = get(&format!("{url}/api/v1/query"));
        assert_eq!(refused.0, 503);
        assert!(refused.1.contains("loading the plan"), "{}", refused.1);
        assert_eq!(write(&url, 1.0, now_s, now_s + 1), 503);
        server.wait_ready();
        running_plan(&url);
        assert_eq!(write(&url, 1.0, now_s, now_s + 1), 204);
        server.terminate();
    }
}

/// SIGTERM ends a server that is still planning, with exit code 0 and no
/// plan saved, and one that is still loading its plan.
#[test]
fn sigterm_ends_a_starting_server() {
    let dir = tempfile::tempdir().unwrap();
    let workload = workload_file(dir.path());
    let args = ["--workload", arg(&workload)];
    let slow = [("ASAP_TEST_PLANNING_DELAY_MS", "30000")];
    let mut server = Server::start_with_env(dir.path(), &args, &slow);
    server.wait_for_log("planning the workload");
    let started = Instant::now();
    let (code, log) = server.terminate();
    assert_eq!(code, Some(0), "{log}");
    assert!(started.elapsed() < Duration::from_secs(10), "{log}");
    assert!(!dir.path().join("data/plan.json").exists());

    let slow = [("ASAP_TEST_INSTALL_DELAY_MS", "30000")];
    let mut server = Server::start_with_env(dir.path(), &args, &slow);
    server.wait_for_log("planning the workload");
    let plan = dir.path().join("data/plan-inputs.json");
    while !plan.exists() {
        std::thread::sleep(Duration::from_millis(20));
    }
    let started = Instant::now();
    let (code, log) = server.terminate();
    assert_eq!(code, Some(0), "{log}");
    assert!(started.elapsed() < Duration::from_secs(10), "{log}");
}

/// When planning fails, the server exits with the planner's error and does
/// not start on the plan an earlier workload left.
#[test]
fn a_workload_that_cannot_be_planned_stops_the_start() {
    let dir = tempfile::tempdir().unwrap();
    let workload = workload_file(dir.path());
    let args = ["--workload", arg(&workload)];
    let mut server = Server::start(dir.path(), &args);
    server.wait_ready();
    server.terminate();
    let text = std::fs::read_to_string(&workload).unwrap();
    std::fs::write(&workload, text.replace("sum_over_time", "no_such_function")).unwrap();
    let (code, log) = Server::start(dir.path(), &args).wait_exit();
    assert_eq!(code, Some(1), "{log}");
    assert!(log.contains("Error: planning: "), "{log}");
    assert!(log.contains("no_such_function"), "{log}");
}

/// Only the listed data sources are accepted: with a `file` source alone,
/// the server answers from the file's rows, and Remote Write gets 404.
#[test]
fn a_file_source_is_read_and_unlisted_sources_are_not_served() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let plan = plan_file(dir, &workload_file(dir));
    let start_s = recent_s();
    let rows: String = (1..=10)
        .map(|s| format!("{},a,2\n", (start_s + s) * 1000))
        .collect();
    std::fs::write(dir.join("rows.csv"), format!("ts,job,v\n{rows}")).unwrap();
    let config = dir.join("asapdb.yaml");
    let settings = format!(
        "ingest: {{first_sample_timestamp_ms: {}}}\n\
         data_sources:\n\
         - type: file\n\
        \x20 path: rows.csv\n\
        \x20 metric: data\n\
        \x20 value_column: v\n\
        \x20 timestamp_column: ts\n\
        \x20 label_columns: [job]\n\
        \x20 close_windows_at_end_of_file: true\n",
        start_s * 1000
    );
    std::fs::write(&config, settings).unwrap();
    let args = ["--plan", arg(&plan), "--config", arg(&config)];
    let mut server = Server::start(dir, &args);
    server.wait_ready();
    let url = server.url();
    wait_for_answer(&url, start_s + 10, "20");
    assert_eq!(write(&url, 1.0, start_s + 10, start_s + 11), 404);
    let otlp = request(Method::POST, &format!("{url}/v1/metrics"), Vec::new());
    assert_eq!(otlp.0, 404);
    server.terminate();

    std::fs::remove_file(dir.join("rows.csv")).unwrap();
    let (code, log) = Server::start(dir, &args).wait_exit();
    assert_eq!(code, Some(1), "{log}");
    assert!(log.contains("rows.csv"), "{log}");
}

/// An existing database: it records the method and path of every request
/// and answers each with one series of value 42.
struct Database {
    url: String,
    received: Arc<Mutex<Vec<String>>>,
}

impl Database {
    fn start() -> Self {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let received = Arc::<Mutex<Vec<String>>>::default();
        let requests = received.clone();
        let answer = |method: Method, uri: axum::http::Uri| async move {
            requests
                .lock()
                .unwrap()
                .push(format!("{method} {}", uri.path()));
            r#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[0,"42"]}]}}"#
        };
        std::thread::spawn(move || {
            tokio::runtime::Runtime::new().unwrap().block_on(async {
                let listener = tokio::net::TcpListener::from_std(listener).unwrap();
                let app = axum::Router::new().fallback(answer);
                axum::serve(listener, app).await.unwrap();
            });
        });
        Self { url, received }
    }

    fn received(&self, request: &str) -> bool {
        let received = self.received.lock().unwrap();
        received.iter().any(|r| r == request)
    }
}

/// Without an existing database, unplanned queries and requests AsapDB does
/// not serve are refused. With one, on either path of the samples, it answers
/// them. Samples for a data source that is not listed never reach it, and
/// accepted ones only with `ingest_through: asapdb`.
#[test]
fn an_existing_database_gets_what_the_plan_does_not_answer() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let plan = plan_file(dir, &workload_file(dir));
    let unplanned = |url: &str| asapdb(&["query", "--server", url, "--query-string", "up"]);
    let labels = |url: &str| get(&format!("{url}/api/v1/labels")).0;

    let mut server = Server::start(dir, &["--plan", arg(&plan)]);
    server.wait_ready();
    let output = unplanned(&server.url());
    assert_eq!(output.status.code(), Some(1));
    let stderr = text(&output.stderr);
    assert!(stderr.contains("query not answered"), "{stderr}");
    assert_eq!(labels(&server.url()), 404);
    server.terminate();

    for ingest_through in ["existing_database", "asapdb"] {
        let database = Database::start();
        let existing_database = format!(
            "existing_database={{type: victoriametrics, url: '{}', ingest_through: {ingest_through}}}",
            database.url
        );
        let args = ["--plan", arg(&plan), "--set", &existing_database];
        let mut server = Server::start(dir, &args);
        server.wait_ready();
        let url = server.url();
        let output = unplanned(&url);
        let (stdout, stderr) = (text(&output.stdout), text(&output.stderr));
        assert!(output.status.success(), "{stderr}");
        assert!(stdout.contains("42"), "{stdout}");
        assert!(
            stderr.contains("answered by the existing database"),
            "{stderr}"
        );
        assert_eq!(labels(&url), 200);
        assert!(database.received("GET /api/v1/labels"));

        assert_eq!(get(&format!("{url}/any/other/path")).0, 200);
        assert!(database.received("GET /any/other/path"));
        for path in ["/api/v1/import", "/v1/metrics"] {
            let (status, _) = request(Method::POST, &format!("{url}{path}"), Vec::new());
            assert_eq!(status, 404, "{path}");
            assert!(!database.received(&format!("POST {path}")));
        }

        let now_s = recent_s();
        assert_eq!(write(&url, 1.0, now_s, now_s + 1), 204);
        let written = || database.received("POST /api/v1/write");
        if ingest_through == "asapdb" {
            let started = Instant::now();
            while !written() {
                assert!(started.elapsed() < Duration::from_secs(30));
                std::thread::sleep(Duration::from_millis(20));
            }
        }
        server.terminate();
        assert_eq!(written(), ingest_through == "asapdb");
    }
}

/// An existing database that is down is a warning, not a failed start.
#[test]
fn an_existing_database_may_be_down() {
    let dir = tempfile::tempdir().unwrap();
    let plan = plan_file(dir.path(), &workload_file(dir.path()));
    let down = "existing_database={type: prometheus, url: 'http://127.0.0.1:1', \
                ingest_through: existing_database}";
    let mut server = Server::start(dir.path(), &["--plan", arg(&plan), "--set", down]);
    server.wait_ready();
    server.wait_for_log("the existing database does not answer");
    let query = ["query", "--server", &server.url(), "--query-string", "up"];
    exits_with(1, &query);
}

/// Wrong command lines exit 2; a wrong setting and an address in use exit 1
/// before any planning.
#[test]
fn a_wrong_start_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let workload = workload_file(dir.path());
    exits_with(2, &["serve"]);
    let both = ["--workload", arg(&workload), "--plan", arg(&workload)];
    exits_with(2, &[&["serve"], &both[..]].concat());
    exits_with(2, &["serve", arg(&workload)]);
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let taken = taken.local_addr().unwrap().to_string();
    let taken_grpc = format!("data_sources=[{{type: otlp, grpc_listen: '{taken}'}}]");
    let args = ["serve", "--workload", arg(&workload), "--listen"];
    for (listen, set, expected) in [
        ("127.0.0.1:0", "threads.ingests=1", "threads.ingests"),
        (
            "127.0.0.1:0",
            "existing_database={type: prometheus, url: 'http://a'}",
            "existing_database.ingest_through is missing",
        ),
        (&taken, "log.level=info", "listening on 127.0.0.1:"),
        ("127.0.0.1:0", &taken_grpc, "listening on 127.0.0.1:"),
    ] {
        let output = exits_with(1, &[&args[..], &[listen, "--set", set]].concat());
        let output = output.0 + &output.1;
        assert!(output.contains(expected), "{output}");
        assert!(!output.contains("planning the workload"), "{output}");
    }
}

/// One server at a time uses a data directory: a second one fails before it
/// plans, and a killed server leaves nothing behind that stops the next.
#[test]
fn a_data_directory_in_use_is_refused() {
    let (first, second) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let workload = workload_file(first.path());
    let args = ["--workload", arg(&workload)];
    let mut server = Server::start(first.path(), &args);
    server.wait_ready();
    std::os::unix::fs::symlink(first.path().join("data"), second.path().join("data")).unwrap();
    let mut other = Server::start(second.path(), &args);
    let (code, log) = other.wait_exit_within(Duration::from_secs(10));
    assert_eq!(code, Some(1), "{log}");
    assert!(log.contains("is in use by another server"), "{log}");
    assert!(!log.contains("planning the workload"), "{log}");

    // SIGKILL.
    drop(server);
    Server::start(second.path(), &args).wait_ready();
}

/// Of two servers started at the same moment on one new data directory, one
/// runs and the other says that the directory is in use.
#[test]
fn of_two_servers_started_at_once_one_gets_the_data_directory() {
    for _ in 0..20 {
        let homes = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
        let shared = tempfile::tempdir().unwrap();
        let workload = workload_file(shared.path());
        let args = ["--workload", arg(&workload)];
        let mut servers = homes.each_ref().map(|home| {
            std::os::unix::fs::symlink(shared.path(), home.path().join("data")).unwrap();
            Server::start_with_env(home.path(), &args, &SLOW_PLANNING)
        });
        let started = Instant::now();
        let logs = loop {
            let logs = servers.each_mut().map(|server| server.log());
            if logs.iter().any(|log| log.contains("planning the workload"))
                && logs.iter().any(|log| log.contains("Error: "))
            {
                break logs;
            }
            assert!(started.elapsed() < Duration::from_secs(30), "{logs:?}");
            std::thread::sleep(Duration::from_millis(5));
        };
        let refused = logs.iter().find(|log| log.contains("Error: ")).unwrap();
        assert!(refused.contains("is in use by another server"), "{refused}");
    }
}

/// A server restarted on the plan it saved answers from the views it stored
/// before: the samples they were computed from are not sent again.
#[test]
fn a_restart_answers_from_the_stored_views() {
    let dir = tempfile::tempdir().unwrap();
    let workload = workload_file(dir.path());
    // Over an hour, the plan keeps views; [`QUERY`] is answered from raw
    // samples, which a restart loses.
    let query = "sum by (job) (sum_over_time(data[1h]))";
    edit_json(&workload, |workload| {
        workload["query_workload"]["repeating_queries"][0]["query"] = query.into();
    });
    let start_s = recent_s();
    let data_start = format!("ingest.first_sample_timestamp_ms={}", start_s * 1000);
    let lateness = "ingest.allowed_lateness_ms=0";
    let args = [
        "--workload",
        arg(&workload),
        "--set",
        lateness,
        "--set",
        &data_start,
    ];
    let mut server = Server::start(dir.path(), &args);
    server.wait_ready();
    let url = server.url();
    assert_eq!(write(&url, 3.0, start_s, start_s + 11), 204);
    wait_for_answer_of(query, &url, start_s + 10, "30");
    let plan = running_plan(&url);
    let (code, log) = server.terminate();
    assert_eq!(code, Some(0), "{log}");

    let mut server = Server::start(dir.path(), &args);
    server.wait_ready();
    let url = server.url();
    assert_eq!(running_plan(&url), plan);
    wait_for_answer_of(query, &url, start_s + 10, "30");
}

/// Starts a server and asks it for [`QUERY`] at `time_s` before any sample
/// has arrived: the status, and the body.
fn first_answer(dir: &Path, args: &[&str], time_s: i64) -> (u16, String) {
    let mut server = Server::start(dir, args);
    server.wait_ready();
    let query: String = form_urlencoded::byte_serialize(QUERY.as_bytes()).collect();
    get(&format!(
        "{}/api/v1/query?query={query}&time={time_s}",
        server.url()
    ))
}

fn assert_refused_as_restarted((status, body): (u16, String)) {
    assert_eq!(status, 422, "{body}");
    assert!(body.contains("no sample was received"), "{body}");
}

/// A first start answers a query over raw samples from those received so
/// far. A later start on the same data directory knows that the ones from
/// before it are lost, and refuses the query: after a kill, with another
/// workload, when no views are persisted, and whatever first sample is
/// declared.
#[test]
fn a_restart_refuses_raw_samples_from_before_it() {
    let time_s = recent_s();
    let declared = format!("ingest.first_sample_timestamp_ms={}", (time_s - 4) * 1000);
    for persist_views in ["storage.persist_views=true", "storage.persist_views=false"] {
        for other_workload in [false, true] {
            for declares_first_sample in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let workload = workload_file(dir.path());
                let mut args = vec!["--workload", arg(&workload), "--set", persist_views];
                if declares_first_sample {
                    args.extend(["--set", &declared]);
                }
                let mut server = Server::start(dir.path(), &args);
                server.wait_ready();
                let url = server.url();
                assert_eq!(write(&url, 3.0, time_s - 5, time_s), 204);
                wait_for_answer(&url, time_s, "15");
                // SIGKILL.
                drop(server);

                if other_workload {
                    edit_json(&workload, |workload| {
                        workload["data_workload"]["sources"]["data"]["series_count"] = 3.into();
                    });
                }
                assert_refused_as_restarted(first_answer(dir.path(), &args, time_s));
            }
        }
    }
}

/// A server given a plan file recognizes a restart by its view directory,
/// also when the earlier server received no sample. Without persisted views
/// it uses no data directory, so every start looks like the first.
#[test]
fn a_restart_on_a_plan_file_is_recognized_by_its_views() {
    let dir = tempfile::tempdir().unwrap();
    let plan = plan_file(dir.path(), &workload_file(dir.path()));
    let time_s = recent_s();
    let in_memory = ["--plan", arg(&plan), "--set", "storage.persist_views=false"];
    let persisted = ["--plan", arg(&plan)];
    for args in [&in_memory[..], &in_memory, &persisted] {
        let (status, body) = first_answer(dir.path(), args, time_s);
        assert_eq!(status, 200, "{body}");
    }
    assert_refused_as_restarted(first_answer(dir.path(), &persisted, time_s));
}

/// A server that keeps its views in memory recognizes a restart also by the
/// views that an earlier server, given a plan file, left on disk. It refuses
/// a query over samples of which it received only the second half.
#[test]
fn a_restart_without_persisted_views_is_recognized_by_earlier_views() {
    let dir = tempfile::tempdir().unwrap();
    let workload = workload_file(dir.path());
    let plan = plan_file(dir.path(), &workload);
    let mut first = Server::start(dir.path(), &["--plan", arg(&plan)]);
    first.wait_ready();
    drop(first);

    let in_memory = ["--set", "storage.persist_views=false"];
    let args = [&["--workload", arg(&workload)], &in_memory[..]].concat();
    let mut server = Server::start(dir.path(), &args);
    server.wait_ready();
    let time_s = recent_s();
    assert_eq!(write(&server.url(), 3.0, time_s - 5, time_s), 204);
    let query: String = form_urlencoded::byte_serialize(QUERY.as_bytes()).collect();
    for times in [
        format!("query?query={query}&time={time_s}"),
        format!("query_range?query={query}&start={time_s}&end={time_s}&step=10"),
    ] {
        let url = format!("{}/api/v1/{times}", server.url());
        let started = Instant::now();
        loop {
            let (status, body) = get(&url);
            if status == 422 && body.contains("the raw samples are complete only after") {
                break;
            }
            assert!(
                started.elapsed() < Duration::from_secs(10),
                "{times}: {status} {body}"
            );
            std::thread::sleep(Duration::from_millis(50));
        }
    }
}

/// A start that ended while it planned received nothing, so the next start
/// is the first.
#[test]
fn a_start_after_one_that_ended_while_planning_is_the_first() {
    let dir = tempfile::tempdir().unwrap();
    let workload = workload_file(dir.path());
    let args = ["--workload", arg(&workload)];
    let mut killed = Server::start_with_env(dir.path(), &args, &SLOW_PLANNING);
    killed.wait_for_log("planning the workload");
    drop(killed);
    assert!(dir.path().join("data").exists());
    let (status, body) = first_answer(dir.path(), &args, recent_s());
    assert_eq!(status, 200, "{body}");
}

/// A server killed after it wrote a new plan and before it wrote what the
/// plan was made from leaves another workload's plan beside the earlier
/// inputs: the next start with those inputs does not take that plan.
#[test]
fn a_plan_saved_halfway_is_not_reused() {
    let dir = tempfile::tempdir().unwrap();
    let workload = workload_file(dir.path());
    let args = ["--workload", arg(&workload)];
    let mut server = Server::start(dir.path(), &args);
    server.wait_ready();
    let plan = running_plan(&server.url());
    server.terminate();
    let saved = dir.path().join("data/plan.json");
    let before = std::fs::read(&saved).unwrap();

    let text = std::fs::read_to_string(&workload).unwrap();
    let other = dir.path().join("other.json");
    std::fs::write(&other, text.replace("sum_over_time", "max_over_time")).unwrap();
    let slow = [("ASAP_TEST_PLAN_SAVE_DELAY_MS", "60000")];
    let killed = Server::start_with_env(dir.path(), &["--workload", arg(&other)], &slow);
    let started = Instant::now();
    while std::fs::read(&saved).unwrap() == before {
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "{}",
            killed.log()
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    drop(killed);

    let mut server = Server::start(dir.path(), &args);
    server.wait_ready();
    assert_eq!(running_plan(&server.url()), plan);
    let (_, log) = server.terminate();
    assert!(log.contains("planning the workload"), "{log}");
    // The reason is the plan, not the build.
    assert!(!log.contains("not reusing the saved plan"), "{log}");
}

/// A data directory that exists and cannot be written stops the start
/// before planning, which can take minutes.
#[test]
fn a_data_directory_that_cannot_be_written_is_refused_before_planning() {
    let dir = tempfile::tempdir().unwrap();
    let workload = workload_file(dir.path());
    // No user can create a file in /proc.
    std::os::unix::fs::symlink("/proc", dir.path().join("data")).unwrap();
    let (code, log) = Server::start(dir.path(), &["--workload", arg(&workload)]).wait_exit();
    assert_eq!(code, Some(1), "{log}");
    assert!(log.contains("data directory"), "{log}");
    assert!(!log.contains("planning the workload"), "{log}");
}

/// So does a `views` in it that takes no files, here because it is a file.
#[test]
fn views_that_cannot_be_written_are_refused_before_planning() {
    let dir = tempfile::tempdir().unwrap();
    let workload = workload_file(dir.path());
    std::fs::create_dir(dir.path().join("data")).unwrap();
    std::fs::write(dir.path().join("data/views"), "").unwrap();
    let (code, log) = Server::start(dir.path(), &["--workload", arg(&workload)]).wait_exit();
    assert_eq!(code, Some(1), "{log}");
    assert!(log.contains("data/views cannot be written"), "{log}");
    assert!(!log.contains("planning the workload"), "{log}");
}

/// Collector views of another plan than the one the server makes are
/// refused as `--plan` refuses them.
#[test]
fn collector_views_of_another_plan_than_the_workloads_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let workload = repo(COLLECTED_WORKLOAD);
    let views = collector_views(&plan_file(dir.path(), &workload));
    edit_json(&views, |file| file["plan_id"] = "an earlier plan".into());
    let args = ["--workload", arg(&workload), "--collector-views"];
    let otlp = [arg(&views), "--set", "data_sources=[{type: otlp}]"];
    let (code, log) = Server::start(dir.path(), &[&args[..], &otlp].concat()).wait_exit();
    assert_eq!(code, Some(1), "{log}");
    assert!(
        log.contains("views.json is of another plan: it names plan an earlier plan"),
        "{log}"
    );
}

/// The plan file is read once, so it may be a pipe (`--plan <(...)`).
#[test]
fn a_plan_can_come_from_a_pipe() {
    let dir = tempfile::tempdir().unwrap();
    let plan = plan_file(dir.path(), &workload_file(dir.path()));
    let pipe = dir.path().join("pipe");
    let made = std::process::Command::new("mkfifo").arg(&pipe).status();
    assert!(made.unwrap().success());
    let (text, to) = (std::fs::read(plan).unwrap(), pipe.clone());
    // Once: a second read would wait for ever.
    std::thread::spawn(move || std::fs::write(&to, text).unwrap());
    Server::start(dir.path(), &["--plan", arg(&pipe)]).wait_ready();
}

/// A `RUST_LOG` that cannot be read is named in the log, and `log.level` is
/// used instead.
#[test]
fn an_invalid_rust_log_is_reported() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let plan = plan_file(dir, &workload_file(dir));
    let environment = [("RUST_LOG", "asap=notalevel")];
    let mut server = Server::start_with_env(dir, &["--plan", arg(&plan)], &environment);
    // Logged at `info`, the default `log.level`.
    server.wait_for_log("listening address=");
    let (_, log) = server.terminate();
    assert!(log.contains("RUST_LOG is not valid"), "{log}");
}

/// A file whose every row breaks the metric's declared sign is reported a
/// few times, not once per batch; and an empty `RUST_LOG` is no filter.
#[test]
fn repeated_warnings_are_limited() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let plan = plan_file(dir, &workload_file(dir));
    let start_ms = recent_s() * 1000;
    // Twenty batches of the default 1000 rows.
    let rows: String = (0..20_000)
        .map(|row| format!("{},-1\n", start_ms + row))
        .collect();
    std::fs::write(dir.join("rows.csv"), format!("ts,v\n{rows}")).unwrap();
    let source = format!(
        "data_sources=[{{type: file, path: '{}', metric: data, value_column: v, \
         timestamp_column: ts}}]",
        arg(&dir.join("rows.csv"))
    );
    let args = ["--plan", arg(&plan), "--set", &source];
    let mut server = Server::start_with_env(dir, &args, &[("RUST_LOG", "")]);
    server.wait_for_log("file ingested");
    let (_, log) = server.terminate();
    let warnings = log.lines().filter(|line| line.contains(" WARN ")).count();
    assert!((1..5).contains(&warnings), "{log}");
}
