//! `asapdb serve` in front of an existing database, run as a process: the
//! writes it accepted reach the database before it exits, requests of any
//! size are passed on, no spelling of an ingest path goes around AsapDB, and
//! the log says when the database is down.

use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::body::{Body, Bytes};
use axum::http::{Method, StatusCode, Uri};
use axum::response::IntoResponse;
use futures::{stream, StreamExt};
use tokio::sync::watch;

mod common;
use common::{arg, get, plan_file, recent_s, request, workload_file, write, Server, QUERY};

/// Hangs longer than this fail a test.
const HANG: Duration = Duration::from_secs(30);

/// What the database got and how it answers.
struct Behavior {
    write_status: StatusCode,
    writes: usize,
    /// Every other request: its method, path and body length.
    others: Vec<(String, usize)>,
}

/// The bytes of the database's `/large_response`: more than the sockets on
/// the way hold.
const LARGE_RESPONSE: usize = 30 << 20;

/// An existing database on a port of its own.
struct Database {
    address: String,
    behavior: Arc<Mutex<Behavior>>,
    /// Writes are answered while this is `true`.
    takes_writes: watch::Sender<bool>,
}

impl Database {
    fn start() -> Self {
        let behavior = Arc::new(Mutex::new(Behavior {
            write_status: StatusCode::NO_CONTENT,
            writes: 0,
            others: Vec::new(),
        }));
        let takes_writes = watch::Sender::new(true);
        let shared = behavior.clone();
        let mut may_answer = takes_writes.subscribe();
        let answer = |method: Method, uri: Uri, body: Bytes| async move {
            match uri.path() {
                // One chunk of a response that never ends.
                "/api/v1/export" => {
                    let first = stream::iter([Ok::<_, std::io::Error>("first")]);
                    return Body::from_stream(first.chain(stream::pending())).into_response();
                }
                // Eight chunks, one every 400 ms.
                "/slow_response" => {
                    let chunks = stream::iter(0..8).then(|_| async {
                        tokio::time::sleep(Duration::from_millis(400)).await;
                        Ok::<_, std::io::Error>("chunk")
                    });
                    return Body::from_stream(chunks).into_response();
                }
                "/no_response" => std::future::pending().await,
                "/large_response" => return vec![b'a'; LARGE_RESPONSE].into_response(),
                path => {
                    if let Some(path) = path.strip_prefix("/moved") {
                        let to = [("location", format!("/new{path}"))];
                        return (StatusCode::PERMANENT_REDIRECT, to).into_response();
                    }
                }
            }
            if uri.path() != "/api/v1/write" {
                let request = (format!("{method} {}", uri.path()), body.len());
                shared.lock().unwrap().others.push(request);
                return StatusCode::OK.into_response();
            }
            may_answer.wait_for(|answers| *answers).await.unwrap();
            let mut shared = shared.lock().unwrap();
            shared.writes += usize::from(shared.write_status.is_success());
            shared.write_status.into_response()
        };
        let app = axum::Router::new()
            .fallback(answer)
            .layer(axum::extract::DefaultBodyLimit::disable());
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap().to_string();
        std::thread::spawn(move || {
            tokio::runtime::Runtime::new().unwrap().block_on(async {
                let listener = tokio::net::TcpListener::from_std(listener).unwrap();
                axum::serve(listener, app).await.unwrap();
            });
        });
        Self {
            address,
            behavior,
            takes_writes,
        }
    }

    fn writes(&self) -> usize {
        self.behavior.lock().unwrap().writes
    }

    fn others(&self) -> Vec<(String, usize)> {
        self.behavior.lock().unwrap().others.clone()
    }
}

/// A server that writes the samples it accepts to the database at `address`,
/// one request at a time, with the settings `more`.
fn serve_through_asapdb(dir: &Path, address: &str, more: &[&str]) -> Server {
    let plan = plan_file(dir, &workload_file(dir));
    let database = format!(
        "existing_database={{type: victoriametrics, url: 'http://{address}', \
         ingest_through: asapdb, max_concurrent_writes: 1}}"
    );
    let mut args = vec!["--plan", arg(&plan), "--set", &database];
    args.extend(more.iter().flat_map(|setting| ["--set", setting]));
    let mut server = Server::start(dir, &args);
    server.wait_ready();
    server
}

/// A query over raw samples of which the server may have only a part is
/// forwarded, after a first start as after a restart.
#[test]
fn a_query_over_incomplete_raw_samples_is_forwarded_after_every_start() {
    let dir = tempfile::tempdir().unwrap();
    let database = Database::start();
    let time_s = recent_s();
    let query: String = form_urlencoded::byte_serialize(QUERY.as_bytes()).collect();
    for start in 1..=2 {
        let mut server = serve_through_asapdb(dir.path(), &database.address, &[]);
        let url = server.url();
        assert_eq!(write(&url, 3.0, time_s - 5, time_s), 204);
        let asked = get(&format!("{url}/api/v1/query?query={query}&time={time_s}"));
        assert_eq!(asked.0, 200, "{}", asked.1);
        let forwarded = database.others();
        let queries = forwarded
            .iter()
            .filter(|(request, _)| request == "GET /api/v1/query");
        assert_eq!(queries.count(), start, "{forwarded:?}");
    }
}

/// SIGTERM while accepted writes wait for a database that holds them: every one
/// of them reaches it before the server exits 0.
#[test]
fn a_shutdown_delivers_the_accepted_writes() {
    let dir = tempfile::tempdir().unwrap();
    let database = Database::start();
    database.takes_writes.send_replace(false);
    let mut server = serve_through_asapdb(dir.path(), &database.address, &[]);
    let (url, start_s) = (server.url(), recent_s());
    for second in 0..30 {
        assert_eq!(
            write(&url, 1.0, start_s + second, start_s + second + 1),
            204
        );
    }
    server.sigterm();
    let started = Instant::now();
    while write(&url, 1.0, start_s + 30, start_s + 31) == 204 {
        assert!(started.elapsed() < HANG, "writes taken");
    }
    assert_eq!(database.writes(), 0);
    database.takes_writes.send_replace(true);
    let (code, log) = server.wait_exit_within(HANG);
    assert_eq!(code, Some(0), "{log}");
    assert!(
        database.writes() >= 30,
        "{} of 30\n{log}",
        database.writes()
    );
}

/// Writes the database does not take before the shutdown's deadline are
/// lost: the server ends at the deadline, says how many there are, and exits
/// 1. So it does whether the database is down or holds a write.
#[test]
fn writes_left_at_the_shutdown_deadline_are_reported() {
    let holding = Database::start();
    holding.takes_writes.send_replace(false);
    for address in ["127.0.0.1:1", holding.address.as_str()] {
        let dir = tempfile::tempdir().unwrap();
        let settings = ["shutdown_timeout_seconds=2"];
        let mut server = serve_through_asapdb(dir.path(), address, &settings);
        let (url, start_s) = (server.url(), recent_s());
        for second in 0..3 {
            assert_eq!(
                write(&url, 1.0, start_s + second, start_s + second + 1),
                204
            );
        }
        let started = Instant::now();
        server.sigterm();
        let (code, log) = server.wait_exit_within(HANG);
        let took = started.elapsed();
        assert_eq!(code, Some(1), "{log}");
        assert!(log.contains("lost_requests=3"), "{log}");
        assert!(log.contains("lost_bytes="), "{log}");
        assert!(took >= Duration::from_millis(1_900), "{took:?}\n{log}");
    }
}

/// A request AsapDB does not read is passed on whatever its size, and a
/// query of more than axum's default 2 MiB too, up to the limit documented.
#[test]
fn large_requests_are_passed_on() {
    let dir = tempfile::tempdir().unwrap();
    let database = Database::start();
    let mut server = serve_through_asapdb(dir.path(), &database.address, &[]);
    let url = server.url();
    let post = |path: &str, bytes: usize| {
        let mut body = b"query=up&match[]=".to_vec();
        body.resize(bytes, b'a');
        request(Method::POST, &format!("{url}{path}"), body).0
    };
    let (large, larger) = (3 << 20, 40 << 20);
    for (path, bytes) in [
        ("/api/v1/series", larger),
        ("/api/v1/query", large),
        ("/api/v1/query_range", large),
    ] {
        assert_eq!(post(path, bytes), 200, "{path}");
        let expected = (format!("POST {path}"), bytes);
        assert_eq!(database.others().last(), Some(&expected));
    }
    assert_eq!(post("/api/v1/query", 11 << 20), 413);
    assert_eq!(get(&format!("{url}/api/v1/labels")).0, 200);
    let expected = ("GET /api/v1/labels".to_owned(), 0);
    assert_eq!(database.others().last(), Some(&expected));
}

/// A response reaches the client as the database sends it, so a large one
/// (`/api/v1/export`) is not held in memory.
#[test]
fn a_response_is_passed_on_as_it_arrives() {
    use std::io::{Read, Write};
    let dir = tempfile::tempdir().unwrap();
    let database = Database::start();
    let mut server = serve_through_asapdb(dir.path(), &database.address, &[]);
    let address = server.url().replace("http://", "");
    let mut stream = std::net::TcpStream::connect(&address).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let request = format!("GET /api/v1/export HTTP/1.1\r\nHost: {address}\r\n\r\n");
    stream.write_all(request.as_bytes()).unwrap();
    let mut received = Vec::new();
    while !String::from_utf8_lossy(&received).contains("first") {
        let mut chunk = [0; 1024];
        let bytes = stream.read(&mut chunk).expect("the first chunk arrives");
        assert_ne!(bytes, 0);
        received.extend(&chunk[..bytes]);
    }
}

/// No path on which a database takes samples is passed on, however it is
/// spelled: the samples would go around AsapDB.
#[test]
fn no_spelling_of_an_ingest_path_is_passed_on() {
    let dir = tempfile::tempdir().unwrap();
    let database = Database::start();
    let mut server = serve_through_asapdb(dir.path(), &database.address, &[]);
    let address = server.url().replace("http://", "");
    for path in [
        "/api/v1/import",
        "/api/v1/import/",
        "//api/v1/import",
        "/api/v1/%69mport",
        "/api//v1/x/%2e%2e/import",
        "/api/v1/write/",
        "//api/v1/write",
        "/api/v1/%77rite",
        "/v1/metrics/",
        // A URL parser reads `\` as `/`.
        r"/api/v1\import",
        r"/api\v1/import",
        r"/api/v1/x\..\import",
        r"/v1\metrics",
        // Other names of the same routes in VictoriaMetrics and Prometheus.
        "/prometheus/api/v1/write",
        "/prometheus/api/v1/write/",
        "/api/v1/push",
        "/prometheus/api/v1/push",
        "/prometheus/api/v1/import",
        "/opentelemetry/v1/metrics",
        "/opentelemetry/api/v1/push",
        "/api/v1/otlp/v1/metrics",
        // Formats that AsapDB does not read.
        "/api/v1/import/prometheus",
        "/api/v1/import/prometheus/metrics/job/a",
        "/prometheus/api/v1/import/csv",
        "/api/v1/import/native",
        "/write",
        "/api/v2/write",
        "/influx/write",
        "/influx/api/v2/write",
        "/datadog/api/v1/series",
        "/datadog/api/v2/series/",
        "/datadog/api/beta/sketches",
        "/newrelic/infra/v2/metrics/events/bulk",
        "/zabbixconnector/api/v1/history",
    ] {
        assert_eq!(post_raw(&address, path), 404, "{path}");
    }
    assert_eq!(post_raw(&address, "/api/v1/series"), 200);
    let mut others = database.others();
    // The server's own test at startup that the database answers.
    others.retain(|(request, _)| request != "GET /");
    assert_eq!(others.len(), 1, "{others:?}");
    assert_eq!(database.writes(), 0);
}

/// A database that gets the samples itself may take formats that AsapDB does
/// not read: it sends AsapDB a copy.
#[test]
fn other_formats_are_passed_on_to_a_database_that_gets_the_samples_itself() {
    let dir = tempfile::tempdir().unwrap();
    let database = Database::start();
    let settings = [
        "existing_database.ingest_through=existing_database",
        // Only for writes that go through AsapDB.
        "existing_database.max_concurrent_writes=",
    ];
    let mut server = serve_through_asapdb(dir.path(), &database.address, &settings);
    let address = server.url().replace("http://", "");
    assert_eq!(post_raw(&address, "/api/v1/import/csv"), 200);
    assert_eq!(post_raw(&address, "/api/v1/push"), 404);
}

/// `POST path` with the path as written, which an HTTP client library would
/// normalize; the status.
fn post_raw(address: &str, path: &str) -> u16 {
    let mut request = RawRequest::post(address, path, "Content-Length: 0");
    request.status_and_body().0
}

/// A request sent byte by byte.
struct RawRequest(std::net::TcpStream);

impl RawRequest {
    /// Sends the head of `POST path` with the header line `header`.
    fn post(address: &str, path: &str, header: &str) -> Self {
        let stream = std::net::TcpStream::connect(address).unwrap();
        stream.set_read_timeout(Some(HANG)).unwrap();
        let mut request = Self(stream);
        request.send(&format!(
            "POST {path} HTTP/1.1\r\nHost: {address}\r\n{header}\r\nConnection: close\r\n\r\n"
        ));
        request
    }

    fn send(&mut self, text: &str) {
        std::io::Write::write_all(&mut self.0, text.as_bytes()).unwrap();
    }

    /// The response's head and what follows it, up to the end of the
    /// connection.
    fn response(&mut self) -> (String, String) {
        let mut response = String::new();
        std::io::Read::read_to_string(&mut self.0, &mut response).unwrap();
        let (head, body) = response.split_once("\r\n\r\n").unwrap();
        (head.to_owned(), body.to_owned())
    }

    /// The response's status and what follows its head.
    fn status_and_body(&mut self) -> (u16, String) {
        let (head, body) = self.response();
        (head.split(' ').nth(1).unwrap().parse().unwrap(), body)
    }
}

/// A database that moved an endpoint (307 or 308): a query follows, by `GET`
/// and by `POST`. The body of another request is not kept to be sent again,
/// so its client gets the redirect and where it leads.
#[test]
fn a_redirect_is_followed_or_passed_on() {
    let dir = tempfile::tempdir().unwrap();
    let database = Database::start();
    let base = format!("{}/moved", database.address);
    let mut server = serve_through_asapdb(dir.path(), &base, &[]);
    let url = server.url();
    let query = b"query=up".to_vec();
    for path in ["/api/v1/query", "/api/v1/query_range"] {
        let status = request(Method::POST, &format!("{url}{path}"), query.clone()).0;
        assert_eq!(status, 200, "{path}");
        let expected = (format!("POST /new{path}"), query.len());
        assert_eq!(database.others().last(), Some(&expected));
    }
    assert_eq!(get(&format!("{url}/api/v1/labels")).0, 200);

    let address = url.replace("http://", "");
    let mut series = RawRequest::post(&address, "/api/v1/series", "Content-Length: 1");
    series.send("a");
    let (head, _) = series.response();
    assert!(head.starts_with("HTTP/1.1 308 "), "{head}");
    assert!(head.contains("location: /new/api/v1/series"), "{head}");
}

/// The body a client did not send correctly is its own error, not an outage
/// of the database.
#[test]
fn a_broken_upload_is_the_clients_error() {
    let dir = tempfile::tempdir().unwrap();
    let database = Database::start();
    let mut server = serve_through_asapdb(dir.path(), &database.address, &[]);
    let address = server.url().replace("http://", "");
    let chunked = "Transfer-Encoding: chunked";
    let mut request = RawRequest::post(&address, "/api/v1/series", chunked);
    request.send("5\r\nmatch\r\nnot a length\r\n");
    let (status, body) = request.status_and_body();
    assert_eq!(status, 400, "{body}");
    let log = server.log();
    assert!(!log.contains("requests passed on"), "{log}");
}

/// `timeout_seconds` limits the time that the database takes, not the time
/// that a client takes to send its request or to read the response.
#[test]
fn the_timeout_is_for_the_database_alone() {
    let dir = tempfile::tempdir().unwrap();
    let database = Database::start();
    let settings = ["existing_database.timeout_seconds=2"];
    let mut server = serve_through_asapdb(dir.path(), &database.address, &settings);
    let url = server.url();
    let address = url.replace("http://", "");

    let mut upload = RawRequest::post(&address, "/api/v1/series", "Content-Length: 8");
    for byte in ["m", "a", "t", "c", "h", "=", "u", "p"] {
        std::thread::sleep(Duration::from_millis(400));
        upload.send(byte);
    }
    assert_eq!(upload.status_and_body().0, 200);

    // The database sends it slowly.
    let (status, body) = get(&format!("{url}/slow_response"));
    assert_eq!((status, body), (200, "chunk".repeat(8)));

    // The client reads it slowly.
    let mut download = RawRequest::post(&address, "/large_response", "Content-Length: 0");
    std::thread::sleep(Duration::from_secs(3));
    let (status, body) = download.status_and_body();
    assert_eq!((status, body.len()), (200, LARGE_RESPONSE));

    assert_eq!(get(&format!("{url}/no_response")).0, 502);
    // A response that stops is cut off, so that its client does not wait.
    let mut stopped = RawRequest::post(&address, "/api/v1/export", "Content-Length: 0");
    assert!(stopped.status_and_body().1.contains("first"));
}

/// A database that stops taking writes, or stops answering, while the
/// server runs is one warning, not one per request, and one line once it is
/// back. The password in its URL shows neither in the log nor in the status.
#[test]
fn a_database_that_goes_down_is_logged_once_and_when_it_is_back() {
    let dir = tempfile::tempdir().unwrap();
    let database = Database::start();
    let mut server = serve_through_asapdb(dir.path(), &database.address, &[]);
    let (url, start_s) = (server.url(), recent_s());
    let fails = StatusCode::SERVICE_UNAVAILABLE;
    database.behavior.lock().unwrap().write_status = fails;
    for second in 0..5 {
        assert_eq!(
            write(&url, 1.0, start_s + second, start_s + second + 1),
            204
        );
    }
    let down = "the existing database does not take writes";
    server.wait_for_log(down);
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(server.log().matches(down).count(), 1, "{}", server.log());
    database.behavior.lock().unwrap().write_status = StatusCode::NO_CONTENT;
    server.wait_for_log("the existing database takes writes again");
    let (code, log) = server.terminate();
    assert_eq!(code, Some(0), "{log}");
    assert_eq!(database.writes(), 5);

    let dir = tempfile::tempdir().unwrap();
    let mut server = serve_through_asapdb(dir.path(), "user:secret@127.0.0.1:1", &[]);
    server.wait_for_log("the existing database does not answer");
    for _ in 0..3 {
        assert_eq!(get(&format!("{}/api/v1/labels", server.url())).0, 502);
    }
    let down = "requests passed on to the existing database fail";
    assert_eq!(server.log().matches(down).count(), 1, "{}", server.log());
    let (_, status) = get(&format!("{}/api/v1/status/asap", server.url()));
    assert!(status.contains("http://127.0.0.1:1"), "{status}");
    for shown in [server.log(), status] {
        assert!(!shown.contains("secret"), "{shown}");
    }
}
