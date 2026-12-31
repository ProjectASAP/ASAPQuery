//! What the tests of the `asapdb` executable share: running it, and running
//! a server of it.

// Each test file uses some of these.
#![allow(dead_code)]

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output};
use std::time::{Duration, Instant};

use asap_ingest_prometheus_remote_write::{encode, Label, Sample, TimeSeries, WriteRequest};

/// The query of [`workload_file`].
pub const QUERY: &str = "sum by (job) (sum_over_time(data[10s]))";

/// A workload of one quantile, whose DDSketch view the collector can build.
pub const COLLECTED_WORKLOAD: &str =
    "asap-integration-tests/tests/workloads/sketch-plan-quantile-single.json";
const COLLECTOR_CAPABILITIES: &str =
    "asap-integration-tests/tests/data/collector-capabilities.json";

/// `relative`, a path in the repository.
pub fn repo(relative: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(relative)
}

pub fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

/// `path` as a command-line argument.
pub fn arg(path: &Path) -> &str {
    path.to_str().unwrap()
}

/// `asapdb` with `args`, run to its end.
pub fn asapdb(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_asapdb"))
        .args(args)
        .output()
        .expect("asapdb runs")
}

/// [`asapdb`], which must exit with `code`; its standard output and error.
pub fn exits_with(code: i32, args: &[&str]) -> (String, String) {
    let output = asapdb(args);
    let (stdout, stderr) = (text(&output.stdout), text(&output.stderr));
    assert_eq!(
        output.status.code(),
        Some(code),
        "{args:?}\n{stdout}{stderr}"
    );
    (stdout, stderr)
}

/// `dir/plan.json`, planned by `asapdb plan` from the workload file at
/// `workload`.
pub fn plan_file(dir: &Path, workload: &Path) -> PathBuf {
    let plan = dir.join("plan.json");
    exits_with(0, &["plan", "--workload", arg(workload), "-o", arg(&plan)]);
    plan
}

/// `views.json` beside `plan`, its collector views.
pub fn collector_views(plan: &Path) -> PathBuf {
    let views = plan.with_file_name("views.json");
    let args = [
        "plan",
        "--from-plan",
        arg(plan),
        "--collector-capabilities",
        arg(&repo(COLLECTOR_CAPABILITIES)),
        "--collector-views",
        arg(&views),
    ]
    .map(str::to_owned);
    exits_with(0, &args.iter().map(String::as_str).collect::<Vec<_>>());
    views
}

/// The JSON file at `path`, changed by `edit` and written back.
pub fn edit_json(path: &Path, edit: impl FnOnce(&mut serde_json::Value)) {
    let mut value: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    edit(&mut value);
    std::fs::write(path, serde_json::to_string_pretty(&value).unwrap()).unwrap();
}

/// A workload file of [`QUERY`] every 10 s over the gauge `data`, declared
/// never negative.
pub fn workload_file(dir: &Path) -> PathBuf {
    let path = dir.join("workload.json");
    let workload = serde_json::json!({
        "query_workload": {"language": "promql", "repeating_queries": [{
            "query": QUERY,
            "demand": {"fixed_interval_at": {"interval": 10000, "evaluation_phase": 0}},
            "requirements": {},
            "predictability": {"predictable": {"known_at": null}},
        }]},
        "data_workload": {"arrival": {"ingesting": {"rows_per_second": 2.0}},
          "sources": {"data": {"series_count": 2, "sample_interval": 1000,
            "metric_type": "gauge", "column_signs": {"value": "non_negative"}}}},
    });
    std::fs::write(&path, workload.to_string()).unwrap();
    path
}

/// A time a query reads windows at: two minutes ago, on a 10 s boundary.
pub fn recent_s() -> i64 {
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
    now.unwrap().as_secs() as i64 / 10 * 10 - 120
}

/// Remote Writes `value` for `data{job="a"}` at each second in
/// `(from_s, to_s]`; the HTTP status.
pub fn write(url: &str, value: f64, from_s: i64, to_s: i64) -> u16 {
    let label = |name: &str, value: &str| Label {
        name: name.into(),
        value: value.into(),
    };
    let body = encode(&WriteRequest {
        timeseries: vec![TimeSeries {
            labels: vec![label("__name__", "data"), label("job", "a")],
            samples: (from_s + 1..=to_s)
                .map(|s| Sample {
                    timestamp: s * 1000,
                    value,
                })
                .collect(),
        }],
    });
    request(reqwest::Method::POST, &format!("{url}/api/v1/write"), body).0
}

/// An `asapdb serve` process on a port of its own, killed when dropped.
pub struct Server {
    child: Child,
    log: PathBuf,
}

impl Server {
    /// Starts `asapdb serve` with `args`, its files and log in `dir`.
    pub fn start(dir: &Path, args: &[&str]) -> Self {
        Self::start_with_env(dir, args, &[])
    }

    /// [`Self::start`] with environment variables.
    pub fn start_with_env(dir: &Path, args: &[&str], env: &[(&str, &str)]) -> Self {
        let log = dir.join("server.log");
        let file = std::fs::File::create(&log).unwrap();
        let child = Command::new(env!("CARGO_BIN_EXE_asapdb"))
            .args(["serve", "--listen", "127.0.0.1:0", "--data-dir"])
            .arg(dir.join("data"))
            .args(args)
            .envs(env.iter().copied())
            .env("NO_COLOR", "1")
            .stdout(file.try_clone().unwrap())
            .stderr(file)
            .spawn()
            .unwrap();
        Self { child, log }
    }

    pub fn log(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap()
    }

    /// Waits until the log has `text`.
    pub fn wait_for_log(&mut self, text: &str) {
        let started = Instant::now();
        while !self.log().contains(text) {
            let exited = self.child.try_wait().unwrap();
            assert!(exited.is_none(), "exited ({exited:?}):\n{}", self.log());
            assert!(
                started.elapsed() < Duration::from_secs(60),
                "{}",
                self.log()
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    /// The server's base URL, once its port is open.
    pub fn url(&mut self) -> String {
        self.wait_for_log("listening address=");
        let log = self.log();
        let address = log.split("listening address=").nth(1).unwrap();
        format!("http://{}", address.split_whitespace().next().unwrap())
    }

    /// The address OTLP over gRPC is accepted on, once its port is open.
    pub fn grpc_url(&mut self) -> String {
        self.wait_for_log("gRPC listening address=");
        let log = self.log();
        let address = log.split("gRPC listening address=").nth(1).unwrap();
        format!("http://{}", address.split_whitespace().next().unwrap())
    }

    /// Waits until the server is ready.
    pub fn wait_ready(&mut self) {
        let url = format!("{}/-/ready", self.url());
        let started = Instant::now();
        while get(&url).0 != 200 {
            let exited = self.child.try_wait().unwrap();
            assert!(exited.is_none(), "exited ({exited:?}):\n{}", self.log());
            assert!(
                started.elapsed() < Duration::from_secs(60),
                "{}",
                self.log()
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    /// The exit code of a server that stops by itself, and its log.
    pub fn wait_exit(mut self) -> (Option<i32>, String) {
        self.wait_exit_within(Duration::from_secs(60))
    }

    /// [`Self::wait_exit`], failing after `timeout`.
    pub fn wait_exit_within(&mut self, timeout: Duration) -> (Option<i32>, String) {
        let started = Instant::now();
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                return (status.code(), self.log());
            }
            assert!(started.elapsed() < timeout, "{}", self.log());
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    /// Sends SIGTERM.
    pub fn sigterm(&self) {
        // SAFETY: the process is this test's child, not yet waited for.
        unsafe { libc::kill(self.child.id() as i32, libc::SIGTERM) };
    }

    /// Stops the server with SIGTERM; its exit code and its log.
    pub fn terminate(self) -> (Option<i32>, String) {
        self.sigterm();
        self.wait_exit()
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// `GET url`: the status (0 without an answer) and the body.
pub fn get(url: &str) -> (u16, String) {
    request(reqwest::Method::GET, url, Vec::new())
}

/// A request with `body`: the status (0 without an answer) and the body.
pub fn request(method: reqwest::Method, url: &str, body: Vec<u8>) -> (u16, String) {
    let request = reqwest::Client::new().request(method, url).body(body);
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            match request.send().await {
                Ok(response) => (
                    response.status().as_u16(),
                    response.text().await.unwrap_or_default(),
                ),
                Err(_) => (0, String::new()),
            }
        })
}
