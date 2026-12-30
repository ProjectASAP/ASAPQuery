//! The network evaluation's packet table, in process: the synthetic x1
//! stream (`synthetic.rs`, 20,000 packets per second) fed as Remote Write
//! rows, one sample per packet (labels `dst_ip, dst_port, proto, src_ip,
//! src_p16, src_p24`, value = bytes), then rounds of the N1 subnet
//! drill-down over the last 5 minutes:
//!
//! - q1: the top 5 `src_p16` by bytes;
//! - q2: the top 10 `src_p24` by bytes among q1's `src_p16`s;
//! - q3: the top 10 `src_ip` by bytes among q2's `src_p24`s (exact).
//!
//! Every column is a label by default, so almost every packet is its own
//! series; `SERIES_KEY=src_p16` stores the table by that key instead
//! (`--table-layouts`), its other columns as fields of each row. Prints what that costs: series interned, the time until every
//! Remote Write request of the unpaced feed is acknowledged, each round's
//! time (q1 + q2 + q3) and each query's, engine CPU per row, raw bytes and
//! peak RSS.
//!
//! The data plane has no intent loop and answers planned query texts only,
//! so the bench computes each round's bindings and every query's exact
//! answer from the rows, and plans q2 and q3 with the bound values written
//! in. q2 and q3 are planned as ad-hoc queries, so they read raw rows at
//! query time, as the evaluation's query-at-a-time plan of the intent does
//! (see [`plan`]). After the rounds it asserts that every answer meets its
//! accuracy target against the exact answer (see [`check`]): q3 exactly,
//! q1 and q2 within 5% per answered group.
//!
//! Rows of `[0, FEED_S)` (default 330 s, 6.6 M rows) are generated up
//! front; the few that repeat an earlier row's series and millisecond are
//! dropped (see [`drop_repeated_samples`]). The rest are sent unpaced in 250 ms requests, encoded ahead on their own
//! thread (`encoder`, not counted as engine CPU). An event-time barrier at
//! `FEED_S` closes the windows, then `ROUNDS` rounds (default 3) run 10 s
//! apart, the last at `FEED_S`.
//!
//! Environment: `THREADS` sets the ingest shards and query workers
//! (default 16). The rounds run one query at a time, and each query runs
//! on one worker, so `THREADS` speeds up ingestion, not the rounds.
//! `SERIES_KEY` lists the table's series key columns, comma-separated.
//! `ANSWERS_OUT=path` writes every round's answers as JSON lines, to
//! compare runs.
//!
//! `cargo run --release -p asap-data-plane-server --example packets_bench -- [FEED_S] [ROUNDS]`

/// The data plane's allocator, as `main.rs` sets it.
#[global_allocator]
static ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

mod synthetic;

use std::collections::{HashMap, HashSet};
use std::hash::Hash;
use std::io::Write as _;
use std::sync::Arc;
use std::time::{Duration, Instant};

use asap_data_plane_server::engine::EngineOptions;
use asap_data_plane_server::planning::{plan_workload, DeploymentInputs, SqlTable};
use asap_data_plane_server::{router, DataPlane};
use asap_ingest_engine::{IngestionOptions, TableLayouts};
use asap_ingest_prometheus_remote_write::{encode, Label, Sample, TimeSeries, WriteRequest};
use asap_query_engine::EXECUTION_HEADER;
use asap_self_instrumentation::thread_cpu_seconds;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::Router;
use http_body_util::BodyExt;
use synthetic::Packet;
use tower::ServiceExt;

/// Event time of the stream's epoch: 2023-11-14T22:13:20Z, a multiple of
/// 10 s, in the past (the data plane drops samples from the future).
const EPOCH_MS: i64 = 1_700_000_000_000;
const REQUEST_MS: i64 = 250;
const ROUND_MS: i64 = 10_000;
const WINDOW_MS: i64 = 300_000;
const P16_BOUND: usize = 5;
const P24_BOUND: usize = 10;
const IP_BOUND: usize = 10;
/// q1's and q2's accuracy target: at most this relative error.
const MAX_ERROR: f64 = 0.05;
/// The table's text columns, each a label of a packet's series but in a run
/// with `SERIES_KEY`.
const LABELS: [&str; 6] = [
    "dst_ip", "dst_port", "proto", "src_ip", "src_p16", "src_p24",
];

/// Drops every row whose label set and millisecond repeat an earlier
/// row's, and returns how many it dropped. The generator emits 20 rows per
/// millisecond, so a few rows (286 of `[0, 330 s)`) land on a series and
/// timestamp already taken. The store keeps one sample per series and
/// timestamp, so feeding them would leave the bytes a query should sum
/// ambiguous; without them, every fed row is one sample, and the exact
/// answers sum exactly the rows fed. `rows` must be in time order.
fn drop_repeated_samples(rows: &mut Vec<Packet>) -> usize {
    let before = rows.len();
    let mut millisecond = i64::MIN;
    // The label sets of `millisecond`'s rows so far: every label is a
    // function of these fields.
    let mut series: Vec<(u32, u32, u16, u8)> = Vec::new();
    rows.retain(|p| {
        if p.ts_ms != millisecond {
            millisecond = p.ts_ms;
            series.clear();
        }
        let labels = (p.src, p.dst, p.dport, p.proto);
        let repeated = series.contains(&labels);
        if !repeated {
            series.push(labels);
        }
        !repeated
    });
    before - rows.len()
}

/// The trailing 5-minute window of every query. The SQL frontend reads it
/// as `(T - 5 min, T]` whatever its bounds' openness, as `Round::at` does.
const WINDOW: &str = "ts BETWEEN DATEADD(s, -300, NOW()) AND NOW()";

fn q1() -> String {
    format!(
        "SELECT src_p16, sum(value) AS b FROM packets WHERE {WINDOW} \
         GROUP BY src_p16 ORDER BY b DESC LIMIT {P16_BOUND}"
    )
}

fn q2(p16: &[u32]) -> String {
    format!(
        "SELECT src_p24, sum(value) AS b FROM packets WHERE src_p16 IN ({}) AND {WINDOW} \
         GROUP BY src_p24 ORDER BY b DESC LIMIT {P24_BOUND}",
        in_list(p16)
    )
}

fn q3(p24: &[u32]) -> String {
    format!(
        "SELECT src_ip, sum(value) AS b FROM packets WHERE src_p24 IN ({}) AND {WINDOW} \
         GROUP BY src_ip ORDER BY b DESC LIMIT {IP_BOUND}",
        in_list(p24)
    )
}

fn in_list(values: &[u32]) -> String {
    values
        .iter()
        .map(|v| format!("'{v}'"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// One round: its evaluation time (ms since the stream's epoch), the
/// values q1 and q2 bind there, and each query's exact bytes per group,
/// all computed from the rows.
struct Round {
    time_ms: i64,
    p16: Vec<u32>,
    p24: Vec<u32>,
    /// Bytes per `src_p16`, q1's groups.
    q1_bytes: HashMap<u32, u64>,
    /// Bytes per `src_p24` of the bound `p16`, q2's groups.
    q2_bytes: HashMap<u32, u64>,
    /// Bytes per `src_ip` of the bound `p24`, q3's groups.
    q3_bytes: HashMap<u32, u64>,
}

impl Round {
    fn at(rows: &[Packet], time_ms: i64) -> Self {
        let window = window(rows, time_ms);
        let q1_bytes = bytes_by(window, |p| Some(p.src_p16()));
        let p16 = top(&q1_bytes, P16_BOUND);
        let q2_bytes = bytes_by(window, |p| p16.contains(&p.src_p16()).then(|| p.src_p24()));
        let p24 = top(&q2_bytes, P24_BOUND);
        let q3_bytes = bytes_by(window, |p| p24.contains(&p.src_p24()).then_some(p.src));
        Self {
            time_ms,
            p16,
            p24,
            q1_bytes,
            q2_bytes,
            q3_bytes,
        }
    }
}

/// The rows of `(T - 5 min, T]`, as the queries read it (`WINDOW`).
fn window(rows: &[Packet], time_ms: i64) -> &[Packet] {
    let start = rows.partition_point(|p| p.ts_ms <= time_ms - WINDOW_MS);
    let end = rows.partition_point(|p| p.ts_ms <= time_ms);
    &rows[start..end]
}

/// Bytes per key, over the rows `key` keeps.
fn bytes_by(rows: &[Packet], key: impl Fn(&Packet) -> Option<u32>) -> HashMap<u32, u64> {
    let mut bytes: HashMap<u32, u64> = HashMap::new();
    for p in rows {
        if let Some(key) = key(p) {
            *bytes.entry(key).or_default() += u64::from(p.bytes);
        }
    }
    bytes
}

/// The `k` keys with the most bytes (ties by key).
fn top(bytes: &HashMap<u32, u64>, k: usize) -> Vec<u32> {
    let mut ranked: Vec<(u32, u64)> = bytes.iter().map(|(&key, &b)| (key, b)).collect();
    ranked.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
    ranked.into_iter().take(k).map(|(key, _)| key).collect()
}

/// Checks a top-`k` answer (TSV rows `key, bytes`) against the exact
/// bytes of every group. It must have `k` rows (or one per group, if
/// fewer), and each row's bytes must be within `MAX_ERROR` of its group's
/// exact bytes, or equal to them if `exact`. An exact answer must also be
/// the exact top `k`: its bytes the `k` largest, so a tie at the `k`-th
/// place may name either group.
fn check(
    answer: &[String],
    exact_bytes: &HashMap<u32, u64>,
    k: usize,
    exact: bool,
) -> Result<(), String> {
    let max_error = if exact { 0.0 } else { MAX_ERROR };
    let mut answered = Vec::new();
    for row in answer {
        let parsed = row
            .split_once('\t')
            .and_then(|(key, bytes)| Some((key.parse::<u32>().ok()?, bytes.parse::<f64>().ok()?)));
        let Some((key, bytes)) = parsed else {
            return Err(format!("row {row:?} is not `key, bytes`"));
        };
        let Some(&expected) = exact_bytes.get(&key) else {
            return Err(format!("{key} is not a group of the window"));
        };
        if (bytes - expected as f64).abs() > max_error * expected as f64 {
            return Err(format!("{key}: {bytes} bytes, exact {expected}"));
        }
        answered.push(bytes);
    }
    let rows = k.min(exact_bytes.len());
    if answered.len() != rows {
        return Err(format!("{} rows, expected {rows}", answered.len()));
    }
    if exact {
        let mut largest: Vec<u64> = exact_bytes.values().copied().collect();
        largest.sort_unstable_by(|a, b| b.cmp(a));
        answered.sort_by(|a, b| b.total_cmp(a));
        if answered.iter().zip(&largest).any(|(a, e)| *a != *e as f64) {
            return Err(format!(
                "bytes {answered:?}, the exact top {k} {:?}",
                &largest[..rows]
            ));
        }
    }
    Ok(())
}

/// The planner's facts about the stream, measured from `rows` over the
/// 5-minute window `(T - 5 min, T]` of the last round (`T = time_ms`).
/// Every fed row is kept, so the source holds them all.
fn data_workload(rows: &[Packet], time_ms: i64) -> serde_json::Value {
    let window = window(rows, time_ms);
    let series_count = distinct(window, |p| (p.src, p.dst, p.dport, p.proto));
    let rows_per_second = window.len() as i64 * 1000 / WINDOW_MS;
    let (min_bytes, max_bytes) = window.iter().fold((u16::MAX, 0), |(min, max), p| {
        (min.min(p.bytes), max.max(p.bytes))
    });
    let label_set = |labels: &[&str], distinct_values: usize| serde_json::json!({"labels": labels, "distinct_values": distinct_values});
    serde_json::json!({
        "arrival": {"ingesting": {"rows_per_second": rows_per_second, "max_out_of_order_ms": 2000}},
        "sources": {"packets": {
            "series_count": series_count,
            // `series_count` samples per `sample_interval` is the row rate.
            "sample_interval": series_count as i64 * WINDOW_MS / window.len().max(1) as i64,
            "distinct_values_per_label": {
                "src_p16": distinct(window, Packet::src_p16),
                "src_p24": distinct(window, Packet::src_p24),
                "src_ip": distinct(window, |p| p.src),
                "dst_ip": distinct(window, |p| p.dst),
                "dst_port": distinct(window, |p| p.dport),
                "proto": distinct(window, |p| p.proto),
            },
            "rows_held": rows.len(),
            "distinct_values_per_label_set": [
                label_set(&["src_p16", "src_p24"], distinct(window, |p| (p.src_p16(), p.src_p24()))),
                label_set(&["src_p24", "src_ip"], distinct(window, |p| (p.src_p24(), p.src))),
                label_set(&["src_p16", "src_ip"], distinct(window, |p| (p.src_p16(), p.src))),
                label_set(
                    &["src_p16", "src_p24", "src_ip"],
                    distinct(window, |p| (p.src_p16(), p.src_p24(), p.src)),
                ),
            ],
            "column_signs": {"value": "non_negative"},
            "column_magnitudes": {"value": {"min_abs": min_bytes, "max_abs": max_bytes}}
        }}
    })
}

/// The number of distinct `key`s of `rows`.
fn distinct<K: Hash + Eq>(rows: &[Packet], key: impl Fn(&Packet) -> K) -> usize {
    rows.iter().map(key).collect::<HashSet<K>>().len()
}

/// The plan of the rounds' queries, raw data kept. q1 repeats every 10 s,
/// as in the intent. q2 and q3 are planned as ad-hoc queries, run once per
/// round: in the intent their values are bound only when the round runs,
/// so the planner cannot build views for them, and they read the 5 minutes
/// of raw rows at query time. Planned as repeating queries with the values
/// written in, they would be answered from views built at ingestion.
/// `q2_q3` holds each distinct text, whether it is exact, and how many
/// rounds run it.
fn plan(q2_q3: &[(String, bool, usize)], data_workload: serde_json::Value) -> String {
    let accuracy = |exact: bool| {
        let max_error = if exact { 0.0 } else { MAX_ERROR };
        serde_json::json!({"accuracy": {"max_error": max_error, "failure_probability": max_error}})
    };
    let batch: Vec<_> = q2_q3
        .iter()
        .map(|(query, exact, invocations)| {
            serde_json::json!({
                "query": query, "requirements": accuracy(*exact), "predictability": "ad_hoc",
                "invocations": invocations, "execute_at": null,
            })
        })
        .collect();
    let series_count = data_workload["sources"]["packets"]["series_count"].clone();
    let workload = serde_json::from_value(serde_json::json!({
        "query_workload": {
            "language": {"sql": "clickhouse_sql"},
            "repeating_queries": [{
                "query": q1(), "requirements": accuracy(false),
                "demand": {"fixed_interval_at": {"interval": ROUND_MS, "evaluation_phase": 0}},
                "predictability": {"predictable": {"known_at": null}},
            }],
            "query_batch": batch,
        },
        "data_workload": data_workload,
    }))
    .unwrap();
    let mut inputs = DeploymentInputs::default();
    inputs.deployment_capabilities.raw_data_retained = true;
    inputs.sql_tables = serde_json::from_value::<Vec<SqlTable>>(serde_json::json!([{
        "name": "packets", "time_column": "ts", "label_columns": LABELS,
    }]))
    .unwrap();
    let (plan, report) = plan_workload(&workload, &inputs).unwrap();
    println!(
        "plan: {} queries, {} materialized views, predicted cost {:?}/s; facts of the last \
         window: {series_count} series",
        plan.query_texts.len(),
        plan.materialized_views().unwrap().len(),
        report.cost_per_second
    );
    serde_json::to_string(&plan).unwrap()
}

/// One Remote Write request per 250 ms of rows, each row its own
/// `TimeSeries` (labels sorted by name, as the evaluation's feeder sends
/// them).
fn encode_requests(rows: &[Packet], out: std::sync::mpsc::SyncSender<(usize, Vec<u8>)>) {
    let mut start = 0;
    while start < rows.len() {
        let request_end = (rows[start].ts_ms / REQUEST_MS + 1) * REQUEST_MS;
        let end = start + rows[start..].partition_point(|p| p.ts_ms < request_end);
        let timeseries = rows[start..end]
            .iter()
            .map(|p| TimeSeries {
                labels: [
                    ("__name__", "packets".to_string()),
                    ("dst_ip", p.dst.to_string()),
                    ("dst_port", p.dport.to_string()),
                    ("proto", p.proto.to_string()),
                    ("src_ip", p.src.to_string()),
                    ("src_p16", p.src_p16().to_string()),
                    ("src_p24", p.src_p24().to_string()),
                ]
                .into_iter()
                .map(|(name, value)| Label {
                    name: name.into(),
                    value,
                })
                .collect(),
                samples: vec![Sample {
                    timestamp: EPOCH_MS + p.ts_ms,
                    value: f64::from(p.bytes),
                }],
            })
            .collect();
        if out
            .send((end - start, encode(&WriteRequest { timeseries })))
            .is_err()
        {
            return;
        }
        start = end;
    }
}

/// Peak and current resident set, in MiB.
fn rss_mib() -> (f64, f64) {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let field = |name: &str| {
        status
            .lines()
            .find_map(|l| l.strip_prefix(name))
            .and_then(|v| v.trim().trim_end_matches(" kB").trim().parse::<f64>().ok())
            .map_or(0.0, |kb| kb / 1024.0)
    };
    (field("VmHWM:"), field("VmRSS:"))
}

fn metric(text: &str, name: &str) -> f64 {
    text.lines()
        .find_map(|l| l.strip_prefix(name).and_then(|v| v.trim().parse().ok()))
        .unwrap_or(f64::NAN)
}

/// The number of series interned so far. The interner numbers series
/// from 0 in order, so a label set not seen before gets this number.
fn series_interned() -> u32 {
    asap_storage_engine::intern_pairs(&[("__name__", "packets_bench_probe")]).id
}

/// `time_ms` (ms since the Unix epoch, whole seconds) as a ClickHouse
/// `DateTime` literal in UTC.
fn datetime(time_ms: i64) -> String {
    let (days, seconds) = (
        time_ms.div_euclid(86_400_000),
        time_ms.rem_euclid(86_400_000) / 1000,
    );
    // Days since 1970-01-01 to a civil date (proleptic Gregorian).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!(
        "'{year:04}-{month:02}-{day:02} {:02}:{:02}:{:02}'",
        seconds / 3600,
        seconds / 60 % 60,
        seconds % 60
    )
}

/// `query` evaluated at `time_ms` through the ClickHouse route, answered
/// from the plan: its rows (TSV lines) and latency.
async fn run_query(app: &Router, query: &str, time_ms: i64) -> (Vec<String>, Duration) {
    let started = Instant::now();
    let response = app
        .clone()
        .oneshot(
            Request::post("/clickhouse/query?default_format=TSV")
                .body(Body::from(query.replace("NOW()", &datetime(time_ms))))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let execution = response.headers().get(EXECUTION_HEADER).cloned();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let latency = started.elapsed();
    let body = String::from_utf8_lossy(&body);
    assert_eq!(status, StatusCode::OK, "{query}: {body}");
    assert_eq!(
        execution.as_ref().and_then(|v| v.to_str().ok()),
        Some("plan"),
        "{query}"
    );
    (body.lines().map(str::to_string).collect(), latency)
}

/// The first column of each answer row, as the values a query binds.
fn first_column(rows: &[String]) -> Vec<u32> {
    rows.iter()
        .filter_map(|row| row.split('\t').next()?.parse().ok())
        .collect()
}

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    let feed_s: i64 = args.get(1).map_or(330, |a| a.parse().unwrap());
    let rounds: i64 = args.get(2).map_or(3, |a| a.parse().unwrap());
    let threads: usize = std::env::var("THREADS").map_or(16, |v| v.parse().unwrap());
    let feed_ms = feed_s * 1000;

    let generated = Instant::now();
    let mut rows = synthetic::Stream::new().rows(feed_s);
    let repeated = drop_repeated_samples(&mut rows);
    let rows = Arc::new(rows);
    let rounds: Vec<Round> = (0..rounds)
        .map(|round| Round::at(&rows, feed_ms - (rounds - 1 - round) * ROUND_MS))
        .collect();
    println!(
        "rows {} of [0, {feed_s} s) generated ({repeated} dropped that repeat a series' \
         millisecond) and bound in {:.1} s",
        rows.len(),
        generated.elapsed().as_secs_f64()
    );

    let mut q2_q3: Vec<(String, bool, usize)> = Vec::new();
    for round in &rounds {
        for (query, exact) in [(q2(&round.p16), false), (q3(&round.p24), true)] {
            match q2_q3.iter_mut().find(|(text, _, _)| *text == query) {
                Some((_, _, invocations)) => *invocations += 1,
                None => q2_q3.push((query, exact, 1)),
            }
        }
    }
    let table_layouts = std::env::var("SERIES_KEY").map_or_else(
        |_| TableLayouts::default(),
        |key| {
            let key: Vec<&str> = key.split(',').collect();
            let layouts = serde_json::json!({"packets": {"series_key": key}});
            TableLayouts::from_json(&layouts.to_string()).unwrap()
        },
    );
    let options = EngineOptions {
        table_layouts: Arc::new(table_layouts),
        ingestion: IngestionOptions {
            stream_start_ms: Some(EPOCH_MS),
            ..IngestionOptions::default()
        },
        view_dir: None,
        no_forward: true,
        ingest_threads: threads,
        query_threads: threads,
        ..EngineOptions::default()
    };
    let state = Arc::new(
        DataPlane::with_options(
            plan(&q2_q3, data_workload(&rows, feed_ms)),
            "http://127.0.0.1:1".into(),
            options,
        )
        .unwrap(),
    );
    let app = router(state.clone());

    // Ingest: unpaced, the bodies encoded ahead on their own thread.
    let (sender, bodies) = std::sync::mpsc::sync_channel(64);
    let encoder_rows = rows.clone();
    std::thread::Builder::new()
        .name("encoder".into())
        .spawn(move || encode_requests(&encoder_rows, sender))
        .unwrap();
    let cpu_before = thread_cpu_seconds();
    let started = Instant::now();
    let (mut sent, mut retries) = (0usize, 0u64);
    while let Ok((count, body)) = bodies.recv() {
        let body = axum::body::Bytes::from(body);
        loop {
            let response = app
                .clone()
                .oneshot(
                    Request::post("/api/v1/write")
                        .body(Body::from(body.clone()))
                        .unwrap(),
                )
                .await
                .unwrap();
            match response.status() {
                StatusCode::NO_CONTENT => break,
                StatusCode::SERVICE_UNAVAILABLE => {
                    retries += 1;
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                status => panic!("Remote Write answered {status}"),
            }
        }
        sent += count;
    }
    let acknowledged = started.elapsed().as_secs_f64();
    while state.engine.queued_samples() > 0 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let appended = started.elapsed().as_secs_f64();
    let barrier = app
        .clone()
        .oneshot(
            Request::post(format!(
                "/api/v1/precompute/watermark?time_ms={}",
                EPOCH_MS + feed_ms
            ))
            .body(Body::empty())
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(barrier.status(), StatusCode::OK);
    let refreshed = started.elapsed().as_secs_f64();
    let cpu_after = thread_cpu_seconds();
    let text = state.engine.render_metrics();
    let interned = series_interned();
    let (peak_mib, rss_now_mib) = rss_mib();
    println!(
        "ingest: {sent} rows; acknowledged {acknowledged:.2} s ({:.0} rows/s), appended \
         {appended:.2} s, refreshed {refreshed:.2} s; 503 retries {retries}",
        sent as f64 / acknowledged
    );
    let mut engine_cpu = 0.0;
    for (name, after) in &cpu_after {
        let cpu = after - cpu_before.get(name).copied().unwrap_or(0.0);
        if name != "encoder" {
            engine_cpu += cpu;
        }
        if cpu > 0.05 {
            println!("  cpu {name:<24} {cpu:8.2} s");
        }
    }
    let raw_bytes = metric(&text, "asap_raw_data_bytes");
    println!(
        "  engine cpu {engine_cpu:.2} s = {:.2} us/row; raw bytes {:.1} MiB ({:.1} B/row); \
         raw samples {}; series interned {interned}; RSS peak {peak_mib:.0} MiB, now \
         {rss_now_mib:.0} MiB (includes the bench's rows: {:.0} MiB)",
        engine_cpu * 1e6 / sent.max(1) as f64,
        raw_bytes / 1_048_576.0,
        raw_bytes / sent.max(1) as f64,
        metric(&text, "asap_raw_data_samples"),
        (rows.len() * std::mem::size_of::<Packet>()) as f64 / 1_048_576.0,
    );

    let mut answers = std::env::var("ANSWERS_OUT")
        .ok()
        .map(|path| std::fs::File::create(path).unwrap());
    let mut round_ms = Vec::new();
    let mut failures = Vec::new();
    for (index, round) in rounds.iter().enumerate() {
        let time_ms = EPOCH_MS + round.time_ms;
        let cpu_before: f64 = thread_cpu_seconds().values().sum();
        let round_started = Instant::now();
        let mut latencies = Vec::new();
        let mut results = Vec::new();
        for (name, query) in [("q1", q1()), ("q2", q2(&round.p16)), ("q3", q3(&round.p24))] {
            let (rows, latency) = run_query(&app, &query, time_ms).await;
            latencies.push(format!(
                "{name} {:.1} ms, {} rows",
                latency.as_secs_f64() * 1e3,
                rows.len()
            ));
            results.push((name, rows));
        }
        let elapsed_ms = round_started.elapsed().as_secs_f64() * 1e3;
        let cpu = thread_cpu_seconds().values().sum::<f64>() - cpu_before;
        round_ms.push(elapsed_ms);
        let bound = |values: &[u32], answer: &[String]| {
            let mut answered = first_column(answer);
            answered.sort_unstable();
            let mut expected = values.to_vec();
            expected.sort_unstable();
            answered == expected
        };
        let (q1_binds, q2_binds) = (
            bound(&round.p16, &results[0].1),
            bound(&round.p24, &results[1].1),
        );
        let checks = [
            ("q1", &round.q1_bytes, P16_BOUND, false),
            ("q2", &round.q2_bytes, P24_BOUND, false),
            ("q3", &round.q3_bytes, IP_BOUND, true),
        ]
        .into_iter()
        .zip(&results)
        .map(|((name, exact_bytes, k, exact), (_, answer))| {
            let target = if exact { "exact" } else { "within 5%" };
            match check(answer, exact_bytes, k, exact) {
                Ok(()) => format!("{name} {target}: true"),
                Err(error) => {
                    failures.push(format!("round {index} {name}: {error}"));
                    format!("{name} {target}: false")
                }
            }
        })
        .collect::<Vec<_>>();
        println!(
            "round {index} at +{} s: {elapsed_ms:.1} ms, cpu {cpu:.2} s; {}; q1 binds the \
             exact /16s: {q1_binds}, q2 the exact /24s: {q2_binds}; {}",
            round.time_ms / 1000,
            latencies.join("; "),
            checks.join(", ")
        );
        if let Some(file) = answers.as_mut() {
            for (name, rows) in &results {
                let mut rows = rows.clone();
                rows.sort();
                let line = serde_json::json!({
                    "round": index, "time_ms": time_ms, "query": name, "rows": rows,
                });
                writeln!(file, "{line}").unwrap();
            }
        }
    }
    let (peak_mib, _) = rss_mib();
    println!("RSS peak after rounds {peak_mib:.0} MiB");
    let round_ms: Vec<String> = round_ms.iter().map(|ms| format!("{ms:.1}")).collect();
    println!(
        "summary: series_interned={interned} remote_write_acknowledged_s={acknowledged:.2} \
         round_ms={} peak_rss_mib={peak_mib:.0}",
        round_ms.join(",")
    );
    state.engine.stop();
    assert!(
        failures.is_empty(),
        "answers that miss their accuracy target:\n{}",
        failures.join("\n")
    );
}
