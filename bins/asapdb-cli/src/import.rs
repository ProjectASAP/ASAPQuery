//! `asapdb-cli import`: a CSV or JSON-lines file's rows sent to a running
//! server as Remote Write requests, read with the server's own file ingest
//! flags and parsing (`--ingest-*`, [`asap_ingest_file::read_file`]).

use std::collections::{BTreeMap, HashMap};
use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use asap_data_plane_server::server_args::IngestFileArgs;
use asap_ingest_file::SampleBuilder;
use asap_ingest_prometheus_remote_write::{encode, Label, Sample, TimeSeries, WriteRequest};
use reqwest::StatusCode;

use crate::connection::ServerConnection;
use crate::status::samples_by_outcome;

/// Send a file's rows to a running server's `/api/v1/write`, one Remote
/// Write request per `--ingest-batch-size` rows, with the server's file
/// ingest flags (`--ingest-file`, `--ingest-metric-name`, ...).
/// `--ingest-file-advance-watermark` then raises the server's event-time
/// barrier to the file's newest sample.
#[derive(clap::Args, Debug)]
#[command(mut_arg("ingest_file", |arg| arg
    .required(true)
    .help("The CSV or JSON-lines file to send.")))]
#[command(mut_arg("ingest_batch_size", |arg| arg
    .help("Rows sent in one Remote Write request (0 is 1).")))]
#[command(mut_args(|arg| match arg.get_help_heading() {
    // The server's heading for these flags says "at startup".
    Some("File ingest at startup") => arg.help_heading("File"),
    _ => arg,
}))]
pub struct ImportArgs {
    #[command(flatten)]
    pub file: IngestFileArgs,
    #[command(flatten)]
    pub connection: ServerConnection,
}

/// What an import came to.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ImportCounts {
    /// The rows read and sent, one sample each.
    pub samples_sent: u64,
    /// Remote Write requests sent.
    pub requests: u64,
    /// Samples the server's replies refused: those a partial-write 400
    /// counts, or every sample of a request it refused whole.
    pub samples_refused_in_reply: u64,
    /// Of those, the samples of requests the server refused whole (a 400
    /// that is not a partial write): the server counts no outcome for them.
    pub samples_refused_whole: u64,
    /// The first refusal's reason, as the server gave it.
    pub first_refusal: Option<String>,
    /// What the server did with the samples: the change of its
    /// `asap_samples_total{outcome}` over the import (other producers'
    /// samples included), outcomes that did not change left out.
    pub server_outcomes: BTreeMap<String, u64>,
    /// Whether the server had counted every sample sent when the import
    /// stopped waiting for it.
    pub server_counted_all: bool,
    /// The event-time barrier the server answered
    /// (`--ingest-file-advance-watermark`).
    pub barrier_ms: Option<i64>,
    /// Why the file was not read to its end; the requests before it stay
    /// sent.
    pub read_error: Option<String>,
}

/// How long a request the server answers 503 (busy) is retried for in all.
const BUSY_RETRY_LIMIT: Duration = Duration::from_secs(60);
/// The first wait before retrying a 503, doubled after each, up to
/// [`BUSY_RETRY_MAX_WAIT`]; a longer `Retry-After` the server sends replaces it.
const BUSY_RETRY_FIRST_WAIT: Duration = Duration::from_millis(50);
const BUSY_RETRY_MAX_WAIT: Duration = Duration::from_secs(2);
/// How long the import waits for the server to count every sample sent.
const COUNT_WAIT: Duration = Duration::from_secs(10);

/// Each row's series as an index into the series seen, whose labels the
/// sending side reads.
struct SeriesIndex {
    series: Arc<Mutex<Vec<Vec<Label>>>>,
    index: HashMap<Vec<(String, String)>, usize>,
}

impl SampleBuilder for SeriesIndex {
    type Series = usize;
    type Fields = Infallible;
    type Sample = (usize, i64, f64);

    fn intern(&mut self, labels: &[(&str, &str)]) -> (usize, Option<Infallible>) {
        let key: Vec<(String, String)> = labels
            .iter()
            .map(|&(name, value)| (name.to_string(), value.to_string()))
            .collect();
        if let Some(&index) = self.index.get(&key) {
            return (index, None);
        }
        let mut series = self.series.lock().unwrap_or_else(|e| e.into_inner());
        series.push(
            key.iter()
                .map(|(name, value)| Label {
                    name: name.clone(),
                    value: value.clone(),
                })
                .collect(),
        );
        self.index.insert(key, series.len() - 1);
        (series.len() - 1, None)
    }

    fn sample(
        series: usize,
        _fields: Option<Infallible>,
        timestamp_ms: i64,
        value: f64,
    ) -> (usize, i64, f64) {
        (series, timestamp_ms, value)
    }
}

/// Reads `args.file` and sends its rows to the server, then reads what the
/// server did with them from its `/metrics`. `Err` when the server cannot
/// be reached or answers other than 204, 400 or 503; a file not read to
/// its end is [`ImportCounts::read_error`].
pub async fn import(args: &ImportArgs) -> anyhow::Result<ImportCounts> {
    let connection = &args.connection;
    let advance_watermark = args.file.ingest_file_advance_watermark;
    let source = args
        .file
        .clone()
        .source()?
        .ok_or_else(|| anyhow::anyhow!("give --ingest-file"))?;
    let client = connection.client()?;
    let before = samples_by_outcome(&connection.get_text(&client, "/metrics").await?);
    let series = Arc::new(Mutex::new(Vec::new()));
    let (batches, mut received) = tokio::sync::mpsc::channel::<Vec<(usize, i64, f64)>>(4);
    let mut builder = SeriesIndex {
        series: series.clone(),
        index: HashMap::new(),
    };
    let reader = tokio::task::spawn_blocking(move || {
        asap_ingest_file::read_file(&source, &mut builder, |batch| {
            batches
                .blocking_send(batch)
                .map_err(|_| "the import stopped".to_string())
        })
    });
    let mut counts = ImportCounts::default();
    while let Some(batch) = received.recv().await {
        let request = write_request(&batch, &series.lock().unwrap_or_else(|e| e.into_inner()));
        let samples = batch.len() as u64;
        counts.samples_sent += samples;
        counts.requests += 1;
        let (status, reply) = send(&client, connection, encode(&request)).await?;
        match status {
            StatusCode::NO_CONTENT | StatusCode::OK => {}
            StatusCode::BAD_REQUEST => {
                // A partial write: "N samples were not ingested: ...", the
                // request's other samples stored. Any other 400 refused
                // the whole request.
                let partial = reply
                    .split_once(" samples were not ingested")
                    .and_then(|(count, _)| count.parse::<u64>().ok());
                let refused = partial.unwrap_or(samples).min(samples);
                counts.samples_refused_in_reply += refused;
                if partial.is_none() {
                    counts.samples_refused_whole += samples;
                }
                counts.first_refusal.get_or_insert(reply);
            }
            other => anyhow::bail!("the server answered {other}: {}", reply.trim_end()),
        }
    }
    let read = match reader.await? {
        Ok(read) => Some(read),
        Err(error) => {
            counts.read_error = Some(error.to_string());
            None
        }
    };
    let newest_ms = read.and_then(|read| read.newest_timestamp_ms);
    if let (true, Some(newest_ms)) = (advance_watermark, newest_ms) {
        let path = "/api/v1/precompute/watermark";
        let response = client
            .post(connection.url(path))
            .query(&[("time_ms", newest_ms)])
            .send()
            .await
            .map_err(|error| connection.request_error(path, error))?;
        let status = response.status();
        let body = response
            .text()
            .await
            .map_err(|error| connection.request_error(path, error))?;
        if !status.is_success() {
            anyhow::bail!("the event-time barrier: the server answered {status}: {body}");
        }
        let answer: serde_json::Value = serde_json::from_str(&body)?;
        counts.barrier_ms = answer["barrier_ms"].as_i64();
    }
    // The server counts each sample once its ingest shard took it, after
    // the reply: wait until the counts cover every sample sent.
    let started = Instant::now();
    loop {
        let after = samples_by_outcome(&connection.get_text(&client, "/metrics").await?);
        counts.server_outcomes = after
            .iter()
            .filter_map(|(outcome, &count)| {
                let change = count.saturating_sub(before.get(outcome).copied().unwrap_or(0));
                (change > 0).then(|| (outcome.clone(), change))
            })
            .collect();
        // `merged_late` counts a sample once per window it changed, and
        // `sign_unverified` an ingested one again: neither is an outcome of
        // its own.
        let counted: u64 = counts
            .server_outcomes
            .iter()
            .filter(|(outcome, _)| !matches!(outcome.as_str(), "merged_late" | "sign_unverified"))
            .map(|(_, count)| count)
            .sum();
        // The samples of requests refused whole never reach a counter.
        counts.server_counted_all = counted >= counts.samples_sent - counts.samples_refused_whole;
        if counts.server_counted_all || started.elapsed() > COUNT_WAIT {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    Ok(counts)
}

/// `batch`'s samples as one Remote Write request, a series per series seen
/// in it, in first-seen order.
fn write_request(batch: &[(usize, i64, f64)], series: &[Vec<Label>]) -> WriteRequest {
    let mut position: HashMap<usize, usize> = HashMap::new();
    let mut timeseries: Vec<TimeSeries> = Vec::new();
    for &(index, timestamp, value) in batch {
        let at = *position.entry(index).or_insert_with(|| {
            timeseries.push(TimeSeries {
                labels: series[index].clone(),
                samples: Vec::new(),
            });
            timeseries.len() - 1
        });
        timeseries[at].samples.push(Sample { value, timestamp });
    }
    WriteRequest { timeseries }
}

/// POSTs one Remote Write `body`, retried while the server answers 503
/// (busy): after 50 ms, doubling up to 2 s (or the server's `Retry-After`
/// when longer), for up to a minute in all; the last status and reply.
async fn send(
    client: &reqwest::Client,
    connection: &ServerConnection,
    body: Vec<u8>,
) -> anyhow::Result<(StatusCode, String)> {
    let path = "/api/v1/write";
    let started = Instant::now();
    let mut wait = BUSY_RETRY_FIRST_WAIT;
    loop {
        let response = client
            .post(connection.url(path))
            .header("Content-Encoding", "snappy")
            .header("Content-Type", "application/x-protobuf")
            .header("X-Prometheus-Remote-Write-Version", "0.1.0")
            .body(body.clone())
            .send()
            .await
            .map_err(|error| connection.request_error(path, error))?;
        let status = response.status();
        let retry_after = response
            .headers()
            .get(reqwest::header::RETRY_AFTER)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.trim().parse::<u64>().ok())
            .map(Duration::from_secs);
        let reply = response
            .text()
            .await
            .map_err(|error| connection.request_error(path, error))?;
        // At least the back-off, even for `Retry-After: 0`.
        let this_wait = retry_after.map_or(wait, |after| after.max(wait));
        if status != StatusCode::SERVICE_UNAVAILABLE
            || started.elapsed() + this_wait > BUSY_RETRY_LIMIT
        {
            return Ok((status, reply));
        }
        tokio::time::sleep(this_wait).await;
        wait = (wait * 2).min(BUSY_RETRY_MAX_WAIT);
    }
}

/// `asapdb-cli import`: sends the file and prints the counts, also those of a
/// file read only in part before its error.
pub async fn run(args: &ImportArgs) -> anyhow::Result<()> {
    let counts = import(args).await?;
    println!(
        "sent {} samples in {} requests",
        counts.samples_sent, counts.requests
    );
    let outcomes: Vec<String> = counts
        .server_outcomes
        .iter()
        .map(|(outcome, count)| format!("{outcome} {count}"))
        .collect();
    println!(
        "server counted: {}{}",
        if outcomes.is_empty() {
            "nothing".to_string()
        } else {
            outcomes.join(", ")
        },
        if counts.server_counted_all {
            ""
        } else {
            " (the server had not counted every sample sent within 10 s)"
        }
    );
    if let Some(reason) = &counts.first_refusal {
        println!(
            "refused in reply: {} (first: {reason})",
            counts.samples_refused_in_reply
        );
    }
    if let Some(barrier_ms) = counts.barrier_ms {
        println!("event-time barrier: {barrier_ms} ms");
    }
    if let Some(error) = counts.read_error {
        anyhow::bail!("reading the file stopped: {error}");
    }
    if counts.samples_sent > 0 && counts.samples_refused_in_reply == counts.samples_sent {
        anyhow::bail!(
            "the server refused every sample ({})",
            counts.first_refusal.as_deref().unwrap_or("")
        );
    }
    Ok(())
}
