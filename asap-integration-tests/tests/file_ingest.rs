//! CSV and JSON-lines files ingested at startup ([`asap_ingest_file::ingest_file`],
//! with ASAPQuery's file ingest options) store what Remote Write requests of
//! the same rows store: the same answers and accepted samples.

mod common;

use std::path::PathBuf;
use std::sync::Arc;

use asap_data_plane_server::{router, DataPlane};
use asap_ingest_file::ingest_file;
use asap_ingest_file::{CsvTimestamps, FileFormat, FileSource, TimestampUnit};
use asap_ingest_prometheus_remote_write::{Label, Sample, TimeSeries};
use axum::http::StatusCode;
use axum::Router;
use serde_json::{json, Value};

const QUERY: &str = "sum by (job) (sum_over_time(data[1m]))";
const SERIES: usize = 5;
/// Rows every 200 ms from 200 ms to `END_S`, series `row % SERIES`, so
/// each series has one sample a second.
const END_S: i64 = 180;
const STEP_MS: i64 = 200;

/// One row: its series, timestamp and value.
fn rows() -> Vec<(usize, i64, f64)> {
    (0..(END_S * 1000 / STEP_MS))
        .map(|row| {
            let series = row as usize % SERIES;
            let timestamp_ms = STEP_MS * (row + 1);
            (series, timestamp_ms, ((row * 7) % 23) as f64 / 4.0)
        })
        .collect()
}

/// Series `i`'s `instance` and `job` (a number, as a JSON number label).
fn instance(i: usize) -> String {
    format!("i{i}")
}
fn job(i: usize) -> usize {
    i % 3
}

/// The rows as Remote Write series.
fn timeseries() -> Vec<TimeSeries> {
    (0..SERIES)
        .map(|i| TimeSeries {
            labels: [
                ("__name__", "data".to_string()),
                ("instance", instance(i)),
                ("job", job(i).to_string()),
            ]
            .into_iter()
            .map(|(name, value)| Label {
                name: name.into(),
                value,
            })
            .collect(),
            samples: rows()
                .into_iter()
                .filter(|&(series, ..)| series == i)
                .map(|(_, timestamp, value)| Sample { timestamp, value })
                .collect(),
        })
        .collect()
}

fn data_plane() -> (Arc<DataPlane>, Router) {
    data_plane_with(common::test_options())
}

fn data_plane_with(
    options: asap_data_plane_server::engine::EngineOptions,
) -> (Arc<DataPlane>, Router) {
    let state = Arc::new(
        DataPlane::install(
            common::one_query_plan_json(QUERY, SERIES, json!({})),
            options,
            None,
        )
        .unwrap(),
    );
    let app = router(state.clone());
    (state, app)
}

/// `QUERY` at every 10 s evaluation of the last minute, answered from the
/// plan; and the samples accepted.
async fn answers(state: &DataPlane, app: &Router) -> (Vec<Value>, u64) {
    let mut answers = Vec::new();
    for time_s in (END_S - 60..=END_S).step_by(10) {
        let (status, execution, body) = common::get(app, &common::instant_uri(QUERY, time_s)).await;
        assert_eq!(status, StatusCode::OK, "at {time_s}: {body}");
        assert_eq!(execution.as_deref(), Some("plan"));
        answers.push(body);
    }
    (answers, state.engine.stats().samples_accepted)
}

/// A file under the system's temporary directory, removed when dropped.
struct TempFile(PathBuf);

impl TempFile {
    fn with(name: &str, contents: String) -> Self {
        let path = std::env::temp_dir().join(format!("{}-{name}", std::process::id()));
        std::fs::write(&path, contents).unwrap();
        Self(path)
    }
}

impl Drop for TempFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn source(file: &TempFile, format: FileFormat) -> FileSource {
    FileSource {
        path: file.0.clone(),
        format,
        metric_name: "data".to_string(),
        value_col: "v1".to_string(),
        label_cols: vec!["job".to_string(), "instance".to_string()],
        batch_size: 64,
    }
}

/// The answers of a data plane that ingested `source`; the file's newest
/// timestamp (`advance_watermark`) closes every window the queries read,
/// with no other barrier.
async fn file_answers(source: FileSource) -> (Vec<Value>, u64) {
    let (state, app) = data_plane();
    let read = ingest_file(state.engine.ingest().clone(), source, true)
        .await
        .unwrap();
    assert_eq!(read.rows, rows().len() as u64);
    assert_eq!(read.newest_timestamp_ms, Some(END_S * 1000));
    answers(&state, &app).await
}

#[tokio::test(flavor = "multi_thread")]
async fn csv_and_json_files_ingest_what_remote_write_ingests() {
    let (state, app) = data_plane();
    common::remote_write(&app, timeseries()).await;
    common::barrier(&app, END_S * 1000).await;
    let expected = answers(&state, &app).await;
    assert_eq!(expected.1, rows().len() as u64);
    // Every job answered, from the plan.
    assert_eq!(common::per_job(expected.0.last().unwrap()).len(), 3);

    // An H2O group-by shaped CSV (id columns, a value column), with a
    // timestamp column, and without: rows `STEP_MS` apart from `STEP_MS`.
    let mut with_timestamps = String::from("job,instance,v1,ts\n");
    let mut without_timestamps = String::from("v1,instance,job\n");
    for (series, timestamp_ms, value) in rows() {
        let (instance, job) = (instance(series), job(series));
        with_timestamps.push_str(&format!("{job},{instance},{value},{timestamp_ms}\n"));
        without_timestamps.push_str(&format!("{value},{instance},{job}\n"));
    }
    let file = TempFile::with("with-timestamps.csv", with_timestamps);
    let format = FileFormat::Csv {
        timestamps: CsvTimestamps::Column("ts".to_string()),
    };
    assert_eq!(file_answers(source(&file, format)).await, expected);
    let file = TempFile::with("synthesized.csv", without_timestamps);
    let format = FileFormat::Csv {
        timestamps: CsvTimestamps::Synthesized {
            start_ms: STEP_MS,
            step_ms: STEP_MS,
        },
    };
    assert_eq!(file_answers(source(&file, format)).await, expected);

    // A JSON-lines file of integer milliseconds, numbers as label values
    // (`job`).
    let mut millis = String::new();
    for (series, timestamp_ms, value) in rows() {
        let row = json!({"ts": timestamp_ms, "instance": instance(series), "job": job(series), "v1": value});
        millis.push_str(&format!("{row}\n"));
    }
    let file = TempFile::with("millis.json", millis);
    let format = FileFormat::JsonLines {
        timestamp_col: "ts".to_string(),
        timestamp_unit: TimestampUnit::Millis,
    };
    assert_eq!(file_answers(source(&file, format)).await, expected);
}

/// `YYYY-MM-DD HH:MM:SS` times in seconds, as ClickBench's `EventTime`:
/// a series with a sample every second stores what Remote Write stores.
#[tokio::test(flavor = "multi_thread")]
async fn json_times_in_seconds_ingest_what_remote_write_ingests() {
    let samples: Vec<(i64, f64)> = (1..=END_S).map(|s| (s, (s % 11) as f64)).collect();
    let (state, app) = data_plane();
    common::remote_write(
        &app,
        vec![TimeSeries {
            labels: [("__name__", "data"), ("instance", "i0"), ("job", "0")]
                .into_iter()
                .map(|(name, value)| Label {
                    name: name.into(),
                    value: value.into(),
                })
                .collect(),
            samples: samples
                .iter()
                .map(|&(s, value)| Sample {
                    timestamp: s * 1000,
                    value,
                })
                .collect(),
        }],
    )
    .await;
    common::barrier(&app, END_S * 1000).await;
    let expected = answers(&state, &app).await;

    let mut lines = String::new();
    for &(s, value) in &samples {
        let time = chrono::DateTime::from_timestamp(s, 0)
            .unwrap()
            .format("%Y-%m-%d %H:%M:%S")
            .to_string();
        lines.push_str(&format!(
            "{}\n\n",
            json!({"EventTime": time, "instance": "i0", "job": 0, "v1": value})
        ));
    }
    let file = TempFile::with("event-time.json", lines);
    let format = FileFormat::JsonLines {
        timestamp_col: "EventTime".to_string(),
        timestamp_unit: TimestampUnit::Seconds,
    };
    let (state, app) = data_plane();
    let read = ingest_file(state.engine.ingest().clone(), source(&file, format), true)
        .await
        .unwrap();
    assert_eq!(read.rows, END_S as u64);
    assert_eq!(answers(&state, &app).await, expected);
}

/// A file that is not read to its end is an error naming the row; the
/// rows before it stay ingested.
#[tokio::test(flavor = "multi_thread")]
async fn a_bad_row_stops_the_file() {
    let file = TempFile::with(
        "bad-row.csv",
        "job,instance,v1,ts\n0,i0,1,1000\n0,i0,one,2000\n".to_string(),
    );
    let mut source = source(
        &file,
        FileFormat::Csv {
            timestamps: CsvTimestamps::Column("ts".to_string()),
        },
    );
    source.batch_size = 1;
    let (state, app) = data_plane();
    let error = ingest_file(state.engine.ingest().clone(), source, false)
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("row 2: value \"one\""),
        "{error}"
    );
    common::barrier(&app, END_S * 1000).await;
    assert_eq!(state.engine.stats().samples_accepted, 1);
}

/// The CSV with a timestamp column.
fn csv_file(name: &str) -> TempFile {
    let mut csv = String::from("job,instance,v1,ts\n");
    for (series, timestamp_ms, value) in rows() {
        csv.push_str(&format!(
            "{},{},{value},{timestamp_ms}\n",
            job(series),
            instance(series)
        ));
    }
    TempFile::with(name, csv)
}

fn csv_source(file: &TempFile) -> FileSource {
    source(
        file,
        FileFormat::Csv {
            timestamps: CsvTimestamps::Column("ts".to_string()),
        },
    )
}

/// Without `advance_watermark` the file's windows stay open, as Remote
/// Write's do, so another producer's samples are not made late: the
/// newest is not answered until a barrier closes it.
#[tokio::test(flavor = "multi_thread")]
async fn the_barrier_is_raised_only_when_asked() {
    let file = csv_file("no-barrier.csv");
    let (state, app) = data_plane();
    ingest_file(state.engine.ingest().clone(), csv_source(&file), false)
        .await
        .unwrap();
    let (_, _, body) = common::get(&app, &common::instant_uri(QUERY, END_S)).await;
    assert_ne!(common::answered_at(&body), Some(END_S as f64), "{body}");
    common::barrier(&app, END_S * 1000).await;
    let (status, execution, body) = common::get(&app, &common::instant_uri(QUERY, END_S)).await;
    assert_eq!(common::answered_at(&body), Some(END_S as f64), "{body}");
    assert_eq!(
        (status, execution.as_deref()),
        (StatusCode::OK, Some("plan"))
    );
}

/// A batch the engine refuses as busy is retried until taken: with a
/// queue of one sample, every row is still ingested.
#[tokio::test(flavor = "multi_thread")]
async fn busy_batches_are_retried() {
    let (state, app) = data_plane();
    common::remote_write(&app, timeseries()).await;
    common::barrier(&app, END_S * 1000).await;
    let expected = answers(&state, &app).await;

    let file = csv_file("busy.csv");
    let mut source = csv_source(&file);
    source.batch_size = 4;
    let mut options = common::test_options();
    options.max_queued_samples = 1;
    let (state, app) = data_plane_with(options);
    ingest_file(state.engine.ingest().clone(), source, true)
        .await
        .unwrap();
    assert_eq!(answers(&state, &app).await, expected);
}
