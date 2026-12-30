//! CSV and JSON-lines files read into samples, with the options and row
//! rules of ASAPQuery's file ingest sources (its `ingest: {type: csv}` and
//! `{type: json}`): each row is one sample of the series named
//! [`FileSource::metric_name`], labelled by the row's
//! [`FileSource::label_cols`], its value the [`FileSource::value_col`]
//! number.
//!
//! - **CSV** ([`FileFormat::Csv`]): a header row names the columns; every
//!   named column must be in it. A row's timestamp is its timestamp
//!   column's integer milliseconds, or, without one, `start_ms + row *
//!   step_ms` ([`CsvTimestamps`]). A value that does not parse as a number
//!   is an error.
//! - **JSON lines** ([`FileFormat::JsonLines`]): one JSON object per line,
//!   blank lines skipped. The value must be a JSON number; the timestamp an
//!   integer, or a `YYYY-MM-DD HH:MM:SS` text read as UTC, in seconds or
//!   milliseconds ([`TimestampUnit`]). A text label is its text, any other
//!   JSON value its JSON (`3`, `true`); a missing label column is an error.
//!
//! Where this differs from ASAPQuery: an empty label value is no label (as
//! in Prometheus, where ASAPQuery keeps `name=""` in its series key).
//!
//! Rows go to the caller in batches of [`FileSource::batch_size`], in file
//! order. An error stops the read: the batches already sent stay sent.
//! [`ingest_file`] ingests a file into the installed ingest engine;
//! [`ingest_file`] ingests a file into the installed ingest engine;
//! [`read_file`] reads one into any [`SampleBuilder`]'s samples, and
//! [`check_first_row`] reads only its header and first row.

#![warn(unreachable_pub)]

use std::convert::Infallible;
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::PathBuf;

/// How [`read_file`] builds each row's series and sample.
pub use asap_ingest_engine::SampleBuilder;

mod ingest;

pub use ingest::ingest_file;

/// A file to ingest and how its rows become samples.
#[derive(Debug, Clone, PartialEq)]
pub struct FileSource {
    pub path: PathBuf,
    pub format: FileFormat,
    /// Every sample's `__name__`.
    pub metric_name: String,
    /// The column holding each row's value.
    pub value_col: String,
    /// The columns that are labels, each named as its column.
    pub label_cols: Vec<String>,
    /// Samples per batch handed to the caller (at least 1).
    pub batch_size: usize,
}

#[derive(Debug, Clone, PartialEq)]
pub enum FileFormat {
    Csv {
        timestamps: CsvTimestamps,
    },
    JsonLines {
        timestamp_col: String,
        timestamp_unit: TimestampUnit,
    },
}

/// Where a CSV row's timestamp comes from.
#[derive(Debug, Clone, PartialEq)]
pub enum CsvTimestamps {
    /// The column holding integer milliseconds.
    Column(String),
    /// Row `i` (from 0) is at `start_ms + i * step_ms`.
    Synthesized { start_ms: i64, step_ms: i64 },
}

/// The unit of a JSON line's timestamp.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimestampUnit {
    Seconds,
    Millis,
}

impl std::str::FromStr for TimestampUnit {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        match text {
            "seconds" => Ok(TimestampUnit::Seconds),
            "millis" => Ok(TimestampUnit::Millis),
            other => Err(format!(
                "unknown timestamp unit {other:?}: expected \"seconds\" or \"millis\""
            )),
        }
    }
}

impl TimestampUnit {
    /// `None` past the `i64` milliseconds.
    fn to_ms(self, timestamp: i64) -> Option<i64> {
        match self {
            TimestampUnit::Seconds => timestamp.checked_mul(1000),
            TimestampUnit::Millis => Some(timestamp),
        }
    }
}

/// What a whole file came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct FileRead {
    pub rows: u64,
    /// The newest sample's timestamp; `None` for a file without rows.
    pub newest_timestamp_ms: Option<i64>,
}

/// Why a file was not read to its end: the file, the row (counted from 1,
/// header and blank lines not counted) and the reason.
#[derive(Debug, Clone, PartialEq)]
pub struct FileIngestError(pub String);

impl std::fmt::Display for FileIngestError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for FileIngestError {}

/// Opens `source` and reads its header and first row as [`ingest_file`]
/// would, without ingesting anything: `Err` with the error the read would
/// stop with (a missing file, a column not in the header, a first row that
/// does not parse). A file without rows is `Ok`.
pub fn check_first_row(source: &FileSource) -> Result<(), FileIngestError> {
    /// Ends the read once the first row is built.
    const FIRST_ROW_READ: &str = "the first row was read";
    /// Builds nothing: only the parsing matters.
    struct Discard;
    impl SampleBuilder for Discard {
        type Series = ();
        type Fields = Infallible;
        type Sample = ();
        fn intern(&mut self, _labels: &[(&str, &str)]) -> ((), Option<Infallible>) {
            ((), None)
        }
        fn sample(_: (), _: Option<Infallible>, _timestamp_ms: i64, _value: f64) {}
    }
    let first_row = FileSource {
        batch_size: 1,
        ..source.clone()
    };
    match read_file(
        &first_row,
        &mut Discard,
        |_| Err(FIRST_ROW_READ.to_string()),
    ) {
        Err(FileIngestError(reason)) if reason.ends_with(FIRST_ROW_READ) => Ok(()),
        other => other.map(drop),
    }
}

/// Reads `source` into `builder`'s samples, handing each batch to `send`;
/// an `Err` from `send` stops the read with that reason. [`ingest_file`]
/// reads into the ingest engine's samples; `asapdb-cli import` into Remote
/// Write series.
pub fn read_file<B: SampleBuilder>(
    source: &FileSource,
    builder: &mut B,
    mut send: impl FnMut(Vec<B::Sample>) -> Result<(), String>,
) -> Result<FileRead, FileIngestError> {
    let failed = |reason: String| FileIngestError(format!("{}: {reason}", source.path.display()));
    let mut label_cols = source.label_cols.clone();
    label_cols.sort();
    let mut batches = Batches {
        batch_size: source.batch_size.max(1),
        batch: Vec::new(),
        read: FileRead::default(),
    };
    let mut labels: Vec<(&str, String)> = Vec::with_capacity(label_cols.len() + 1);
    match &source.format {
        FileFormat::Csv { timestamps } => {
            let mut reader =
                csv::Reader::from_path(&source.path).map_err(|e| failed(e.to_string()))?;
            let header = reader.headers().map_err(|e| failed(e.to_string()))?.clone();
            let column = |name: &str| {
                header
                    .iter()
                    .position(|column| column == name)
                    .ok_or_else(|| failed(format!("no column {name:?} in the CSV header")))
            };
            let value_index = column(&source.value_col)?;
            let timestamp_index = match timestamps {
                CsvTimestamps::Column(name) => Some(column(name)?),
                CsvTimestamps::Synthesized { .. } => None,
            };
            let label_indexes = label_cols
                .iter()
                .map(|name| column(name))
                .collect::<Result<Vec<_>, _>>()?;
            for record in reader.records() {
                let row = batches.read.rows + 1;
                let record = record.map_err(|e| failed(e.to_string()))?;
                let field = |index: usize| record.get(index).unwrap_or("");
                let value: f64 = field(value_index).parse().map_err(|e| {
                    failed(format!("row {row}: value {:?}: {e}", field(value_index)))
                })?;
                let timestamp_ms = match (timestamp_index, timestamps) {
                    (Some(index), _) => field(index).parse().map_err(|e| {
                        failed(format!("row {row}: timestamp {:?}: {e}", field(index)))
                    })?,
                    (None, CsvTimestamps::Synthesized { start_ms, step_ms }) => (row as i64 - 1)
                        .checked_mul(*step_ms)
                        .and_then(|offset| start_ms.checked_add(offset))
                        .ok_or_else(|| failed(format!("row {row}: timestamp out of range")))?,
                    (None, CsvTimestamps::Column(_)) => unreachable!("a column has an index"),
                };
                labels.clear();
                for (name, &index) in label_cols.iter().zip(&label_indexes) {
                    labels.push((name, field(index).to_string()));
                }
                let (series, fields) = intern(builder, &source.metric_name, &labels);
                batches
                    .push(
                        B::sample(series, fields, timestamp_ms, value),
                        timestamp_ms,
                        &mut send,
                    )
                    .map_err(|reason| failed(format!("row {row}: {reason}")))?;
            }
        }
        FileFormat::JsonLines {
            timestamp_col,
            timestamp_unit,
        } => {
            let file = File::open(&source.path).map_err(|e| failed(e.to_string()))?;
            for line in BufReader::new(file).lines() {
                let line = line.map_err(|e| failed(e.to_string()))?;
                let line = line.trim();
                if line.is_empty() {
                    continue;
                }
                let row = batches.read.rows + 1;
                let bad_row = |reason: String| failed(format!("row {row}: {reason}"));
                let object: serde_json::Value =
                    serde_json::from_str(line).map_err(|e| bad_row(e.to_string()))?;
                let get = |name: &str| {
                    object
                        .get(name)
                        .ok_or_else(|| bad_row(format!("no {name:?} in the JSON object")))
                };
                let value = get(&source.value_col)?
                    .as_f64()
                    .ok_or_else(|| bad_row(format!("{:?} is not a number", source.value_col)))?;
                let timestamp = get(timestamp_col)?;
                let timestamp = match (timestamp.as_i64(), timestamp.as_str()) {
                    (Some(timestamp), _) => timestamp,
                    (None, Some(text)) => {
                        chrono::NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S")
                            .map_err(|e| {
                                bad_row(format!(
                                    "{timestamp_col:?} {text:?} is not an integer or a \
                                     YYYY-MM-DD HH:MM:SS time: {e}"
                                ))
                            })?
                            .and_utc()
                            .timestamp()
                    }
                    (None, None) => {
                        return Err(bad_row(format!(
                            "{timestamp_col:?} is not an integer or a text"
                        )))
                    }
                };
                let timestamp_ms = timestamp_unit
                    .to_ms(timestamp)
                    .ok_or_else(|| bad_row(format!("timestamp {timestamp} out of range")))?;
                labels.clear();
                for name in &label_cols {
                    let value = match get(name)? {
                        serde_json::Value::String(text) => text.clone(),
                        other => other.to_string(),
                    };
                    labels.push((name, value));
                }
                let (series, fields) = intern(builder, &source.metric_name, &labels);
                batches
                    .push(
                        B::sample(series, fields, timestamp_ms, value),
                        timestamp_ms,
                        &mut send,
                    )
                    .map_err(bad_row)?;
            }
        }
    }
    batches.flush(&mut send).map_err(failed)?;
    Ok(batches.read)
}

/// The series and fields of a row of `metric_name` with `labels` (sorted by
/// name), an empty value being no label.
fn intern<B: SampleBuilder>(
    builder: &mut B,
    metric_name: &str,
    labels: &[(&str, String)],
) -> (B::Series, Option<B::Fields>) {
    let mut pairs: Vec<(&str, &str)> = Vec::with_capacity(labels.len() + 1);
    pairs.push(("__name__", metric_name));
    pairs.extend(
        labels
            .iter()
            .filter(|(_, value)| !value.is_empty())
            .map(|(name, value)| (*name, value.as_str())),
    );
    builder.intern(&pairs)
}

/// The batch being filled and what the file has come to so far.
struct Batches<S> {
    batch_size: usize,
    batch: Vec<S>,
    read: FileRead,
}

impl<S> Batches<S> {
    fn push(
        &mut self,
        sample: S,
        timestamp_ms: i64,
        send: &mut impl FnMut(Vec<S>) -> Result<(), String>,
    ) -> Result<(), String> {
        self.read.rows += 1;
        self.read.newest_timestamp_ms = Some(
            self.read
                .newest_timestamp_ms
                .map_or(timestamp_ms, |newest| newest.max(timestamp_ms)),
        );
        self.batch.push(sample);
        if self.batch.len() >= self.batch_size {
            self.flush(send)?;
        }
        Ok(())
    }

    fn flush(&mut self, send: &mut impl FnMut(Vec<S>) -> Result<(), String>) -> Result<(), String> {
        if self.batch.is_empty() {
            return Ok(());
        }
        send(std::mem::replace(
            &mut self.batch,
            Vec::with_capacity(self.batch_size),
        ))
    }
}

#[cfg(test)]
mod tests;
