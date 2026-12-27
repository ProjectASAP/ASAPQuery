use super::*;

/// Series as their label pairs, in the order given.
struct Pairs;

type Series = &'static [(String, String)];

impl SampleBuilder for Pairs {
    type Series = Series;
    type Sample = (Series, i64, f64);

    fn intern(&mut self, labels: &[(&str, &str)]) -> Series {
        let pairs: Vec<(String, String)> = labels
            .iter()
            .map(|(name, value)| (name.to_string(), value.to_string()))
            .collect();
        Box::leak(pairs.into_boxed_slice())
    }

    fn sample(series: Series, timestamp_ms: i64, value: f64) -> Self::Sample {
        (series, timestamp_ms, value)
    }
}

/// A file under the system's temporary directory, removed when dropped.
struct TempFile(std::path::PathBuf);

impl Drop for TempFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn file(contents: &str) -> TempFile {
    use std::sync::atomic::{AtomicUsize, Ordering};
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let path = std::env::temp_dir().join(format!(
        "file-ingest-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::write(&path, contents).unwrap();
    TempFile(path)
}

fn source(path: &TempFile, format: FileFormat, label_cols: &[&str]) -> FileSource {
    FileSource {
        path: path.0.clone(),
        format,
        metric_name: "m".to_string(),
        value_col: "v".to_string(),
        label_cols: label_cols.iter().map(|s| s.to_string()).collect(),
        batch_size: 2,
    }
}

type Row = (Vec<(String, String)>, i64, f64);

/// The rows read, and the batch sizes they came in.
fn read_rows(source: &FileSource) -> Result<(Vec<Row>, Vec<usize>, FileRead), FileIngestError> {
    let mut rows = Vec::new();
    let mut batches = Vec::new();
    let read = read_file(source, &mut Pairs, |batch| {
        batches.push(batch.len());
        rows.extend(
            batch
                .into_iter()
                .map(|(series, timestamp, value)| (series.to_vec(), timestamp, value)),
        );
        Ok(())
    })?;
    Ok((rows, batches, read))
}

fn labels(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
    pairs
        .iter()
        .map(|(name, value)| (name.to_string(), value.to_string()))
        .collect()
}

/// An H2O group-by shaped CSV without timestamps: rows at `start + i *
/// step`, label columns sorted by name, an empty value no label.
#[test]
fn csv_rows_with_synthesized_timestamps() {
    let path = file("id2,id1,v,other\nb,a,1.5,x\nc,,2,y\nd,e,-3,z\n");
    let source = source(
        &path,
        FileFormat::Csv {
            timestamps: CsvTimestamps::Synthesized {
                start_ms: 1000,
                step_ms: 15_000,
            },
        },
        &["id2", "id1"],
    );
    let (rows, batches, read) = read_rows(&source).unwrap();
    assert_eq!(
        rows,
        vec![
            (
                labels(&[("__name__", "m"), ("id1", "a"), ("id2", "b")]),
                1000,
                1.5
            ),
            (labels(&[("__name__", "m"), ("id2", "c")]), 16_000, 2.0),
            (
                labels(&[("__name__", "m"), ("id1", "e"), ("id2", "d")]),
                31_000,
                -3.0
            ),
        ]
    );
    assert_eq!(batches, vec![2, 1]);
    assert_eq!(
        read,
        FileRead {
            rows: 3,
            newest_timestamp_ms: Some(31_000)
        }
    );
}

#[test]
fn csv_rows_with_a_timestamp_column() {
    let path = file("ts,v\n5000,1\n2000,2\n");
    let source = source(
        &path,
        FileFormat::Csv {
            timestamps: CsvTimestamps::Column("ts".to_string()),
        },
        &[],
    );
    let (rows, _, read) = read_rows(&source).unwrap();
    let name = labels(&[("__name__", "m")]);
    assert_eq!(rows, vec![(name.clone(), 5000, 1.0), (name, 2000, 2.0)]);
    assert_eq!(read.newest_timestamp_ms, Some(5000));
}

#[test]
fn csv_errors_name_the_column_or_row() {
    let synthesized = FileFormat::Csv {
        timestamps: CsvTimestamps::Synthesized {
            start_ms: 0,
            step_ms: 1,
        },
    };
    let path = file("v,id1\n1,a\n");
    let error = read_rows(&source(&path, synthesized.clone(), &["id9"])).unwrap_err();
    assert!(error.0.contains("no column \"id9\""), "{error}");
    let path = file("v\n1\nx\n");
    let error = read_rows(&source(&path, synthesized, &[])).unwrap_err();
    assert!(error.0.contains("row 2: value \"x\""), "{error}");
}

/// Every sample's `__name__` is the metric name, so an empty one would name
/// no metric (Remote Write refuses an empty `__name__` the same way): the
/// read stops before the first row, and so does the first-row check.
#[test]
fn an_empty_metric_name_is_an_error() {
    let path = file("v\n1\n");
    let mut source = source(
        &path,
        FileFormat::Csv {
            timestamps: CsvTimestamps::Synthesized {
                start_ms: 0,
                step_ms: 1,
            },
        },
        &[],
    );
    source.metric_name = String::new();
    let error = read_rows(&source).unwrap_err();
    assert!(error.0.contains("empty metric name"), "{error}");
    assert_eq!(check_first_row(&source), Err(error));
}

/// A ClickBench `hits`-shaped JSON-lines file: `YYYY-MM-DD HH:MM:SS` or
/// integer timestamps, numbers as label values, blank lines skipped.
#[test]
fn json_lines() {
    let path = file(concat!(
        r#"{"EventTime": "2013-07-15 10:00:00", "OS": 2, "RegionID": "r1", "v": 1024}"#,
        "\n\n",
        r#"{"EventTime": 1373882401, "OS": true, "RegionID": "r1", "v": 0.5}"#,
        "\n",
    ));
    let format = |unit| FileFormat::JsonLines {
        timestamp_col: "EventTime".to_string(),
        timestamp_unit: unit,
    };
    let (rows, _, read) = read_rows(&source(
        &path,
        format(TimestampUnit::Seconds),
        &["RegionID", "OS"],
    ))
    .unwrap();
    assert_eq!(
        rows,
        vec![
            (
                labels(&[("__name__", "m"), ("OS", "2"), ("RegionID", "r1")]),
                1_373_882_400_000,
                1024.0
            ),
            (
                labels(&[("__name__", "m"), ("OS", "true"), ("RegionID", "r1")]),
                1_373_882_401_000,
                0.5
            ),
        ]
    );
    assert_eq!(read.rows, 2);
    let (rows, _, _) = read_rows(&source(&path, format(TimestampUnit::Millis), &[])).unwrap();
    assert_eq!(rows[1].1, 1_373_882_401);
}

#[test]
fn json_errors_name_the_row() {
    let format = FileFormat::JsonLines {
        timestamp_col: "t".to_string(),
        timestamp_unit: TimestampUnit::Seconds,
    };
    let path = file("{\"t\": 1, \"v\": 1, \"a\": \"x\"}\n{\"t\": 2, \"v\": 1}\n");
    let error = read_rows(&source(&path, format.clone(), &["a"])).unwrap_err();
    assert!(error.0.contains("row 2: no \"a\""), "{error}");
    let path = file("{\"t\": 1, \"v\": \"1\"}\n");
    let error = read_rows(&source(&path, format, &[])).unwrap_err();
    assert!(error.0.contains("row 1: \"v\" is not a number"), "{error}");
}

#[test]
fn a_send_error_stops_the_read() {
    let path = file("v\n1\n2\n3\n");
    let source = source(
        &path,
        FileFormat::Csv {
            timestamps: CsvTimestamps::Synthesized {
                start_ms: 0,
                step_ms: 1,
            },
        },
        &[],
    );
    let error = read_file(&source, &mut Pairs, |_| Err("stopped".to_string())).unwrap_err();
    assert!(error.0.contains("row 2: stopped"), "{error}");
}

#[test]
fn timestamp_units_parse_as_asapquery_names_them() {
    assert_eq!("seconds".parse(), Ok(TimestampUnit::Seconds));
    assert_eq!("millis".parse(), Ok(TimestampUnit::Millis));
    assert!("ms".parse::<TimestampUnit>().is_err());
}

#[test]
fn timestamps_past_i64_milliseconds_are_errors() {
    let path = file(&format!("{{\"t\": {}, \"v\": 1}}\n", i64::MAX / 10));
    let format = FileFormat::JsonLines {
        timestamp_col: "t".to_string(),
        timestamp_unit: TimestampUnit::Seconds,
    };
    let error = read_rows(&source(&path, format, &[])).unwrap_err();
    assert!(error.0.contains("row 1: timestamp"), "{error}");
    let path = file("v\n1\n2\n");
    let synthesized = FileFormat::Csv {
        timestamps: CsvTimestamps::Synthesized {
            start_ms: 1,
            step_ms: i64::MAX,
        },
    };
    let error = read_rows(&source(&path, synthesized, &[])).unwrap_err();
    assert!(error.0.contains("row 2: timestamp out of range"), "{error}");
}

/// `check_first_row` stops after the header and first row: a bad later row
/// passes, a missing column, a bad first row or a missing file is the
/// error the whole read stops with.
#[test]
fn check_first_row_reads_only_the_header_and_first_row() {
    let csv = FileFormat::Csv {
        timestamps: CsvTimestamps::Column("t".into()),
    };
    let later_bad = file("v,t\n1,1000\nnot-a-number,2000\n");
    assert_eq!(
        check_first_row(&source(&later_bad, csv.clone(), &[])),
        Ok(())
    );
    let empty = file("v,t\n");
    assert_eq!(check_first_row(&source(&empty, csv.clone(), &[])), Ok(()));
    for contents in ["x,t\n1,1000\n", "v,t\nnot-a-number,1000\n"] {
        let bad = file(contents);
        let source = source(&bad, csv.clone(), &[]);
        assert_eq!(
            check_first_row(&source),
            read_rows(&source).map(drop),
            "{contents:?}"
        );
        assert!(check_first_row(&source).is_err(), "{contents:?}");
    }
    let mut missing = source(&later_bad, csv, &[]);
    missing.path = missing.path.with_extension("missing");
    assert!(check_first_row(&missing).is_err());
}
