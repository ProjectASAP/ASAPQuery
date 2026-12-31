//! A read of a long range of cold view windows: one series, one day of
//! one-minute windows written to view files (15-minute segments, the older
//! ones advised cold), every window evicted from the cache, then read
//! back as one range.

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use asap_executor::arrow::array::{Array, DictionaryArray, StringArray};
use asap_executor::arrow::compute::{cast, concat};
use asap_executor::arrow::datatypes::{DataType as ArrowType, UInt32Type};
use asap_executor::planner::ir::schema::{DataType, Field, Schema, PROMQL_SERIES_IDENTITY};
use asap_executor::planner::plan::materialized_view::{MaterializedView, STATE_FORMAT_VERSION};
use asap_executor::runtime::{Limits, RunContext, Scope};
use asap_executor::sources::{DataStore, MaterializedViewRequest};
use asap_executor::values::Value;
use asap_executor::Batch;
use asap_storage_engine::test_support::{ViewFiles, ViewStoreTesting, WindowSlotTesting};
use asap_storage_engine::{
    Snapshot, ViewRead, ViewStore, ViewTier, WindowCache, DEFAULT_SEGMENT_MS,
};
use futures::StreamExt;

const WIDTH_MS: i64 = 60_000;
const VIEW: usize = 1;
/// Another view of the same refresh group, so in the same records: wide.
const WIDE_VIEW: usize = 2;

fn schema() -> Arc<Schema> {
    Arc::new(Schema::with_time_index(
        vec![
            Field::plain("ts", DataType::Timestamp, false),
            Field::plain(PROMQL_SERIES_IDENTITY, DataType::Utf8, false),
            Field::plain("job", DataType::Utf8, false),
            Field::plain("instance", DataType::Utf8, false),
            Field::plain("value", DataType::Float64, false),
        ],
        0,
        vec![],
    ))
}

/// `series` series' rows of the window ending `end_ms`, of metric `name`.
fn window(end_ms: i64, name: &str, series: usize) -> Batch {
    let rows = (0..series)
        .map(|s| {
            let (job, instance) = (format!("job-{}", s % 50), format!("host-{s}:9100"));
            vec![
                Value::Timestamp(end_ms),
                Value::Utf8(
                    format!(r#"{{"__name__":"{name}","instance":"{instance}","job":"{job}"}}"#)
                        .into(),
                ),
                Value::Utf8(job.into()),
                Value::Utf8(instance.into()),
                Value::Float64(end_ms as f64),
            ]
        })
        .collect();
    Batch::try_new(schema(), rows).unwrap()
}

fn view(node_id: usize) -> MaterializedView {
    serde_json::from_value(serde_json::json!({
        "node_id": node_id,
        "refresh": "on_first_read",
        "plan_id": "test-plan",
        "view_state_key": {"definition_id": "test-view",
            "state_format_version": STATE_FORMAT_VERSION, "window": null,
            "logical_properties": {"parameters": null}},
        "coverage": {"definition_id": "test-view", "selection": []},
        "inputs": {"materialized_views": []},
        "retention_ms": 100_000_000_000i64,
    }))
    .unwrap()
}

/// `windows` one-minute windows of [`VIEW`], window `w` (from 1) of
/// `view_series(w)` series, each written with `wide_series` series of
/// [`WIDE_VIEW`] to files in `dir`, and evicted from the cache.
fn stored_windows(
    dir: &std::path::Path,
    windows: i64,
    view_series: impl Fn(i64) -> usize,
    wide_series: usize,
    how: ViewRead,
) -> (Arc<ViewTier>, ViewStore) {
    let _ = std::fs::remove_dir_all(dir);
    let tier = Arc::new(ViewTier::new(
        WindowCache::new(None, None),
        how,
        Duration::ZERO,
    ));
    let mut views = ViewStore::tiered(tier.clone());
    let mut files = ViewFiles::open(dir, 7, Duration::ZERO)
        .unwrap()
        .with_segment_ms(DEFAULT_SEGMENT_MS);
    for w in 1..=windows {
        let range = ((w - 1) * WIDTH_MS, w * WIDTH_MS);
        let narrow = window(range.1, "requests_total", view_series(w));
        let wide = window(range.1, "cpu_seconds_total", wide_series);
        views
            .append(&view(VIEW), range, vec![narrow.clone()])
            .unwrap();
        views
            .append(&view(WIDE_VIEW), range, vec![wide.clone()])
            .unwrap();
        let written = files
            .append(0, range, &[(VIEW, &[narrow]), (WIDE_VIEW, &[wide])], 0)
            .unwrap();
        for (view, location) in written.locations {
            views.slot(view, range.1).unwrap().stored(location);
        }
    }
    files.seal(0).unwrap();
    tier.cache.set_target_bytes(Some(0));
    tier.cache.set_target_bytes(None);
    assert_eq!(tier.cache.stats().entries, 0);
    (tier, views)
}

/// Reads `(0, windows * WIDTH_MS]` of [`VIEW`]; returns its batches.
fn read_range(views: ViewStore, windows: i64) -> Vec<Batch> {
    let store = Snapshot::new(Default::default(), Arc::new(views));
    let schema = schema();
    let request = MaterializedViewRequest {
        time_range_ms: (0, windows * WIDTH_MS),
        schema: &schema,
    };
    let context = RunContext::new(
        Scope::Query {
            evaluation_time_ms: windows * WIDTH_MS,
        },
        Limits::default(),
    )
    .unwrap();
    futures::executor::block_on(async {
        let mut stream = store
            .read_materialized_view(&view(VIEW), &request, context)
            .unwrap();
        let mut batches = Vec::new();
        while let Some(batch) = stream.next().await {
            batches.push(batch.unwrap());
        }
        batches
    })
}

fn rows(batches: &[Batch]) -> usize {
    batches.iter().map(Batch::num_rows).sum()
}

/// Column `index` of `batches`, concatenated, as plain texts.
fn texts(batches: &[&Batch], index: usize) -> Vec<String> {
    let columns: Vec<&dyn Array> = batches.iter().map(|b| b.column(index).as_ref()).collect();
    let column = cast(&concat(&columns).unwrap(), &ArrowType::Utf8).unwrap();
    let column = column.as_any().downcast_ref::<StringArray>().unwrap();
    column
        .iter()
        .map(|text| text.unwrap().to_string())
        .collect()
}

/// A read whose windows alternate between one series (decoded into
/// dictionaries of their own texts) and 400 series (decoded over the
/// segment's, which also hold another view's 2,000 series) reads back
/// the texts written: every row's identity and labels, per window and
/// with the windows concatenated. The read hands both kinds of window out
/// over the view's shared texts (its 400 series), so the decode path is
/// not seen here.
#[test]
fn own_and_shared_dictionaries_read_back_the_written_texts() {
    const WINDOWS: i64 = 30;
    let view_series = |w: i64| if w % 2 == 1 { 1 } else { 400 };
    let dir = std::env::temp_dir().join(format!("view_cold_mixed-{}", std::process::id()));
    let (_, views) = stored_windows(&dir, WINDOWS, view_series, 2_000, ViewRead::Mmap);
    let read = read_range(views, WINDOWS);
    assert_eq!(read.len(), WINDOWS as usize);
    let written: Vec<Batch> = (1..=WINDOWS)
        .map(|w| window(w * WIDTH_MS, "requests_total", view_series(w)))
        .collect();
    // The series identity, then the `job` and `instance` labels.
    let identity = 1;
    for (w, (read, written)) in (1..).zip(read.iter().zip(&written)) {
        // Whether read into dictionaries of their own texts or sharing the
        // segment's, a read hands out the view's shared texts: its 400
        // series, not the segment's other view's.
        let values = read
            .column(identity)
            .as_any()
            .downcast_ref::<DictionaryArray<UInt32Type>>()
            .unwrap()
            .values()
            .len();
        assert_eq!(values, 400, "window {w}");
        for column in [identity, 2, 3] {
            assert_eq!(
                texts(&[read], column),
                texts(&[written], column),
                "window {w}"
            );
        }
    }
    let read: Vec<&Batch> = read.iter().collect();
    let written: Vec<&Batch> = written.iter().collect();
    for column in [identity, 2, 3] {
        assert_eq!(texts(&read, column), texts(&written, column));
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// The bytes a cold read of `WINDOWS` windows of one series adds (the
/// windows' cache charge and their segments' text dictionaries) when its
/// records hold another view's `wide_series` series.
fn bytes_added_by_a_cold_read(wide_series: usize) -> usize {
    const WINDOWS: i64 = 30;
    let dir = std::env::temp_dir().join(format!(
        "view_cold_narrow-{}-{wide_series}",
        std::process::id()
    ));
    let (tier, views) = stored_windows(&dir, WINDOWS, |_| 1, wide_series, ViewRead::Mmap);
    let bytes_before = views.bytes();
    assert_eq!(rows(&read_range(views.clone(), WINDOWS)), WINDOWS as usize);
    assert_eq!(tier.cold_reads.load(Ordering::Relaxed), WINDOWS as u64);
    let bytes_added = views.bytes() - bytes_before;
    println!("{WINDOWS} windows of one series read cold beside {wide_series} series: {bytes_added} B added");
    let _ = std::fs::remove_dir_all(&dir);
    bytes_added
}

/// A cold read of a one-series view builds text dictionaries of its own
/// series, not of every series its segments hold: what it adds does not
/// grow with another view's series in the same records (ten times as
/// many here).
#[test]
fn a_cold_read_of_one_series_builds_no_dictionary_of_the_segments_other_series() {
    let beside_few = bytes_added_by_a_cold_read(200);
    let beside_many = bytes_added_by_a_cold_read(2_000);
    assert!(
        beside_many <= beside_few * 5 / 4,
        "{beside_many} B added beside 2,000 other series vs {beside_few} B beside 200"
    );
}

/// Times a cold read of one day of one series' one-minute windows, whose
/// records hold another view's `WIDE_SERIES` series. Run with
/// `--ignored --nocapture`.
#[test]
#[ignore = "a measurement"]
fn time_a_cold_read_of_one_day() {
    const WINDOWS: i64 = 1_440;
    for wide_series in [0, 2_000, 10_000] {
        let how = ViewRead::Mmap;
        let dir = std::env::temp_dir().join(format!("view_cold_range-{}", std::process::id()));
        let (tier, views) = stored_windows(&dir, WINDOWS, |_| 1, wide_series, how);
        let start = Instant::now();
        let rows = rows(&read_range(views.clone(), WINDOWS));
        let first = start.elapsed();
        assert_eq!(rows, WINDOWS as usize);
        let start = Instant::now();
        read_range(views, WINDOWS);
        let second = start.elapsed();
        println!(
            "{how:?}, {wide_series} other series: {WINDOWS} windows, first read {first:?} ({} cold reads), second {second:?}",
            tier.cold_reads.load(Ordering::Relaxed)
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
