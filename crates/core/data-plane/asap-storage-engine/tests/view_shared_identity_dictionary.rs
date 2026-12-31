//! Every window one read of a view hands the executor shares one
//! dictionary per text column, whether the window was read back from a
//! segment file or is still in memory, and whether it was stored before
//! or after a new series arrived: the executor then resolves each series
//! once per run, not once per window.

use std::sync::Arc;
use std::time::Duration;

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

/// The values array of column `index` of `batch`, a text dictionary.
fn dictionary_values(batch: &Batch, index: usize) -> asap_executor::arrow::array::ArrayRef {
    batch
        .column(index)
        .as_any()
        .downcast_ref::<DictionaryArray<UInt32Type>>()
        .unwrap()
        .values()
        .clone()
}

/// Forty one-minute windows over three segments, the view's series
/// growing from 400 to 401 at window 20, beside another view's 2,000
/// series in the same records, all evicted, then three windows appended
/// in memory: a read of all 43 hands the executor one values array per
/// text column (the series identity, `job`, `instance`), and the texts
/// written.
#[test]
fn every_window_of_a_read_shares_one_dictionary_per_text_column() {
    const STORED: i64 = 40;
    let view_series = |w: i64| if w < 20 { 400 } else { 401 };
    let dir = std::env::temp_dir().join(format!("view_shared_texts-{}", std::process::id()));
    let (_, mut views) = stored_windows(&dir, STORED, view_series, 2_000, ViewRead::Mmap);
    for w in STORED + 1..=STORED + 3 {
        let range = ((w - 1) * WIDTH_MS, w * WIDTH_MS);
        views
            .append(
                &view(VIEW),
                range,
                vec![window(range.1, "requests_total", 401)],
            )
            .unwrap();
    }
    let windows = STORED + 3;
    let read = read_range(views, windows);
    assert_eq!(read.len(), windows as usize);
    for column in [1, 2, 3] {
        let first = dictionary_values(&read[0], column);
        for (w, batch) in (1..).zip(&read) {
            assert!(
                Arc::ptr_eq(&dictionary_values(batch, column), &first),
                "window {w}, column {column}: its own dictionary"
            );
        }
        let written: Vec<Batch> = (1..=windows)
            .map(|w| window(w * WIDTH_MS, "requests_total", view_series(w)))
            .collect();
        let read: Vec<&Batch> = read.iter().collect();
        let written: Vec<&Batch> = written.iter().collect();
        assert_eq!(
            texts(&read, column),
            texts(&written, column),
            "column {column}"
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// Each column's values array, one per batch, is the same array for all.
fn assert_one_array_per_column(read: &[Batch], case: &str) {
    for column in [1, 2, 3] {
        let first = dictionary_values(&read[0], column);
        for (w, batch) in (1..).zip(read) {
            assert!(
                Arc::ptr_eq(&dictionary_values(batch, column), &first),
                "{case}: window {w}, column {column}: its own dictionary"
            );
        }
    }
}

/// Twelve windows kept in memory, each with one series more than the last,
/// so each append rebuilds the view's shared array: a read hands every
/// window over the latest array (a window keyed into an older one keeps
/// its keys), with the texts written.
#[test]
fn windows_appended_across_rebuilds_are_read_over_the_latest_array() {
    const WINDOWS: i64 = 12;
    let mut views = ViewStore::default();
    let written: Vec<Batch> = (1..=WINDOWS)
        .map(|w| window(w * WIDTH_MS, "requests_total", 100 + w as usize))
        .collect();
    for (w, batch) in (1..).zip(&written) {
        views
            .append(
                &view(VIEW),
                ((w - 1) * WIDTH_MS, w * WIDTH_MS),
                vec![batch.clone()],
            )
            .unwrap();
    }
    let read = read_range(views, WINDOWS);
    assert_one_array_per_column(&read, "in memory");
    let read: Vec<&Batch> = read.iter().collect();
    let written: Vec<&Batch> = written.iter().collect();
    for column in [1, 2, 3] {
        assert_eq!(
            texts(&read, column),
            texts(&written, column),
            "column {column}"
        );
    }
}

/// Thirty windows of 400 series stored, then the data plane restarted on
/// the view files (windows indexed, not decoded) and three windows of ten
/// series appended: the first read adds the stored windows' texts (and may
/// hand some out over their segments' dictionaries), the next shares one
/// array per column, and both read the texts a data plane that never
/// restarted reads.
#[test]
fn after_a_restart_reads_add_the_stored_texts_and_then_share_one_array() {
    const STORED: i64 = 30;
    let dir = std::env::temp_dir().join(format!("view_shared_restart-{}", std::process::id()));
    let (_, mut never_restarted) = stored_windows(&dir, STORED, |_| 400, 2_000, ViewRead::Mmap);
    let appended = |views: &mut ViewStore| {
        for w in STORED + 1..=STORED + 3 {
            let range = ((w - 1) * WIDTH_MS, w * WIDTH_MS);
            views
                .append(
                    &view(VIEW),
                    range,
                    vec![window(range.1, "requests_total", 10)],
                )
                .unwrap();
        }
    };
    appended(&mut never_restarted);
    let windows = STORED + 3;
    let expected = read_range(never_restarted, windows);

    let tier = Arc::new(ViewTier::new(
        WindowCache::new(None, None),
        ViewRead::Mmap,
        Duration::ZERO,
    ));
    let mut restarted = ViewStore::tiered(tier);
    let mut files = ViewFiles::open(&dir, 7, Duration::ZERO)
        .unwrap()
        .with_segment_ms(DEFAULT_SEGMENT_MS);
    let groups = vec![vec![(view(VIEW), schema()), (view(WIDE_VIEW), schema())]];
    let mut index = files.index(&groups).unwrap();
    for (range, location) in index.remove(&VIEW).unwrap() {
        restarted
            .append_stored(&view(VIEW), range, location, schema())
            .unwrap();
    }
    appended(&mut restarted);
    let first = read_range(restarted.clone(), windows);
    let second = read_range(restarted, windows);
    assert_one_array_per_column(&second, "the second read after the restart");
    let expected: Vec<&Batch> = expected.iter().collect();
    for read in [&first, &second] {
        let read: Vec<&Batch> = read.iter().collect();
        for column in [1, 2, 3] {
            assert_eq!(
                texts(&read, column),
                texts(&expected, column),
                "column {column}"
            );
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}
