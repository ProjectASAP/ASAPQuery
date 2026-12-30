//! Rows with fields ([`RawSample::fields`]): a table's rows stored with
//! `job` as their series' label and `instance` as a field read as the same
//! rows stored with both as labels.

use super::*;
use asap_executor::planner::ir::scalar::expr_ir::ScalarValue;
use asap_executor::planner::ir::scalar::ScalarExpr;
use asap_executor::planner::ir::schema::Field;

use crate::series_ids::intern_pairs;

const TABLE: &str = "t_row_fields";
const PANE_MS: i64 = 5_000;
const JOB: usize = 1;
const INSTANCE: usize = 2;

/// `(ts, job, instance, value)`.
fn schema() -> Arc<Schema> {
    Arc::new(Schema::with_time_index(
        vec![
            Field::plain("ts", DataType::Timestamp, false),
            Field::plain("job", DataType::Utf8, false),
            Field::plain("instance", DataType::Utf8, false),
            Field::plain("value", DataType::Float64, false),
        ],
        0,
        vec![],
    ))
}

#[derive(Debug, Clone)]
struct Row {
    job: &'static str,
    instance: &'static str,
    time: i64,
    value: f64,
}

/// Rows every 300 ms over 30 s, in requests of 2 s: job `a` with instances
/// `i0` to `i2` and job `b` with `i3`, a row without an instance, and `i5`
/// from 20 s on only. A request's jobs interleave, and every instance has a
/// row at the same time.
fn requests() -> Vec<Vec<Row>> {
    let mut requests: Vec<Vec<Row>> = Vec::new();
    for time in (0..30_000).step_by(300) {
        if time % 2_000 < 300 {
            requests.push(Vec::new());
        }
        for (i, instance) in ["i0", "i1", "i2", "i3", "", "i5"].into_iter().enumerate() {
            if instance == "i5" && time < 20_000 {
                continue;
            }
            requests.last_mut().unwrap().push(Row {
                job: if i < 3 { "a" } else { "b" },
                instance,
                time,
                value: (time / 300 * 10) as f64 + i as f64,
            });
        }
    }
    requests
}

/// `row` with both columns labels of its series.
fn as_labels(row: &Row) -> RawSample {
    RawSample {
        labels: intern_pairs(&[
            ("__name__", TABLE),
            ("instance", row.instance),
            ("job", row.job),
        ]),
        timestamp_ms: row.time,
        value: row.value,
        fields: None,
    }
}

/// `row` with `job` its series' label and `instance` a field.
fn as_fields(row: &Row) -> RawSample {
    RawSample {
        labels: intern_pairs(&[("__name__", TABLE), ("job", row.job)]),
        timestamp_ms: row.time,
        value: row.value,
        fields: RowFields::new(&[("instance", row.instance)]),
    }
}

fn append(raw: &mut RawData, rows: &[Row], sample: fn(&Row) -> RawSample) {
    raw.append(&rows.iter().map(sample).collect::<Vec<_>>());
}

fn stored(requests: &[Vec<Row>], sample: fn(&Row) -> RawSample) -> RawData {
    let mut raw = RawData::for_metrics(&[TABLE.to_string()], PANE_MS);
    for request in requests {
        append(&mut raw, request, sample);
    }
    raw
}

fn sorted(rows: impl IntoIterator<Item = Vec<Value>>) -> Vec<String> {
    let mut rows: Vec<String> = rows.into_iter().map(|row| format!("{row:?}")).collect();
    rows.sort();
    rows
}

/// What a read of `rows` in `range` returns.
fn expected<'a>(rows: impl IntoIterator<Item = &'a Row>, range: Option<(i64, i64)>) -> Vec<String> {
    sorted(
        rows.into_iter()
            .filter(|row| range.is_none_or(|(start, end)| start < row.time && row.time <= end))
            .map(|row| {
                vec![
                    Value::Timestamp(row.time),
                    Value::Utf8(row.job.into()),
                    Value::Utf8(row.instance.into()),
                    Value::Float64(row.value),
                ]
            }),
    )
}

/// A read's batches and the rows in its time range.
fn read(
    raw: &RawData,
    range: Option<(i64, i64)>,
    predicates: &[ScalarExpr<()>],
    reads: Option<&RawReads>,
) -> (Vec<Batch>, u64) {
    let schema = schema();
    let request = RawDataRequest {
        time_range_ms: range,
        schema: &schema,
        predicates,
    };
    let selection = SelectedSeries::of(&request, reads);
    let read = raw
        .read_counted(TABLE, &request, reads, None, selection.as_ref())
        .unwrap();
    (read.batches, read.rows_in_time_range)
}

fn rows_of(batches: &[Batch]) -> Vec<String> {
    sorted(batches.iter().flat_map(Batch::to_rows))
}

/// `column IN (values)`.
fn is_in(column: usize, values: &[&str]) -> ScalarExpr<()> {
    ScalarExpr::InList {
        expr: Box::new(ScalarExpr::Column(column)),
        list: values
            .iter()
            .map(|value| ScalarExpr::Literal(ScalarValue::Utf8((*value).into())))
            .collect(),
        negated: false,
    }
}

/// Ranges within a pane, across panes and unbounded, before and after the
/// panes are sealed, with and without shared conversions: the rows are
/// those of the label layout, each with its own field value.
#[test]
fn rows_with_fields_read_as_the_label_layout() {
    let requests = requests();
    let mut labels = stored(&requests, as_labels);
    let mut fields = stored(&requests, as_fields);
    for sealed in [false, true] {
        if sealed {
            labels.seal_through(20_000);
            fields.seal_through(20_000);
        }
        let shared = RawReads::default();
        for range in [
            None,
            Some((5_000, 10_000)),
            Some((4_000, 4_242)),
            Some((2_100, 27_001)),
        ] {
            for reads in [None, Some(&shared), Some(&shared)] {
                let what = format!("{range:?}, sealed {sealed}, shared {}", reads.is_some());
                let expected = expected(requests.iter().flatten(), range);
                assert_eq!(
                    rows_of(&read(&labels, range, &[], reads).0),
                    expected,
                    "labels, {what}"
                );
                assert_eq!(
                    rows_of(&read(&fields, range, &[], reads).0),
                    expected,
                    "fields, {what}"
                );
            }
        }
    }
}

/// A late request makes its pane unsorted: read before and after the seal,
/// the pane holds every row with its own field value, in time order.
#[test]
fn a_late_row_with_fields_is_merged_in_time_order() {
    let mut all = requests();
    let late = vec![
        Row {
            job: "a",
            instance: "i9",
            time: 6_100,
            value: -1.0,
        },
        Row {
            job: "a",
            instance: "",
            time: 5_100,
            value: -2.0,
        },
    ];
    let mut raw = stored(&all, as_fields);
    raw.seal_through(10_000);
    append(&mut raw, &late, as_fields);
    all.push(late);
    let range = Some((5_000, 10_000));
    for sealed in [false, true] {
        if sealed {
            raw.seal_through(15_000);
        }
        let (batches, _) = read(&raw, range, &[], None);
        assert_eq!(
            rows_of(&batches),
            expected(all.iter().flatten(), range),
            "sealed {sealed}"
        );
        let [batch] = &batches[..] else {
            panic!("one chunk a pane, not {}", batches.len());
        };
        let times: Vec<Value> = batch
            .to_rows()
            .into_iter()
            .map(|row| row[0].clone())
            .collect();
        assert!(
            times.windows(2).all(|pair| match pair {
                [Value::Timestamp(a), Value::Timestamp(b)] => a <= b,
                _ => false,
            }),
            "sealed {sealed}: {times:?}"
        );
    }
}

/// The columns that hold fields count in the raw data's running total from
/// the append on: it equals a walk over the chunks after each append, seal
/// and eviction, and a read changes nothing.
#[test]
fn field_columns_count_in_the_bytes_when_built() {
    let walked = |raw: &RawData| raw.chunks().map(|chunk| chunk.bytes()).sum::<usize>();
    let requests = requests();
    let mut raw = stored(&[], as_fields);
    for request in &requests {
        append(&mut raw, request, as_fields);
        assert_eq!(raw.bytes(), walked(&raw));
    }
    let field_bytes: usize = raw
        .chunks()
        .flat_map(|chunk| &chunk.fields)
        .map(|(_, column)| column.get_array_memory_size())
        .sum();
    // The same rows without the field take exactly that much less.
    let bare: Vec<Vec<Row>> = requests
        .iter()
        .map(|rows| {
            let bare = |row: &Row| Row {
                instance: "",
                ..row.clone()
            };
            rows.iter().map(bare).collect()
        })
        .collect();
    assert_eq!(raw.bytes(), stored(&bare, as_fields).bytes() + field_bytes);
    let before = raw.bytes();
    read(&raw, None, &[], None);
    assert_eq!(raw.bytes(), before);
    raw.seal_through(30_000);
    assert_eq!(raw.bytes(), walked(&raw));
    raw.evict_through(TABLE, 30_000);
    assert_eq!(raw.bytes(), 0);
}

/// Panes whose rows have fields are never taken to be compressed, however
/// many samples per series they hold; the same rows as labels are.
#[test]
fn rows_with_fields_are_never_compressed() {
    let requests = requests();
    let mut labels = stored(&requests, as_labels);
    let mut fields = stored(&requests, as_fields);
    labels.seal_through(20_000);
    fields.seal_through(20_000);
    assert!(labels
        .panes_to_compress_in_blocks_of(TABLE, 20_000, 1)
        .is_some());
    assert!(fields
        .panes_to_compress_in_blocks_of(TABLE, 20_000, 1)
        .is_none());
    assert!(fields.panes_to_compress(TABLE, 20_000).is_none());
}

/// A compressed block refuses rows with fields rather than dropping them.
#[test]
#[should_panic(expected = "would lose its rows' fields")]
fn a_compressed_block_refuses_rows_with_fields() {
    let mut raw = stored(&requests(), as_fields);
    raw.seal_through(PANE_MS);
    let pane = raw.by_metric[TABLE].panes[&PANE_MS].clone();
    CompressedBlock::new(&[(PANE_MS, pane)]);
}

/// A predicate on a series label selects series, one on a field rows, and
/// both together their intersection. A chunk with none of a field's values
/// gives no batch. The rows in the time range are counted before.
#[test]
fn predicates_select_by_series_label_and_by_field() {
    let requests = requests();
    let mut raw = stored(&requests, as_fields);
    raw.seal_through(30_000);
    let all = || requests.iter().flatten();
    type Keeps = fn(&&Row) -> bool;
    let cases: [(&[ScalarExpr<()>], Keeps, usize); 7] = [
        (&[is_in(JOB, &["a"])], |row| row.job == "a", 7),
        // `i5` starts at 20.1 s: in the last two panes.
        (&[is_in(INSTANCE, &["i5"])], |row| row.instance == "i5", 2),
        (
            &[is_in(JOB, &["a"]), is_in(INSTANCE, &["i1", "i3"])],
            |row| row.instance == "i1",
            7,
        ),
        // A row without the field reads `''`.
        (&[is_in(INSTANCE, &[""])], |row| row.instance.is_empty(), 7),
        (&[is_in(INSTANCE, &["i9"])], |_| false, 0),
        (&[is_in(JOB, &["c"])], |_| false, 0),
        (
            &[is_in(INSTANCE, &["", "i0", "i1", "i2", "i3", "i5"])],
            |_| true,
            7,
        ),
    ];
    let shared = RawReads::default();
    for (predicates, keeps, chunks) in cases {
        for reads in [None, Some(&shared), Some(&shared)] {
            let (batches, in_range) = read(&raw, None, predicates, reads);
            let rows = expected(all().filter(keeps), None);
            assert_eq!(rows_of(&batches), rows, "{predicates:?}");
            assert_eq!(batches.len(), chunks, "{predicates:?}");
            assert_eq!(in_range as usize, all().count(), "{predicates:?}");
        }
    }
    // A chunk no row of which has the field: every row reads `''`.
    let bare = [Row {
        job: "b",
        instance: "",
        time: 1_000,
        value: 1.0,
    }];
    let raw = stored(&[bare.to_vec()], as_fields);
    assert_eq!(read(&raw, None, &[is_in(INSTANCE, &[""])], None).0.len(), 1);
    assert!(read(&raw, None, &[is_in(INSTANCE, &["i1"])], None)
        .0
        .is_empty());
}

/// A row read back from its pane has the row id it was sent with: open,
/// sealed, and where some rows have no field.
#[test]
fn stored_rows_keep_their_row_ids() {
    let requests = requests();
    let mut raw = stored(&requests, as_fields);
    let mut sent: Vec<(u64, i64)> = requests
        .iter()
        .flatten()
        .map(as_fields)
        .filter(|sample| window_end(sample.timestamp_ms, PANE_MS) == PANE_MS)
        .map(|sample| (sample.row_id(), sample.timestamp_ms))
        .collect();
    sent.sort_unstable();
    for sealed in [false, true] {
        if sealed {
            raw.seal_through(PANE_MS);
        }
        let mut kept = raw.sample_times(TABLE, PANE_MS);
        kept.sort_unstable();
        assert_eq!(kept, sent, "sealed {sealed}");
    }
    sent.dedup();
    assert_eq!(sent.len(), raw.sample_times(TABLE, PANE_MS).len());
}
