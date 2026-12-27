//! Stored tumbling windows are immutable states the store holds and shares: a query
//! that reads them is not charged for those states again, only for what it
//! allocates. A merge over them still charges the states it creates.
use asap_executor::arrow::array::{DictionaryArray, UInt32Array};
use asap_executor::arrow::datatypes::UInt32Type;
use asap_executor::operators::{Operator, SortKey};
use asap_executor::plan::PhysicalDAG;
use asap_executor::planner::ir::schema::{DataType, Field, FieldDataType, Schema};
use asap_executor::planner::summary_type::{SketchAlgorithm, SketchParams};
use asap_executor::runtime::{Limits, RunContext, Scope};
use asap_executor::values::{Batch, BatchColumn};
use asap_executor::{Error, StateColumnUpdater};
use futures::{executor::block_on, StreamExt};
use planner_types::ir::Slot;
use planner_types::stages::Lifetime;
use std::sync::Arc;

const SERIES: u32 = 1_000;
const TUMBLING_WINDOW_COUNT: usize = 12;
/// Samples per state: past 1,024 a k = 200 KLL holds its whole item buffer.
const SAMPLES: u32 = 1_100;

/// One tumbling window of `SERIES` KLL states (k = 200, about 11 kB charged each, so
/// about 11 MB per tumbling window), keyed by series.
fn tumbling_window() -> (Arc<Schema>, Batch) {
    tumbling_window_of(SERIES)
}

/// One tumbling window of `series` KLL states (k = 200), keyed by series.
fn tumbling_window_of(series_count: u32) -> (Arc<Schema>, Batch) {
    let family = FieldDataType::Sketch(SketchAlgorithm::KLL);
    let schema = Arc::new(Schema {
        fields: vec![
            Field {
                name: "series".into(),
                dtype: FieldDataType::Plain(DataType::Utf8),
                nullable: false,
            },
            Field {
                name: "state".into(),
                dtype: family.clone(),
                nullable: false,
            },
        ],
        time_index: None,
        unique_keys: vec![],
        closed: false,
    });
    let mut updater =
        StateColumnUpdater::new(&family, Some(&SketchParams::Kll { k: 200 })).unwrap();
    updater.ensure_groups(series_count as usize).unwrap();
    for series in 0..series_count {
        for sample in 0..SAMPLES {
            updater
                .update(series, f64::from(series) + f64::from(sample), 0)
                .unwrap();
        }
    }
    let names = (0..series_count)
        .map(|series| format!("s{series}"))
        .collect::<Vec<_>>();
    let series: DictionaryArray<UInt32Type> = names.iter().map(String::as_str).collect();
    let batch = Batch::try_from_columns(
        schema.clone(),
        vec![
            BatchColumn::Plain(Arc::new(series)),
            BatchColumn::States {
                indices: UInt32Array::from_iter_values(0..series_count),
                states: Arc::new(updater.seal()),
            },
        ],
    )
    .unwrap();
    (schema, batch)
}

/// Merges `TUMBLING_WINDOW_COUNT` copies of one stored tumbling window per series under `max_bytes`.
fn merge_stored_tumbling_windows(max_bytes: usize) -> Result<usize, Error> {
    let (schema, tumbling_window) = tumbling_window();
    let mut dag = PhysicalDAG::default();
    dag.add(
        0,
        vec![],
        Operator::source(schema.clone(), vec![tumbling_window; TUMBLING_WINDOW_COUNT]).unwrap(),
        Lifetime::None,
    )
    .unwrap();
    dag.add(
        1,
        vec![0],
        Operator::summary_merge(schema, 1, vec![0]).unwrap(),
        Lifetime::None,
    )
    .unwrap();
    let context = RunContext::new(
        Scope::Query {
            evaluation_time_ms: 0,
        },
        Limits { max_bytes },
    )
    .unwrap();
    block_on(async {
        let mut output = dag.execute(&[1], context).unwrap().remove(0);
        let mut rows = 0;
        while let Some(batch) = output.next().await {
            rows += batch?.num_rows();
        }
        Ok(rows)
    })
}

// Twelve stored tumbling windows hold about 130 MB of states, which charging them per
// read would put far past a 32 MiB limit. The merge allocates one state per
// series (about 11 MB), so it fits.
#[test]
fn reading_stored_tumbling_windows_does_not_charge_their_states() {
    assert_eq!(
        merge_stored_tumbling_windows(32 << 20).unwrap(),
        SERIES as usize
    );
}

// The merged states themselves (one KLL per series, about 3.5 MB) do not
// fit in 2 MiB. (The merge folds its input batch by batch, so it holds one
// tumbling window's batch at a time, not all twelve.)
#[test]
fn a_merge_that_allocates_past_the_limit_still_fails() {
    assert!(matches!(
        merge_stored_tumbling_windows(2 << 20),
        Err(Error::MemoryLimit)
    ));
}

// A Limit keeping 49% of a stored tumbling window of 2,000 KLLs (about 21 MB of
// states) compacts its state column, and the compacted column shares the
// stored sketches by pointer: under an 8 MiB limit it is charged for the
// pointers, not the sketches. Keeping 51% (no compaction) fits too.
#[test]
fn compacting_a_stored_tumbling_window_does_not_charge_its_shared_sketches() {
    for kept in [980, 1_020] {
        let (schema, tumbling_window) = tumbling_window_of(2_000);
        let mut dag = PhysicalDAG::default();
        dag.add(
            0,
            vec![],
            Operator::source(schema.clone(), vec![tumbling_window]).unwrap(),
            Lifetime::None,
        )
        .unwrap();
        dag.add(
            1,
            vec![0],
            Operator::limit(schema, kept, 0, vec![]).unwrap(),
            Lifetime::None,
        )
        .unwrap();
        let context = RunContext::new(
            Scope::Query {
                evaluation_time_ms: 0,
            },
            Limits { max_bytes: 8 << 20 },
        )
        .unwrap();
        let rows = block_on(async {
            let mut output = dag.execute(&[1], context).unwrap().remove(0);
            let mut rows = 0;
            while let Some(batch) = output.next().await {
                rows += batch?.num_rows();
            }
            Ok::<_, Error>(rows)
        });
        assert_eq!(rows.unwrap(), kept as usize, "keeping {kept} rows");
    }
}

// topk over several tumbling windows: a Sort concatenates two stored tumbling windows of 1,000
// KLLs (about 21 MB of states), then a Limit keeps 49% and compacts the
// concatenated column. Both derivations share the stored sketches by
// pointer, so the run fits in 8 MiB.
#[test]
fn sorting_then_limiting_stored_tumbling_windows_does_not_charge_their_sketches() {
    let (schema, first) = tumbling_window_of(SERIES);
    let (_, second) = tumbling_window_of(SERIES);
    let mut dag = PhysicalDAG::default();
    dag.add(
        0,
        vec![],
        Operator::source(schema.clone(), vec![first, second]).unwrap(),
        Lifetime::None,
    )
    .unwrap();
    let key = SortKey {
        column: 0,
        descending: false,
        nulls_first: false,
    };
    dag.add(
        1,
        vec![0],
        Operator::sort(schema.clone(), vec![key], vec![], None).unwrap(),
        Lifetime::None,
    )
    .unwrap();
    dag.add(
        2,
        vec![1],
        Operator::limit(schema, 980, 0, vec![]).unwrap(),
        Lifetime::None,
    )
    .unwrap();
    let context = RunContext::new(
        Scope::Query {
            evaluation_time_ms: 0,
        },
        Limits { max_bytes: 8 << 20 },
    )
    .unwrap();
    let rows = block_on(async {
        let mut output = dag.execute(&[2], context).unwrap().remove(0);
        let mut rows = 0;
        while let Some(batch) = output.next().await {
            rows += batch?.num_rows();
        }
        Ok::<_, Error>(rows)
    });
    assert_eq!(rows.unwrap(), 980);
}

// A merge over one stored tumbling window of 2,000 KLLs (about 21 MB of states), one
// state per series: every state passes through unchanged, shared by
// pointer, so the merge fits in 8 MiB.
#[test]
fn a_merge_passing_stored_states_through_does_not_charge_them() {
    let (schema, tumbling_window) = tumbling_window_of(2_000);
    let mut dag = PhysicalDAG::default();
    dag.add(
        0,
        vec![],
        Operator::source(schema.clone(), vec![tumbling_window]).unwrap(),
        Lifetime::None,
    )
    .unwrap();
    dag.add(
        1,
        vec![0],
        Operator::summary_merge(schema, 1, vec![0]).unwrap(),
        Lifetime::None,
    )
    .unwrap();
    let context = RunContext::new(
        Scope::Query {
            evaluation_time_ms: 0,
        },
        Limits { max_bytes: 8 << 20 },
    )
    .unwrap();
    let rows = block_on(async {
        let mut output = dag.execute(&[1], context).unwrap().remove(0);
        let mut rows = 0;
        while let Some(batch) = output.next().await {
            rows += batch?.num_rows();
        }
        Ok::<_, Error>(rows)
    });
    assert_eq!(rows.unwrap(), 2_000);
}

/// A deployment's own data store (not `InMemoryDataStore`): returns its
/// stored tumbling windows for every materialized view read.
struct StoredTumblingWindows {
    tumbling_windows: Vec<Batch>,
}
impl asap_executor::sources::DataStore for StoredTumblingWindows {
    fn read_raw_data(
        &self,
        source: &asap_executor::planner::ir::operator::Source,
        _: &asap_executor::sources::RawDataRequest,
        _: RunContext,
    ) -> Result<asap_executor::runtime::OutputStream<'_, Batch>, Error> {
        Err(Error::Invalid(format!("no raw data {source:?}")))
    }
    fn read_materialized_view(
        &self,
        _: &asap_executor::planner::plan::materialized_view::MaterializedView,
        _: &asap_executor::sources::MaterializedViewRequest,
        _: RunContext,
    ) -> Result<asap_executor::runtime::OutputStream<'_, Batch>, Error> {
        Ok(futures::stream::iter(self.tumbling_windows.clone().into_iter().map(Ok)).boxed_local())
    }
}

/// `SummaryMerge` (node 1) over the materialized view of a tumbling window (node 0):
/// the tumbling window's KLLs per series, built over a minute of raw samples of
/// `latency` (`Scan` node 2, `TimeRange` node 3).
fn merge_over_a_stored_tumbling_window(
    schema: &Schema,
) -> asap_executor::planner::plan::physical_asap_dag::PhysicalASAPDAG {
    use asap_executor::planner::ir::operator::{GroupKeys, Reduction, Source};
    use asap_executor::planner::ir::properties::ExecutionDataState;
    use asap_executor::planner::ir::scalar::ColumnRef;
    use asap_executor::planner::ir::{ASAPOp, NonASAPOp, TimeRangeKind};
    use asap_executor::planner::plan::physical_asap_dag::{
        EdgeRole, GroupingEdgeCompatibility, PhysicalASAPDAG, PhysicalASAPDAGEdge,
        PhysicalASAPDAGNode, PhysicalASAPOperatorPayload as Payload, WindowEdgeCompatibility,
    };
    use asap_executor::planner::summary_type::SummaryUpdate;
    let samples = Schema::with_time_index(
        vec![
            Field::plain("series", DataType::Utf8, false),
            Field::plain("ts", DataType::Timestamp, false),
            Field::plain("value", DataType::Float64, false),
        ],
        1,
        vec![],
    );
    let node = |id, payload, output_schema: &Schema, output_state| PhysicalASAPDAGNode {
        id,
        payload,
        output_schema: output_schema.clone(),
        output_state,
        lifetime: Default::default(),
        parameters: None,
        retention_ms: None,
        selected_physical_candidate: None,
        view_coverage: None,
    };
    let nodes = vec![
        node(
            0,
            Payload::ASAP(ASAPOp::SummaryAgg {
                child: 3,
                summary_type: schema.fields[1].dtype.clone(),
                input: SummaryUpdate::column(ColumnRef::SampleValue),
                reduction: Reduction::Reduce(GroupKeys::by(vec![0])),
                filter: None,
            }),
            schema,
            ExecutionDataState::INGESTION_SUMMARY,
        ),
        node(
            1,
            Payload::ASAP(ASAPOp::SummaryMerge {
                children: vec![0],
                group_by: None,
            }),
            schema,
            ExecutionDataState::INGESTION_SUMMARY,
        ),
        node(
            2,
            Payload::NonASAP(NonASAPOp::Scan {
                source: Source::TimeSeries {
                    metric: "latency".into(),
                },
                schema: samples.clone(),
                predicates: vec![],
            }),
            &samples,
            ExecutionDataState::QUERY_ROWS,
        ),
        node(
            3,
            Payload::NonASAP(NonASAPOp::TimeRange {
                range: Slot::Value(std::time::Duration::from_secs(60)),
                kind: TimeRangeKind::Range,
                child: 2,
            }),
            &samples,
            ExecutionDataState::QUERY_ROWS,
        ),
    ];
    let edges = [(2, 3), (3, 0), (0, 1)]
        .into_iter()
        .map(|(producer, consumer): (usize, usize)| {
            PhysicalASAPDAGEdge::new(
                producer,
                consumer,
                EdgeRole::Input,
                nodes[producer].output_schema.clone(),
                nodes[producer].output_state,
                GroupingEdgeCompatibility::NotApplicable,
                WindowEdgeCompatibility::NotApplicable,
            )
        })
        .collect();
    PhysicalASAPDAG {
        nodes,
        edges,
        roots: vec![1],
        scalar_roots: vec![],
    }
}

// A materialized view slot's states are the store's whatever store returns them: the
// merge over twelve stored tumbling windows from a deployment's own store fits the
// 32 MiB limit, as it does over `Operator::source`.
#[test]
fn a_materialized_view_providers_states_are_not_charged_to_the_run() {
    use asap_executor::physical_planner::{compile, test_support::views_at};
    let (schema, tumbling_window) = tumbling_window();
    let mut dag = merge_over_a_stored_tumbling_window(&schema);
    let views = views_at(&mut dag, &[0]).unwrap();
    let compiled = compile(&dag, &views, &[1]).unwrap();
    assert_eq!(compiled.operator_name(0), Some("MaterializedView"));
    let dag = compiled
        .instantiate(Arc::new(StoredTumblingWindows {
            tumbling_windows: vec![tumbling_window; TUMBLING_WINDOW_COUNT],
        }))
        .unwrap();
    let context = RunContext::new(
        Scope::Query {
            evaluation_time_ms: 0,
        },
        Limits {
            max_bytes: 32 << 20,
        },
    )
    .unwrap();
    let rows = block_on(async {
        let mut output = dag.execute(&[1], context).unwrap().remove(0);
        let mut rows = 0;
        while let Some(batch) = output.next().await {
            rows += batch.unwrap().num_rows();
        }
        rows
    });
    assert_eq!(rows, SERIES as usize);
}

/// A day of one-minute counter windows of one series whose series column
/// shares one text dictionary of `texts` entries of about 100 bytes, as
/// windows a store keeps with the texts of every series it holds.
fn counter_windows_sharing_a_dictionary(texts: usize) -> (Arc<Schema>, Vec<Batch>) {
    use asap_executor::arrow::array::StringArray;
    use asap_executor::planner::summary_type::{ExactKind, ExactParams};
    let family = FieldDataType::ExactAggregate(ExactKind::Counter, ExactParams::Counter);
    let schema = Arc::new(Schema {
        fields: vec![
            Field {
                name: "series".into(),
                dtype: FieldDataType::Plain(DataType::Utf8),
                nullable: false,
            },
            Field {
                name: "state".into(),
                dtype: family.clone(),
                nullable: false,
            },
        ],
        time_index: None,
        unique_keys: vec![],
        closed: false,
    });
    let dictionary = Arc::new(StringArray::from_iter_values(
        (0..texts).map(|text| format!("{text:0>100}")),
    ));
    let windows = (0..1_440_i64)
        .map(|minute| {
            let mut updater = StateColumnUpdater::new(&family, None).unwrap();
            updater.ensure_groups(1).unwrap();
            for second in [15, 45] {
                let at_ms = minute * 60_000 + second * 1_000;
                updater.update(0, at_ms as f64, at_ms).unwrap();
            }
            let series = DictionaryArray::<UInt32Type>::try_new(
                UInt32Array::from(vec![7]),
                dictionary.clone(),
            )
            .unwrap();
            Batch::try_from_columns(
                schema.clone(),
                vec![
                    BatchColumn::Plain(Arc::new(series)),
                    BatchColumn::States {
                        indices: UInt32Array::from(vec![0]),
                        states: Arc::new(updater.seal()),
                    },
                ],
            )
            .unwrap()
        })
        .collect();
    (schema, windows)
}

// A day of one-minute counter windows of one series, read from a store
// whose windows share a 2 MB text dictionary: the run holds every window
// (counter states merge in time order), but the dictionary is the store's,
// so the run is charged for its rows, not 1,440 times the dictionary
// (about 3 GB), and fits in 16 MiB.
#[test]
fn a_materialized_view_providers_text_dictionary_is_not_charged_per_window() {
    use asap_executor::physical_planner::{compile, test_support::views_at};
    let (schema, tumbling_windows) = counter_windows_sharing_a_dictionary(20_000);
    let mut dag = merge_over_a_stored_tumbling_window(&schema);
    let views = views_at(&mut dag, &[0]).unwrap();
    let compiled = compile(&dag, &views, &[1]).unwrap();
    let dag = compiled
        .instantiate(Arc::new(StoredTumblingWindows { tumbling_windows }))
        .unwrap();
    let context = RunContext::new(
        Scope::Query {
            evaluation_time_ms: 0,
        },
        Limits {
            max_bytes: 16 << 20,
        },
    )
    .unwrap();
    let rows = block_on(async {
        let mut output = dag.execute(&[1], context).unwrap().remove(0);
        let mut rows = 0;
        while let Some(batch) = output.next().await {
            rows += batch?.num_rows();
        }
        Ok::<_, Error>(rows)
    });
    assert_eq!(rows.unwrap(), 1);
}
