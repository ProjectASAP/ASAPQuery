//! Joining view-layout columns keeps their states in that layout, and a
//! merge over them answers as over the same states as objects.
use super::{Batch, BatchColumn};
use crate::summaries::mapped_states::{state_view_bytes, MappedSketchKernel};
use crate::summaries::state_column::StateStorage;
use crate::summaries::state_column_updater::StateColumnUpdater;
use crate::summaries::summary_kernels::CountMinSketchAccumulator;
use crate::summaries::StateColumn;
use crate::values::AggregateCore;
use arrow::array::UInt32Array;
use planner_types::ir::schema::{Field, FieldDataType, Schema};
use planner_types::summary_type::{SketchAlgorithm, SketchParams};
use std::sync::Arc;

/// `state`'s view bytes, `state` of `family`.
fn view_of(family: &FieldDataType, state: &dyn AggregateCore) -> Vec<u8> {
    state_view_bytes(MappedSketchKernel::of(family).unwrap(), state).unwrap()
}

fn ddsketch_schema() -> Arc<Schema> {
    Arc::new(Schema {
        fields: vec![Field {
            name: "state".into(),
            dtype: FieldDataType::Sketch(SketchAlgorithm::DDSketch),
            nullable: false,
        }],
        time_index: None,
        unique_keys: vec![],
        closed: false,
    })
}

/// A stored DDSketch window of 4 states in the view layout, held
/// outside the run, its rows referencing states 3 and 1.
fn stored_batch(window: u32) -> Batch {
    let family = FieldDataType::Sketch(SketchAlgorithm::DDSketch);
    let mut updater =
        StateColumnUpdater::new(&family, Some(&SketchParams::DDSketch { alpha: 0.01 })).unwrap();
    updater.ensure_groups(4).unwrap();
    for group in 0..4 {
        updater
            .update(group, f64::from(group * 10 + window) + 1.0, 0)
            .unwrap();
    }
    let batch = Batch::try_from_columns(
        ddsketch_schema(),
        vec![BatchColumn::States {
            indices: UInt32Array::from(vec![3, 1]),
            states: Arc::new(updater.seal()),
        }],
    )
    .unwrap();
    batch.mark_states_held_outside_run();
    batch
}

/// A sealed DDSketch window of `states` series, held by the run in the
/// view layout, every row referencing its own state.
fn sealed_window(states: u32, window: u32) -> Batch {
    let family = FieldDataType::Sketch(SketchAlgorithm::DDSketch);
    let mut updater =
        StateColumnUpdater::new(&family, Some(&SketchParams::DDSketch { alpha: 0.01 })).unwrap();
    updater.ensure_groups(states as usize).unwrap();
    for group in 0..states {
        for sample in 0..15 {
            updater
                .update(group, f64::from(group * 31 + window * 7 + sample) + 1.0, 0)
                .unwrap();
        }
    }
    Batch::try_from_columns(
        ddsketch_schema(),
        vec![BatchColumn::States {
            indices: UInt32Array::from_iter_values(0..states),
            states: Arc::new(updater.seal()),
        }],
    )
    .unwrap()
}

/// The bytes a run holds for `views`: each padded to 8, and an offset
/// each plus one.
fn held_for(views: &[Vec<u8>]) -> usize {
    views.iter().map(|v| v.len().div_ceil(8) * 8).sum::<usize>() + 4 * (views.len() + 1)
}

fn views_of(batch: &Batch) -> Vec<Vec<u8>> {
    batch
        .to_rows()
        .iter()
        .map(|row| match &row[0] {
            crate::values::Value::Summary { family, state } => view_of(family, state.as_ref()),
            _ => unreachable!(),
        })
        .collect()
}

/// A filter keeping one row of a sealed 10,000-state window copies that
/// state into a buffer of its own: the batch holds and is charged that
/// state's view, not the window's buffer.
#[test]
fn compacting_sealed_views_keeps_only_the_states_used() {
    let window = sealed_window(10_000, 0);
    let whole = window.state_column(0).unwrap().state_memory_bytes();
    let mut keep = vec![false; 10_000];
    keep[4_321] = true;
    let one = window
        .filter(&arrow::array::BooleanArray::from(keep))
        .unwrap();
    let states = one.state_column(0).unwrap();
    assert_eq!(states.len(), 1);
    assert!(matches!(states.storage(), StateStorage::Mapped(_)));
    assert_eq!(states.state_memory_bytes(), held_for(&views_of(&one)));
    assert!(states.state_memory_bytes() * 1_000 < whole);
    assert_eq!(views_of(&one), vec![views_of(&window).swap_remove(4_321)]);
}

/// Concatenating sealed view windows copies the states the rows use
/// into one buffer, charged exactly what it holds, with the same states.
#[test]
fn concat_of_sealed_views_holds_and_charges_the_states_used() {
    let (a, b) = (sealed_window(500, 1), sealed_window(500, 2));
    let joined = Batch::concat(a.schema(), &[a.clone(), b.clone()]).unwrap();
    let states = joined.state_column(0).unwrap();
    assert!(matches!(states.storage(), StateStorage::Mapped(_)));
    assert!(!states.is_held_outside_run());
    let mut expected = views_of(&a);
    expected.extend(views_of(&b));
    assert_eq!(views_of(&joined), expected);
    assert_eq!(states.state_memory_bytes(), held_for(&expected));
}

/// Concatenating stored view windows held outside the run points at
/// their buffers: no state is copied, nothing is charged.
#[test]
fn concat_keeps_stored_views_where_they_are() {
    let (a, b) = (stored_batch(1), stored_batch(2));
    let joined = Batch::concat(a.schema(), &[a.clone(), b.clone()]).unwrap();
    let states = joined.state_column(0).unwrap();
    assert!(matches!(states.storage(), StateStorage::Mapped(_)));
    assert_eq!(states.state_memory_bytes(), 0);
    assert_eq!(views_of(&joined), [views_of(&a), views_of(&b)].concat());
}

/// Window `window` of `series` states of `family`, `samples` samples
/// each, as kernel objects. Count-Min counts keys, so its states are
/// built from keys, not from sample values.
fn window_states(
    family: &FieldDataType,
    parameters: &SketchParams,
    window: u32,
    series: u32,
    samples: u32,
) -> Vec<Arc<dyn AggregateCore>> {
    if *family == FieldDataType::Sketch(SketchAlgorithm::CountMinSketch) {
        return (0..series)
            .map(|s| {
                let mut state = CountMinSketchAccumulator::new(3, 64).unwrap();
                for sample in 0..samples {
                    state.update(&format!("k{}", (s + window + sample) % 17), 1.5);
                }
                Arc::new(state) as Arc<dyn AggregateCore>
            })
            .collect();
    }
    let mut updater = StateColumnUpdater::new(family, Some(parameters)).unwrap();
    updater.ensure_groups(series as usize).unwrap();
    for s in 0..series {
        for sample in 0..samples {
            let value = f64::from(s * 7 + window * samples + sample) * 0.5 + 1.0;
            updater.update(s, value, 0).unwrap();
        }
    }
    let states = updater.seal();
    (0..states.len()).map(|index| states.state(index)).collect()
}

/// `states` as a batch of (series name, state), the states as objects
/// or (`views`) in their view layout.
fn window_batch(family: &FieldDataType, states: Vec<Arc<dyn AggregateCore>>, views: bool) -> Batch {
    use arrow::array::DictionaryArray;
    use arrow::datatypes::UInt32Type;
    use planner_types::ir::schema::DataType;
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
    let names: Vec<String> = (0..states.len()).map(|s| format!("s{s}")).collect();
    let names: DictionaryArray<UInt32Type> = names.iter().map(String::as_str).collect();
    let indices = UInt32Array::from_iter_values(0..states.len() as u32);
    let column = if views {
        let column = StateColumn::from_sealed_views(family.clone(), states.into_iter()).unwrap();
        assert!(matches!(column.storage(), StateStorage::Mapped(_)));
        column
    } else {
        StateColumn::from_objects(family.clone(), states)
    };
    Batch::try_from_columns(
        schema,
        vec![
            BatchColumn::Plain(Arc::new(names)),
            BatchColumn::States {
                indices,
                states: Arc::new(column),
            },
        ],
    )
    .unwrap()
}

/// `SummaryMerge` by series over `batches`, its output sealed into the
/// view layout (`sealed`, as `SummaryMergeWindows` seals a chain
/// level) or not: its output batches.
fn merge(batches: Vec<Batch>, sealed: bool) -> Vec<Batch> {
    merge_with_peak(batches, sealed).0
}

/// [`merge`], and the most bytes the run held at once.
fn merge_with_peak(batches: Vec<Batch>, sealed: bool) -> (Vec<Batch>, usize) {
    use crate::operators::Operator;
    use crate::plan::PhysicalDAG;
    use crate::runtime::{Limits, RunContext, Scope};
    use futures::StreamExt;
    let schema = batches[0].schema().clone();
    let mut dag = PhysicalDAG::default();
    let lifetime = || planner_types::stages::Lifetime::None;
    dag.add(
        0,
        vec![],
        Operator::source(schema.clone(), batches).unwrap(),
        lifetime(),
    )
    .unwrap();
    let merge = Operator::summary_merge(schema, 1, vec![0]).unwrap();
    let merge = if sealed {
        merge.with_sealed_output()
    } else {
        merge
    };
    dag.add(1, vec![0], merge, lifetime()).unwrap();
    let context = RunContext::new(
        Scope::Query {
            evaluation_time_ms: 0,
        },
        Limits { max_bytes: 1 << 30 },
    )
    .unwrap();
    let merged = futures::executor::block_on(async {
        let mut output = dag.execute(&[1], context.clone()).unwrap().remove(0);
        let mut out = Vec::new();
        while let Some(batch) = output.next().await {
            out.push(Batch::clone(&batch.unwrap()));
        }
        out
    });
    (merged, context.peak_bytes())
}

/// [`merge`] by series over `batches`: each series' merged state, as
/// its view bytes, or (`readout`) as quantiles.
fn merged_by_series(batches: Vec<Batch>, readout: bool) -> Vec<(String, Vec<u8>)> {
    by_series(&merge(batches, false), readout)
}

/// Each series' state in `merged`, as its view bytes, or (`readout`) as
/// quantiles.
fn by_series(merged: &[Batch], readout: bool) -> Vec<(String, Vec<u8>)> {
    use planner_types::summary_type::SketchStatistic;
    let mut by_series = Vec::new();
    for batch in merged {
        for row in batch.to_rows() {
            let crate::values::Value::Summary { family, state } = &row[1] else {
                unreachable!()
            };
            let bytes = if readout {
                [0.0, 0.1, 0.5, 0.9, 0.99, 1.0]
                    .iter()
                    .flat_map(|&q| {
                        state
                            .estimate(&SketchStatistic::Quantile { q })
                            .unwrap()
                            .to_le_bytes()
                    })
                    .collect()
            } else {
                view_of(family, state.as_ref())
            };
            by_series.push((format!("{:?}", row[0]), bytes));
        }
    }
    by_series.sort();
    by_series
}

/// Every family with a view layout merges to the same answer from its
/// views as from objects: DDSketch and Count-Min by their bytes, KLL by
/// its quantiles (12 windows of 15 samples stay below KLL's first
/// compaction, so they are exact too); over view windows, object
/// windows, and a mix.
#[test]
fn view_states_merge_as_object_states() {
    let cases = [
        (
            FieldDataType::Sketch(SketchAlgorithm::DDSketch),
            SketchParams::DDSketch { alpha: 0.01 },
            false,
        ),
        (
            FieldDataType::Sketch(SketchAlgorithm::KLL),
            SketchParams::Kll { k: 200 },
            true,
        ),
        (
            FieldDataType::Sketch(SketchAlgorithm::CountMinSketch),
            SketchParams::Cms {
                width: 64,
                depth: 3,
            },
            false,
        ),
    ];
    for (family, parameters, readout) in cases {
        let windows = |views: &dyn Fn(u32) -> bool| -> Vec<Batch> {
            (0..12)
                .map(|w| {
                    let states = window_states(&family, &parameters, w, 50, 15);
                    window_batch(&family, states, views(w))
                })
                .collect()
        };
        let expected = merged_by_series(windows(&|_| false), readout);
        assert_eq!(expected.len(), 50, "{family:?}");
        assert_eq!(
            merged_by_series(windows(&|_| true), readout),
            expected,
            "{family:?} views"
        );
        assert_eq!(
            merged_by_series(windows(&|w| w % 2 == 0), readout),
            expected,
            "{family:?} mixed"
        );
    }
}

/// Past KLL's first compaction (12 windows of 1,100 samples per
/// series), view windows answer within KLL's bound of the object ones,
/// and the same view windows merge to the same sketch on every run
/// (each group's accumulator is seeded from its key).
#[test]
fn kll_view_merges_are_reproducible_and_within_the_bound() {
    let family = FieldDataType::Sketch(SketchAlgorithm::KLL);
    let parameters = SketchParams::Kll { k: 200 };
    let windows = |views: bool| -> Vec<Batch> {
        (0..12)
            .map(|w| {
                let states = window_states(&family, &parameters, w, 20, 1_100);
                window_batch(&family, states, views)
            })
            .collect()
    };
    let views = windows(true);
    let first = merged_by_series(views.clone(), true);
    for _ in 0..4 {
        assert_eq!(merged_by_series(views.clone(), true), first);
    }
    let expected = merged_by_series(windows(false), true);
    // Values of a series span about 12 x 1,100 x 0.5 = 6,600; k = 200
    // keeps ranks within about 1.7 %, so quantiles within 3 % of the span.
    for ((ks, vs), (ke, ve)) in first.iter().zip(&expected) {
        assert_eq!(ks, ke);
        for (a, b) in vs.chunks(8).zip(ve.chunks(8)) {
            let (a, b) = (
                f64::from_le_bytes(a.try_into().unwrap()),
                f64::from_le_bytes(b.try_into().unwrap()),
            );
            assert!((a - b).abs() <= 0.03 * 6_600.0, "{ks}: {a} vs {b}");
        }
    }
}

/// A chain level merged from narrower windows (`SummaryMergeWindows`, a
/// merge with a sealed output) seals its DDSketch windows into their
/// view layout, as a chain seals its own: it holds the views, each
/// padded to 8 bytes, and an offset each plus one, and answers as the
/// unsealed merge.
#[test]
fn a_level_merge_seals_its_ddsketch_windows_into_views() {
    let family = FieldDataType::Sketch(SketchAlgorithm::DDSketch);
    let parameters = SketchParams::DDSketch { alpha: 0.01 };
    let windows: Vec<Batch> = (0..12)
        .map(|w| {
            window_batch(
                &family,
                window_states(&family, &parameters, w, 50, 15),
                true,
            )
        })
        .collect();
    let unsealed = merge(windows.clone(), false);
    let sealed = merge(windows, true);
    assert_eq!(by_series(&sealed, false), by_series(&unsealed, false));
    let [batch] = sealed.as_slice() else {
        panic!("one output batch")
    };
    let states = batch.state_column(1).unwrap();
    let views: Vec<Vec<u8>> = (0..states.len())
        .map(|i| view_of(&family, states.state(i).as_ref()))
        .collect();
    assert_eq!(states.state_memory_bytes(), held_for(&views));
    let unsealed_bytes = unsealed[0].state_column(1).unwrap().state_memory_bytes();
    assert!(held_for(&views) * 2 < unsealed_bytes);
}

/// Stored view windows held outside the run are charged nothing until
/// merged: a merge over 12 DDSketch windows of 2,000 series in the view
/// layout, marked held outside the run (as a store of chain windows
/// marks them), peaks no higher than over the same windows as objects.
#[test]
fn a_merge_over_stored_view_windows_peaks_no_higher_than_over_objects() {
    let family = FieldDataType::Sketch(SketchAlgorithm::DDSketch);
    let parameters = SketchParams::DDSketch { alpha: 0.01 };
    let windows = |views: bool| -> Vec<Batch> {
        (0..12)
            .map(|w| {
                let states = window_states(&family, &parameters, w, 2_000, 15);
                let batch = window_batch(&family, states, views);
                if views {
                    batch.mark_states_held_outside_run();
                }
                batch
            })
            .collect()
    };
    let (_, object_peak) = merge_with_peak(windows(false), false);
    let (_, view_peak) = merge_with_peak(windows(true), false);
    assert!(object_peak > 0);
    assert!(
        view_peak <= object_peak,
        "views {view_peak} B, objects {object_peak} B"
    );
}
