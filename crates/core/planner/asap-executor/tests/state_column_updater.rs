//! The per-sample `StateColumnUpdater` builds the same states as the
//! batch `SummaryAgg` build and as each family's kernel updated row by row,
//! for every family a per-group build supports.
use asap_executor::factory::create_planner_accumulator;
use asap_executor::operators::{Operator, RowWeight};
use asap_executor::plan::PhysicalDAG;
use asap_executor::planner::ir::scalar::ColumnRef;
use asap_executor::planner::ir::schema::{DataType, Field, FieldDataType, Schema};
use asap_executor::planner::summary_type::{
    ExactKind, ExactParams, HydraParams, SketchAlgorithm, SketchParams, SketchStatistic,
    SummaryUpdate,
};
use asap_executor::runtime::{Limits, RunContext, Scope};
use asap_executor::summary_kernels::weighted_frequency::WeightedFrequency;
use asap_executor::summary_kernels::{
    exact::ExactAccumulator, univmon::UnivMonAccumulator, DDSketchAccumulator,
    DatasketchesKLLAccumulator, HllSketchAccumulator, KmvAccumulator,
};
use asap_executor::values::{SchemaRef, Value};
use asap_executor::Batch;
use asap_executor::{AggregateCore, StateColumnUpdater};
use futures::{executor::block_on, StreamExt};
use planner_types::stages::Lifetime;
use std::collections::BTreeMap;
use std::num::NonZeroU32;
use std::sync::Arc;

fn plain(name: &str, dtype: DataType) -> Field {
    Field {
        name: name.into(),
        dtype: FieldDataType::Plain(dtype),
        nullable: false,
    }
}

/// Columns: 0 `series` (Utf8 group), 1 `ts` (Timestamp), 2 `value`
/// (Float64), 3 `item` (Utf8).
fn input_schema() -> SchemaRef {
    Arc::new(Schema {
        fields: vec![
            plain("series", DataType::Utf8),
            plain("ts", DataType::Timestamp),
            plain("value", DataType::Float64),
            plain("item", DataType::Utf8),
        ],
        time_index: Some(1),
        unique_keys: vec![],
        closed: false,
    })
}

/// 600 samples of 7 series, in time order per series; values are positive
/// counters with resets, so every family takes them.
fn samples() -> Vec<(String, i64, f64, String)> {
    let mut seed = 11u64;
    let mut counters = [0.0f64; 7];
    (0..600)
        .map(|i| {
            seed = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let series = (seed >> 40) as usize % 7;
            counters[series] = if (seed >> 20).is_multiple_of(50) {
                1.0
            } else {
                counters[series] + 1.0 + ((seed >> 30) % 9) as f64
            };
            (
                format!("s{series}"),
                1_000 + i as i64 * 10,
                counters[series],
                format!("i{}", (seed >> 50) % 13),
            )
        })
        .collect()
}

fn input_batch() -> Batch {
    Batch::try_new(
        input_schema(),
        samples()
            .into_iter()
            .map(|(series, ts, value, item)| {
                vec![
                    Value::Utf8(series.into()),
                    Value::Timestamp(ts),
                    Value::Float64(value),
                    Value::Utf8(item.into()),
                ]
            })
            .collect(),
    )
    .unwrap()
}

/// A family and its θ (`None` for an exact family), as a build node
/// carries them.
type Family = (FieldDataType, Option<SketchParams>);

fn sketch(algorithm: SketchAlgorithm, params: SketchParams) -> Family {
    (FieldDataType::Sketch(algorithm), Some(params))
}

fn exact(kind: ExactKind, params: ExactParams) -> Family {
    (FieldDataType::ExactAggregate(kind, params), None)
}

/// An updater of `family` with no group.
fn updater(family: &Family) -> StateColumnUpdater {
    StateColumnUpdater::new(&family.0, family.1.as_ref()).unwrap()
}

/// Every family a per-group value build supports.
fn value_families() -> Vec<Family> {
    vec![
        exact(ExactKind::Sum, ExactParams::Sum),
        exact(ExactKind::Count, ExactParams::Count),
        exact(ExactKind::Min, ExactParams::Min),
        exact(ExactKind::Max, ExactParams::Max),
        exact(ExactKind::Counter, ExactParams::Counter),
        // `k` above any group's sample count (at most 600): no compaction,
        // so the random compaction coin never flips.
        sketch(SketchAlgorithm::KLL, SketchParams::Kll { k: 1024 }),
        sketch(
            SketchAlgorithm::DDSketch,
            SketchParams::DDSketch { alpha: 0.01 },
        ),
        sketch(SketchAlgorithm::HLL, SketchParams::Hll { precision: 10 }),
        sketch(SketchAlgorithm::KMV, SketchParams::Kmv { k: 32 }),
        sketch(
            SketchAlgorithm::UnivMon,
            SketchParams::UnivMon {
                heap_size: 64,
                sketch_rows: 5,
                sketch_cols: 128,
                layers: 4,
            },
        ),
    ]
}

/// Every keyed family a per-group keyed build supports.
fn keyed_families() -> Vec<Family> {
    vec![
        sketch(
            SketchAlgorithm::CountMinSketchWithHeap,
            SketchParams::CmsWithHeap {
                width: 64,
                depth: 3,
                heap_size: 8,
            },
        ),
        sketch(
            SketchAlgorithm::CountSketchWithHeap,
            SketchParams::CountSketchWithHeap {
                width: 64,
                depth: 3,
                heap_size: 8,
            },
        ),
    ]
}

/// The full content of a state, for byte-for-byte comparison (a KLL's count
/// and quantiles, a UnivMon's answers).
fn fingerprint(state: &dyn AggregateCore) -> String {
    let any = state.as_any();
    if let Some(s) = any.downcast_ref::<ExactAccumulator>() {
        return serde_json::to_string(s).unwrap();
    }
    if let Some(s) = any.downcast_ref::<DatasketchesKLLAccumulator>() {
        // asap_sketchlib seeds an unseeded KLL's compaction coin from the
        // wall clock; with `k` above the sample count nothing compacts, so
        // its count and quantiles are deterministic.
        return format!(
            "KLL k={} n={} q={:?}",
            s.sketch().k(),
            s.sketch().count(),
            [0.1, 0.5, 0.9, 1.0].map(|q| s.sketch().quantile(q).to_bits())
        );
    }
    if let Some(s) = any.downcast_ref::<DDSketchAccumulator>() {
        // Shrunk, as a sealed state is: the buckets it holds, without the
        // empty slots an open store grows by.
        let mut sketch = s.sketch().clone();
        sketch.shrink_to_fit();
        return format!("{sketch:?}");
    }
    if let Some(s) = any.downcast_ref::<HllSketchAccumulator>() {
        return format!("{s:?}");
    }
    if let Some(s) = any.downcast_ref::<KmvAccumulator>() {
        return format!("{s:?}");
    }
    if let Some(s) = any.downcast_ref::<UnivMonAccumulator>() {
        // Its heaps' internal order depends on hash-map iteration, so even
        // two merges of the same states differ in which heavy hitters they
        // keep, and so in their distinct count: compare its other answers.
        use asap_executor::planner::summary_type::SketchStatistic as Q;
        let count = Q::PointCount {
            key: ColumnRef::SampleValue,
            value: None,
        };
        return [count, Q::FrequencyL2, Q::FrequencyEntropy]
            .iter()
            .map(|query| s.estimate(query).unwrap().to_bits().to_string())
            .collect::<Vec<_>>()
            .join(",");
    }
    if let Some(s) = any.downcast_ref::<WeightedFrequency>() {
        return format!("{:?} {:?}", s.counters(), s.rows(usize::MAX));
    }
    if let Some(s) = any.downcast_ref::<asap_executor::summary_kernels::HydraCmsGroup>() {
        // The group's name and its count of every item the samples use.
        let counts = (0..13)
            .map(|item| {
                let query = SketchStatistic::PointCount {
                    key: ColumnRef::Named("item".into()),
                    value: Some(format!("i{item}")),
                };
                s.estimate(&query).unwrap().to_string()
            })
            .collect::<Vec<_>>();
        return format!("{} {}", s.group, counts.join(","));
    }
    panic!("no fingerprint for this state")
}

/// Run `build` over the input batch: each group's state, by series.
fn batch_build(build: Operator) -> BTreeMap<String, String> {
    let mut dag = PhysicalDAG::default();
    dag.add(
        0,
        vec![],
        Operator::source(input_schema(), vec![input_batch()]).unwrap(),
        Lifetime::None,
    )
    .unwrap();
    dag.add(1, vec![0], build, Lifetime::None).unwrap();
    let context = RunContext::new(
        Scope::Query {
            evaluation_time_ms: 10_000,
        },
        Limits::default(),
    )
    .unwrap();
    let output = block_on(async {
        dag.execute(&[1], context)
            .unwrap()
            .remove(0)
            .next()
            .await
            .unwrap()
            .unwrap()
    });
    let states = output.state_column(1).unwrap();
    let indices = output
        .column(1)
        .as_any()
        .downcast_ref::<arrow::array::UInt32Array>()
        .unwrap();
    output
        .to_rows()
        .iter()
        .enumerate()
        .map(|(row, cells)| {
            let Value::Utf8(series) = &cells[0] else {
                panic!()
            };
            (
                series.to_string(),
                fingerprint(states.state(indices.value(row) as usize).as_ref()),
            )
        })
        .collect()
}

/// One test sample: series, timestamp, value, item.
type TestSample = (String, i64, f64, String);
/// How a test feeds one sample to an updater.
type FeedSample<'a> = dyn FnMut(&mut StateColumnUpdater, u32, &TestSample) + 'a;

/// The per-sample build: one updater, groups numbered as series appear.
/// With `sharded`, the first half of the samples go to one updater and the
/// rest to another, merged at the end as a runtime's shards are.
fn per_sample_build(
    family: &Family,
    sharded: bool,
    mut update: impl FnMut(&mut StateColumnUpdater, u32, &TestSample),
) -> BTreeMap<String, String> {
    let samples = samples();
    let mut groups: BTreeMap<String, u32> = BTreeMap::new();
    for sample in &samples {
        let next = groups.len() as u32;
        groups.entry(sample.0.clone()).or_insert(next);
    }
    let shard = |part: &[TestSample], update: &mut FeedSample<'_>| {
        let mut updater = updater(family);
        updater.ensure_groups(groups.len()).unwrap();
        for sample in part {
            update(&mut updater, groups[&sample.0], sample);
        }
        updater
    };
    let split = if sharded {
        samples.len() / 2
    } else {
        samples.len()
    };
    let (first, second) = samples.split_at(split);
    let mut updater = shard(first, &mut update);
    if sharded {
        updater.merge(shard(second, &mut update)).unwrap();
    }
    assert_eq!(updater.group_count(), groups.len());
    let states = updater.seal();
    groups
        .into_iter()
        .map(|(series, group)| (series, fingerprint(states.state(group as usize).as_ref())))
        .collect()
}

/// The reference: each family's kernel, one per series, updated row by
/// row. With `sharded`, two halves merged through the kernel's own merge.
fn kernel_build(family: &Family, keyed: bool, sharded: bool) -> BTreeMap<String, String> {
    use asap_executor::planner::summary_type::SummaryInputExpr;
    use asap_executor::summary_kernels::weighted_frequency::FrequencyAlgorithm;
    let update = if keyed {
        SummaryUpdate {
            item: Some(SummaryInputExpr::Column(ColumnRef::Named("item".into()))),
            weight: SummaryInputExpr::Constant(1.0),
        }
    } else {
        SummaryUpdate::column(ColumnRef::SampleValue)
    };
    let samples = samples();
    let split = if sharded {
        samples.len() / 2
    } else {
        samples.len()
    };
    let (first, second) = samples.split_at(split);
    let half = |part: &[TestSample]| {
        let mut states = BTreeMap::new();
        for (series, ts, value, item) in part {
            let state = states.entry(series.clone()).or_insert_with(|| {
                if keyed {
                    let (algorithm, width, depth, capacity) = match family.1.as_ref().unwrap() {
                        SketchParams::CmsWithHeap {
                            width,
                            depth,
                            heap_size,
                        } => (FrequencyAlgorithm::Cms, width, depth, heap_size),
                        SketchParams::CountSketchWithHeap {
                            width,
                            depth,
                            heap_size,
                        } => (FrequencyAlgorithm::CountSketch, width, depth, heap_size),
                        _ => unreachable!(),
                    };
                    Err(Box::new(
                        WeightedFrequency::new(
                            algorithm,
                            *width as usize,
                            *depth as usize,
                            *capacity as usize,
                        )
                        .unwrap(),
                    ))
                } else {
                    Ok(create_planner_accumulator(&family.0, family.1.as_ref(), &update).unwrap())
                }
            });
            match state {
                Ok(updater) => updater.update_value(&Value::Float64(*value), *ts).unwrap(),
                Err(keyed) => keyed
                    .update(&[Value::Utf8(item.as_str().into())], 1.0)
                    .unwrap(),
            }
        }
        states
            .into_iter()
            .map(|(series, state)| {
                (
                    series,
                    match state {
                        Ok(updater) => Arc::<dyn AggregateCore>::from(updater.into_accumulator()),
                        Err(keyed) => Arc::new(*keyed) as Arc<dyn AggregateCore>,
                    },
                )
            })
            .collect::<BTreeMap<_, _>>()
    };
    let (mut merged, second) = (half(first), half(second));
    for (series, state) in second {
        let combined = match merged.get(&series) {
            Some(existing) => Arc::from(existing.merge_with(state.as_ref()).unwrap()),
            None => state,
        };
        merged.insert(series, combined);
    }
    merged
        .into_iter()
        .map(|(series, state)| (series, fingerprint(state.as_ref())))
        .collect()
}

// For every value family: the per-sample updater, the batch `SummaryAgg`
// build and the family's own kernel build the same state for every group,
// byte for byte; two updater shards merged equal the kernel's merge of the
// same two halves.
#[test]
fn per_sample_updates_build_the_batch_states_for_every_value_family() {
    for family in value_families() {
        let batch = batch_build(
            Operator::per_group_summary_build(
                input_schema(),
                family.0.clone(),
                family.1.clone(),
                2,
                Some(1),
                vec![0],
            )
            .unwrap(),
        );
        let update = |updater: &mut StateColumnUpdater, group, sample: &TestSample| {
            updater.update(group, sample.2, sample.1).unwrap()
        };
        assert_eq!(batch.len(), 7, "{family:?}");
        assert_eq!(
            per_sample_build(&family, false, update),
            batch,
            "{family:?}: updater vs batch build"
        );
        assert_eq!(
            kernel_build(&family, false, false),
            batch,
            "{family:?}: kernel vs batch build"
        );
        assert_eq!(
            per_sample_build(&family, true, update),
            kernel_build(&family, false, true),
            "{family:?}: merged shards vs kernel merge"
        );
    }
}

// The same for the keyed families (an item and a weight per sample).
#[test]
fn per_sample_updates_build_the_batch_states_for_every_keyed_family() {
    for family in keyed_families() {
        let batch = batch_build(
            Operator::per_group_keyed_summary_build(
                input_schema(),
                family.0.clone(),
                family.1.clone(),
                vec![3],
                RowWeight::Constant(NonZeroU32::new(1).unwrap()),
                vec![0],
            )
            .unwrap(),
        );
        let update = |updater: &mut StateColumnUpdater, group, sample: &TestSample| {
            updater
                .update_item(group, &[Value::Utf8(sample.3.as_str().into())], 1.0)
                .unwrap()
        };
        assert_eq!(batch.len(), 7, "{family:?}");
        assert_eq!(
            per_sample_build(&family, false, update),
            batch,
            "{family:?}: updater vs batch build"
        );
        assert_eq!(
            kernel_build(&family, true, false),
            batch,
            "{family:?}: kernel vs batch build"
        );
        assert_eq!(
            per_sample_build(&family, true, update),
            kernel_build(&family, true, true),
            "{family:?}: merged shards vs kernel merge"
        );
    }
}

// A counter refuses a sample that is not after its group's previous one,
// and a value outside the kernel's domain, leaving the state unchanged.
#[test]
fn per_sample_updates_keep_each_kernels_input_contract() {
    let mut rate = updater(&exact(ExactKind::Counter, ExactParams::Counter));
    let group = rate.add_group().unwrap();
    rate.update(group, 1.0, 100).unwrap();
    assert!(rate.update(group, 2.0, 100).is_err());
    // A Prometheus stale marker ends a series and is not a sample; NaN and
    // ±Inf are samples, as in PromQL's `rate`.
    let stale_marker = f64::from_bits(0x7ff0_0000_0000_0002);
    assert!(rate.update(group, stale_marker, 200).is_err());
    rate.update(group, 3.0, 200).unwrap();
    rate.update(group, f64::NAN, 300).unwrap();
    rate.update(group, f64::INFINITY, 400).unwrap();
    let mut dd = updater(&sketch(
        SketchAlgorithm::DDSketch,
        SketchParams::DDSketch { alpha: 0.01 },
    ));
    let group = dd.add_group().unwrap();
    // A DDSketch takes zero and negative values, not NaN or ±Inf.
    dd.update(group, -1.0, 0).unwrap();
    dd.update(group, 0.0, 0).unwrap();
    assert!(dd.update(group, f64::NAN, 0).is_err());
    assert!(dd.update(group, f64::INFINITY, 0).is_err());
    // A keyed family takes items, a value family takes values.
    let mut cms = updater(&keyed_families()[0]);
    let group = cms.add_group().unwrap();
    assert!(cms.update(group, 1.0, 0).is_err());
    assert!(dd
        .update_item(group, &[Value::Utf8("a".into())], 1.0)
        .is_err());
}

// Counter shards must not overlap in time: their increases would be added
// twice. Shard A has samples at t=10 and t=30, shard B at t=20 and t=40;
// their merge is refused, not (v30-v10)+(v40-v20).
#[test]
fn merging_counter_shards_that_overlap_in_time_is_refused() {
    {
        let family = exact(ExactKind::Counter, ExactParams::Counter);
        let shard = |samples: &[(i64, f64)]| {
            let mut updater = updater(&family);
            let group = updater.add_group().unwrap();
            for &(ts, value) in samples {
                updater.update(group, value, ts).unwrap();
            }
            updater
        };
        let mut a = shard(&[(10, 1.0), (30, 3.0)]);
        let b = shard(&[(20, 2.0), (40, 4.0)]);
        assert!(
            matches!(a.merge(b), Err(asap_executor::Error::Invalid(_))),
            "{family:?}"
        );
        // Disjoint shards merge, in either order.
        let mut late = shard(&[(30, 3.0), (40, 4.0)]);
        late.merge(shard(&[(10, 1.0), (20, 2.0)])).unwrap();
        let mut early = shard(&[(10, 1.0), (20, 2.0)]);
        early.merge(shard(&[(30, 3.0), (40, 4.0)])).unwrap();
        let read = |updater: StateColumnUpdater| {
            serde_json::to_string(
                updater
                    .seal()
                    .state(0)
                    .as_any()
                    .downcast_ref::<ExactAccumulator>()
                    .unwrap(),
            )
            .unwrap()
        };
        assert_eq!(read(late), read(early));
    }
}

// A counter updater given the data's declared `max_out_of_order_ms`
// (5 s) folds a late sample in time order. One series' samples arrive
// as 10 s: 100, 12 s: 120, 11 s: 110 (1 s late, within the bound): the
// state equals the one in-order arrival builds, for rate and increase,
// whether sealed with samples still held or merged as a shard. A sample
// beyond the bound that precedes an applied one is an operator error
// and leaves the state unchanged: after 10 s, 12 s and 18 s (10 s and
// 12 s applied, being more than 5 s behind 18 s), 11.5 s is refused.
#[test]
fn counter_samples_late_within_the_declared_bound_build_the_in_order_state() {
    {
        let family = exact(ExactKind::Counter, ExactParams::Counter);
        let build = |samples: &[(i64, f64)], bound: Option<u64>| {
            let mut updater = updater(&family);
            if let Some(bound) = bound {
                updater = updater.with_max_out_of_order_ms(bound);
            }
            let group = updater.add_group().unwrap();
            let refused: Vec<bool> = samples
                .iter()
                .map(|&(ts, value)| updater.update(group, value, ts).is_err())
                .collect();
            (updater, refused)
        };
        let read = |updater: StateColumnUpdater| fingerprint(updater.seal().state(0).as_ref());
        let in_order = [(10_000, 100.0), (12_000, 120.0), (11_000, 110.0)];
        let mut sorted = in_order;
        sorted.sort_by_key(|&(ts, _)| ts);
        let (expected, _) = build(&sorted, None);
        let expected = read(expected);
        // Without the bound the late sample is refused, as before.
        assert_eq!(build(&in_order, None).1, [false, false, true]);
        let (late, refused) = build(&in_order, Some(5_000));
        assert_eq!(refused, [false, false, false], "{family:?}");
        assert_eq!(read(late), expected, "{family:?}");
        // As one shard of a window: held samples are applied before a merge.
        let (mut shard, _) = build(&in_order, Some(5_000));
        let (later, _) = build(&[(20_000, 200.0)], Some(5_000));
        shard.merge(later).unwrap();
        let (whole, _) = build(&[sorted[0], sorted[1], sorted[2], (20_000, 200.0)], None);
        assert_eq!(read(shard), read(whole), "{family:?}");

        // Beyond the bound, behind an applied sample: refused.
        let beyond = [
            (10_000, 100.0),
            (12_000, 120.0),
            (18_000, 180.0),
            (11_500, 115.0),
        ];
        let (updater, refused) = build(&beyond, Some(5_000));
        assert_eq!(refused, [false, false, false, true], "{family:?}");
        assert_eq!(read(updater), read(build(&beyond[..3], None).0));
    }
    // A family that needs no order takes the bound and is unchanged.
    let sum = exact(ExactKind::Sum, ExactParams::Sum);
    let build_sum = |bound: Option<u64>| {
        let mut updater = updater(&sum);
        if let Some(bound) = bound {
            updater = updater.with_max_out_of_order_ms(bound);
        }
        let group = updater.add_group().unwrap();
        updater.update(group, 2.0, 12_000).unwrap();
        updater.update(group, 1.0, 11_000).unwrap();
        fingerprint(updater.seal().state(0).as_ref())
    };
    assert_eq!(build_sum(Some(5_000)), build_sum(None));
}

// The bound applies per series, as `DataArrival` declares it: a sample
// is late relative to later samples of its own series only. With a 5 s
// bound, series A's sample at 12 s, then series B's at 30 s, then A's at
// 11 s: B's newer sample does not push A's 12 s sample out of the buffer,
// so A's 11 s sample (1 s behind A's newest) is folded in time order.
#[test]
fn counter_samples_are_late_relative_to_their_own_series_only() {
    {
        let family = exact(ExactKind::Counter, ExactParams::Counter);
        let build = |samples: &[(u32, i64, f64)], bound: Option<u64>| {
            let mut updater = updater(&family);
            if let Some(bound) = bound {
                updater = updater.with_max_out_of_order_ms(bound);
            }
            updater.ensure_groups(2).unwrap();
            for &(group, ts, value) in samples {
                updater.update(group, value, ts).unwrap();
            }
            let column = updater.seal();
            [0, 1].map(|group| fingerprint(column.state(group).as_ref()))
        };
        let arrival = [(0, 12_000, 120.0), (1, 30_000, 300.0), (0, 11_000, 110.0)];
        let in_order = [(0, 11_000, 110.0), (0, 12_000, 120.0), (1, 30_000, 300.0)];
        assert_eq!(
            build(&arrival, Some(5_000)),
            build(&in_order, None),
            "{family:?}"
        );
    }
}

// A 0 bound behaves as no bound: it refuses exactly the samples an
// updater without a bound refuses (one at or before its group's previous
// sample) and builds the same states from the rest.
#[test]
fn a_zero_bound_refuses_what_no_bound_refuses() {
    let family = exact(ExactKind::Counter, ExactParams::Counter);
    let build = |samples: &[(u32, i64, f64)], bound: Option<u64>| {
        let mut updater = updater(&family);
        if let Some(bound) = bound {
            updater = updater.with_max_out_of_order_ms(bound);
        }
        updater.ensure_groups(2).unwrap();
        let refused: Vec<bool> = samples
            .iter()
            .map(|&(group, ts, value)| updater.update(group, value, ts).is_err())
            .collect();
        let column = updater.seal();
        let states = [0, 1].map(|group| fingerprint(column.state(group).as_ref()));
        (refused, states)
    };
    for samples in [
        vec![(0, 10_000, 100.0), (0, 12_000, 120.0), (0, 11_000, 110.0)],
        vec![(0, 10_000, 100.0), (0, 10_000, 101.0), (0, 13_000, 130.0)],
        vec![
            (0, 10_000, 100.0),
            (1, 5_000, 50.0),
            (1, 4_000, 40.0),
            (0, 11_000, 110.0),
        ],
    ] {
        let (refused, states) = build(&samples, Some(0));
        assert!(refused.iter().any(|&refused| refused), "{samples:?}");
        assert_eq!((refused, states), build(&samples, None), "{samples:?}");
    }
}

// A group number the updater never added is bad input, not a panic.
#[test]
fn an_unknown_group_is_bad_input() {
    let mut sum = updater(&exact(ExactKind::Sum, ExactParams::Sum));
    sum.add_group().unwrap();
    assert!(matches!(
        sum.update(1, 1.0, 0),
        Err(asap_executor::Error::Invalid(_))
    ));
    let mut cms = updater(&keyed_families()[0]);
    assert!(matches!(
        cms.update_item(0, &[Value::Utf8("a".into())], 1.0),
        Err(asap_executor::Error::Invalid(_))
    ));
    sum.ensure_groups(3).unwrap();
    assert_eq!(sum.group_count(), 3);
    sum.update(2, 1.0, 0).unwrap();
}

/// A HydraCountMinSketch family: one shared grid for all groups.
fn hydra_family() -> Family {
    (
        FieldDataType::Sketch(SketchAlgorithm::HydraCountMinSketch),
        Some(SketchParams::Hydra(HydraParams::HydraCms {
            width: 64,
            depth: 3,
            shared_rows: 3,
            shared_columns: 16,
        })),
    )
}

/// The per-sample HydraCms build: groups added with their key as series
/// appear, one count per sample; with `sharded`, two halves merged.
fn hydra_per_sample_build(sharded: bool) -> BTreeMap<String, String> {
    let family = hydra_family();
    let samples = samples();
    let shard = |part: &[TestSample]| {
        let mut updater = updater(&family);
        let mut groups = BTreeMap::<String, u32>::new();
        for sample in part {
            let group = match groups.get(&sample.0) {
                Some(&group) => group,
                None => {
                    let key = [Value::Utf8(sample.0.as_str().into())];
                    let group = updater.add_group_with_key(&key).unwrap();
                    groups.insert(sample.0.clone(), group);
                    group
                }
            };
            updater
                .update_item(group, &[Value::Utf8(sample.3.as_str().into())], 1.0)
                .unwrap();
        }
        (updater, groups)
    };
    let (first, second) = samples.split_at(if sharded { 300 } else { 600 });
    let (mut updater, mut groups) = shard(first);
    if sharded {
        // The second shard numbers groups as the first does: the runtime's
        // shared map from labels to group numbers.
        let mut other = self::updater(&family);
        let mut by_number = groups
            .iter()
            .map(|(series, &group)| (group, series.clone()))
            .collect::<BTreeMap<_, _>>();
        for sample in second {
            if !groups.contains_key(&sample.0) {
                let group = groups.len() as u32;
                groups.insert(sample.0.clone(), group);
                by_number.insert(group, sample.0.clone());
            }
        }
        for series in by_number.values() {
            other
                .add_group_with_key(&[Value::Utf8(series.as_str().into())])
                .unwrap();
        }
        for sample in second {
            other
                .update_item(
                    groups[&sample.0],
                    &[Value::Utf8(sample.3.as_str().into())],
                    1.0,
                )
                .unwrap();
        }
        updater.merge(other).unwrap();
    }
    assert_eq!(updater.group_count(), groups.len());
    let states = updater.seal();
    groups
        .into_iter()
        .map(|(series, group)| (series, fingerprint(states.state(group as usize).as_ref())))
        .collect()
}

// HydraCms: the per-sample updater builds the batch build's shared grid,
// group for group (same subpopulation names, same item counts), and two
// shards merged build it too.
#[test]
fn per_sample_updates_build_the_batch_hydra_grid() {
    let batch = batch_build(
        Operator::all_groups_summary_build(
            input_schema(),
            hydra_family().0,
            hydra_family().1,
            3,
            RowWeight::Constant(NonZeroU32::new(1).unwrap()),
            vec![0],
        )
        .unwrap(),
    );
    assert_eq!(batch.len(), 7);
    assert_eq!(
        hydra_per_sample_build(false),
        batch,
        "updater vs batch build"
    );
    assert_eq!(
        hydra_per_sample_build(true),
        batch,
        "merged shards vs batch build"
    );
}

// A HydraCms group needs its key (its subpopulation name), takes items and
// integer weights only, and shards that name a group differently are bad
// input.
#[test]
fn hydra_updates_keep_the_kernel_input_contract() {
    let family = hydra_family();
    let mut updater = updater(&family);
    assert!(matches!(
        updater.add_group(),
        Err(asap_executor::Error::Invalid(_))
    ));
    let group = updater
        .add_group_with_key(&[Value::Utf8("api".into())])
        .unwrap();
    assert!(updater.update(group, 1.0, 0).is_err());
    assert!(updater
        .update_item(group, &[Value::Utf8("a".into())], 1.5)
        .is_err());
    assert!(updater
        .update_item(group, &[Value::Utf8("a".into())], -1.0)
        .is_err());
    updater
        .update_item(group, &[Value::Utf8("a".into())], 2.0)
        .unwrap();
    let before = updater.memory_bytes();
    assert!(before > 0);
    // Every key has the first key's arity and, per position, one value
    // type (NULL allowed anywhere).
    let bad_key = |updater: &mut StateColumnUpdater, key: &[Value]| {
        matches!(
            updater.add_group_with_key(key),
            Err(asap_executor::Error::Invalid(_))
        )
    };
    assert!(bad_key(&mut updater, &[]));
    assert!(bad_key(
        &mut updater,
        &[Value::Utf8("web".into()), Value::Int64(1)]
    ));
    assert!(bad_key(&mut updater, &[Value::Int64(1)]));
    assert_eq!(updater.group_count(), 1);
    updater.add_group_with_key(&[Value::Null]).unwrap();
    assert_eq!(updater.group_count(), 2);
    let mut other = self::updater(&family);
    other
        .add_group_with_key(&[Value::Utf8("web".into())])
        .unwrap();
    assert!(matches!(
        updater.merge(other),
        Err(asap_executor::Error::Invalid(_))
    ));
}

// A NaN sample takes the sign of the order its updater ranks NaN in,
// whatever sign it arrives with: Prometheus' NaN (bits 0x7ff8000000000001,
// sign clear) ranks below every number in a KLL by default (PromQL's
// order, rank 0 is NaN) and above every number with `with_nan_ranked_last`
// (SQL's, rank 0 is 1), as the batch build ranks it.
#[test]
fn a_per_sample_nan_ranks_by_its_updater_not_its_sign() {
    let family = FieldDataType::Sketch(SketchAlgorithm::KLL);
    let prometheus_nan = f64::from_bits(0x7ff8_0000_0000_0001);
    let quantiles = |nan_ranked_last: bool| {
        let mut updater = StateColumnUpdater::new(&family, Some(&SketchParams::Kll { k: 200 }))
            .unwrap()
            .with_nan_ranked_last(nan_ranked_last);
        updater.ensure_groups(1).unwrap();
        for value in [1.0, prometheus_nan, 2.0] {
            updater.update(0, value, 0).unwrap();
        }
        let state = updater.seal().state(0);
        [0.0, 1.0].map(|q| state.estimate(&SketchStatistic::Quantile { q }).unwrap())
    };
    let promql = quantiles(false);
    assert!(promql[0].is_nan() && promql[1] == 2.0, "{promql:?}");
    let sql = quantiles(true);
    assert!(sql[0] == 1.0 && sql[1].is_nan(), "{sql:?}");
}
