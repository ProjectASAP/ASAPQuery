//! Step 8b of #975: a search for a split of one counter's samples whose
//! copies' counter states, merged by `SummaryMerge`, do not give the single
//! copy's `increase` (#978).
//!
//! `mergeability` refuses a per-series counter state under
//! [`PartitionKey::ByTime`] (`NotMergeable(OrderSensitive)`), while the
//! executor merged it exactly in `mergeability_consistency`, where every
//! copy held one contiguous time range in time order. Each test here builds
//! the same counter state as that test (`Scan -> TimeRange(Range) ->
//! SummaryAgg(Counter, PerEntity) -> FinalizeExactAccumulator(Increase)`)
//! over all samples (the single copy) and over each copy of one split, and
//! compares the single copy's rows with the `SummaryMerge` of the copies'
//! states, for several seeds and 8 copies.
//!
//! The splits `PartitionKey::ByTime`'s definition allows (one contiguous,
//! half-open time range per copy) merge exactly, whatever the resets, gaps,
//! stale markers or order of the copies; samples out of order inside a copy
//! are refused by the counter build itself, merged or not. The
//! counter-examples are the splits it forbids: copies whose time ranges
//! interleave (dealt round-robin or by arrival, or late samples merged into
//! their window) and a cut between two samples at one timestamp. They stay
//! here as passing tests that assert the difference.

use super::mergeability_consistency::{
    exact, increase_readout, node, printed, range, series_schema, summary, try_run, value_update,
    Rng, EVALUATION_MS, STEP_MS,
};
use asap_executor::sources::InMemoryDataStore;
use asap_executor::values::{Batch, Value};
use planner_types::ir::operator::{
    mergeability, Mergeability, NotMergeableReason, PartitionKey, Reduction, Source,
};
use planner_types::ir::{ASAPOp, NonASAPOp, Operator, OperatorNode};
use planner_types::summary_type::{ExactKind, ExactParams};
use std::rc::Rc;
use std::sync::Arc;

const SEEDS: [u64; 8] = [7, 1_975, 424_242, 3, 978, 65_537, 8_675_309, 2_026];
const COPIES: usize = 8;
const SERIES: usize = 8;
/// Samples per series, at `STEP_MS` from `STEP_MS` to `EVALUATION_MS`.
const SAMPLES_PER_SERIES: usize = (EVALUATION_MS / STEP_MS) as usize;
/// Samples per copy of a contiguous split.
const SAMPLES_PER_COPY: usize = SAMPLES_PER_SERIES / COPIES;
/// Prometheus' stale marker, a NaN with this bit pattern.
const STALE_MARKER: u64 = 0x7ff0_0000_0000_0002;

#[derive(Clone, Copy, Debug)]
struct Sample {
    series: usize,
    ts_ms: i64,
    value: f64,
}

/// Whether series samples get resets: none, or one on the last sample of
/// every contiguous copy and one on the first sample of the next (a
/// sample below the one before it), plus one in about 20 samples
/// elsewhere.
#[derive(Clone, Copy, PartialEq)]
enum Resets {
    None,
    OnBothSidesOfEverySplit,
}

/// Each series' samples in time order: integer-valued (so exact sums do
/// not depend on their order), rising by 1 to 20 per sample, with `resets`.
fn counters(rng: &mut Rng, resets: Resets) -> Vec<Vec<Sample>> {
    (0..SERIES)
        .map(|series| {
            let mut value = 1 + rng.below(100);
            (0..SAMPLES_PER_SERIES)
                .map(|i| {
                    let on_split = i > 0
                        && (i % SAMPLES_PER_COPY == 0
                            || i % SAMPLES_PER_COPY == SAMPLES_PER_COPY - 1);
                    let reset = resets == Resets::OnBothSidesOfEverySplit
                        && i > 0
                        && (on_split || rng.below(20) == 0);
                    value = match (reset, value) {
                        // Strictly below the sample before, so a reset on
                        // two neighbouring samples is two resets.
                        (true, 0 | 1) => 0,
                        (true, before) => 1 + rng.below((before / 4).max(1)),
                        (false, before) => before + 1 + rng.below(20),
                    };
                    Sample {
                        series,
                        ts_ms: (i as i64 + 1) * STEP_MS,
                        value: value as f64,
                    }
                })
                .collect()
        })
        .collect()
}

/// The copy (of `COPIES`) whose half-open time range
/// `(c * R / COPIES, (c + 1) * R / COPIES]` holds `ts_ms`.
fn time_range_of(ts_ms: i64) -> usize {
    ((ts_ms - 1) * COPIES as i64 / EVALUATION_MS) as usize
}

/// `series` split into `COPIES` contiguous time ranges, each copy's rows in
/// time order, series by series.
fn contiguous(series: &[Vec<Sample>]) -> Vec<Vec<Sample>> {
    let mut copies = vec![vec![]; COPIES];
    for sample in series.iter().flatten() {
        copies[time_range_of(sample.ts_ms)].push(*sample);
    }
    copies
}

/// `items` in a seeded random order (Fisher-Yates).
fn shuffled<T>(rng: &mut Rng, mut items: Vec<T>) -> Vec<T> {
    for i in (1..items.len()).rev() {
        items.swap(i, rng.below(i as u64 + 1) as usize);
    }
    items
}

/// The time series a copy (or the single copy) reads: a time series'
/// `Scan`, so that the range drops stale markers, as for a stored metric.
fn table(name: &str) -> Source {
    Source::TimeSeries {
        metric: format!("counter_{name}"),
    }
}

/// The counter state of every series of table `name`, over the whole
/// range.
fn counter_state(name: &str) -> Rc<OperatorNode> {
    let scan = node(Operator::NonASAP(NonASAPOp::Scan {
        source: table(name),
        predicates: vec![],
        schema: series_schema(),
    }));
    summary(
        range(scan),
        exact(ExactKind::Counter, ExactParams::Counter),
        value_update(),
        Reduction::PerEntity,
    )
}

/// One split of a counter's samples: the single copy's rows and each
/// copy's, in the order the copies are passed to `SummaryMerge`. Rows are
/// in the order a table holds them (the order a copy received them).
struct Split {
    all: Vec<Sample>,
    copies: Vec<Vec<Sample>>,
}

impl Split {
    /// The single copy over every sample of `series` in time order.
    fn of(series: &[Vec<Sample>], copies: Vec<Vec<Sample>>) -> Self {
        Self {
            all: series.iter().flatten().copied().collect(),
            copies,
        }
    }

    /// The single copy's `increase` per series and the `SummaryMerge` of
    /// the copies' states, read the same way, as printed rows, or why the
    /// run failed.
    fn single_and_merged(&self) -> (Result<Vec<String>, String>, Result<Vec<String>, String>) {
        let schema = Arc::new(series_schema());
        let rows = |samples: &[Sample]| {
            let rows = samples
                .iter()
                .map(|s| {
                    vec![
                        Value::Utf8(format!("s{:02}", s.series).into()),
                        Value::Timestamp(s.ts_ms),
                        Value::Float64(s.value),
                    ]
                })
                .collect();
            vec![Batch::try_new(schema.clone(), rows).unwrap()]
        };
        let mut store = InMemoryDataStore::default()
            .with_raw_data(table("all"), schema.clone(), rows(&self.all))
            .unwrap();
        for (i, copy) in self.copies.iter().enumerate() {
            store = store
                .with_raw_data(table(&format!("copy{i}")), schema.clone(), rows(copy))
                .unwrap();
        }
        let store = Arc::new(store);
        let single = try_run(&increase_readout(counter_state("all")), None, &store);
        let merged = node(Operator::ASAP(ASAPOp::SummaryMerge {
            children: (0..self.copies.len())
                .map(|i| counter_state(&format!("copy{i}")))
                .collect(),
            group_by: None,
        }));
        let merged = try_run(&increase_readout(merged), None, &store);
        (
            single.map(|rows| printed(&rows)),
            merged.map(|rows| printed(&rows)),
        )
    }

    /// Whether the merge gives the single copy's rows; both must run.
    fn merges_exactly(&self) -> bool {
        let (single, merged) = self.single_and_merged();
        let single = single.unwrap_or_else(|e| panic!("single copy: {e}"));
        assert!(!single.is_empty(), "no output");
        single == merged.unwrap_or_else(|e| panic!("merged copies: {e}"))
    }
}

/// Whether the split `make` builds from each seed's generator merges
/// exactly, by seed.
fn merges_exactly_by_seed(make: impl Fn(&mut Rng) -> Split) -> Vec<bool> {
    SEEDS
        .iter()
        .map(|&seed| make(&mut Rng(seed)).merges_exactly())
        .collect()
}

// The classification these tests probe: a per-series counter state is
// refused under a by-time split.
#[test]
fn a_counter_state_is_classified_order_sensitive_by_time() {
    let state = counter_state("all");
    assert_eq!(
        mergeability(&state.operator, &state.schema, PartitionKey::ByTime),
        Mergeability::NotMergeable {
            reason: NotMergeableReason::OrderSensitive
        }
    );
}

// ---------------------------------------------------------------------------
// Splits `PartitionKey::ByTime` allows: one contiguous, half-open time range
// per copy. None breaks the merge.

// 8 contiguous copies, with a reset on the last sample of every copy and on
// the first sample of the next, and others inside copies: the merge sees
// each reset between neighbouring copies.
#[test]
fn contiguous_copies_with_resets_on_both_sides_of_every_split_merge_exactly() {
    let equal = merges_exactly_by_seed(|rng| {
        let series = counters(rng, Resets::OnBothSidesOfEverySplit);
        Split::of(&series, contiguous(&series))
    });
    assert_eq!(equal, [true; SEEDS.len()]);
}

// The same copies passed to `SummaryMerge` in a seeded random order: the
// executor orders counter states by their first sample before merging.
#[test]
fn contiguous_copies_merge_exactly_in_any_order() {
    let equal = merges_exactly_by_seed(|rng| {
        let series = counters(rng, Resets::OnBothSidesOfEverySplit);
        let copies = shuffled(rng, contiguous(&series));
        Split::of(&series, copies)
    });
    assert_eq!(equal, [true; SEEDS.len()]);
}

// Contiguous copies whose rows arrive out of order inside each copy (each
// copy's rows shuffled): the counter build refuses a sample at or before
// its series' latest applied one, in every copy and in a single copy that
// receives the same rows, so no merge of wrong states happens. (With a
// declared lateness bound the build reorders the samples first, through
// its reorder buffer, and applies them in time order.)
#[test]
fn out_of_order_samples_within_a_copy_are_refused_by_the_build() {
    const REFUSED: &str = "counter samples must have strictly increasing timestamps";
    for seed in SEEDS {
        let rng = &mut Rng(seed);
        let series = counters(rng, Resets::OnBothSidesOfEverySplit);
        let copies: Vec<Vec<Sample>> = contiguous(&series)
            .into_iter()
            .map(|copy| shuffled(rng, copy))
            .collect();
        let split = Split {
            all: copies.concat(),
            copies,
        };
        let (single, merged) = split.single_and_merged();
        for (which, result) in [("single", single), ("merged", merged)] {
            assert!(
                result.as_ref().is_err_and(|e| e.contains(REFUSED)),
                "seed {seed}, {which}: {result:?}"
            );
        }
    }
}

// Gaps across the splits: around every split, odd series miss the last 3
// samples of a copy and the first 2 of the next; series 0 has no sample in
// copy 3 and series 2 only one sample in copy 5. The merge joins the
// neighbouring samples across the gap, as the single copy does.
#[test]
fn contiguous_copies_with_gaps_across_the_split_merge_exactly() {
    let equal = merges_exactly_by_seed(|rng| {
        let series: Vec<Vec<Sample>> = counters(rng, Resets::OnBothSidesOfEverySplit)
            .into_iter()
            .map(|samples| {
                samples
                    .into_iter()
                    .enumerate()
                    .filter(|&(i, s)| {
                        let at = i % SAMPLES_PER_COPY;
                        let copy = i / SAMPLES_PER_COPY;
                        let around_split =
                            s.series % 2 == 1 && !(2..SAMPLES_PER_COPY - 3).contains(&at);
                        let emptied = s.series == 0 && copy == 3;
                        let one_left = s.series == 2 && copy == 5 && at != 7;
                        !(around_split || emptied || one_left)
                    })
                    .map(|(_, s)| s)
                    .collect()
            })
            .collect();
        Split::of(&series, contiguous(&series))
    });
    assert_eq!(equal, [true; SEEDS.len()]);
}

// Stale markers across the splits: even series end with a stale marker on
// the last sample of every copy and resume in the next. The range drops
// stale markers before the counter build, in the single copy and in every
// copy alike.
#[test]
fn contiguous_copies_with_stale_markers_across_the_split_merge_exactly() {
    let equal = merges_exactly_by_seed(|rng| {
        let mut series = counters(rng, Resets::OnBothSidesOfEverySplit);
        for samples in series.iter_mut().filter(|s| s[0].series % 2 == 0) {
            for (i, sample) in samples.iter_mut().enumerate() {
                if i % SAMPLES_PER_COPY == SAMPLES_PER_COPY - 1 {
                    sample.value = f64::from_bits(STALE_MARKER);
                }
            }
        }
        Split::of(&series, contiguous(&series))
    });
    assert_eq!(equal, [true; SEEDS.len()]);
}

// ---------------------------------------------------------------------------
// Splits `PartitionKey::ByTime` forbids: the counter-examples.

// Samples dealt to the copies round-robin, so every copy's time range spans
// the others'. Without resets the merge is still exact: it keeps the first
// and last samples, and sums the sample counts. With resets it is not: a
// copy sees a reset against its own previous sample, not the series', and
// adds that sample's value (or misses the reset when the copy's next sample
// is above it).
#[test]
fn copies_dealt_round_robin_break_the_merge_when_the_counter_resets() {
    let deal = |resets| {
        merges_exactly_by_seed(move |rng| {
            let series = counters(rng, resets);
            let mut copies = vec![vec![]; COPIES];
            for samples in &series {
                for (i, sample) in samples.iter().enumerate() {
                    copies[i % COPIES].push(*sample);
                }
            }
            Split::of(&series, copies)
        })
    };
    assert_eq!(deal(Resets::None), [true; SEEDS.len()]);
    assert_eq!(deal(Resets::OnBothSidesOfEverySplit), [false; SEEDS.len()]);
}

// Samples dealt to the copies by arrival: each sample to a seeded random
// copy, as an ingest path that deals samples to shards as they come, not by
// series, would.
#[test]
fn copies_dealt_by_arrival_break_the_merge_when_the_counter_resets() {
    let equal = merges_exactly_by_seed(|rng| {
        let series = counters(rng, Resets::OnBothSidesOfEverySplit);
        let mut copies = vec![vec![]; COPIES];
        for sample in series.iter().flatten() {
            copies[rng.below(COPIES as u64) as usize].push(*sample);
        }
        Split::of(&series, copies)
    });
    assert_eq!(equal, [false; SEEDS.len()]);
}

// Late samples merged into their window: copy 0 holds the samples that came
// on time, copy 1 the late ones, among them the sample just before every
// reset. Copy 0 then sees each reset against the sample before the late
// one and adds the wrong value. This is the merge the data plane avoids by
// computing a counter's window again from raw samples when late samples
// come (`asap-parallelism`'s `holds_order_sensitive_state`, which reads
// this classification).
#[test]
fn late_samples_merged_into_their_window_break_the_merge() {
    let equal = merges_exactly_by_seed(|rng| {
        let series = counters(rng, Resets::OnBothSidesOfEverySplit);
        let (mut on_time, mut late) = (vec![], vec![]);
        for samples in &series {
            for (i, sample) in samples.iter().enumerate() {
                let before_reset = samples
                    .get(i + 1)
                    .is_some_and(|next| next.value < sample.value);
                if before_reset || rng.below(10) == 0 {
                    late.push(*sample);
                } else {
                    on_time.push(*sample);
                }
            }
        }
        Split::of(&series, vec![on_time, late])
    });
    assert_eq!(equal, [false; SEEDS.len()]);
}

// A split between two samples of a series at one timestamp (the same
// sample sent twice, or a second value at that time), cutting by row
// rather than by time. A single copy holding both rows refuses them (the
// build needs strictly increasing timestamps), and the stored series keeps
// the first, as Prometheus does. Each copy holds one of the two and builds
// without error, so the merge takes both. With a second value, the next
// copy's resets are seen against it and the delta is wrong. The same sample
// sent twice merges exactly here: the merge counts it twice, but the sample
// count only moves the extrapolation when it flips a side between full and
// half-interval extrapolation, which this data does not. A time-range
// split puts both rows in one copy.
#[test]
fn a_split_between_equal_timestamps_breaks_the_merge() {
    for same_value in [true, false] {
        let equal = merges_exactly_by_seed(|rng| {
            let series = counters(rng, Resets::OnBothSidesOfEverySplit);
            let mut copies = vec![vec![]; COPIES];
            for samples in &series {
                for (i, sample) in samples.iter().enumerate() {
                    let copy = i / SAMPLES_PER_COPY;
                    copies[copy].push(*sample);
                    // The last sample of a copy again, as the next copy's
                    // first row.
                    if i % SAMPLES_PER_COPY == SAMPLES_PER_COPY - 1 && copy + 1 < COPIES {
                        let value = match same_value {
                            true => sample.value,
                            false => sample.value + 1.0 + rng.below(50) as f64,
                        };
                        copies[copy + 1].push(Sample { value, ..*sample });
                    }
                }
            }
            let split = Split::of(&series, copies);
            let both = split.copies.concat();
            let with_both = Split {
                all: both.clone(),
                copies: vec![both],
            };
            assert!(with_both.single_and_merged().0.is_err());
            split
        });
        assert_eq!(equal, [same_value; SEEDS.len()], "same value: {same_value}");
    }
}
