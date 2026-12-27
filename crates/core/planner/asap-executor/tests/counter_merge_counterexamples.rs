//! Step 8b of #975: a search for a split of one counter's samples whose
//! copies' counter states, merged by `SummaryMerge`, do not give the single
//! copy's `increase` (#978).
//!
//! `mergeability` refused a per-series counter state under
//! [`PartitionKey::ByTime`] (`NotMergeable(OrderSensitive)`), while the
//! executor merged it exactly in `mergeability_consistency`, where every
//! copy held one contiguous time range in time order. The search found no
//! counter-example the definition allows, so the per-series counter state now merges
//! by time (`Merge { Algebraic, SummaryMerge }`). Each test here builds
//! the same counter state as that test (`Scan -> TimeRange(Range) ->
//! SummaryAgg(Counter, PerEntity) -> FinalizeExactAccumulator(Increase)`)
//! over all samples (the single copy) and over each copy of one split, and
//! compares the single copy's rows with the `SummaryMerge` of the copies'
//! states, for several seeds and 8 copies.
//!
//! The splits `PartitionKey::ByTime`'s definition allows (one contiguous,
//! half-open time range `[start, end)` per copy) merge exactly, whatever the
//! resets, gaps, stale markers, NaNs, row order (series-major or
//! time-major) or order of the copies; samples out of order inside a copy
//! are refused by the counter build itself, merged or not, unless the data
//! declares a lateness bound, under which they are reordered and merge
//! exactly. The
//! counter-examples are the splits it forbids: copies whose time ranges
//! interleave (dealt round-robin or by arrival, or late samples merged into
//! their window) and a cut between two samples at one timestamp. They stay
//! here as passing tests that assert the difference ([`PartitionKey::ByTime`]
//! says why they are not by-time splits).
//!
//! These results are for a per-series state (`PerEntity`). A grouped
//! counter state (`by (job)`, one state over several series' samples) is
//! probed at the end of the file; its outcome depends on the row order.

use super::mergeability_consistency::{
    exact, increase_readout, node, printed, range, rate_readout, summary, try_run_with_lateness,
    value_update, Rng, EVALUATION_MS, STEP_MS,
};
use asap_executor::sources::InMemoryDataStore;
use asap_executor::values::Value;
use asap_executor::Batch;
use planner_types::ir::operator::{
    mergeability, FinalStep, MergeClass, Mergeability, NotMergeableReason, PartitionKey, Reduction,
    Source,
};
use planner_types::ir::schema::{DataType, Field, Schema};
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
/// The width of one copy's time range in a contiguous split.
const COPY_WIDTH_MS: i64 = EVALUATION_MS / COPIES as i64;
/// Prometheus' stale marker, a NaN with this bit pattern.
const STALE_MARKER: u64 = 0x7ff0_0000_0000_0002;
/// The counter build's error for a row at or before its group's latest
/// applied row.
const REFUSED_OUT_OF_ORDER: &str = "counter samples must have strictly increasing timestamps";
/// The `job` column of [`counter_schema`].
const JOB_COLUMN: usize = 3;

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
                    // A counter at 0 cannot drop, so it rises instead.
                    let reset = resets == Resets::OnBothSidesOfEverySplit
                        && i > 0
                        && value > 0
                        && (on_split || rng.below(20) == 0);
                    value = match (reset, value) {
                        // Strictly below the sample before, so a reset on
                        // two neighbouring samples is two resets.
                        (true, 1) => 0,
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

/// The copy (of `COPIES`) whose half-open time range `[start, end)` holds
/// `ts_ms`: copy `c` holds `[STEP_MS + c * W, STEP_MS + (c + 1) * W)` for
/// `W = COPY_WIDTH_MS`, so the first sample (at `STEP_MS`) opens copy 0 and
/// each copy holds `SAMPLES_PER_COPY` samples of a series.
fn time_range_of(ts_ms: i64) -> usize {
    ((ts_ms - STEP_MS) / COPY_WIDTH_MS) as usize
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

/// The counter's rows `series, ts, value, job`, closed: `series` and
/// `job` are every label, so together they identify the series. `job` is
/// `j0` for even series and `j1` for odd ones.
fn counter_schema() -> Schema {
    Schema {
        closed: true,
        ..Schema::with_time_index(
            vec![
                Field::plain("series", DataType::Utf8, false),
                Field::plain("ts", DataType::Timestamp, false),
                Field::plain("value", DataType::Float64, false),
                Field::plain("job", DataType::Utf8, false),
            ],
            1,
            vec![],
        )
    }
}

/// The counter state of table `name` by `reduction`, over the whole range.
fn counter_state(name: &str, reduction: Reduction) -> Rc<OperatorNode> {
    let scan = node(Operator::NonASAP(NonASAPOp::Scan {
        source: table(name),
        predicates: vec![],
        schema: counter_schema(),
    }));
    summary(
        range(scan),
        exact(ExactKind::Counter, ExactParams::Counter),
        value_update(),
        reduction,
    )
}

/// How a split's merge compares with the single copy, or which side the
/// counter build refuses.
#[derive(Debug, PartialEq)]
enum Outcome {
    Agree,
    Differ,
    SingleRefused,
    MergedRefused,
    BothRefused,
}

/// One split of a counter's samples: the single copy's rows and each
/// copy's, in the order the copies are passed to `SummaryMerge`. Rows are
/// in the order a table holds them (the order a copy received them). The
/// state is built by `reduction`, with the rows declared at most
/// `max_out_of_order_ms` late when given, and read by `readout`.
struct Split {
    all: Vec<Sample>,
    copies: Vec<Vec<Sample>>,
    reduction: Reduction,
    max_out_of_order_ms: Option<u64>,
    readout: fn(Rc<OperatorNode>) -> Rc<OperatorNode>,
}

impl Split {
    /// The single copy over every sample of `series` in time order, series
    /// by series, and per-series states.
    fn of(series: &[Vec<Sample>], copies: Vec<Vec<Sample>>) -> Self {
        Self {
            all: series.iter().flatten().copied().collect(),
            copies,
            reduction: Reduction::PerEntity,
            max_out_of_order_ms: None,
            readout: increase_readout,
        }
    }

    /// The same split, read as a `rate` instead of an `increase`.
    fn read_as_rate(self) -> Self {
        Self {
            readout: rate_readout,
            ..self
        }
    }

    /// The same split with every table's rows time-major: all series'
    /// samples at one time before any later sample, as ingest receives
    /// them.
    fn time_major(mut self) -> Self {
        for rows in std::iter::once(&mut self.all).chain(&mut self.copies) {
            rows.sort_by_key(|s| (s.ts_ms, s.series));
        }
        self
    }

    /// The same split, with one counter state per job.
    fn by_job(self) -> Self {
        Self {
            reduction: Reduction::by(vec![JOB_COLUMN]),
            ..self
        }
    }

    fn store(&self) -> Arc<InMemoryDataStore> {
        let schema = Arc::new(counter_schema());
        let rows = |samples: &[Sample]| {
            let rows = samples
                .iter()
                .map(|s| {
                    vec![
                        Value::Utf8(format!("s{:02}", s.series).into()),
                        Value::Timestamp(s.ts_ms),
                        Value::Float64(s.value),
                        Value::Utf8(format!("j{}", s.series % 2).into()),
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
        Arc::new(store)
    }

    /// The `increase` (or `rate`) read from `state`, as printed rows, or
    /// why the run failed.
    fn read(&self, state: Rc<OperatorNode>) -> Result<Vec<String>, String> {
        try_run_with_lateness(
            &(self.readout)(state),
            None,
            &self.store(),
            self.max_out_of_order_ms,
        )
        .map(|rows| printed(&rows))
    }

    /// The single copy's `increase`.
    fn single(&self) -> Result<Vec<String>, String> {
        self.read(counter_state("all", self.reduction.clone()))
    }

    /// The `increase` of the `SummaryMerge` of the copies' states.
    fn merged(&self) -> Result<Vec<String>, String> {
        self.read(node(Operator::ASAP(ASAPOp::SummaryMerge {
            children: (0..self.copies.len())
                .map(|i| counter_state(&format!("copy{i}"), self.reduction.clone()))
                .collect(),
            group_by: None,
        })))
    }

    /// Whether the merge gives the single copy's rows; both must run.
    fn merges_exactly(&self) -> bool {
        let single = self.single().unwrap_or_else(|e| panic!("single copy: {e}"));
        assert!(!single.is_empty(), "no output");
        single
            == self
                .merged()
                .unwrap_or_else(|e| panic!("merged copies: {e}"))
    }

    fn outcome(&self) -> Outcome {
        match (self.single(), self.merged()) {
            (Ok(single), Ok(merged)) if single == merged => Outcome::Agree,
            (Ok(_), Ok(_)) => Outcome::Differ,
            (Err(_), Ok(_)) => Outcome::SingleRefused,
            (Ok(_), Err(_)) => Outcome::MergedRefused,
            (Err(_), Err(_)) => Outcome::BothRefused,
        }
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

// The classification these tests probe: a per-series counter state
// merges under a by-time split (#978).
#[test]
fn a_per_series_counter_state_is_classified_mergeable_by_time() {
    let state = counter_state("all", Reduction::PerEntity);
    assert_eq!(
        mergeability(&state.operator, &state.schema, PartitionKey::ByTime),
        Mergeability::Merge {
            class: MergeClass::Algebraic,
            final_step: FinalStep::SummaryMerge,
        }
    );
}

// A grouped counter build (`by (job)`) is refused under a by-time split:
// whether its single copy answers at all depends on the order its series'
// rows arrive in (see the grouped tests at the end of the file).
#[test]
fn a_grouped_counter_build_is_classified_order_sensitive_by_time() {
    let state = counter_state("all", Reduction::by(vec![JOB_COLUMN]));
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

// The same copies with time-major rows in every table (all series' samples
// at one time before any later sample), as ingest receives them: a
// per-series build reads each series in time order either way.
#[test]
fn contiguous_copies_with_time_major_rows_merge_exactly() {
    let equal = merges_exactly_by_seed(|rng| {
        let series = counters(rng, Resets::OnBothSidesOfEverySplit);
        Split::of(&series, contiguous(&series)).time_major()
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
// copy's rows shuffled), with no lateness bound declared: the counter build
// refuses a sample at or before its series' latest applied one, in every
// copy and in a single copy that receives the same rows, so no merge of
// wrong states happens.
#[test]
fn out_of_order_samples_within_a_copy_are_refused_by_the_build() {
    for seed in SEEDS {
        let rng = &mut Rng(seed);
        let series = counters(rng, Resets::OnBothSidesOfEverySplit);
        let copies: Vec<Vec<Sample>> = contiguous(&series)
            .into_iter()
            .map(|copy| shuffled(rng, copy))
            .collect();
        let split = Split {
            all: copies.concat(),
            ..Split::of(&series, copies)
        };
        for (which, result) in [("single", split.single()), ("merged", split.merged())] {
            assert!(
                result
                    .as_ref()
                    .is_err_and(|e| e.contains(REFUSED_OUT_OF_ORDER)),
                "seed {seed}, {which}: {result:?}"
            );
        }
    }
}

// The same shuffled copies with the data's lateness bound declared as one
// copy's width (`RunContext::with_max_out_of_order_ms`): the counter build
// holds each series' rows in its reorder buffer and applies them in time
// order, so the copies merge into the single copy's answer.
#[test]
fn out_of_order_samples_within_a_copy_merge_exactly_under_a_lateness_bound() {
    let equal = merges_exactly_by_seed(|rng| {
        let series = counters(rng, Resets::OnBothSidesOfEverySplit);
        let copies = contiguous(&series)
            .into_iter()
            .map(|copy| shuffled(rng, copy))
            .collect();
        Split {
            max_out_of_order_ms: Some(COPY_WIDTH_MS as u64),
            ..Split::of(&series, copies)
        }
    });
    assert_eq!(equal, [true; SEEDS.len()]);
}

// Gaps across the splits: around every split, odd series miss the last 3
// samples of a copy and the first 2 of the next; series 0 has no sample in
// copy 3 and series 2 only one sample in copy 5. The merge joins the
// neighbouring samples across the gap, as the single copy does. The odd
// series lose the reset samples on both sides of each split, but the
// samples after the gap continue from the reset values, below the samples
// before it, so each of those resets now falls across the gap, between
// neighbouring copies.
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

// An ordinary NaN (not a stale marker) on the last sample of every copy
// and on the first sample of the next, in odd series. A NaN compares false,
// so it is never a reset, and it hides the reset beside it: the single
// copy compares neighbouring samples, and the merge neighbouring copies'
// last and first samples, the same way.
#[test]
fn contiguous_copies_with_nans_across_the_split_merge_exactly() {
    let equal = merges_exactly_by_seed(|rng| {
        let mut series = counters(rng, Resets::OnBothSidesOfEverySplit);
        for samples in series.iter_mut().filter(|s| s[0].series % 2 == 1) {
            for (i, sample) in samples.iter_mut().enumerate() {
                let at = i % SAMPLES_PER_COPY;
                if i > 0 && (at == 0 || at == SAMPLES_PER_COPY - 1) {
                    sample.value = f64::NAN;
                }
            }
        }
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

/// A series' sample times, in ms: the first at `first_ms`, then every 10 s
/// up to half the range, then every 90 s up to the range's end (exclusive),
/// so the copies of the first half average 10 s between samples and those
/// of the second half 90 s.
fn dense_then_sparse(first_ms: i64) -> Vec<i64> {
    let half = EVALUATION_MS / 2;
    let mut times = vec![first_ms];
    while let Some(&last) = times.last() {
        let next = last + if last < half { 10_000 } else { 90_000 };
        if next >= EVALUATION_MS {
            break;
        }
        times.push(next);
    }
    times
}

/// The average time between `times`' samples, in ms.
fn average_interval_ms(times: &[i64]) -> f64 {
    (times[times.len() - 1] - times[0]) as f64 / (times.len() - 1) as f64
}

// Prometheus extrapolates a side of the range to its bound only when the
// nearest sample lies within 1.1 average sample intervals of it, else by
// half an interval; the average is over the whole range's samples, so it
// depends on the sample count. Series s00's first sample, and series s01's
// last (s00 mirrored), lie 1 % inside or 1 % outside that threshold of the
// whole series, while the copies' own average intervals (10 s at the start,
// 90 s at the end) would decide the other way for one of the two targets.
// The merged state keeps the first and last samples and sums the counts, so
// it extrapolates as the single copy does, for `increase` and `rate`.
#[test]
fn extrapolation_near_the_threshold_merges_exactly() {
    for target in [0.99, 1.01] {
        // The first sample time whose distance from the range start is
        // closest to `target` x 1.1 average intervals.
        let first_ms = (1..=60_000)
            .min_by_key(|&first_ms: &i64| {
                let ratio =
                    first_ms as f64 / (1.1 * average_interval_ms(&dense_then_sparse(first_ms)));
                ((ratio - target).abs() * 1e9) as i64
            })
            .unwrap();
        let times = dense_then_sparse(first_ms);
        let threshold_ms = 1.1 * average_interval_ms(&times);
        assert_eq!(first_ms as f64 > threshold_ms, target > 1.0, "{first_ms}");
        // Copy 0's own threshold (about 11 s) lies far below.
        assert!(first_ms as f64 > 1.5 * 1.1 * 10_000.0, "{first_ms}");
        let mirrored: Vec<i64> = times.iter().rev().map(|t| EVALUATION_MS - t).collect();
        let series: Vec<Vec<Sample>> = [times, mirrored]
            .into_iter()
            .enumerate()
            .map(|(series, times)| {
                times
                    .into_iter()
                    .enumerate()
                    .map(|(i, ts_ms)| Sample {
                        series,
                        ts_ms,
                        value: 10_000.0 + 3.0 * i as f64,
                    })
                    .collect()
            })
            .collect();
        let split = || Split::of(&series, contiguous(&series));
        assert!(split().merges_exactly(), "increase, target {target}");
        assert!(
            split().read_as_rate().merges_exactly(),
            "rate, target {target}"
        );
    }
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
// come (`needs_consecutive_samples`, which reads the state's kind).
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
// copy's resets are seen against it and the delta is wrong. With the same
// value, the merge counts the sample twice: 7 extra samples shorten the
// average interval extrapolation compares with, from about 14.99 s to
// 14.57 s. The first sample sits 16.2 s after the range start, within 1.1
// intervals for the single copy (full extrapolation to the start) but not
// for the merge (half an interval), so the answers differ. Values start
// above 1000, so the counter's zero point does not cap the extrapolation
// first. A time-range split puts both rows in one copy.
#[test]
fn a_split_between_equal_timestamps_breaks_the_merge() {
    for same_value in [true, false] {
        let equal = merges_exactly_by_seed(|rng| {
            let mut series = counters(rng, Resets::OnBothSidesOfEverySplit);
            for samples in &mut series {
                samples[0].ts_ms = 16_200;
                for sample in samples.iter_mut() {
                    sample.value += 1_000.0;
                }
            }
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
            let with_both = Split {
                all: split.copies.concat(),
                ..Split::of(&series, vec![])
            };
            assert!(with_both
                .single()
                .is_err_and(|e| e.contains(REFUSED_OUT_OF_ORDER)));
            split
        });
        assert_eq!(equal, [false; SEEDS.len()], "same value: {same_value}");
    }
}

// ---------------------------------------------------------------------------
// A grouped counter state (`by (job)`): one state over the samples of
// several series. The build orders samples per group, not per series, so
// the conclusions above, for per-series states, do not carry over.

/// Series 0 (`A`) and series 2 (`B`), both of job `j0`: A at 10 s = 100,
/// A at 60 s = 150, B at 20 s = 5, split at 50 s into `[0, 50 s)` and
/// `[50 s, ...)`.
fn two_series_of_one_job() -> Split {
    let sample = |series, ts_s: i64, value| Sample {
        series,
        ts_ms: ts_s * 1_000,
        value,
    };
    let (a10, a60, b20) = (
        sample(0, 10, 100.0),
        sample(0, 60, 150.0),
        sample(2, 20, 5.0),
    );
    Split {
        all: vec![a10, a60, b20],
        ..Split::of(&[], vec![vec![a10, b20], vec![a60]])
    }
    .by_job()
}

// The two-series example. Series-major rows (A's, then B's): the single
// copy refuses B at 20 s after A at 60 s, while each copy's rows are in
// time order, so the merge answers. Time-major rows: the single copy reads
// 100, 5, 150 as one counter with a reset, as the merge does.
#[test]
fn a_grouped_counter_state_split_by_time_depends_on_row_order() {
    assert_eq!(two_series_of_one_job().outcome(), Outcome::SingleRefused);
    assert_eq!(
        two_series_of_one_job().time_major().outcome(),
        Outcome::Agree
    );
}

// The seeded counters by job, contiguous copies. With the series sampled
// at the same times (as one scrape interval gives), a job's two series
// have a sample at one time, which the build refuses in the single copy
// and in the copies, whatever the row order. With each series' samples
// staggered (series `s` at `s * 100` ms before the shared times),
// series-major rows are still refused (a job's second series goes back in
// time), and time-major rows build one counter per job over its series'
// interleaved samples, which the merge joins like a per-series counter.
#[test]
fn grouped_counter_states_of_contiguous_copies_by_row_order() {
    for seed in SEEDS {
        let series = counters(&mut Rng(seed), Resets::OnBothSidesOfEverySplit);
        let mut staggered = series.clone();
        for sample in staggered.iter_mut().flatten() {
            sample.ts_ms -= sample.series as i64 * 100;
        }
        let split = |series: &[Vec<Sample>]| Split::of(series, contiguous(series)).by_job();
        let outcomes = [
            split(&series).outcome(),
            split(&series).time_major().outcome(),
            split(&staggered).outcome(),
            split(&staggered).time_major().outcome(),
        ];
        use Outcome::{Agree, BothRefused};
        assert_eq!(
            outcomes,
            [BothRefused, BothRefused, BothRefused, Agree],
            "seed {seed}"
        );
    }
}
