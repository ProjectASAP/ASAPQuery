//! Golden values for every summary kernel before it moves out of
//! `asap-executor` (ProjectASAP/ASAPPlanner#1506): on fixed inputs, the serialized state after a
//! build and after a merge, and the estimates, bit for bit. A state is pinned
//! as `<length>:<FNV-1a 64>` of its bytes; an estimate as its shortest
//! round-trip decimal. Public API only, through the `kernels` alias, so the
//! file moves with the kernels by changing the `use` lines.
use asap_executor::factory::{AccumulatorUpdater, DDSketchAccumulatorUpdater};
use asap_executor::summary_kernels as kernels;
use asap_executor::values::Value;
use asap_executor::AggregateCore;
use asap_sketchlib::input::HydraCounter;
use asap_sketchlib::Hydra;
use kernels::exact::ExactAccumulator;
use kernels::univmon::UnivMonAccumulator;
use kernels::weighted_frequency::{FrequencyAlgorithm, FrequencySketch, WeightedFrequency};
use kernels::{
    CountMinSketchAccumulator, DDSketchAccumulator, DatasketchesKLLAccumulator, HllRegisters,
    HllSketchAccumulator, HydraCms, HydraCmsGroup, HydraKllSketchAccumulator, IncreaseAccumulator,
    KmvAccumulator,
};
use planner_types::ir::scalar::ColumnRef;
use planner_types::ir::schema::FieldDataType;
use planner_types::summary_type::{CounterReadout, ExactKind, ExactParams, SketchStatistic};
use std::sync::Arc;

/// `<length>:<FNV-1a 64 hex>` of `bytes`.
fn pin(bytes: &[u8]) -> String {
    let hash = bytes.iter().fold(0xcbf2_9ce4_8422_2325u64, |h, &b| {
        (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3)
    });
    format!("{}:{hash:016x}", bytes.len())
}

/// An estimate as its shortest round-trip decimal, or `err`.
fn num<E>(result: Result<f64, E>) -> String {
    result.map_or_else(|_| "err".into(), |v| format!("{v:?}"))
}

fn stats(state: &dyn AggregateCore, queries: &[SketchStatistic]) -> Vec<String> {
    queries.iter().map(|q| num(state.estimate(q))).collect()
}

/// Pins `bytes(a) bytes(a ⋃ b) answers(a) answers(a ⋃ b)`, joined by
/// `|`, against `expected`; a refused merge pins as `merge refused`.
fn check<T: AggregateCore + Clone + 'static>(
    a: T,
    b: T,
    bytes: impl Fn(&T) -> Vec<u8>,
    answers: impl Fn(&T) -> Vec<String>,
    expected: &str,
) {
    let merged = a.merge_with(&b).ok();
    let m = merged
        .as_ref()
        .map(|m| m.as_any().downcast_ref::<T>().unwrap());
    let mut actual = vec![pin(&bytes(&a))];
    actual.push(m.map_or("merge refused".into(), |m| pin(&bytes(m))));
    actual.extend(answers(&a));
    actual.extend(m.map(&answers).unwrap_or_default());
    assert_eq!(actual.join("|"), expected);
}

fn quantiles() -> Vec<SketchStatistic> {
    [0.0, 0.1, 0.5, 0.9, 1.0]
        .map(|q| SketchStatistic::Quantile { q })
        .to_vec()
}

fn bare_count() -> SketchStatistic {
    SketchStatistic::PointCount {
        key: ColumnRef::SampleValue,
        value: None,
    }
}

// KLL: ASAPv1 bytes and quantiles after build and merge, without (k = 1000)
// and with (k = 20) compaction. The bytes carry the compaction coin, which
// `DatasketchesKLLAccumulator::new` seeds from the wall clock, so each state
// starts from a seeded sketch and is filled through the kernel.
#[test]
fn kll_golden() {
    for (k, expected) in [(1000, "1438:5dfd12d474b481a2|2789:40629d00c4707c5a|0.0|21.0|111.0|201.0|223.5|0.0|41.75|131.75|221.75|263.75"), (20, "356:bc50fbd7c2755868|276:e06f15190dfca963|3.0|15.0|115.5|205.5|223.5|3.0|27.0|130.5|223.25|253.25")] {
        let filled = |offset: f64, seed: u64| {
            let seeded = asap_sketchlib::Kll::with_k_and_seed(k, seed);
            let mut s = DatasketchesKLLAccumulator::restore_from_disk(seeded).unwrap();
            (0..150).for_each(|v| s.update(f64::from(v) * 1.5 + offset));
            s
        };
        check(
            filled(0.0, 7),
            filled(40.25, 11),
            |s| s.sketch().to_asapv1().unwrap(),
            |s| stats(s, &quantiles()),
            expected,
        );
    }
}

// HLL (precision 12): ASAPv1 register bytes and cardinality after build and merge.
#[test]
fn hll_golden() {
    let filled = |offset: u32| {
        let mut s = HllSketchAccumulator::new(12).unwrap();
        (0..2000u32).for_each(|v| s.update(&(v + offset).to_le_bytes()));
        s
    };
    check(
        filled(0),
        filled(1000),
        |s| match s.sketch() {
            HllRegisters::P12(hll) => hll.to_asapv1().unwrap(),
            _ => unreachable!("built at precision 12"),
        },
        |s| stats(s, &[SketchStatistic::Cardinality]),
        "4434:ed7c4212518424bf|4434:1493481c09bf5e3a|2010.0|2981.0",
    );
}

// Count-Min: ASAPv1 bytes, total weight and per-key counts after build and merge.
#[test]
fn count_min_golden() {
    let filled = |offset: usize| {
        let mut s = CountMinSketchAccumulator::new(3, 128).unwrap();
        (0..100).for_each(|v| s.update(&format!("k{}", (v + offset) % 30), 0.5 + v as f64));
        s
    };
    let answers = |s: &CountMinSketchAccumulator| {
        let mut out = stats(s, &[bare_count()]);
        out.extend(
            (0..30)
                .step_by(7)
                .map(|k| format!("{:?}", s.query_key(&[format!("k{k}")]))),
        );
        out
    };
    check(filled(0), filled(7), |s| s.sketch().to_asapv1().unwrap(), answers, "3823:aa69ee9b52eda4fa|3823:a5a1d8b5f84d29cf|5000.0|182.0|210.0|133.5|154.5|175.5|10000.0|342.5|392.0|343.5|288.0|330.0");
}

// DDSketch (α = 0.01), built through its ingest updater: ASAPv1 bytes and
// quantiles after build and merge, including a zero and a negative sample.
#[test]
fn ddsketch_golden() {
    let filled = |offset: f64| {
        let mut updater = DDSketchAccumulatorUpdater::new(0.01);
        for v in (-20..=200).map(|v| f64::from(v) * 0.75 + offset) {
            updater.update_single(v, 0).unwrap();
        }
        let state = Box::new(updater).into_accumulator();
        state
            .as_any()
            .downcast_ref::<DDSketchAccumulator>()
            .unwrap()
            .clone()
    };
    check(
        filled(0.0),
        filled(50.0),
        |s| s.sketch().to_asapv1().unwrap(),
        |s| stats(s, &quantiles()),
        "704:435bc07db6ed0825|768:d6c2e1fd33590f44|-15.029881751769699|1.5067630358630384|67.36262502452088|132.96859962210385|149.9222771567336|-15.029881751769699|18.067581359371015|92.76793077851231|165.69029301849542|198.3684859812456",
    );
}

// KMV (k = 64): ASAPv1 bytes and cardinality after build and merge.
#[test]
fn kmv_golden() {
    let filled = |offset: u32| {
        let mut s = KmvAccumulator::new(64);
        (0..500u32).for_each(|v| s.insert_sample(f64::from(v + offset)));
        s
    };
    check(
        filled(0),
        filled(250),
        |s| s.sketch().to_asapv1().unwrap(),
        |s| stats(s, &[SketchStatistic::Cardinality]),
        "906:9de49ced412f86be|906:1f3ef2d42bbc2a45|434.241401352354|672.0017022029202",
    );
}

// HydraKLL: ASAPv1 grid bytes and per-key quantiles after build and merge.
// Its KLL cells carry a compaction coin seeded from the wall clock by
// `HydraKllSketchAccumulator::new`, so the grid starts from seeded cells.
#[test]
fn hydra_kll_golden() {
    let filled = |offset: f64| {
        let cell = HydraCounter::Kll(asap_sketchlib::Kll::with_k_and_seed(40, 7));
        let grid = Hydra::with_schema(3, 16, ["key"], cell).unwrap();
        let mut s = HydraKllSketchAccumulator::restore_from_disk(grid).unwrap();
        (0..300).for_each(|v| s.update(&[format!("g{}", v % 5)], f64::from(v) + offset));
        s
    };
    let answers = |s: &HydraKllSketchAccumulator| {
        let keys = (0..5).flat_map(|g| [0.1, 0.5, 0.9].map(move |q| (g, q)));
        keys.map(|(g, q)| format!("{:?}", s.query_key(&[format!("g{g}")], q)))
            .collect()
    };
    check(filled(0.0), filled(0.5), |s| s.sketch().to_asapv1().unwrap(), answers, "5689:b8ba08a040e6df3b|4964:832499d4cd4a0805|30.0|150.0|265.0|26.0|146.0|267.0|32.0|152.0|267.0|33.0|153.0|268.0|34.0|154.0|269.0|20.5|140.5|260.5|26.5|146.5|267.5|22.5|142.5|262.5|23.5|143.5|263.5|24.5|144.5|264.5");
}

// Hydra-CMS: ASAPv1 grid bytes and one group's item counts after build and merge.
#[test]
fn hydra_cms_golden() {
    let filled = |offset: i32| {
        let mut grid = HydraCms::new(3, 64, 128, 3).unwrap();
        for i in 0..300 {
            let item = format!("i{}", (i * 13 + offset) % 25);
            grid.count(&format!("g{}", i % 7), &item, 1 + i % 3)
                .unwrap();
        }
        HydraCmsGroup {
            grid: Arc::new(grid),
            group: "g3".into(),
        }
    };
    let points: Vec<_> = (0..25)
        .step_by(4)
        .map(|i| SketchStatistic::PointCount {
            key: ColumnRef::SampleValue,
            value: Some(format!("i{i}")),
        })
        .collect();
    check(
        filled(0),
        filled(4),
        |s| s.grid.sketch().to_asapv1().unwrap(),
        |s| stats(s, &points),
        "74140:c22158f5f391a2af|74140:43e027352769e793|1.0|3.0|3.0|3.0|2.0|5.0|5.0|5.0|4.0|6.0|6.0|5.0|7.0|10.0",
    );
}

// UnivMon: ASAPv1 bytes and L1, cardinality, L2 and entropy after build and
// merge. Twelve Int64 identities fit every heap, so the merge evicts none
// (an eviction's tie-break follows hash-set order and differs run to run).
#[test]
fn univmon_golden() {
    let filled = |offset: i64| {
        let mut s = UnivMonAccumulator::new(16, 3, 256, 4).unwrap();
        for v in 0..500i64 {
            s.insert_value(&Value::Int64((v * 31 + offset) % 12))
                .unwrap();
        }
        s
    };
    let queries = [
        bare_count(),
        SketchStatistic::Cardinality,
        SketchStatistic::FrequencyL2,
        SketchStatistic::FrequencyEntropy,
    ];
    check(
        filled(0),
        filled(5),
        |s| s.sketch().to_asapv1().unwrap(),
        // 12 significant digits: a merged UnivMon sums its heap in hash-set
        // order, so its entropy differs run to run in the last bits.
        |s| queries.iter().map(|q| format!("{:.11e}", s.estimate(q).unwrap())).collect(),
        "3727:585101c6821e35af|3727:f8fa05d7fbf186e3|5.00000000000e2|1.20000000000e1|1.44346804606e2|3.58486991904e0|1.00000000000e3|1.20000000000e1|2.88690145312e2|3.58488730133e0",
    );
}

fn frequency_bytes(s: &WeightedFrequency) -> Vec<u8> {
    match s.sketch() {
        FrequencySketch::Cms(s) => s.to_asapv1(),
        FrequencySketch::CountSketch(s) => s.to_asapv1(),
        FrequencySketch::CmsHeap(s) => s.to_asapv1(),
        FrequencySketch::CountSketchHeap(s) => s.to_asapv1(),
    }
    .unwrap()
}

// Weighted frequency, each of Count-Min and Count Sketch without and with a
// heap: ASAPv1 bytes, top-k rows and point estimates after build and merge.
#[test]
fn weighted_frequency_golden() {
    let cases = [
        (FrequencyAlgorithm::Cms, 0, "11888:a1e092fcca9b7a10|11888:71e3b3469d2c854f|[]|1.0|6.5|5.5|4.5|3.5|[]|3.5|8.0|12.5|10.5|8.5"),
        (FrequencyAlgorithm::Cms, 8, "12076:fc866de0d8ffb2d8|12076:31cdcc1ebf2d12c6|[[Ok([2, 11, 0, 0, 0, 0, 0, 0, 0]), Ok([3, 0, 0, 0, 0, 0, 0, 28, 64])], [Ok([2, 24, 0, 0, 0, 0, 0, 0, 0]), Ok([3, 0, 0, 0, 0, 0, 0, 28, 64])], [Ok([2, 37, 0, 0, 0, 0, 0, 0, 0]), Ok([3, 0, 0, 0, 0, 0, 0, 28, 64])], [Ok([2, 9, 0, 0, 0, 0, 0, 0, 0]), Ok([3, 0, 0, 0, 0, 0, 0, 26, 64])]]|1.0|6.5|5.5|4.5|3.5|[[Ok([2, 5, 0, 0, 0, 0, 0, 0, 0]), Ok([3, 0, 0, 0, 0, 0, 0, 41, 64])], [Ok([2, 18, 0, 0, 0, 0, 0, 0, 0]), Ok([3, 0, 0, 0, 0, 0, 0, 41, 64])], [Ok([2, 31, 0, 0, 0, 0, 0, 0, 0]), Ok([3, 0, 0, 0, 0, 0, 0, 41, 64])], [Ok([2, 3, 0, 0, 0, 0, 0, 0, 0]), Ok([3, 0, 0, 0, 0, 0, 0, 39, 64])]]|3.5|8.0|12.5|10.5|8.5"),
        (FrequencyAlgorithm::CountSketch, 0, "11888:f7c2289c61db54bc|11888:e12d8264499c2151|[]|1.0|6.5|5.5|4.5|3.5|[]|3.5|8.0|12.5|10.5|8.5"),
        (FrequencyAlgorithm::CountSketch, 8, "12076:c49c2f7d218b6abc|12076:f1864feeecde3415|[[Ok([2, 11, 0, 0, 0, 0, 0, 0, 0]), Ok([3, 0, 0, 0, 0, 0, 0, 28, 64])], [Ok([2, 24, 0, 0, 0, 0, 0, 0, 0]), Ok([3, 0, 0, 0, 0, 0, 0, 28, 64])], [Ok([2, 37, 0, 0, 0, 0, 0, 0, 0]), Ok([3, 0, 0, 0, 0, 0, 0, 28, 64])], [Ok([2, 9, 0, 0, 0, 0, 0, 0, 0]), Ok([3, 0, 0, 0, 0, 0, 0, 26, 64])]]|1.0|6.5|5.5|4.5|3.5|[[Ok([2, 5, 0, 0, 0, 0, 0, 0, 0]), Ok([3, 0, 0, 0, 0, 0, 0, 41, 64])], [Ok([2, 18, 0, 0, 0, 0, 0, 0, 0]), Ok([3, 0, 0, 0, 0, 0, 0, 41, 64])], [Ok([2, 31, 0, 0, 0, 0, 0, 0, 0]), Ok([3, 0, 0, 0, 0, 0, 0, 41, 64])], [Ok([2, 3, 0, 0, 0, 0, 0, 0, 0]), Ok([3, 0, 0, 0, 0, 0, 0, 39, 64])]]|3.5|8.0|12.5|10.5|8.5"),
    ];
    for (algorithm, capacity, expected) in cases {
        let filled = |offset: i64| {
            let mut s = WeightedFrequency::new(algorithm, 256, 5, capacity).unwrap();
            for key in 0..40i64 {
                let weight = 1.0 + ((key * 7 + offset) % 13) as f64 * 0.5;
                s.update(&[Value::Int64(key)], weight).unwrap();
            }
            s
        };
        let answers = |s: &WeightedFrequency| {
            let mut out = vec![format!("{:?}", s.rows(4))];
            out.extend(
                (0..40)
                    .step_by(9)
                    .map(|k| num(s.point_estimate(&[Value::Int64(k)]))),
            );
            out
        };
        check(filled(0), filled(3), frequency_bytes, answers, expected);
    }
}

fn exact(kind: ExactKind, params: ExactParams) -> ExactAccumulator {
    ExactAccumulator::new(FieldDataType::ExactAggregate(kind, params), false).unwrap()
}

// Every exact family (unkeyed): serde JSON bytes and readouts after build and
// merge; a counter reads rate and increase over a fixed range.
#[test]
fn exact_golden() {
    let cases = [
        (ExactKind::Sum, ExactParams::Sum, "167:88393408b3a15fa4|167:a1c19bc1c47babb1|170.5|215.60000000000002"),
        (ExactKind::Count, ExactParams::Count, "82:8f97e5b70f890c54|82:74359917095504fd|10.0|20.0"),
        (ExactKind::Min, ExactParams::Min, "92:fac457bff4e34518|77:4069e2c6939fa72f|5.8000000000000025|0.1"),
        (ExactKind::Max, ExactParams::Max, "92:e8d0a8dd05b4fc58|92:e8d0a8dd05b4fc58|24.700000000000003|24.700000000000003"),
        (ExactKind::Counter, ExactParams::Counter, "253:62e0db8c17eddaf7|239:1d2da5d07636a47c|0.05137037037037037|15.411111111111111|0.08561403508771931|25.684210526315795"),
        (ExactKind::IRate, ExactParams::IRate, "130:1b237be55af201f5|merge refused|0.0733333333333332"),
    ];
    for (kind, params, expected) in cases {
        // Samples every 15 s; the second state follows the first, with a reset.
        let filled = |start_ms: i64, base: f64| {
            let mut s = exact(kind, params.clone());
            for i in 0..10 {
                let value = base + f64::from(i) * 1.1 + if i > 6 { -20.0 } else { 0.0 };
                s.update(None, value.max(0.0) + 0.1, start_ms + i64::from(i) * 15_000);
            }
            s
        };
        let answers = |s: &ExactAccumulator| {
            let readouts = match kind {
                ExactKind::Counter => {
                    vec![Some(CounterReadout::Rate), Some(CounterReadout::Increase)]
                }
                _ => vec![None],
            };
            let range = (kind == ExactKind::Counter).then_some((0, 300_000));
            let read = |r| {
                s.evaluation(kind, r, None, range, None)
                    .map(|v| v.unwrap_or(f64::NAN))
            };
            readouts.into_iter().map(|r| num(read(r))).collect()
        };
        let json = |s: &ExactAccumulator| serde_json::to_vec(s).unwrap();
        check(
            filled(0, 18.0),
            filled(150_000, 3.0),
            json,
            answers,
            expected,
        );
    }
}

// Increase: serde JSON bytes after build (with a counter reset) and merge.
// Its rate and increase readouts are pinned through the exact Counter family.
#[test]
fn increase_golden() {
    let filled = |start_ms: i64, base: f64| {
        let mut s = IncreaseAccumulator::new(base, start_ms, base + 2.5, start_ms + 15_000);
        s.update(1.0, start_ms + 30_000);
        s.update(7.25, start_ms + 45_000);
        s
    };
    check(
        filled(0, 10.0),
        filled(60_000, 9.0),
        |s| serde_json::to_vec(s).unwrap(),
        |s| vec![format!("{} {}", s.reset_correction, s.sample_count)],
        "138:20f0743020154129|139:2bef5e9df028d960|12.5 4|24 8",
    );
}

// The families and readouts the executor declares to the Planner.
#[test]
fn supported_summary_families_golden() {
    let json = serde_json::to_string(&asap_executor::supported_summary_families()).unwrap();
    assert_eq!(
        json,
        r#"[{"summary_type":"CountMinSketch","readouts":["Total"]},{"summary_type":"CountMinSketchWithHeap","readouts":["TopK"]},{"summary_type":"CountSketchWithHeap","readouts":["TopK"]},{"summary_type":"HLL","readouts":["Distinct"]},{"summary_type":"KMV","readouts":["Distinct"]},{"summary_type":"KLL","readouts":["Quantile"]},{"summary_type":"DDSketch","readouts":["Quantile"]},{"summary_type":"UnivMon","readouts":["Total","FrequencyL2","Distinct","FrequencyEntropy"]}]"#
    );
}
