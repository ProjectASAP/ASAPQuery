//! What reading and keeping raw rows costs. Raw rows are read by range at query time, from a raw store (a
//! `Scan` at ingestion time whose rows are kept in memory) or by a `Scan` at
//! query time without predicates. Both cost the same:
//!
//! - One read costs `a R + X` of CPU and takes `a R + X / p`, with `X = k + n N +
//!   c(S) L G`: `R` rows in the reader's range, `N` of them new since its last
//!   run, `G` distinct series among the new ones, counted per slice, `L` label
//!   columns of the source, and `c` by its series count `S`. The time filter
//!   (`a`) runs on one thread, the rest on many.
//! - Building the columns of the new rows (`n N + c L G`) is paid for once per
//!   source, by the read that builds the most: they are kept for every reader.
//!   Each reader pays `k + a R`. As the latency of any one is that of the reader
//!   that comes first, it has the whole formula.
//! - A range filter reads the rows of its own range, whatever else a store keeps,
//!   also behind an offset.
//! - Keeping rows costs CPU per ARRIVING row, as a scan whose rows are not kept,
//!   and memory per kept row and cached label column, for a little longer than
//!   the plan asks.
//!
//! Which node carries a part of the read is left open: the tests add up a query's
//! nodes, and every other operator is free.
//!
//! Every input is JSON.

use std::collections::BTreeMap;

use asap_planner::{
    plan_installable, CostInputs, DeploymentCapabilities, FrontendInput, PlanningModels,
    PlanningWorkload, SqlCatalog, UserInput,
};
use asap_types::ir::properties::ExecutionTiming;
use asap_types::ir::schema::{DataType, Field, Schema};
use asap_types::ir::{NonASAPOp, Operator};
use asap_types::plan::physical_asap_dag::{PhysicalASAPDAG, PhysicalASAPDAGNode};
use asap_types::stages::Lifetime;
use serde_json::{json, Value};

use crate::cost_model_1_latency_bounds::{
    cost_model_1, every_costed_plan_of, every_plan_of, exceeded_of, no_store, single_level, table,
    with_cores, workload,
};
use crate::lowest_mean_latency_common::{
    assert_close, cost_inputs, entry, every, number, planned_with, usage_over_time, Planned,
};

/// The measured values, all in one place: replace them here when they are
/// measured again. The tests derive what they expect from them. The read is
/// fitted on synthetic data, on the query threads of the deployment.
mod measured {
    /// CPU of one read, ns: per row read, on one thread.
    pub(super) const NS_PER_ROW: f64 = 10.66;
    /// CPU on many threads, ns: per read, and per row new since the last one.
    pub(super) const NS_PER_READ: f64 = 28.75e6;
    pub(super) const NS_PER_NEW_ROW: f64 = 43.34;
    /// (series of the source, ns per distinct series among the new rows of a
    /// slice), for [`LABEL_COLUMNS`] label columns.
    pub(super) const NS_PER_NEW_SERIES: [(u64, f64); 3] =
        [(10_000, 353.45), (200_000, 1_059.13), (800_000, 1_417.23)];
    pub(super) const LABEL_COLUMNS: f64 = 3.0;
    /// How much sooner than its CPU time the part on many threads finishes.
    pub(super) const SPEEDUP: f64 = 34.85;
    /// A scan with predicates, CPU ns: per distinct series of a slice, per
    /// distinct series among the rows kept of one, and per row kept on many
    /// threads and on one. Fitted on six reads of two of the evaluation's
    /// sources, with an `IN` list as one lookup.
    pub(super) const FILTERED_NS_PER_SERIES: f64 = 362.6;
    pub(super) const FILTERED_NS_PER_KEPT_SERIES: f64 = 654.6;
    pub(super) const FILTERED_NS_PER_KEPT_ROW: f64 = 51.3;
    pub(super) const FILTERED_NS_PER_KEPT_ROW_ON_ONE_THREAD: f64 = 17.4;
    pub(super) const FILTERED_SPEEDUP: f64 = 50.0;
    /// The slices the new rows' series are counted in.
    pub(super) const SLICE_MS: u64 = 10_000;
    /// CPU per row a scan at ingestion time passes on, kept or not, ns.
    pub(super) const NS_PER_ARRIVING_ROW: f64 = 150.0;
    /// Bytes per kept row, and per kept row and cached label column.
    pub(super) const BYTES_PER_ROW: f64 = 30.0;
    pub(super) const BYTES_PER_LABEL_COLUMN: f64 = 4.7;
    /// How much longer than a plan asks rows are kept.
    pub(super) const EXTRA_RETENTION_MS: u64 = 72_000;
}

/// The distinct series expected among the rows of a slice, each drawn from all
/// series alike. The error log has about half as many, so its reads are costed
/// too high, by a quarter to a half every 10 s.
fn series_in_slice(series: f64, rows_in_slice: f64) -> f64 {
    -series * (-rows_in_slice / series).exp_m1()
}

/// What reading and keeping raw rows costs, as the cost inputs state it.
#[derive(Debug, Clone)]
pub(crate) struct RawStoreCosts {
    pub(crate) ns_per_arriving_row: f64,
    pub(crate) ns_per_row: f64,
    pub(crate) ns_per_read: f64,
    pub(crate) ns_per_new_row: f64,
    /// (series of the source, ns per distinct series and label column).
    pub(crate) ns_per_new_label: Vec<(u64, f64)>,
    pub(crate) speedup: f64,
    /// Times the measured price of a read with predicates.
    pub(crate) filtered_factor: f64,
    pub(crate) bytes_per_row: f64,
    pub(crate) bytes_per_label_column: f64,
    pub(crate) extra_retention_ms: u64,
}

impl RawStoreCosts {
    fn measured() -> Self {
        let series = measured::NS_PER_NEW_SERIES.iter();
        Self {
            ns_per_arriving_row: measured::NS_PER_ARRIVING_ROW,
            ns_per_row: measured::NS_PER_ROW,
            ns_per_read: measured::NS_PER_READ,
            ns_per_new_row: measured::NS_PER_NEW_ROW,
            ns_per_new_label: series
                .map(|&(series, ns)| (series, ns / measured::LABEL_COLUMNS))
                .collect(),
            speedup: measured::SPEEDUP,
            filtered_factor: 1.0,
            bytes_per_row: measured::BYTES_PER_ROW,
            bytes_per_label_column: measured::BYTES_PER_LABEL_COLUMN,
            extra_retention_ms: measured::EXTRA_RETENTION_MS,
        }
    }

    /// From `uniform` in [0, 1), each over one to three orders of magnitude.
    pub(crate) fn random(uniform: &mut impl FnMut() -> f64) -> Self {
        let mut between = |low: f64, decades: f64| low * 10f64.powf(decades * uniform());
        Self {
            ns_per_arriving_row: between(10.0, 3.0),
            ns_per_row: between(0.5, 3.0),
            ns_per_read: between(1e3, 4.0),
            ns_per_new_row: between(0.5, 3.0),
            ns_per_new_label: vec![(1_000, between(10.0, 3.0))],
            speedup: between(1.0, 1.0),
            filtered_factor: between(0.01, 3.0),
            bytes_per_row: between(10.0, 1.0),
            bytes_per_label_column: between(1.0, 1.0),
            extra_retention_ms: between(1_000.0, 2.0) as u64,
        }
    }

    /// `settings` with these prices. One kind of entry prices every read of raw
    /// rows without predicates, from a store or by a scan: `Scan` at query time,
    /// one per series count, as other operators state it.
    pub(crate) fn added_to(&self, mut settings: Value) -> Value {
        let costs = &mut settings["measured_operation_costs"];
        let operators = costs["operators"].as_array_mut().unwrap();
        operators.retain(|operator| operator["operator"] != "Scan");
        operators.push(entry(
            "Scan",
            "ingestion_time",
            json!({"ns_per_unit": self.ns_per_arriving_row}),
        ));
        for &(series, ns) in &self.ns_per_new_label {
            operators.push(entry(
                "Scan",
                "query_time",
                json!({
                    "ns_per_unit": self.ns_per_row,
                    "ns_per_invocation": self.ns_per_read,
                    "repeated_read": {
                        "ns_per_new_unit": self.ns_per_new_row,
                        "ns_per_new_label": ns,
                        "slice_ms": measured::SLICE_MS,
                        "speedup": self.speedup,
                    },
                    "measured_series_count": series,
                }),
            ));
        }
        let factor = self.filtered_factor;
        operators.push(entry(
            "Scan",
            "query_time",
            json!({"ns_per_unit": 0.0, "filtered_read": {
                "ns_per_series": factor * measured::FILTERED_NS_PER_SERIES,
                "ns_per_kept_series": factor * measured::FILTERED_NS_PER_KEPT_SERIES,
                "ns_per_kept_unit": factor * measured::FILTERED_NS_PER_KEPT_ROW,
                "ns_per_kept_unit_on_one_thread":
                    factor * measured::FILTERED_NS_PER_KEPT_ROW_ON_ONE_THREAD,
                "slice_ms": measured::SLICE_MS,
                "speedup": measured::FILTERED_SPEEDUP,
            }}),
        ));
        let execution = &mut settings["data_plane_execution"];
        if execution.is_null() {
            *execution = json!({});
        }
        execution["raw_data_medium"] = json!("Memory");
        execution["raw_data_bytes_per_row"] = json!(self.bytes_per_row);
        execution["bytes_per_cached_label_column"] = json!(self.bytes_per_label_column);
        execution["extra_raw_data_retention_ms"] = json!(self.extra_retention_ms);
        settings
    }
}

/// Where a plan may read raw rows.
#[derive(Debug, Clone, Copy, PartialEq)]
enum From {
    Store,
    Scan,
}

/// The table `log(ts, a, b, c, value)` with label columns `a`, `b` and `c`:
/// `series` series, each with a row every `sample_ms`.
#[derive(Debug, Clone, Copy)]
struct Log {
    series: u64,
    sample_ms: u64,
    /// The distinct series the data facts declare for a window of 10 s.
    series_in_10s: Option<u64>,
}

impl Log {
    fn rows(self, ms: u64) -> f64 {
        self.series as f64 * ms as f64 / self.sample_ms as f64
    }

    /// CPU and time, ms, of one read of the last `range_ms`, repeated every
    /// `interval_ms`, at `ns_per_new_series`.
    fn read_ms(self, range_ms: u64, interval_ms: u64, ns_per_new_series: f64) -> (f64, f64) {
        let new_ms = interval_ms.min(range_ms);
        let slices = new_ms as f64 / measured::SLICE_MS as f64;
        let new_series =
            slices * series_in_slice(self.series as f64, self.rows(measured::SLICE_MS));
        let on_one_thread = measured::NS_PER_ROW * self.rows(range_ms);
        let on_many = measured::NS_PER_READ
            + measured::NS_PER_NEW_ROW * self.rows(new_ms)
            + ns_per_new_series * new_series;
        (
            (on_one_thread + on_many) * 1e-6,
            (on_one_thread + on_many / measured::SPEEDUP) * 1e-6,
        )
    }

    /// Of the CPU of [`Self::read_ms`], ms, what builds the new rows' columns.
    fn building_ms(self, range_ms: u64, interval_ms: u64, ns_per_new_series: f64) -> f64 {
        let on_one_thread = measured::NS_PER_ROW * self.rows(range_ms);
        let (cpu_ms, _) = self.read_ms(range_ms, interval_ms, ns_per_new_series);
        cpu_ms - (on_one_thread + measured::NS_PER_READ) * 1e-6
    }

    /// Plan `queries` (SQL text and interval in ms) with raw rows to read only
    /// `from` there.
    async fn plan(
        self,
        queries: &[(&str, u64)],
        from: From,
        settings: &Value,
    ) -> Result<Planned, String> {
        let entries: Vec<Value> = queries
            .iter()
            .map(|&(query, interval_ms)| every(query, interval_ms as u32, None))
            .collect();
        let mut workload = json!({
            "query_workload": {
                "language": {"sql": "datafusion_sql"},
                "repeating_queries": entries,
            },
            "data_workload": {
                "arrival": {"ingesting": {"rows_per_second": self.rows(1_000)}},
                "sources": {"log": {
                    "series_count": self.series,
                    "sample_interval": self.sample_ms,
                    "distinct_values_per_label": {"a": 400_000, "b": 100, "c": 20},
                }},
            },
        });
        if let Some(series) = self.series_in_10s {
            workload["data_workload"]["sources"]["log"]["distinct_series_in_window"] =
                json!({"window_ms": 10_000, "series": series});
        }
        let workload: PlanningWorkload = serde_json::from_value(workload).unwrap();
        let schema = Schema::with_time_index(
            vec![
                Field::plain("ts", DataType::Timestamp, false),
                Field::plain("a", DataType::Utf8, false),
                Field::plain("b", DataType::Utf8, false),
                Field::plain("c", DataType::Utf8, false),
                Field::plain("value", DataType::Float64, false),
            ],
            0,
            vec![],
        );
        let catalog = SqlCatalog::new().with_table("log", schema);
        let other = match from {
            From::Store => json!({"operator": "Scan", "timing": "query_time"}),
            From::Scan => no_store(),
        };
        let capabilities = DeploymentCapabilities {
            raw_data_retained: true,
            excluded_candidates: serde_json::from_value(json!([
                other,
                {"operator": "SummaryTumblingWindowChain"},
                {"operator": "SummaryAgg"}
            ]))
            .unwrap(),
            ..Default::default()
        };
        let settings: CostInputs = serde_json::from_value(settings.clone())
            .map_err(|error| format!("cost inputs do not load: {error}"))?;
        let models = PlanningModels::builtin()
            .with_cost_inputs(&settings)
            .with_deployment_capabilities(&capabilities);
        let sql = FrontendInput::Sql { catalog: &catalog };
        let (plan, report) = plan_installable(UserInput::new(&workload, sql, models))
            .await
            .map_err(|error| format!("planning failed: {error}"))?;
        let report = serde_json::to_value(report).unwrap();
        Ok(Planned { plan, report })
    }
}

/// The error log at the evaluation's largest scale: 20,000 rows a second.
const ERROR_LOG: Log = Log {
    series: 800_000,
    sample_ms: 40_000,
    series_in_10s: None,
};

/// Its price per new series.
const ERROR_LOG_NS: f64 = measured::NS_PER_NEW_SERIES[2].1;

const MINUTE_MS: u64 = 60_000;

/// The rows of the last 10 minutes by one label column, and by all three.
const BY_ONE: &str =
    "SELECT b, count(*) FROM log WHERE ts > now() - INTERVAL '10 minutes' GROUP BY b";
const BY_THREE: &str =
    "SELECT a, b, c, count(*) FROM log WHERE ts > now() - INTERVAL '10 minutes' GROUP BY a, b, c";

/// Cost model 1 where every query-time operator is free and a scan at ingestion
/// time costs [`measured::NS_PER_ARRIVING_ROW`].
fn free_queries(cpu_cores: Option<u32>) -> Value {
    let free = json!({"ns_per_unit": 0.0});
    let arriving = json!({"ns_per_unit": measured::NS_PER_ARRIVING_ROW});
    let mut operators = vec![entry("Scan", "ingestion_time", arriving)];
    for operator in ["Scan", "TimeRange", "TimeShift", "Filter", "Project"] {
        operators.push(entry(operator, "query_time", free.clone()));
    }
    for measure in ["max", "min", "count"] {
        let fields = json!({"measure": measure, "ns_per_unit": 0.0});
        operators.push(entry("Aggregate", "query_time", fields));
    }
    let execution = match cpu_cores {
        Some(cores) => json!({"cpu_cores": cores}),
        None => json!({}),
    };
    cost_inputs(usage_over_time(), operators, json!({}), execution)
}

/// The report's nodes of `operator` at `timing`.
fn nodes<'p>(planned: &'p Planned, operator: &str, timing: &str) -> Vec<&'p Value> {
    let nodes = planned.report["predicted_usage"]["per_node"].as_array();
    let of = |node: &&Value| node["operator"] == operator && node["timing"] == timing;
    nodes.unwrap().iter().filter(of).collect()
}

/// The CPU of all query-time nodes per run, ms, for queries every `interval_ms`.
fn query_cpu_ms(planned: &Planned, interval_ms: u64) -> f64 {
    let nodes = planned.report["predicted_usage"]["per_node"].as_array();
    let at_query_time = nodes.unwrap().iter();
    at_query_time
        .filter(|node| node["timing"] == "query_time")
        .map(|node| number(node, "cpu_core_seconds_per_second") * interval_ms as f64)
        .sum()
}

/// The CPU of each range filter per run, ms, ascending.
fn range_filters_cpu_ms(planned: &Planned, interval_ms: u64) -> Vec<f64> {
    let mut filters: Vec<f64> = nodes(planned, "TimeRange", "query_time")
        .into_iter()
        .map(|node| number(node, "cpu_core_seconds_per_second") * interval_ms as f64)
        .collect();
    filters.sort_by(f64::total_cmp);
    filters
}

/// The `Scan` at ingestion time of a plan with one store.
fn store(planned: &Planned) -> &Value {
    let stores = nodes(planned, "Scan", "ingestion_time");
    assert_eq!(stores.len(), 1, "one scan at ingestion time");
    stores[0]
}

/// P1. One read of 10 minutes every 10 s: 12 million rows, 200,000 of them new,
/// of about 177,000 series. 128 ms on one thread and 288 of CPU on many: 416 ms
/// of CPU, finished in 136. A store and a scan cost the same, whichever label
/// columns the query reads.
#[tokio::test]
async fn p1_a_read_costs_its_rows_and_its_new_labels() {
    let settings = RawStoreCosts::measured().added_to(free_queries(None));
    let (cpu_ms, wall_ms) = ERROR_LOG.read_ms(10 * MINUTE_MS, 10_000, ERROR_LOG_NS);
    for from in [From::Store, From::Scan] {
        for query in [BY_THREE, BY_ONE] {
            let planned = ERROR_LOG.plan(&[(query, 10_000)], from, &settings).await;
            let planned = planned.unwrap();
            assert_close(&format!("{from:?}"), query_cpu_ms(&planned, 10_000), cpu_ms);
            let latency_ms = planned.query_ms(0, "query_execution_ms");
            assert_close(&format!("{from:?}"), latency_ms, wall_ms);
        }
    }
}

/// P2. New rows are those since the last run, at most the range's:
///
/// - every 20 minutes over 10: every row is new;
/// - every minute: six slices of new rows;
/// - a row a second: a series counts once per slice, not per row.
#[tokio::test]
async fn p2_new_rows_follow_the_repeat_interval() {
    let dense = Log {
        series: 10_000,
        sample_ms: 1_000,
        series_in_10s: None,
    };
    let settings = RawStoreCosts::measured().added_to(free_queries(None));
    for (log, interval_ms, ns_per_new_series) in [
        (ERROR_LOG, 20 * MINUTE_MS, ERROR_LOG_NS),
        (ERROR_LOG, MINUTE_MS, ERROR_LOG_NS),
        (dense, 10_000, measured::NS_PER_NEW_SERIES[0].1),
    ] {
        for from in [From::Store, From::Scan] {
            let planned = log.plan(&[(BY_THREE, interval_ms)], from, &settings).await;
            assert_close(
                &format!("{log:?} {from:?} every {interval_ms} ms"),
                query_cpu_ms(&planned.unwrap(), interval_ms),
                log.read_ms(10 * MINUTE_MS, interval_ms, ns_per_new_series)
                    .0,
            );
        }
    }
}

/// P3. The price of a new label by the source's series count, interpolated as
/// for other entries (log price over log series): at 400,000, half way between
/// 200,000 and 800,000, the geometric mean. Below the first count and above the
/// last the nearest, and the report says so.
#[tokio::test]
async fn p3_the_label_cost_follows_the_series_count() {
    let prices = measured::NS_PER_NEW_SERIES;
    let half_way = (prices[1].1 * prices[2].1).sqrt();
    let settings = RawStoreCosts::measured().added_to(free_queries(None));
    for (series, ns_per_new_series, outside) in [
        (200_000, prices[1].1, false),
        (400_000, half_way, false),
        (5_000, prices[0].1, true),
        (3_200_000, prices[2].1, true),
    ] {
        let log = Log {
            series,
            sample_ms: 40_000,
            series_in_10s: None,
        };
        let planned = log
            .plan(&[(BY_THREE, 10_000)], From::Store, &settings)
            .await;
        let planned = planned.unwrap();
        assert_close(
            &format!("{series} series"),
            query_cpu_ms(&planned, 10_000),
            log.read_ms(10 * MINUTE_MS, 10_000, ns_per_new_series).0,
        );
        let nodes = planned.report["predicted_usage"]["per_node"].as_array();
        let says_so = |node: &Value| node["priced_outside_measured_scale"] == true;
        assert_eq!(nodes.unwrap().iter().any(says_so), outside, "{series}");
    }
}

/// P4. Keeping rows longer costs memory, not CPU: 10 and 40 minutes of 20,000
/// rows a second both take 150 ns per arriving row, 0.003 cores. Memory is the
/// rows of the range and the extra retention, at the bytes of a row and of the
/// source's three label columns.
#[tokio::test]
async fn p4_a_store_pays_per_arriving_row_and_for_the_memory_it_holds() {
    let settings = RawStoreCosts::measured().added_to(free_queries(None));
    let arriving = ERROR_LOG.rows(1_000) * measured::NS_PER_ARRIVING_ROW * 1e-9;
    for minutes in [10, 40] {
        let query = BY_ONE.replace("10 minutes", &format!("{minutes} minutes"));
        let planned = ERROR_LOG
            .plan(&[(&query, 10_000)], From::Store, &settings)
            .await
            .unwrap();
        let cores = number(store(&planned), "cpu_core_seconds_per_second");
        assert_close("cores", cores, arriving);
        let kept = ERROR_LOG.rows(minutes * MINUTE_MS + measured::EXTRA_RETENTION_MS);
        let bytes =
            measured::BYTES_PER_ROW + measured::LABEL_COLUMNS * measured::BYTES_PER_LABEL_COLUMN;
        assert_close(
            &format!("{minutes} minutes"),
            number(store(&planned), "average_memory_bytes"),
            kept * bytes,
        );
    }
}

/// P5. Three ranges over one store, on today's inputs: each range filter passes
/// over the rows of its own range at 100 ns a row, also behind an offset. `max`
/// over 5 minutes takes 30 ms and is within 35, however much the store keeps for
/// the others.
#[tokio::test]
async fn p5_a_reader_is_costed_at_its_own_range() {
    let mut settings = free_queries(None);
    let operators = settings["measured_operation_costs"]["operators"].as_array_mut();
    for operator in operators.unwrap() {
        if operator["operator"] == "TimeRange" {
            operator["ns_per_unit"] = json!(100.0);
        }
    }
    let entries = vec![
        every("max_over_time(m[5m])", 10_000, Some(35.0)),
        every("max_over_time(m[5m] offset 1h)", 10_000, Some(35.0)),
        every("min_over_time(m[1h])", 10_000, None),
    ];
    let workload = workload(entries, json!([])).unwrap();
    let capabilities = DeploymentCapabilities {
        raw_data_retained: true,
        excluded_candidates: serde_json::from_value(json!([
            {"operator": "Scan", "timing": "query_time"},
            {"operator": "TimeShift", "timing": "ingestion_time"},
            {"operator": "SummaryTumblingWindowChain"},
            {"operator": "SummaryAgg"}
        ]))
        .unwrap(),
        ..Default::default()
    };
    let planned = planned_with(&workload, &settings, &capabilities)
        .await
        .unwrap();
    let filters = range_filters_cpu_ms(&planned, 10_000);
    assert_eq!(filters.len(), 3, "{filters:?}");
    for (cpu_ms, expected) in filters.iter().zip([30.0, 30.0, 360.0]) {
        assert_close("range filter", *cpu_ms, expected);
    }
    assert!(exceeded_of(&planned).is_empty());
}

/// P6. S8 with a price on the read: raw rows read 5 and 65 minutes back, and a
/// shifted copy nothing selects that could read the whole day. The plan is no
/// dearer than the store or the scans alone. Selection costed each read over the
/// whole day and picked dearer scans.
#[tokio::test]
async fn p6_a_costed_read_does_not_hide_the_store() {
    for (read_ns, scan_ns) in [
        (1.0, 100.0),
        (10.0, 1_000.0),
        (10.0, 10_000.0),
        (100.0, 100.0),
    ] {
        let cost = |without: Option<Value>| {
            let entries = vec![
                every("min_over_time(m[5m])", 10_000, None),
                every("max_over_time(m[5m] offset 1h)", 10_000, None),
            ];
            let mut workload = workload(entries, json!([])).unwrap();
            let data = workload.data_workload.as_mut().unwrap();
            data.sources.get_mut("m").unwrap().rows_held = Some(86_400_000);
            let mut excluded = vec![
                json!({"operator": "SummaryTumblingWindowChain"}),
                json!({"operator": "SummaryAgg"}),
            ];
            excluded.extend(without);
            let capabilities = DeploymentCapabilities {
                raw_data_retained: true,
                excluded_candidates: serde_json::from_value(Value::Array(excluded)).unwrap(),
                ..Default::default()
            };
            let mut table = table(read_ns, 1_000.0, 0.0);
            for entry in &mut table {
                if entry["operator"] == "Scan" {
                    let at_ingestion = entry["phase"] == "ingestion_time";
                    entry["ns_per_unit"] = json!(if at_ingestion { 1_000.0 } else { scan_ns });
                }
            }
            table.push(
                json!({"operator": "TimeShift", "phase": "ingestion_time", "ns_per_unit": 1e9}),
            );
            async move {
                let settings = cost_model_1(table, json!({}));
                let planned = planned_with(&workload, &settings, &capabilities).await;
                planned.unwrap().report["cost_per_second"].as_f64().unwrap()
            }
        };
        let stored = cost(Some(json!({"operator": "Scan", "timing": "query_time"}))).await;
        let scanned = cost(Some(no_store())).await;
        let free = cost(None).await;
        assert!(
            free <= stored.min(scanned) * (1.0 + 1e-9),
            "read {read_ns}, scan {scan_ns}: {free}, stored {stored}, scanned {scanned}"
        );
    }
}

/// P7. As the second review found, on today's inputs: 4, 5 and 7 minutes of one
/// metric, the first within 2.7 ms, at 10 ns per row scanned, filtered or kept.
/// Of every plan there is, the cheapest within the bound is selected. A plan of
/// 100.9 cost/s was, where 5.0 is possible.
#[tokio::test]
async fn p7_the_cheapest_plan_within_the_bound_may_read_a_store() {
    let bound = 2.7;
    let entries = vec![
        every("min_over_time(m[4m])", 10_000, Some(bound)),
        every("max_over_time(m[5m])", 10_000, None),
        every("min_over_time(m[7m])", 10_000, None),
    ];
    let mut table = table(10.0, 1_000_000.0, 0.0);
    for entry in &mut table {
        if entry["operator"] == "Scan" {
            entry["ns_per_unit"] = json!(10.0);
        }
    }
    let settings = with_cores(table, None);
    let mut excluded = single_level();
    excluded.push(json!({"operator": "SummaryAgg"}));
    excluded.push(json!({"operator": "SummaryTumblingWindowChain", "timing": "query_time"}));
    excluded.push(json!({"operator": "TimeShift", "timing": "ingestion_time"}));
    let all = every_plan_of(&entries, &settings, excluded.clone());
    let least = all
        .iter()
        .filter(|plan| plan.latency_ms[0] <= bound)
        .map(|plan| plan.cost_per_second)
        .fold(f64::INFINITY, f64::min);
    let capabilities = DeploymentCapabilities {
        raw_data_retained: true,
        excluded_candidates: serde_json::from_value(Value::Array(excluded)).unwrap(),
        ..Default::default()
    };
    let workload = workload(entries, json!([])).unwrap();
    let planned = planned_with(&workload, &settings, &capabilities)
        .await
        .unwrap();
    let cost = planned.report["cost_per_second"].as_f64().unwrap();
    assert!(exceeded_of(&planned).is_empty());
    assert!(cost <= least * (1.0 + 1e-6), "{cost}, {least} is possible");
}

/// P8. The part of a read on one thread takes its CPU time, the rest its
/// measured speed-up less, whatever the number of cores: the same latency on 8,
/// 56 and an unknown number. Every 10 s the first part is nearly all of it; with
/// every row new it is a fifth.
#[tokio::test]
async fn p8_a_reads_latency_follows_its_speedup_not_the_cores() {
    for cores in [None, Some(8), Some(56)] {
        for interval_ms in [10_000, 20 * MINUTE_MS] {
            let settings = RawStoreCosts::measured().added_to(free_queries(cores));
            let planned = ERROR_LOG
                .plan(&[(BY_THREE, interval_ms)], From::Store, &settings)
                .await
                .unwrap();
            let (cpu_ms, wall_ms) = ERROR_LOG.read_ms(10 * MINUTE_MS, interval_ms, ERROR_LOG_NS);
            let latency_ms = planned.query_ms(0, "query_execution_ms");
            assert_close(&format!("{cores:?} {interval_ms}"), latency_ms, wall_ms);
            assert_close("CPU", query_cpu_ms(&planned, interval_ms), cpu_ms);
        }
    }
}

/// P9. Cost inputs without the new fields cost a store as before: a read takes
/// the range filter's own price, here nothing, whatever a scan costs; memory is
/// the rows' decoded width for the retention the plan asks; and keeping them
/// takes 150 ns for every kept row each second, 1.8 cores for 12 million. With
/// the lower upkeep and a free read, old inputs would make stores nearly free.
#[tokio::test]
async fn p9_without_the_new_costs_a_store_costs_as_before() {
    let mut settings = free_queries(None);
    // Of raw data on disk or in memory that query-time scans read, not of stores.
    settings["data_plane_execution"]["raw_data_bytes_per_row"] = json!(7.5);
    let operators = settings["measured_operation_costs"]["operators"].as_array_mut();
    for operator in operators.unwrap() {
        if operator["operator"] == "Scan" && operator["phase"] == "query_time" {
            *operator = entry(
                "Scan",
                "query_time",
                json!({"ns_per_unit": 41.0, "ns_per_series": 8_700.0}),
            );
        }
    }
    let planned = ERROR_LOG
        .plan(&[(BY_THREE, 10_000)], From::Store, &settings)
        .await;
    let planned = planned.unwrap();
    assert_eq!(query_cpu_ms(&planned, 10_000), 0.0);
    let memory = number(store(&planned), "average_memory_bytes");
    let bytes_per_row = memory / ERROR_LOG.rows(10 * MINUTE_MS);
    assert!(
        (bytes_per_row - bytes_per_row.round()).abs() < 1e-6,
        "whole rows of 10 minutes: {bytes_per_row}"
    );
    let cores = number(store(&planned), "cpu_core_seconds_per_second");
    let kept = ERROR_LOG.rows(10 * MINUTE_MS) * measured::NS_PER_ARRIVING_ROW * 1e-9;
    assert_close("cores", cores, kept);
}

/// P10. A store is no cheaper way to ingest: with the same price per arriving
/// row, a chain at ingestion time reads the arriving rows, not a store of the
/// last 10 s, which only adds memory. (Were keeping rows free and passing them
/// on not, every scan at ingestion would become such a store.)
#[tokio::test]
async fn p10_an_ingestion_scan_does_not_become_a_store() {
    let mut operators = table(1.0, 1.0, 0.0);
    operators.push(entry(
        "TimeShift",
        "query_time",
        json!({"ns_per_unit": 0.0}),
    ));
    let settings = cost_inputs(usage_over_time(), operators, json!({}), json!({}));
    let settings = RawStoreCosts::measured().added_to(settings);
    let capabilities = DeploymentCapabilities {
        raw_data_retained: true,
        excluded_candidates: serde_json::from_value(json!([
            {"operator": "Scan", "timing": "query_time"},
            {"aggregate_measure": "max", "timing": "query_time"},
            {"summary_family": {"exact": "Max"}, "timing": "query_time",
             "operator": "SummaryTumblingWindowChain"},
            {"operator": "SummaryAgg"}
        ]))
        .unwrap(),
        ..Default::default()
    };
    let entries = vec![every("max_over_time(m[5m])", 10_000, None)];
    let workload = workload(entries, json!([])).unwrap();
    let planned = planned_with(&workload, &settings, &capabilities)
        .await
        .unwrap();
    assert!(planned.query_reads_a_view(0), "a chain at ingestion time");
    let memory = number(store(&planned), "average_memory_bytes");
    assert_eq!(memory, 0.0, "the scan keeps no rows");
}

/// P11. Under a declared series key a source has one series per key value: 72
/// million combinations of labels stored by `a`, which has 400,000 values, cost
/// what a source of 400,000 series does, in the price of a label and in how many
/// there are.
#[tokio::test]
async fn p11_a_declared_series_key_gives_the_series() {
    let by_key = |series: u64, sample_ms: u64, key: bool| async move {
        let log = Log {
            series,
            sample_ms,
            series_in_10s: None,
        };
        let mut settings = RawStoreCosts::measured().added_to(free_queries(None));
        if key {
            settings["series_key_columns"] = json!({"log": ["a"]});
        }
        let planned = log
            .plan(&[(BY_THREE, 10_000)], From::Store, &settings)
            .await;
        query_cpu_ms(&planned.unwrap(), 10_000)
    };
    // Both 100,000 rows a second: a million per slice, more than 400,000.
    let keyed = by_key(72_000_000, 720_000, true).await;
    let plain = by_key(400_000, 4_000, false).await;
    assert_close("CPU", keyed, plain);
}

/// P12. A scan with a predicate costs the rows it keeps and the series it goes
/// through, the same on every run: nothing is kept between them. `c IN ('x', 'y')`
/// keeps 2 of 20 values, so 1.2 million of 12 million rows of 10 minutes.
///
/// - Held by all labels, the source has 80,000 series with those values.
/// - Held by `a` alone (a declared series key), `c` selects rows but no series:
///   each of the 400,000 may have a row kept.
#[tokio::test]
async fn p12_a_filtered_scan_costs_what_it_keeps_and_goes_through() {
    let filtered = BY_ONE.replace("WHERE", "WHERE c IN ('x', 'y') AND");
    let (rows, kept) = (ERROR_LOG.rows(10 * MINUTE_MS), 0.1);
    let slices = (10 * MINUTE_MS / measured::SLICE_MS) as f64;
    for (key, series, series_kept) in [(false, 800e3, 80e3), (true, 400e3, 400e3)] {
        let mut settings = RawStoreCosts::measured().added_to(free_queries(None));
        if key {
            settings["series_key_columns"] = json!({"log": ["a"]});
        }
        let of_slice = |rows: f64, series: f64| slices * series_in_slice(series, rows / slices);
        let on_one_thread = measured::FILTERED_NS_PER_KEPT_ROW_ON_ONE_THREAD * rows * kept * 1e-6;
        let on_many = (measured::FILTERED_NS_PER_SERIES * of_slice(rows, series)
            + measured::FILTERED_NS_PER_KEPT_SERIES * of_slice(rows * kept, series_kept)
            + measured::FILTERED_NS_PER_KEPT_ROW * rows * kept)
            * 1e-6;
        for interval_ms in [10_000, 20 * MINUTE_MS] {
            let queries = [(filtered.as_str(), interval_ms)];
            let planned = ERROR_LOG.plan(&queries, From::Scan, &settings).await;
            let planned = planned.unwrap();
            let label = format!("key {key}, every {interval_ms} ms");
            let cpu_ms = query_cpu_ms(&planned, interval_ms);
            assert_close(&label, cpu_ms, on_one_thread + on_many);
            let latency_ms = planned.query_ms(0, "query_execution_ms");
            let expected = on_one_thread + on_many / measured::FILTERED_SPEEDUP;
            assert_close(&label, latency_ms, expected);
        }
    }
}

/// P20. A scan whose predicate on the series key keeps less than one row
/// goes through the rows of its window, not more: `a = 'x'` keeps 1 of
/// 400,000 values, 0.05 of the 20,000 rows of the last second (at least one
/// is kept), and the scan goes through the 400,000 series of those 20,000
/// rows in one slice, as many as a share of one row in 400,000 cannot give
/// back (400,000 rows in two slices).
#[tokio::test]
async fn p20_a_scan_keeping_less_than_a_row_goes_through_its_windows_rows() {
    let query =
        "SELECT b, count(*) FROM log WHERE a = 'x' AND ts > now() - INTERVAL '1 second' GROUP BY b";
    let mut settings = RawStoreCosts::measured().added_to(free_queries(None));
    settings["series_key_columns"] = json!({"log": ["a"]});
    let (rows, series) = (ERROR_LOG.rows(1_000), 400e3);
    let on_one_thread = measured::FILTERED_NS_PER_KEPT_ROW_ON_ONE_THREAD * 1e-6;
    let on_many = (measured::FILTERED_NS_PER_SERIES * series_in_slice(series, rows)
        + measured::FILTERED_NS_PER_KEPT_SERIES * series_in_slice(1.0, 1.0)
        + measured::FILTERED_NS_PER_KEPT_ROW)
        * 1e-6;
    let planned = ERROR_LOG
        .plan(&[(query, 10_000)], From::Scan, &settings)
        .await;
    let cpu_ms = query_cpu_ms(&planned.unwrap(), 10_000);
    assert_close("one slice of 20,000 rows", cpu_ms, on_one_thread + on_many);
}

/// P13. A read that several operators share is paid for once per run, its label
/// columns too: beside the count by `b`, in the same round, the largest value by
/// `b` or by `c` adds no read. (Every label column of the source counts as read.
/// Which ones are depends on the selected operators.)
#[tokio::test]
async fn p13_a_shared_read_is_paid_for_once_per_run() {
    let settings = RawStoreCosts::measured().added_to(free_queries(None));
    let largest_by = |column: &str| {
        let of_count = BY_ONE.replace("count(*)", "max(value)");
        let select = of_count.replace("SELECT b", &format!("SELECT {column}"));
        select.replace("GROUP BY b", &format!("GROUP BY {column}"))
    };
    for from in [From::Store, From::Scan] {
        for column in ["b", "c"] {
            let largest = largest_by(column);
            let queries = [(BY_ONE, 10_000), (largest.as_str(), 10_000)];
            let planned = ERROR_LOG.plan(&queries, from, &settings).await.unwrap();
            assert_eq!(
                nodes(&planned, "Aggregate", "query_time").len(),
                2,
                "two operators read the rows"
            );
            assert_close(
                &format!("{from:?}, count by b and max by {column}"),
                query_cpu_ms(&planned, 10_000),
                ERROR_LOG.read_ms(10 * MINUTE_MS, 10_000, ERROR_LOG_NS).0,
            );
        }
    }
}

/// P14. The columns of a source's new rows are built once, whoever reads them:
///
/// - two ranges of one store, with the same or other labels: each pays for reading
///   its own rows, and the 10 s of new rows are built once (two scans every 10 s
///   would be one that both share);
/// - 10 minutes read every 20 build half of all rows; beside a reader every 10 s,
///   which builds all of them, that adds nothing.
///
/// Each keeps its own full latency, as it may come first.
#[tokio::test]
async fn p14_columns_are_built_once_per_source() {
    let settings = RawStoreCosts::measured().added_to(free_queries(None));
    let five = |query: &str| query.replace("10 minutes", "5 minutes");
    let by_c = five(BY_ONE).replace("SELECT b", "SELECT c");
    let by_c = by_c.replace("GROUP BY b", "GROUP BY c");
    let long = 10 * MINUTE_MS;
    for from in [From::Store, From::Scan] {
        for (other, range_ms, interval_ms) in [
            (five(BY_ONE), 5 * MINUTE_MS, 10_000),
            (by_c.clone(), 5 * MINUTE_MS, 10_000),
            (BY_THREE.to_string(), long, 20 * MINUTE_MS),
        ] {
            if from == From::Scan && interval_ms == 10_000 {
                continue;
            }
            let queries = [(BY_ONE, 10_000), (other.as_str(), interval_ms)];
            let planned = ERROR_LOG.plan(&queries, from, &settings).await.unwrap();
            let reads = [(long, 10_000), (range_ms, interval_ms)];
            let of_reader = |(range_ms, interval_ms): (u64, u64)| {
                let (cpu_ms, _) = ERROR_LOG.read_ms(range_ms, interval_ms, ERROR_LOG_NS);
                let building = ERROR_LOG.building_ms(range_ms, interval_ms, ERROR_LOG_NS);
                (cpu_ms - building) * 10_000.0 / interval_ms as f64
            };
            let expected = reads.map(of_reader).iter().sum::<f64>()
                + ERROR_LOG.building_ms(long, 10_000, ERROR_LOG_NS);
            let label = format!("{from:?} {other}");
            assert_close(&label, query_cpu_ms(&planned, 10_000), expected);
            for (query, (range_ms, interval_ms)) in reads.into_iter().enumerate() {
                let (_, wall_ms) = ERROR_LOG.read_ms(range_ms, interval_ms, ERROR_LOG_NS);
                assert_close(
                    &label,
                    planned.query_ms(query, "query_execution_ms"),
                    wall_ms,
                );
            }
        }
    }
}

/// P15. With the number of distinct series in 10 s declared, a read counts those,
/// not what evenly spread rows would reach: 99,805 in each slice, not 177,000. A
/// list that keeps a tenth of the series keeps about a tenth of them.
#[tokio::test]
async fn p15_declared_distinct_series_are_counted() {
    let settings = RawStoreCosts::measured().added_to(free_queries(None));
    let declared = Log {
        series_in_10s: Some(99_805),
        ..ERROR_LOG
    };
    let cpu_ms = |log: Log, query: String| {
        let settings = &settings;
        async move {
            let planned = log.plan(&[(&query, 10_000)], From::Scan, settings).await;
            query_cpu_ms(&planned.unwrap(), 10_000)
        }
    };
    let in_slice = series_in_slice(800e3, ERROR_LOG.rows(10_000));
    let fewer = in_slice - 99_805.0;
    let less = cpu_ms(ERROR_LOG, BY_THREE.into()).await - cpu_ms(declared, BY_THREE.into()).await;
    assert_close("unfiltered", less, ERROR_LOG_NS * fewer * 1e-6);
    let filtered = BY_THREE.replace("WHERE", "WHERE c IN ('x', 'y') AND");
    let rows_kept = 0.1 * ERROR_LOG.rows(10 * MINUTE_MS);
    let expected = (measured::FILTERED_NS_PER_SERIES * 60.0 * 99_805.0
        + measured::FILTERED_NS_PER_KEPT_SERIES * 60.0 * 9_980.5
        + (measured::FILTERED_NS_PER_KEPT_ROW + measured::FILTERED_NS_PER_KEPT_ROW_ON_ONE_THREAD)
            * rows_kept)
        * 1e-6;
    assert_close("filtered", cpu_ms(declared, filtered).await, expected);
}

/// P16. A store behind a filter: a tenth of the rows are kept, so a reader reads a
/// tenth of them, and a tenth as many are new since its last run.
#[tokio::test]
async fn p16_rows_kept_behind_a_filter_arrive_at_their_own_rate() {
    let settings = RawStoreCosts::measured().added_to(free_queries(None));
    let filtered = BY_ONE.replace("WHERE", "WHERE c IN ('x', 'y') AND");
    let planned = ERROR_LOG
        .plan(&[(&filtered, 10_000)], From::Store, &settings)
        .await
        .unwrap();
    let kept = ERROR_LOG.rows(10 * MINUTE_MS + measured::EXTRA_RETENTION_MS) * 0.1;
    let bytes = number(store(&planned), "average_memory_bytes") / kept;
    assert!(
        (40.0..50.0).contains(&bytes),
        "instance: {bytes} bytes a row"
    );
    let new_rows = ERROR_LOG.rows(10_000) * 0.1;
    let expected = measured::NS_PER_ROW * ERROR_LOG.rows(10 * MINUTE_MS) * 0.1
        + measured::NS_PER_READ
        + measured::NS_PER_NEW_ROW * new_rows
        + ERROR_LOG_NS * series_in_slice(800e3, new_rows);
    assert_close("CPU", query_cpu_ms(&planned, 10_000), expected * 1e-6);
}

/// P17. A range filter keeps the rows of its range that the predicate below it
/// keeps: `min` over 4 minutes of one of 20 values folds as many rows on a scan it
/// shares with 20 minutes of the same as on its own. It folded five times as many,
/// with the prices of this file and without.
#[tokio::test]
async fn p17_a_range_over_a_shared_filtered_read_keeps_its_own_rows() {
    let short = r#"min_over_time(m{a="x"}[4m])"#;
    let long = r#"min_over_time(m{a="x"}[20m])"#;
    let mut operators = table(1.0, 1.0, 80.0);
    for entry in &mut operators {
        if entry["operator"] == "Scan" && entry["phase"] == "query_time" {
            entry["ns_per_unit"] = json!(10_000.0);
        }
    }
    let settings = cost_model_1(operators, json!({}));
    let mut folds = Vec::new();
    for queries in [vec![short], vec![short, long]] {
        let entries = queries.iter().map(|query| every(query, 10_000, None));
        let workload = workload(entries.collect(), json!([])).unwrap();
        let capabilities = DeploymentCapabilities {
            raw_data_retained: true,
            excluded_candidates: serde_json::from_value(json!([
                no_store(),
                {"operator": "SummaryTumblingWindowChain"},
                {"operator": "SummaryAgg"}
            ]))
            .unwrap(),
            ..Default::default()
        };
        let planned = planned_with(&workload, &settings, &capabilities)
            .await
            .unwrap();
        let scans = nodes(&planned, "Scan", "query_time").len();
        assert_eq!(scans, 1, "instance: both read one scan");
        let least = nodes(&planned, "Aggregate", "query_time")
            .into_iter()
            .map(|node| number(node, "cpu_core_seconds_per_second"))
            .fold(f64::INFINITY, f64::min);
        folds.push(least);
    }
    assert_close("min over 4 minutes", folds[1], folds[0]);
}

/// P18. A chain built at query time from a store reads the rows and builds its
/// states: both cost what they cost over a scan, where the scan reads and the chain
/// builds. Its building was free over a store.
#[tokio::test]
async fn p18_building_states_from_a_store_costs_the_read_and_the_building() {
    let mut operators = table(0.0, 1.0, 0.0);
    for entry in &mut operators {
        let chain = entry["operator"] == "SummaryTumblingWindowChain";
        if chain && entry["phase"] != "ingestion_time" {
            entry["ns_per_unit"] = json!(500.0);
        }
    }
    let settings = cost_model_1(operators, json!({}));
    let settings = RawStoreCosts::measured().added_to(settings);
    let mut cpu = Vec::new();
    for other in [
        json!({"operator": "Scan", "timing": "query_time"}),
        no_store(),
    ] {
        let mut excluded = single_level();
        excluded.extend([
            other,
            json!({"operator": "SummaryAgg"}),
            json!({"aggregate_measure": "max", "timing": "query_time"}),
            json!({"operator": "SummaryTumblingWindowChain", "timing": "ingestion_time"}),
        ]);
        let capabilities = DeploymentCapabilities {
            raw_data_retained: true,
            excluded_candidates: serde_json::from_value(Value::Array(excluded)).unwrap(),
            ..Default::default()
        };
        let entries = vec![every("max_over_time(m[5m])", 10_000, None)];
        let workload = workload(entries, json!([])).unwrap();
        let planned = planned_with(&workload, &settings, &capabilities)
            .await
            .unwrap();
        let chains = nodes(&planned, "SummaryTumblingWindowChain", "query_time");
        assert_eq!(chains.len(), 1, "instance: a chain at query time");
        let latency_ms = planned.query_ms(0, "query_execution_ms");
        cpu.push((query_cpu_ms(&planned, 10_000), latency_ms));
    }
    let (stored, scanned) = (cpu[0], cpu[1]);
    assert!(
        scanned.0 > 300_000.0 * 500.0 * 1e-6,
        "instance: {scanned:?}"
    );
    assert_close("CPU", stored.0, scanned.0);
    assert_close("latency", stored.1, scanned.1);
}

/// P19. The raw rows a scan at query time reads are kept in memory too, by the
/// deployment, once per source: as many bytes as a store of them keeps, the cached
/// label columns and the extra retention included. A filtered scan caches none.
#[tokio::test]
async fn p19_raw_rows_kept_for_scans_take_the_memory_of_a_store() {
    let settings = RawStoreCosts::measured().added_to(free_queries(None));
    let memory = |planned: &Planned| {
        let nodes = planned.report["predicted_usage"]["per_node"].as_array();
        let scans = nodes
            .unwrap()
            .iter()
            .filter(|node| node["operator"] == "Scan");
        scans
            .map(|node| number(node, "average_memory_bytes"))
            .sum::<f64>()
    };
    let filtered = BY_ONE.replace("WHERE", "WHERE c IN ('x', 'y') AND");
    let five = BY_THREE.replace("10 minutes", "5 minutes");
    let kept = ERROR_LOG.rows(10 * MINUTE_MS + measured::EXTRA_RETENTION_MS);
    let cached = measured::LABEL_COLUMNS * measured::BYTES_PER_LABEL_COLUMN;
    let all_columns = kept * (measured::BYTES_PER_ROW + cached);
    for (queries, expected) in [
        (vec![(BY_ONE, 10_000)], all_columns),
        (vec![(BY_ONE, 10_000), (&five, 20_000)], all_columns),
        (
            vec![(filtered.as_str(), 10_000)],
            kept * measured::BYTES_PER_ROW,
        ),
    ] {
        let planned = ERROR_LOG.plan(&queries, From::Scan, &settings).await;
        // Beside it, a scan holds a batch while it runs.
        let share = memory(&planned.unwrap()) / expected;
        assert!((1.0..1.001).contains(&share), "{queries:?}: {share}");
    }
    let stored = ERROR_LOG.plan(&[(BY_ONE, 10_000)], From::Store, &settings);
    assert_close("store", memory(&stored.await.unwrap()), all_columns);
}

/// The query-time operators of `dag` above its raw rows, in order, with their
/// lifetimes; and the one that reads the raw rows directly. `None` when several do,
/// or could: a scan to be shared reads from the evaluation time on.
fn above_raw_rows(dag: &PhysicalASAPDAG) -> Option<(Vec<String>, String)> {
    let name = |node: &PhysicalASAPDAGNode| {
        let debug = format!("{:?}", node.payload);
        let operator = debug
            .split(['(', '{', ' '])
            .nth(1)
            .unwrap_or("")
            .to_string();
        format!("{operator} {:?} {:?}", node.lifetime, node.parameters)
    };
    let is_scan = |node: &&PhysicalASAPDAGNode| {
        matches!(&node.payload, Operator::NonASAP(NonASAPOp::Scan { .. }))
    };
    let scan = dag.nodes.iter().find(is_scan)?;
    if matches!(scan.lifetime, Lifetime::OneEvaluation(_)) {
        return None;
    }
    let scan = scan.id;
    let readers: Vec<_> = dag.edges.iter().filter(|e| e.producer == scan).collect();
    let [reader] = readers[..] else { return None };
    let reader = dag.nodes.iter().find(|node| node.id == reader.consumer)?;
    let above = dag.nodes.iter().filter(|node| !is_scan(node));
    let first = name(reader).split(' ').next().unwrap().to_string();
    Some((above.map(name).collect(), first))
}

/// ZR. A query costs the same CPU and latency from a store as by a scan of its own,
/// whatever it does with the rows: each plan on a store against the plan with the
/// same operators on a scan, with random prices above 0 for every operator.
/// Selection and the report share one cost function, so comparing them cannot find a
/// price that is wrong in both.
#[tokio::test]
async fn zr_a_plan_costs_the_same_from_a_store_as_by_a_scan() {
    let mut state = 2_463_534_242_u64;
    let mut uniform = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state >> 11) as f64 / (1u64 << 53) as f64
    };
    let mut compared: BTreeMap<(String, String), usize> = BTreeMap::new();
    for function in [
        "max_over_time",
        "sum_over_time",
        "count_over_time",
        "avg_over_time",
        "stddev_over_time",
        "rate",
        "last_over_time",
        "quantile_over_time",
    ] {
        for offset in ["", " offset 10m"] {
            let quantile = if function.starts_with("quantile") {
                "0.9, "
            } else {
                ""
            };
            let query = format!("{function}({quantile}m[5m]{offset})");
            let mut operators = Vec::new();
            for operator in [
                "TimeRange",
                "TimeShift",
                "Filter",
                "Project",
                "BinaryOp",
                "Aggregate",
                "SummaryAgg",
                "SummaryTumblingWindowChain",
                "SummaryMerge",
                "SummaryEstimate",
                "FinalizeExactAccumulator",
            ] {
                let ns = 10f64.powf(3.0 * uniform());
                operators.push(entry(operator, "query_time", json!({"ns_per_unit": ns})));
            }
            let settings = cost_inputs(usage_over_time(), operators, json!({}), json!({}));
            let settings = RawStoreCosts::random(&mut uniform).added_to(settings);
            let plans = |other: Value| {
                let mut excluded = single_level();
                excluded.push(
                    json!({"operator": "SummaryTumblingWindowChain", "timing": "ingestion_time"}),
                );
                excluded.push(json!({"operator": "TimeShift", "timing": "ingestion_time"}));
                excluded.push(other);
                let entries = [every(&query, 10_000, None)];
                let mut by_operators = BTreeMap::new();
                for (dag, cost) in every_costed_plan_of(&entries, &settings, excluded) {
                    let Some((operators, reader)) = above_raw_rows(&dag) else {
                        continue;
                    };
                    let nodes = cost.per_node.values();
                    let at_query_time =
                        nodes.filter(|node| node.timing == ExecutionTiming::QueryTime);
                    let cpu: f64 = at_query_time.map(|n| n.cpu_core_seconds_per_second).sum();
                    let latency_ms = cost.usage.latency_per_query[0].query_execution_ms;
                    by_operators.insert(operators, (reader, cpu, latency_ms));
                }
                by_operators
            };
            let stored = plans(json!({"operator": "Scan", "timing": "query_time"}));
            let scanned = plans(no_store());
            for (operators, (reader, cpu, latency_ms)) in &stored {
                let Some((_, scan_cpu, scan_latency_ms)) = scanned.get(operators) else {
                    continue;
                };
                let label = format!("{query}: {operators:?}");
                assert_close(&label, *cpu, *scan_cpu);
                assert_close(&label, *latency_ms, *scan_latency_ms);
                *compared
                    .entry((reader.clone(), function.into()))
                    .or_default() += 1;
            }
            println!(
                "ZR {query}: {} stored, {} scanned",
                stored.len(),
                scanned.len()
            );
        }
    }
    println!("ZR {compared:?}");
    for reader in ["TimeRange", "TimeShift", "SummaryTumblingWindowChain"] {
        let found = compared.keys().any(|(of, _)| of == reader);
        assert!(
            found,
            "no plan where a {reader} reads the rows: {compared:?}"
        );
    }
}
