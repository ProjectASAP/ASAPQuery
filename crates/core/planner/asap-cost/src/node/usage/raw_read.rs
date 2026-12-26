//! One read of raw rows: without predicates, by a query-time `Scan` or from raw
//! rows kept at ingestion time ([`RepeatedRead`](crate::measured::RepeatedRead));
//! with predicates, by a query-time `Scan` ([`FilteredRead`](crate::measured::FilteredRead)).

use asap_types::ir::schema::{DataType, FieldDataType, Schema};
use asap_types::workload::DistinctSeriesInWindow;

use crate::measured::{FilteredRead, UnitPrice};
use crate::node::operations_per_unit::expected_distinct_values;

/// What one read of raw rows reads.
pub(super) struct RawRead {
    pub(super) rows: u64,
    /// The rate its rows arrive at; `None` when unknown: every row is new.
    pub(super) rows_per_ms: Option<f64>,
    /// Reads per second.
    pub(super) per_second: f64,
    /// The series its rows are spread evenly over; `None` when unknown: one per
    /// row.
    pub(super) series: Option<f64>,
    pub(super) label_columns: usize,
}

/// What a read of raw rows costs, by the kind of entry that measured it.
#[derive(Debug, Clone, Copy)]
pub(super) enum ScanReadCost {
    /// A read without predicates (`OperatorCost::repeated_read`): the entry's
    /// unit cost, which also costs what the read leaves out, and the work.
    Repeated { cost: UnitPrice, work: RawReadWork },
    /// A scan with predicates (`OperatorCost::filtered_read`): the work alone,
    /// the entry's other values being 0.
    Filtered { work: RawReadWork },
}

impl ScanReadCost {
    /// What the read takes.
    pub(super) fn work(&self) -> RawReadWork {
        match *self {
            Self::Repeated { work, .. } | Self::Filtered { work } => work,
        }
    }

    /// The unit cost of the entry, for a read without predicates.
    pub(super) fn unit_cost(&self) -> Option<UnitPrice> {
        match *self {
            Self::Repeated { cost, .. } => Some(cost),
            Self::Filtered { .. } => None,
        }
    }
}

/// What one read takes.
#[derive(Debug, Clone, Copy)]
pub(super) struct RawReadWork {
    pub(super) cpu_ms: f64,
    /// Of `cpu_ms`, what builds the columns of the new rows. They are kept for
    /// every reader, so a plan pays for them once per source
    /// (`NodeResourceUsageAndCost::column_build`).
    pub(super) building_ms: f64,
    /// How long it takes when it comes first and builds them.
    pub(super) wall_ms: f64,
}

impl RawRead {
    /// Its work at `cost`; `None` when that is no cost of a repeated read.
    pub(super) fn work(&self, cost: &UnitPrice) -> Option<RawReadWork> {
        let read = cost.repeated_read?;
        let rows = self.rows as f64;
        let rows_in_slice = self
            .rows_per_ms
            .map_or(rows, |rows_per_ms| rows_per_ms * read.slice_ms as f64)
            .max(1.0);
        let new_rows = match self.rows_per_ms {
            Some(rows_per_ms) if self.per_second > 0.0 => {
                rows.min(rows_per_ms * 1_000.0 / self.per_second)
            }
            _ => rows,
        };
        let distinct_in = |rows: f64| match self.series {
            Some(series) => expected_distinct_values(rows, series.max(1.0)),
            None => rows,
        };
        let new_series = match new_rows < rows_in_slice {
            true => distinct_in(new_rows),
            false => new_rows / rows_in_slice * distinct_in(rows_in_slice),
        };
        let on_one_thread = cost.ns_per_unit * rows;
        let building = read.ns_per_new_unit * new_rows
            + read.ns_per_new_label * self.label_columns as f64 * new_series;
        let on_many = cost.ns_per_invocation + building;
        Some(RawReadWork {
            cpu_ms: (on_one_thread + on_many) * 1e-6,
            building_ms: building * 1e-6,
            wall_ms: (on_one_thread + on_many / read.speedup) * 1e-6,
        })
    }
}

/// How many series, all used alike, would show `declared` distinct ones in its
/// window when `rows_per_ms` rows arrive: what [`expected_distinct_values`] needs
/// to give the declared number. `None` when the window has no more rows than that.
///
/// Example: 99,805 series among the 200,000 rows of 10 s are those of 125,000
/// series used alike.
pub(super) fn evenly_used_series(
    declared: DistinctSeriesInWindow,
    rows_per_ms: f64,
) -> Option<f64> {
    let rows = rows_per_ms * declared.window_ms as f64;
    let distinct = declared.series as f64;
    if !(distinct >= 1.0 && distinct < rows) {
        return None;
    }
    // Between the distinct ones and as many as rows^2 / (rows - distinct), for
    // which fewer than rows - distinct repeat.
    let (mut low, mut high) = (distinct, rows * rows / (rows - distinct));
    for _ in 0..100 {
        let middle = (low + high) / 2.0;
        match expected_distinct_values(rows, middle) < distinct {
            true => low = middle,
            false => high = middle,
        }
    }
    Some(high)
}

/// The distinct series expected in each slice of `rows` rows of `series` series,
/// added up over `slices` slices; `None` series: one per row.
fn series_per_slice(rows: f64, series: Option<f64>, slices: f64) -> f64 {
    match series {
        Some(series) => slices * expected_distinct_values(rows / slices, series.max(1.0)),
        None => rows,
    }
}

/// One scan of raw rows with predicates ([`FilteredRead`]).
pub(super) struct FilteredScan {
    pub(super) rows: f64,
    pub(super) rows_kept: f64,
    /// The rate its rows arrive at; `None` when unknown: one slice.
    pub(super) rows_per_ms: Option<f64>,
    /// The source's series, and those its predicates select.
    pub(super) series: Option<f64>,
    pub(super) series_kept: Option<f64>,
}

impl FilteredScan {
    pub(super) fn work(&self, cost: &FilteredRead) -> RawReadWork {
        let rows_in_slice = self
            .rows_per_ms
            .map_or(self.rows, |rows_per_ms| rows_per_ms * cost.slice_ms as f64);
        let slices = (self.rows / rows_in_slice.max(1.0)).max(1.0);
        let on_one_thread = cost.ns_per_kept_unit_on_one_thread * self.rows_kept;
        let on_many = cost.ns_per_invocation
            + cost.ns_per_series * series_per_slice(self.rows, self.series, slices)
            + cost.ns_per_kept_series * series_per_slice(self.rows_kept, self.series_kept, slices)
            + cost.ns_per_kept_unit * self.rows_kept;
        RawReadWork {
            cpu_ms: (on_one_thread + on_many) * 1e-6,
            building_ms: 0.0,
            wall_ms: (on_one_thread + on_many / cost.speedup) * 1e-6,
        }
    }
}

/// The label columns of a source's rows: its text columns. Every one counts as
/// read: which of them a read needs depends on the operators above it.
pub(super) fn label_columns(schema: &Schema) -> usize {
    let text = |dtype: &FieldDataType| matches!(dtype, FieldDataType::Plain(DataType::Utf8));
    schema
        .fields
        .iter()
        .filter(|field| text(&field.dtype))
        .count()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A small read with predicates pays a fixed cost per read: the series of
    /// 5 values of `node`, of 10,000 series, over 5 minutes in 10 s slices,
    /// 3,000 rows kept of 6 million, measured at 32.3 ms of CPU in 2.4 ms with
    /// 28 threads. The measured entry below costs it within 20 %; without its
    /// cost per read, half as much.
    #[test]
    fn a_small_filtered_read_pays_its_fixed_cost() {
        let cost = FilteredRead {
            ns_per_invocation: 19_227_894.0,
            ns_per_series: 52.76,
            ns_per_kept_series: 619.9,
            ns_per_kept_unit: 131.6,
            ns_per_kept_unit_on_one_thread: 2.8,
            slice_ms: 10_000,
            speedup: 13.25,
        };
        let scan = FilteredScan {
            rows: 6_000_000.0,
            rows_kept: 3_000.0,
            rows_per_ms: Some(6_000_000.0 / 300_000.0),
            series: Some(10_000.0),
            series_kept: Some(5.0),
        };
        let work = scan.work(&cost);
        for (what, costed, measured) in [("CPU", work.cpu_ms, 32.3), ("latency", work.wall_ms, 2.4)]
        {
            assert!(
                (costed / measured - 1.0).abs() <= 0.2,
                "{what}: {costed:.1} ms, measured {measured} ms"
            );
        }
    }
}
