//! Hydra over Count-Min Sketch (`SketchAlgorithm::HydraCountMinSketch`) over `asap_sketchlib::Hydra`.
//!
//! One `shared_rows × shared_columns` grid of Count-Min cells serves every
//! group: a group hashes to one cell per row, and that cell's Count-Min
//! adds up the group's item weights (1 per row for a count). Colliding groups share a cell, so a point count
//! only overestimates.
//!
//! The kernel answers a group's item frequency (Hydra's median estimator).
//! A group's total needs a group-mass query that `asap_sketchlib`'s Hydra
//! does not offer, so it is not answered here.
use crate::summaries::summary_kernels::traits::{aggregate_core_object_methods, downcast_peer};
use crate::values::{AggregateCore, KernelError};
use asap_sketchlib::{input::HydraCounter, CountMinSketch, DataInput, FastPath, Hydra, Vector2D};
use planner_types::summary_type::SketchStatistic;
use std::sync::Arc;

/// The single Hydra key column: a group's whole label tuple is one
/// subpopulation, so no row fans out to sub-groupings.
const GROUP: &str = "group";

/// One shared grid for all groups, sized by `HydraParams::HydraCms`.
#[derive(Debug, Clone)]
pub struct HydraCms {
    inner: Hydra,
    width: usize,
    depth: usize,
    /// Total weight added. Every counter is at most this, so keeping it within
    /// `i32` keeps sketchlib's `i32` counters from overflowing.
    total: i64,
}

impl HydraCms {
    pub fn new(
        shared_rows: usize,
        shared_columns: usize,
        width: usize,
        depth: usize,
    ) -> Result<Self, KernelError> {
        if [shared_rows, shared_columns, width, depth].contains(&0) {
            return Err("HydraCms dimensions must be positive".into());
        }
        let cell = HydraCounter::CountMinSketch(
            CountMinSketch::<Vector2D<i32>, FastPath>::with_dimensions(depth, width),
        );
        Ok(Self {
            inner: Hydra::with_schema(shared_rows, shared_columns, [GROUP], cell)?,
            width,
            depth,
            total: 0,
        })
    }

    /// The `asap_sketchlib` sketch, so a deployment can persist it with the
    /// library's codec.
    pub fn sketch(&self) -> &Hydra {
        &self.inner
    }

    /// The accumulator restored from a grid that was read from an
    /// accumulator with [`Self::sketch`] and persisted (for example a
    /// materialized view written to disk). Its cell shape is read from the
    /// prototype and its total weight from the grid: with the one group key
    /// column an update adds its weight to one cell per grid row, so every
    /// grid row's cell masses sum to the total. Fails for a grid
    /// [`Self::new`] does not build (a zero dimension, a cell other than
    /// Count-Min, a cell of another shape than the prototype, or key columns
    /// other than the one group column), for grid rows whose totals differ,
    /// and for a total outside `0..=i32::MAX`.
    ///
    /// Every group row of a window shares one grid: restore it once and
    /// share the `Arc` across the window's [`HydraCmsGroup`] rows, since
    /// memory accounting deduplicates the grid by pointer.
    pub fn restore_from_disk(sketch: Hydra) -> Result<Self, KernelError> {
        let HydraCounter::CountMinSketch(prototype) = &sketch.prototype else {
            return Err("HydraCms cells must be Count-Min".into());
        };
        let (width, depth) = (prototype.cols(), prototype.rows());
        if [sketch.rows, sketch.cols, width, depth].contains(&0)
            || (sketch.cells.rows(), sketch.cells.cols()) != (sketch.rows, sketch.cols)
        {
            return Err("HydraCms dimensions must be positive and match the grid".into());
        }
        if sketch.schema() != [GROUP] {
            return Err(format!("HydraCms key columns must be [{GROUP}]").into());
        }
        let same_shape = |cell: &HydraCounter| matches!(cell, HydraCounter::CountMinSketch(c) if (c.cols(), c.rows()) == (width, depth));
        if !sketch.cells.as_slice().iter().all(same_shape) {
            return Err("HydraCms cells must all have the prototype's shape".into());
        }
        // Every update adds its weight to one cell per grid row, so every
        // grid row sums to the total.
        let mut row_totals = (0..sketch.rows).map(|row| {
            (0..sketch.cols).try_fold(0i64, |total, column| {
                let cell = sketch.cells.get(row, column).expect("within the grid");
                let mass = cell.total_mass()? as i64;
                if mass < 0 {
                    return Err("HydraCms cell holds a negative weight".to_string());
                }
                Ok(total + mass)
            })
        });
        let total = row_totals.next().expect("a positive row count")?;
        for row_total in row_totals {
            if row_total? != total {
                return Err("HydraCms grid rows hold different totals".into());
            }
        }
        if !(0..=i64::from(i32::MAX)).contains(&total) {
            return Err(format!("HydraCms total {total} is outside its i32 counters").into());
        }
        Ok(Self {
            inner: sketch,
            width,
            depth,
            total,
        })
    }

    /// `(shared_rows, shared_columns, width, depth)`.
    pub fn shape(&self) -> (usize, usize, usize, usize) {
        (self.inner.rows, self.inner.cols, self.width, self.depth)
    }

    /// Add `weight` occurrences of `item` in `group` (1 for a row count).
    /// sketchlib's Hydra adds `i32` weights, so weights are non-negative
    /// integers and their total stays within `i32`.
    pub fn count(&mut self, group: &str, item: &str, weight: i32) -> Result<(), KernelError> {
        if weight < 0 {
            return Err("HydraCms weights must be non-negative".into());
        }
        let total = self.total + i64::from(weight);
        if total > i64::from(i32::MAX) {
            return Err("HydraCms count exceeds its i32 counters".into());
        }
        self.inner
            .update(&[group], &DataInput::Str(item), Some(weight))?;
        self.total = total;
        Ok(())
    }

    /// Estimated frequency of `item` within `group`: Hydra's median over rows
    /// of each cell's Count-Min estimate (the paper's Theorem 2 estimator).
    pub fn point(&self, group: &str, item: &str) -> Result<f64, KernelError> {
        Ok(self
            .inner
            .query_frequency(&[Some(group)], &DataInput::Str(item))?)
    }

    /// Merge two grids built over disjoint inputs. Count-Min cells add
    /// counter-wise under the same hashes, so the result equals the grid built
    /// from the union of the inputs.
    pub fn merge(&self, other: &Self) -> Result<Self, KernelError> {
        // sketchlib's Count-Min merge panics on a cell shape mismatch.
        if self.shape() != other.shape() {
            return Err("HydraCms merge requires identical dimensions".into());
        }
        let total = self.total + other.total;
        if total > i64::from(i32::MAX) {
            return Err("HydraCms count exceeds its i32 counters".into());
        }
        let mut merged = self.clone();
        merged.inner.merge(&other.inner)?;
        merged.total = total;
        Ok(merged)
    }

    pub fn approx_memory_bytes(&self) -> usize {
        let (rows, columns, width, depth) = self.shape();
        std::mem::size_of::<Self>() + rows * columns * (64 + width * depth * 4)
    }
}

/// One group's row state: the shared grid plus the group it reads. A grouped
/// `SummaryAgg` emits one row per group, all pointing at the same grid.
#[derive(Debug, Clone)]
pub struct HydraCmsGroup {
    pub grid: Arc<HydraCms>,
    pub group: String,
}

impl AggregateCore for HydraCmsGroup {
    aggregate_core_object_methods!();

    fn merge_with(&self, other: &dyn AggregateCore) -> Result<Box<dyn AggregateCore>, KernelError> {
        let other = downcast_peer::<Self>(other, "HydraCms merges only with HydraCms")?;
        if self.group != other.group {
            return Err("HydraCms merge requires the same group".into());
        }
        Ok(Box::new(Self {
            grid: Arc::new(self.grid.merge(&other.grid)?),
            group: self.group.clone(),
        }))
    }

    /// A valued point count reads that item's frequency within the group.
    fn estimate(&self, query: &SketchStatistic) -> Result<f64, KernelError> {
        match query {
            SketchStatistic::PointCount {
                value: Some(item), ..
            } => self.grid.point(&self.group, item),
            _ => Err(format!("{query:?} is not supported by HydraCms").into()),
        }
    }

    /// The group's own view; the grid it shares is [`Self::shared_state`].
    fn approx_memory_bytes(&self) -> usize {
        std::mem::size_of::<Self>() + self.group.len()
    }

    fn shared_state(&self) -> Option<(usize, usize)> {
        Some((
            Arc::as_ptr(&self.grid) as usize,
            self.grid.approx_memory_bytes(),
        ))
    }
}

/// The Hydra subpopulation name of the group whose key (its grouping
/// columns' values, in order) is `key`: an injective encoding of the typed
/// values, so the batch build and a per-sample runtime name a group alike.
pub(crate) fn hydra_group_name(
    key: &[crate::values::Value],
) -> Result<String, crate::values::Error> {
    Ok(key
        .iter()
        .map(|value| {
            Ok(value
                .key()?
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>())
        })
        .collect::<Result<Vec<_>, crate::values::Error>>()?
        .join(","))
}

/// The Hydra item of `value`: a non-null Utf8, Int64 or Bool, as text.
pub(crate) fn hydra_item(value: &crate::values::Value) -> Result<String, crate::values::Error> {
    use crate::values::Value;
    match value {
        Value::Utf8(v) => Ok(v.to_string()),
        Value::Int64(v) => Ok(v.to_string()),
        Value::Bool(v) => Ok(v.to_string()),
        _ => Err(crate::values::Error::Operator(
            "HydraCms item must be non-null Utf8, Int64 or Bool".into(),
        )),
    }
}

/// The Hydra weight of `value`: a non-negative integer within `i32`
/// (asap_sketchlib's Hydra adds `i32` weights); an operator error otherwise.
pub(crate) fn hydra_weight(value: &crate::values::Value) -> Result<i32, crate::values::Error> {
    use crate::values::Value;
    let weight = match value {
        Value::Int64(v) => *v as f64,
        Value::Float64(v) => *v,
        _ => {
            return Err(crate::values::Error::Operator(
                "HydraCms weight type".into(),
            ))
        }
    };
    if weight < 0.0 {
        return Err(crate::values::Error::Operator(format!(
            "HydraCms weights must be non-negative, got {weight}"
        )));
    }
    if !(weight.is_finite() && weight.fract() == 0.0 && weight <= f64::from(i32::MAX)) {
        return Err(crate::values::Error::Operator(format!(
            "HydraCms weights must be integers within i32 (asap_sketchlib's Hydra adds i32 weights), got {weight}"
        )));
    }
    Ok(weight as i32)
}

#[cfg(test)]
mod tests {
    use super::*;

    const ROWS: [(&str, &str); 9] = [
        ("api", "checkout"),
        ("api", "checkout"),
        ("api", "search"),
        ("api", "a:b;c"),
        ("batch", "checkout"),
        ("batch", "export"),
        ("db;x:y", "checkout"),
        ("db;x:y", "vacuum"),
        ("db;x:y", "vacuum"),
    ];

    fn exact(group: &str, item: &str) -> f64 {
        ROWS.iter().filter(|r| **r == (group, item)).count() as f64
    }

    fn build(rows: &[(&str, &str)], shared_columns: usize) -> HydraCms {
        let mut grid = HydraCms::new(3, shared_columns, 64, 3).unwrap();
        for (group, item) in rows {
            grid.count(group, item, 1).unwrap();
        }
        grid
    }

    // Point counts stay within the CMS bound of exact values; N = 9, so the
    // additive slack is e·N/64 per level.
    #[test]
    fn point_estimates_within_cms_bound() {
        let grid = build(&ROWS, 64);
        let slack = std::f64::consts::E * ROWS.len() as f64 / 64.0 * 2.0;
        for group in ["api", "batch", "db;x:y"] {
            for item in ["checkout", "search", "export", "vacuum", "a:b;c"] {
                let estimate = grid.point(group, item).unwrap();
                let truth = exact(group, item);
                assert!(
                    estimate >= truth && estimate <= truth + slack,
                    "{group}/{item}: {estimate} vs {truth}"
                );
            }
        }
    }

    // With one shared column every group collides, so a point count reads
    // the item's count over the whole stream: never below the exact value.
    #[test]
    fn collisions_only_overestimate() {
        let grid = build(&ROWS, 1);
        assert_eq!(grid.point("batch", "checkout").unwrap(), 4.0);
    }

    // With an even number of shared rows the point is the mean of the two
    // middle rows' Count-Min estimates, so it need not be a whole number:
    // an Int64 readout floors it (`whole_estimate`) instead of refusing it.
    #[test]
    fn a_point_over_two_rows_can_be_a_half() {
        let mut grid = HydraCms::new(2, 2, 64, 3).unwrap();
        // Named as a build names the groups `g0`..`g7`.
        let groups: Vec<String> = (0..8)
            .map(|i| hydra_group_name(&[crate::values::Value::Utf8(format!("g{i}").into())]))
            .collect::<Result<_, _>>()
            .unwrap();
        for (i, group) in groups.iter().enumerate() {
            grid.count(group, "x", i as i32 + 1).unwrap();
        }
        let points: Vec<f64> = groups
            .iter()
            .map(|group| grid.point(group, "x").unwrap())
            .collect();
        assert!(
            points.iter().any(|point| point.fract() == 0.5),
            "{points:?}"
        );
    }

    // Merging grids over a split stream equals the grid over the whole stream.
    #[test]
    fn merge_equals_union_build() {
        let (left, right) = ROWS.split_at(4);
        let merged = build(left, 8).merge(&build(right, 8)).unwrap();
        let whole = build(&ROWS, 8);
        for group in ["api", "batch", "db;x:y"] {
            for item in ["checkout", "vacuum"] {
                assert_eq!(
                    merged.point(group, item).unwrap(),
                    whole.point(group, item).unwrap()
                );
            }
        }
        assert!(build(left, 8).merge(&build(right, 16)).is_err());
    }

    // Group views answer only their own group's item counts and merge only
    // with the same group; a group total is not answered.
    #[test]
    fn group_view_reads_and_merges_one_group() {
        let grid = Arc::new(build(&ROWS, 64));
        let view = |group: &str| HydraCmsGroup {
            grid: grid.clone(),
            group: group.into(),
        };
        let checkout = SketchStatistic::PointCount {
            key: planner_types::ir::scalar::ColumnRef::Named("item".into()),
            value: Some("checkout".into()),
        };
        assert_eq!(view("batch").estimate(&checkout).unwrap(), 1.0);
        let merged = view("batch").merge_with(&view("batch")).unwrap();
        assert_eq!(merged.estimate(&checkout).unwrap(), 2.0);
        assert!(view("api").merge_with(&view("batch")).is_err());
        let total = SketchStatistic::PointCount {
            key: planner_types::ir::scalar::ColumnRef::SampleValue,
            value: None,
        };
        assert!(view("api").estimate(&total).is_err());
        assert!(view("api").estimate(&SketchStatistic::Cardinality).is_err());
    }

    // Counts that could overflow the i32 counters are rejected.
    #[test]
    fn rejects_overflowing_counts() {
        let mut grid = HydraCms::new(1, 1, 1, 1).unwrap();
        grid.total = i64::from(i32::MAX);
        assert!(grid.count("g", "x", 1).is_err());
        assert!(grid.merge(&HydraCms::new(1, 1, 1, 1).unwrap()).is_ok());
        assert!(grid.merge(&grid).is_err());
    }
}
