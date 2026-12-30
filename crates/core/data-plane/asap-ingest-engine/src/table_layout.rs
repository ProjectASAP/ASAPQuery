//! How a SQL table's rows are stored (`--table-layouts`): which of its text
//! columns form its **series key**.
//!
//! A table's rows are ingested as samples, one per row, each text column a
//! label. Without a layout every label names the row's series, so a table
//! whose rows rarely repeat a label set (packets, by their addresses) has
//! about one series per row. With a layout, only the key columns' labels
//! and `__name__` name the series, and every other label is a field of the
//! row ([`RowFields`]), stored as a column of the series' chunks:
//!
//! ```json
//! {"packets": {"series_key": ["src_p16"]}}
//! ```
//!
//! Queries, answers and views are the same either way. Metrics, and tables
//! without a layout, keep one series per label set.

use std::collections::{BTreeMap, BTreeSet};

use asap_executor::planner::ir::schema::PROMQL_SERIES_IDENTITY;
use asap_executor::planner::ir::{NonASAPOp, Operator};
use asap_executor::planner::plan::physical_asap_dag::PhysicalASAPDAG;
use asap_storage_engine::stored_metric;
use serde::Deserialize;

/// The layout of each table that declares one, by the table's name.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(transparent)]
pub struct TableLayouts {
    by_table: BTreeMap<String, TableLayout>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
struct TableLayout {
    /// The columns whose values name a row's series; none: the table is one
    /// series.
    series_key: Vec<String>,
}

/// Label pairs (name, value).
type Pairs<'a> = Vec<(&'a str, &'a str)>;

impl TableLayouts {
    /// Reads a layouts file. `Err` for text that is not one, a key column
    /// named `__name__` (always in the key) or `value` (the sample's
    /// value), and one named twice.
    pub fn from_json(text: &str) -> anyhow::Result<Self> {
        let layouts: Self = serde_json::from_str(text)?;
        for (table, layout) in &layouts.by_table {
            let mut seen = BTreeSet::new();
            for column in &layout.series_key {
                anyhow::ensure!(
                    column != "__name__" && column != "value",
                    "table {table}: `{column}` cannot be a series key column"
                );
                anyhow::ensure!(
                    seen.insert(column),
                    "table {table}: series key column `{column}` is named twice"
                );
            }
        }
        Ok(layouts)
    }

    /// The labels of a row (`__name__` its table) that name its series, and
    /// the others, its fields; `None` when its table has no layout. A key
    /// column the row lacks is absent from its series.
    pub(crate) fn split<'a>(
        &self,
        labels: &[(&'a str, &'a str)],
    ) -> Option<(Pairs<'a>, Pairs<'a>)> {
        if self.by_table.is_empty() {
            return None;
        }
        let (_, table) = labels.iter().find(|(name, _)| *name == "__name__")?;
        let key = &self.by_table.get(*table)?.series_key;
        Some(
            labels
                .iter()
                .partition(|(name, _)| *name == "__name__" || key.iter().any(|key| key == name)),
        )
    }

    /// Refuses a plan that reads a table with a layout series by series: a
    /// PromQL scan, whose rows carry the identity of their series. A keyed
    /// row's series does not name its fields, so such a query would take
    /// rows that differ in one for the same series. Every path that relies
    /// on a series being one label set reads that identity: tasks built as
    /// samples arrive or split by series, and collector views.
    pub(crate) fn check_plan(&self, dag: &PhysicalASAPDAG) -> anyhow::Result<()> {
        let mut read = BTreeSet::new();
        for node in &dag.nodes {
            let Operator::NonASAP(NonASAPOp::Scan { source, .. }) = &node.payload else {
                continue;
            };
            let table = stored_metric(source);
            read.insert(table);
            let by_series = source.is_time_series()
                || node
                    .output_schema
                    .fields
                    .iter()
                    .any(|field| field.name == PROMQL_SERIES_IDENTITY);
            anyhow::ensure!(
                !(by_series && self.by_table.contains_key(table)),
                "table {table} is stored by a series key (its table layout), but the plan reads \
                 it as a time series, by its whole label sets: query it with SQL only, or \
                 remove its layout"
            );
        }
        for table in self.by_table.keys() {
            if !read.contains(table.as_str()) {
                tracing::warn!(
                    table,
                    "a table layout names a table no query of the plan reads"
                );
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PACKETS: &str = r#"{"packets": {"series_key": ["src_p16"]}, "auth": {"series_key": []}}"#;

    /// A declared table's row: `__name__` and the key columns' labels name
    /// its series, the others are fields, in the order given. A metric and
    /// a table without a layout are not split.
    #[test]
    fn splits_a_rows_labels_into_series_key_and_fields() {
        let layouts = TableLayouts::from_json(PACKETS).unwrap();
        let (name, key) = (("__name__", "packets"), ("src_p16", "1"));
        let (dst, src) = (("dst_ip", "3"), ("src_ip", "65538"));
        assert_eq!(
            layouts.split(&[name, dst, src, key]),
            Some((vec![name, key], vec![dst, src]))
        );
        assert_eq!(layouts.split(&[name, src]), Some((vec![name], vec![src])));
        let auth = ("__name__", "auth");
        assert_eq!(layouts.split(&[auth, key]), Some((vec![auth], vec![key])));
        assert_eq!(layouts.split(&[("__name__", "up"), key]), None);
        assert_eq!(layouts.split(&[key]), None);
        assert_eq!(TableLayouts::default().split(&[name, key]), None);
    }

    /// `__name__`, `value`, a column named twice and an unknown setting are
    /// refused.
    #[test]
    fn refuses_bad_layouts() {
        for text in [
            r#"{"t": {"series_key": ["__name__"]}}"#,
            r#"{"t": {"series_key": ["value"]}}"#,
            r#"{"t": {"series_key": ["a", "a"]}}"#,
            r#"{"t": {"series_key": ["a"], "sort": "a"}}"#,
            r#"{"t": ["a"]}"#,
        ] {
            assert!(TableLayouts::from_json(text).is_err(), "{text}");
        }
    }
}
