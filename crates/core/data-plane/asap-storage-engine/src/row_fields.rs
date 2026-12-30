//! Per-row fields: the text columns of a table's row that are not part of
//! its series. A row usually has none: every label names its series. A
//! table stored by a series key keeps its other text columns here instead,
//! so rows of one series can differ in them.
//!
//! An empty value is the same as no value, as a label's is: the row reads
//! `''` in that column either way.

use std::hash::{BuildHasher, Hash, Hasher};
use std::sync::{Arc, OnceLock};

use crate::series_ids::intern_name;

/// One row's fields, sorted by name, each name once and no value empty.
/// The values share one buffer, so a row costs two allocations however many
/// fields it has.
#[derive(Debug, PartialEq, Eq)]
pub struct RowFields {
    /// Each field's name and where its value ends in `text`; it starts
    /// where the one before it ends.
    ends: Box<[(&'static str, u32)]>,
    text: Box<str>,
}

impl RowFields {
    /// The fields in `pairs` (name, value; each name once); `None` when
    /// every value is empty.
    pub fn new(pairs: &[(&str, &str)]) -> Option<Arc<Self>> {
        let mut pairs: Vec<(&str, &str)> = pairs
            .iter()
            .copied()
            .filter(|(_, value)| !value.is_empty())
            .collect();
        if pairs.is_empty() {
            return None;
        }
        pairs.sort_unstable();
        let mut text = String::with_capacity(pairs.iter().map(|(_, value)| value.len()).sum());
        let ends = pairs
            .into_iter()
            .map(|(name, value)| {
                text.push_str(value);
                let end = u32::try_from(text.len()).expect("a row's text is under 4 GiB");
                (intern_name(name), end)
            })
            .collect();
        Some(Arc::new(Self {
            ends,
            text: text.into(),
        }))
    }

    /// Each field's name and value, by name.
    pub fn iter(&self) -> impl Iterator<Item = (&'static str, &str)> + '_ {
        let mut start = 0;
        self.ends.iter().map(move |&(name, end)| {
            let value = &self.text[start..end as usize];
            start = end as usize;
            (name, value)
        })
    }
}

/// What tells a stored row from every other row of its millisecond: its
/// series and its fields. A row without fields is its series' id; one with
/// fields is a 64-bit hash of both, the same for a row read back from a
/// chunk (`fields` in name order; empty values are skipped).
pub(crate) fn row_id<'a>(
    series_id: u32,
    fields: impl IntoIterator<Item = (&'static str, &'a str)>,
) -> u64 {
    let mut fields = fields
        .into_iter()
        .filter(|(_, value)| !value.is_empty())
        .peekable();
    if fields.peek().is_none() {
        return u64::from(series_id);
    }
    static STATE: OnceLock<ahash::RandomState> = OnceLock::new();
    let mut hasher = STATE.get_or_init(ahash::RandomState::new).build_hasher();
    hasher.write_u32(series_id);
    fields.for_each(|field| field.hash(&mut hasher));
    hasher.finish()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Fields read back by name, whatever order they came in; an empty
    /// value is no field, and no field at all is `None`.
    #[test]
    fn fields_are_sorted_by_name_and_empty_ones_left_out() {
        let fields = RowFields::new(&[("user", "u1"), ("empty", ""), ("host", "höst")]).unwrap();
        assert_eq!(
            fields.iter().collect::<Vec<_>>(),
            [("host", "höst"), ("user", "u1")]
        );
        assert_eq!(RowFields::new(&[("a", ""), ("b", "")]), None);
        assert_eq!(RowFields::new(&[]), None);
    }

    /// Rows differ by series, field name and field value, not by a field
    /// spelled `''`; a row without fields is its series.
    #[test]
    fn row_ids_tell_rows_apart_by_series_and_fields() {
        let ids = [
            row_id(1, [("a", "x")]),
            row_id(2, [("a", "x")]),
            row_id(1, [("a", "y")]),
            row_id(1, [("b", "x")]),
            row_id(1, [("a", "x"), ("b", "x")]),
            // The boundary between two values is part of the row.
            row_id(1, [("a", "xb"), ("b", "")]),
            row_id(1, []),
            row_id(2, []),
        ];
        let distinct: std::collections::BTreeSet<u64> = ids.into_iter().collect();
        assert_eq!(distinct.len(), ids.len());
        assert_eq!(row_id(7, []), 7);
        assert_eq!(row_id(7, [("a", "")]), 7);
        assert_eq!(row_id(1, [("a", "x"), ("b", "")]), row_id(1, [("a", "x")]));
    }
}
