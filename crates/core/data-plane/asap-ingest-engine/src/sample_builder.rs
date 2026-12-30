//! The ingest boundary's builder: each ingestion adapter decodes its
//! protocol into the caller's series and samples through it. The engine's
//! own builder, [`InterningSampleBuilder`], decodes into its samples.

use std::sync::Arc;

use asap_storage_engine::{intern_pairs, RawSample, RowFields, Series};

use crate::table_layout::TableLayouts;

/// The caller's series and sample types, which an ingestion adapter's
/// decoder decodes into: for example, a caller interns each series into its
/// own series table and builds its own sample type, so no sample is copied.
pub trait SampleBuilder {
    /// A series handle, kept in the decoder's cache for every series seen.
    type Series: Copy;
    /// What a row's labels say besides its series, for a caller whose
    /// series do not take every label; [`std::convert::Infallible`] for one
    /// whose series do.
    type Fields: Clone;
    type Sample;
    /// The series of a label set, and the row's fields when its labels are
    /// not all the series': its labels, parsed and validated (UTF-8,
    /// `__name__`, no duplicate label), as (name, value) pairs in request
    /// order. Without fields, the decoder keeps the series and does not ask
    /// again for the same labels. With fields it keeps neither: most rows
    /// have a label set of their own, so a cache of them would only grow.
    fn intern(&mut self, labels: &[(&str, &str)]) -> (Self::Series, Option<Self::Fields>);
    /// One sample of `series`, with its row's `fields`.
    fn sample(
        series: Self::Series,
        fields: Option<Self::Fields>,
        timestamp_ms: i64,
        value: f64,
    ) -> Self::Sample;
}

/// Interns each series into the store's series table and builds the
/// engine's samples, so a request decodes straight into what
/// [`crate::engine::InstalledPrecompute::try_ingest`] takes. Every label
/// names the series but in a table with a layout ([`TableLayouts`]), whose
/// rows carry the labels outside the series key as fields. Two builders are
/// equal when their layouts are, so a decoder kept between requests can
/// tell whether its cached series are a builder's.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct InterningSampleBuilder {
    table_layouts: Arc<TableLayouts>,
}

impl InterningSampleBuilder {
    pub(crate) fn new(table_layouts: Arc<TableLayouts>) -> Self {
        Self { table_layouts }
    }
}

impl SampleBuilder for InterningSampleBuilder {
    type Series = &'static Series;
    type Fields = Arc<RowFields>;
    type Sample = RawSample;

    fn intern(&mut self, labels: &[(&str, &str)]) -> (&'static Series, Option<Arc<RowFields>>) {
        match self.table_layouts.split(labels) {
            None => (intern_pairs(labels), None),
            Some((key, fields)) => (intern_pairs(&key), RowFields::new(&fields)),
        }
    }

    fn sample(
        labels: &'static Series,
        fields: Option<Arc<RowFields>>,
        timestamp_ms: i64,
        value: f64,
    ) -> RawSample {
        RawSample {
            labels,
            timestamp_ms,
            value,
            fields,
        }
    }
}
