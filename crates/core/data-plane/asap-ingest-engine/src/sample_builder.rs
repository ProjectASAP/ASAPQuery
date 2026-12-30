//! The ingest boundary's builder: each ingestion adapter decodes its
//! protocol into the caller's series and samples through it. The engine's
//! own builder, [`InterningSampleBuilder`], decodes into its samples.

use std::sync::Arc;

use asap_storage_engine::{intern_pairs, RawSample, RowFields, Series};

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
/// [`crate::engine::InstalledPrecompute::try_ingest`] takes. Every label is
/// its series', so no row has fields.
pub struct InterningSampleBuilder;

impl SampleBuilder for InterningSampleBuilder {
    type Series = &'static Series;
    type Fields = Arc<RowFields>;
    type Sample = RawSample;

    fn intern(&mut self, labels: &[(&str, &str)]) -> (&'static Series, Option<Arc<RowFields>>) {
        (intern_pairs(labels), None)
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
