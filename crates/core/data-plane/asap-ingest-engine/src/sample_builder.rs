//! The ingest boundary's builder: each ingestion adapter decodes its
//! protocol into the caller's series and samples through it. The engine's
//! own builder, [`InterningSampleBuilder`], decodes into its samples.

use asap_storage_engine::{intern_pairs, RawSample, Series};

/// The caller's series and sample types, which an ingestion adapter's
/// decoder decodes into: for example, a caller interns each series into its
/// own series table and builds its own sample type, so no sample is copied.
pub trait SampleBuilder {
    /// A series handle, kept in the decoder's cache for every series seen.
    type Series: Copy;
    type Sample;
    /// The handle of a series seen for the first time: its labels, parsed
    /// and validated (UTF-8, a non-empty `__name__`, no repeated name), as
    /// (name, value) pairs in request order. No value is empty: an adapter
    /// drops a label with an empty value (in Prometheus, no label), after
    /// validating the labels as sent.
    fn intern(&mut self, labels: &[(&str, &str)]) -> Self::Series;
    /// One sample of `series`.
    fn sample(series: Self::Series, timestamp_ms: i64, value: f64) -> Self::Sample;
}

/// Interns each series into the store's series table and builds the
/// engine's samples, so a request decodes straight into what
/// [`crate::engine::InstalledPrecompute::try_ingest`] takes.
pub struct InterningSampleBuilder;

impl SampleBuilder for InterningSampleBuilder {
    type Series = &'static Series;
    type Sample = RawSample;

    fn intern(&mut self, labels: &[(&str, &str)]) -> &'static Series {
        intern_pairs(labels)
    }

    fn sample(labels: &'static Series, timestamp_ms: i64, value: f64) -> RawSample {
        RawSample {
            labels,
            timestamp_ms,
            value,
        }
    }
}
