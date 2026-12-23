//! The ingest boundary's builder: each ingestion adapter decodes its
//! protocol into the caller's series and samples through it.

/// The caller's series and sample types, which an ingestion adapter's
/// decoder decodes into: for example, a caller interns each series into its
/// own series table and builds its own sample type, so no sample is copied.
pub trait SampleBuilder {
    /// A series handle, kept in the decoder's cache for every series seen.
    type Series: Copy;
    type Sample;
    /// The handle of a series seen for the first time: its labels, parsed
    /// and validated (UTF-8, `__name__`, no duplicate label), as (name,
    /// value) pairs in request order.
    fn intern(&mut self, labels: &[(&str, &str)]) -> Self::Series;
    /// One sample of `series`.
    fn sample(series: Self::Series, timestamp_ms: i64, value: f64) -> Self::Sample;
}
