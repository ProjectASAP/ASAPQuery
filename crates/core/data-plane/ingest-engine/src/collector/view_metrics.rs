//! Collector view metrics: an OTLP metric whose metadata names a view of
//! the installed plan, as the OTLP adapter decodes it as OTLP and hands it
//! to this engine (docs/design/collector-sketch-ingest.md, §4). The adapter
//! does not read what the metadata or the state bytes mean:
//! [`super::view_states_of`] parses the view identity and the state
//! sequence frames into view states.

/// One view metric of a request, its points grouped by series. A metric
/// repeated under several resources (one a pod) is one entry.
#[derive(Debug, Clone, PartialEq)]
pub struct CollectorViewMetric<Series> {
    /// The metric's name, `<source metric>.asap_view.<node id>` when well
    /// formed.
    pub name: String,
    /// The metric's metadata, each entry's key and value as label text, in
    /// request order.
    pub metadata: Vec<(String, String)>,
    pub series: Vec<CollectorPointSeries<Series>>,
}

/// One series' points of a view metric.
#[derive(Debug, Clone, PartialEq)]
pub struct CollectorPointSeries<Series> {
    /// The series as the adapter's builder interned it (in the data plane
    /// a `&'static Series`): its labels built as for a raw sample,
    /// `__name__` the source metric (the metric's name before
    /// `.asap_view.`).
    pub series: Series,
    pub points: Vec<CollectorStatePoint>,
}

/// One point of a view metric: its window `(window_start_ms,
/// window_end_ms]` and its `asap.state` bytes, sequence frame included.
#[derive(Debug, Clone, PartialEq)]
pub struct CollectorStatePoint {
    pub window_start_ms: i64,
    pub window_end_ms: i64,
    /// The point's `asap.state` attribute as sent: the collector's sequence
    /// frame (its sequence, full or delta), then the state's bytes; the
    /// ingest engine takes the frame off.
    pub framed_state: Vec<u8>,
}
