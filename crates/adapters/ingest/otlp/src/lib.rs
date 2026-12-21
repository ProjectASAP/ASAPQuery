//! OTLP (OpenTelemetry protocol) metrics over HTTP and gRPC: an
//! `ExportMetricsServiceRequest` body, as `POST /v1/metrics` receives it,
//! or as the gRPC `MetricsService/Export` method does ([`grpc`]), decoded
//! into the caller's samples ([`Decoder`]), and the replies the OTLP
//! specification asks for ([`export_response_body`], [`status_body`]).
//!
//! # From OTLP to series
//!
//! The decoder maps data points to Prometheus-style series as Prometheus'
//! own OTLP receiver does with its default configuration (Prometheus 3.x,
//! `storage/remote/otlptranslator/prometheusremotewrite` and the `otlp:`
//! defaults in `config/config.go`):
//!
//! - A gauge or sum point is one sample of the series named by its metric.
//!   A histogram, exponential histogram or summary point gives
//!   `<name>_sum` (when set) and `<name>_count`; buckets and quantiles are
//!   not read. A point without a value reads 0, as in Prometheus.
//! - The point's attributes are the series' labels, their names escaped as
//!   Prometheus' default `UnderscoreEscapingWithSuffixes` strategy escapes
//!   them (`http.method` is `http_method`). Attributes whose
//!   names escape to the same label are joined with `;`, in the order of
//!   their names; an empty value is no label.
//! - Resource attributes are not labels. `service.name` gives `job`
//!   (`<service.namespace>/<service.name>` when the namespace is set) and
//!   `service.instance.id` gives `instance`, over any point attribute of
//!   that name. [`LabelOptions::promote_resource_attributes`] names resource
//!   attributes that are also labels, as Prometheus'
//!   `promote_resource_attributes` does; a point attribute of the same
//!   label wins. No `target_info` series is written.
//! - The scope's name, version and attributes are not labels (Prometheus'
//!   `promote_scope_metadata: false`).
//! - A sum with DELTA temporality is rejected, each point counted in
//!   [`Decoded::rejected_points`]: its points are increments, not the
//!   running total a cumulative sum and `rate` read (Prometheus drops them
//!   with a warning).
//! - A point flagged "no recorded value" gives Prometheus' stale marker
//!   (`StaleNaN`) for each sample it gives, as Prometheus writes it; the
//!   Remote Write path keeps stale markers the same way.
//!
//! Where this differs from Prometheus' defaults:
//!
//! - Metric names are not translated (no escaping, no unit or `_total`
//!   suffix).
//! - Histograms and exponential histograms give `_sum` and `_count`
//!   whatever their temporality, and a sum of unspecified temporality is
//!   read as cumulative (Prometheus drops both).
//! - An attribute whose name Prometheus refuses (empty, or only
//!   underscores once escaped) is no label; Prometheus drops the point.
//! - Values print as Rust prints them: bytes as their debug text (`[1, 2]`,
//!   Prometheus: base64), arrays and key-value lists as empty text, so no
//!   label (Prometheus: JSON), doubles without an exponent (`1e21` is
//!   `1000000000000000000000`, Prometheus `1e+21`).
//! - A body is read as protobuf whatever its `Content-Type` other than
//!   `application/json` (Prometheus refuses other types), and OTLP/JSON is
//!   not decoded.
//! - Points with a sketch payload attribute (`kll.`, `cms.` or
//!   `countsketch.sketch_payload`) are skipped, as ASAPQuery skips them.
//!
//! # Collector view states
//!
//! A metric whose metadata names a view of the installed plan
//! (`asap.plan_id`, `asap.node_id`, `asap.view_state_key`,
//! `asap.view_selection`) carries collector
//! view states, not samples (docs/design/collector-sketch-ingest.md, §4):
//! each data point is one series' state in the window `(start_time_unix_nano,
//! time_unix_nano]`, its state bytes (ASAPv1 for a sketch, a framed record
//! for an exact accumulator) in the `asap.state` attribute behind its
//! sequence frame (its sequence, and full or delta: §8,
//! [`asap_collector_contract::state_sequence::unframe_sequence`]; the
//! sending collector's `asap.collector_instance_id` is metric metadata). Resource,
//! scope and the other point attributes give the series' labels as for a
//! sample, `__name__` being the metric's name before `.asap_view.`. They are
//! decoded into [`Decoded::view_states`]; the state bytes are not read. A
//! request whose view identity or collector instance id is missing in part or does
//! not parse, whose view metric is not named
//! `<source metric>.asap_view.<node_id>`, with a state point whose sequence
//! frame is missing (a bare ASAPv1 state), of another version, or
//! disagrees with itself (a full is sequence 0, a delta's base is its
//! sequence less one), is refused ([`OtlpError::ViewIdentity`]). A
//! `asap.state` point outside such a metric is rejected alone and
//! counted in [`Decoded::rejected_points`].
//!
//! # Decoding
//!
//! As the Remote Write decoder, [`Decoder`] walks the protobuf in place,
//! without building the request's messages, into the caller's
//! [`SampleBuilder`] series, and keeps a series cache between requests: a
//! point's series is looked up by the bytes of its resource's labels, its
//! metric name and its encoded attributes, so a known series costs a
//! compare (or a hash); only a new one is translated and interned.

pub mod grpc;

use std::borrow::Cow;
use std::collections::HashMap;
use std::io::Read;

use asap_collector_contract::metadata::{
    view_metric_name, COLLECTOR_INSTANCE_ID, NODE_ID, PLAN_ID, STATE_ATTRIBUTE, VIEW_NAME_INFIX,
    VIEW_SELECTION, VIEW_STATE_KEY,
};
use asap_collector_contract::prometheus_labels::{self, AttributeValue};
use asap_collector_contract::state_sequence::unframe_sequence;
use asap_collector_contract::view_match::ViewMatchKey;
use asap_collector_contract::views_file::CollectorViewsFile;
use common::{CollectorSeriesStates, CollectorViewStates, ViewStateBatch, WindowState};
use prometheus_remote_write::series_cache::SeriesCache;
use prometheus_remote_write::wire::{Reader, Value};
use prometheus_remote_write::RemoteWriteError;
use prost::Message;

/// The caller's series and sample types, as the Remote Write decoder
/// takes them: the labels passed to [`SampleBuilder::intern`] are sorted
/// by name, each name once, `__name__` among them.
pub use prometheus_remote_write::SampleBuilder;

/// The OTLP protobuf messages, for senders and tests.
pub use opentelemetry_proto::tonic as proto;

/// Request size limits; a request over any limit is rejected whole.
#[derive(Debug, Clone)]
pub struct Limits {
    pub max_decompressed_bytes: usize,
    pub max_points: usize,
}

/// How resource attributes become labels.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct LabelOptions {
    /// Resource attributes that are labels of every series of their
    /// resource, by their OTLP names (`deployment.environment`), as
    /// Prometheus' `otlp.promote_resource_attributes`. Empty: none.
    pub promote_resource_attributes: Vec<String>,
}

impl LabelOptions {
    /// The options of `--otlp-promote-resource-attributes` names: each
    /// trimmed, empty ones left out.
    pub fn from_flag(names: &[String]) -> Self {
        Self {
            promote_resource_attributes: names
                .iter()
                .map(|name| name.trim().to_string())
                .filter(|name| !name.is_empty())
                .collect(),
        }
    }

    /// The options with a collector-views file: the file's list, which the
    /// collector labels its states' series by, so raw samples are labelled
    /// alike. `Err` when these options name other attributes (in any
    /// order); none means the file's.
    pub fn with_views_file(self, file: &CollectorViewsFile) -> Result<Self, String> {
        let promoted = &file.promote_resource_attributes;
        let flag = &self.promote_resource_attributes;
        let set = |names: &[String]| {
            names
                .iter()
                .cloned()
                .collect::<std::collections::BTreeSet<_>>()
        };
        if !flag.is_empty() && set(flag) != set(promoted) {
            return Err(format!(
                "--otlp-promote-resource-attributes {flag:?} differs from the collector-views \
                 file's promote_resource_attributes {promoted:?}: leave the flag out or make it equal"
            ));
        }
        Ok(Self {
            promote_resource_attributes: promoted.clone(),
        })
    }
}

#[derive(Debug, thiserror::Error, PartialEq)]
pub enum OtlpError {
    #[error("Gzip decode error: {0}")]
    Gzip(String),
    #[error("decompressed request exceeds {0} bytes")]
    DecompressedTooLarge(usize),
    #[error("Protobuf decode error: {0}")]
    Protobuf(String),
    #[error("request has more than {0} points")]
    TooManyPoints(usize),
    /// A collector view's metric whose metadata lacks or misstates the view
    /// identity, or an `asap.state` point outside such a metric.
    #[error("metric {metric}: view identity: {reason}")]
    ViewIdentity { metric: String, reason: String },
}

/// The protobuf reader's errors ([`RemoteWriteError::Protobuf`]).
impl From<RemoteWriteError> for OtlpError {
    #[cold]
    fn from(error: RemoteWriteError) -> Self {
        match error {
            RemoteWriteError::Protobuf(message) => OtlpError::Protobuf(message),
            other => OtlpError::Protobuf(other.to_string()),
        }
    }
}

/// The largest decompression buffer a decoder keeps between requests
/// (one per ingest thread): collector requests arrive every few seconds,
/// so a larger one costs one allocation per request instead of memory
/// held on every thread.
const KEPT_DECOMPRESSED_BYTES: usize = 4 * 1024 * 1024;

/// A decoded request: its samples, and its collector states by series (the
/// builder's series handles).
#[derive(Debug, PartialEq)]
pub struct Decoded<Sample, Series> {
    /// The samples, in request order.
    pub samples: Vec<Sample>,
    /// Points of sums with DELTA temporality, refused.
    pub delta_sum_points_rejected: u64,
    /// Points with an `asap.state` under a metric whose metadata names
    /// no view (a sketch exporter sent here), refused.
    pub state_points_without_view: u64,
    /// The collector view states, by view and series, in request order.
    pub view_states: ViewStateBatch<Series>,
}

impl<Sample, Series> Decoded<Sample, Series> {
    /// Data points refused, which the reply reports as rejected: each
    /// reason's count.
    pub fn rejected_points(&self) -> u64 {
        self.delta_sum_points_rejected + self.state_points_without_view
    }

    /// Why points were rejected, for the reply; `None` when none were.
    pub fn rejection_message(&self) -> Option<String> {
        let delta = self.delta_sum_points_rejected;
        let mut reasons = Vec::new();
        if delta > 0 {
            reasons.push(format!(
                "{delta} data points of sums with DELTA aggregation temporality were rejected: \
                 only cumulative sums are ingested"
            ));
        }
        if self.state_points_without_view > 0 {
            reasons.push(format!(
                "{} data points with {STATE_ATTRIBUTE} under a metric whose metadata names \
                 no view were rejected",
                self.state_points_without_view
            ));
        }
        (!reasons.is_empty()).then(|| reasons.join("; "))
    }
}

/// A decoder's state, kept between requests: its decompression buffer, its
/// series cache and the buffer it builds cache keys in.
pub struct Decoder<B: SampleBuilder> {
    decompressed: Vec<u8>,
    series: SeriesCache<B::Series>,
    /// Each resource's labels and metric name (with its suffix) seen, as
    /// bytes, by a number: a point's cache key is that number and its
    /// encoded attributes, so a point copies and compares only those.
    metric_ids: HashMap<Box<[u8]>, u32>,
    builder: B,
    /// Where a point's cache key is built, kept between points.
    key_buffer: Vec<u8>,
    /// The series of collector states, interned once and kept between
    /// requests as `series` is: by the bytes of their resource's labels,
    /// source metric and point attributes (the state's bytes left out),
    /// their index in `state_series_handles`.
    state_series: SeriesCache<u32>,
    state_series_handles: Vec<B::Series>,
}

impl<B: SampleBuilder> Decoder<B> {
    pub fn new(builder: B) -> Self {
        Self {
            decompressed: Vec::new(),
            series: SeriesCache::new(),
            metric_ids: HashMap::new(),
            builder,
            key_buffer: Vec::new(),
            state_series: SeriesCache::new(),
            state_series_handles: Vec::new(),
        }
    }

    /// The samples of an OTLP metrics request body, in request order.
    /// `content_encoding` is the request's `Content-Encoding`: `gzip` bodies
    /// are decompressed; any other encoding is read as is, as ASAPQuery
    /// does. Errors: the body is not gzip (when it says so) or not an
    /// `ExportMetricsServiceRequest`, or is over a limit.
    pub fn decode(
        &mut self,
        body: &[u8],
        content_encoding: Option<&str>,
        options: &LabelOptions,
        limits: &Limits,
    ) -> Result<Decoded<B::Sample, B::Series>, OtlpError> {
        let gzip = content_encoding.is_some_and(|e| e.trim().eq_ignore_ascii_case("gzip"));
        let Self {
            decompressed,
            series,
            metric_ids,
            builder,
            key_buffer,
            state_series,
            state_series_handles,
        } = self;
        let caches = Caches {
            series,
            metric_ids,
            key_buffer,
            state_series,
            state_series_handles,
        };
        let decoded = if gzip {
            gunzip(body, limits.max_decompressed_bytes, decompressed)
                .and_then(|request| walk(request, caches, builder, options, limits))
        } else if body.len() > limits.max_decompressed_bytes {
            Err(OtlpError::DecompressedTooLarge(
                limits.max_decompressed_bytes,
            ))
        } else {
            walk(body, caches, builder, options, limits)
        };
        // A buffer over [`KEPT_DECOMPRESSED_BYTES`] is not kept, whether or
        // not it decoded.
        if decompressed.capacity() > KEPT_DECOMPRESSED_BYTES {
            *decompressed = Vec::new();
        }
        decoded
    }
}

/// A decoder's series caches, its metric numbers and its key buffer
/// ([`Decoder`]), lent to a walk.
struct Caches<'a, S: Copy> {
    series: &'a mut SeriesCache<S>,
    metric_ids: &'a mut HashMap<Box<[u8]>, u32>,
    key_buffer: &'a mut Vec<u8>,
    state_series: &'a mut SeriesCache<u32>,
    state_series_handles: &'a mut Vec<S>,
}

/// The samples of the uncompressed request `request` ([`Decoder::decode`]).
fn walk<B: SampleBuilder>(
    request: &[u8],
    caches: Caches<'_, B::Series>,
    builder: &mut B,
    options: &LabelOptions,
    limits: &Limits,
) -> Result<Decoded<B::Sample, B::Series>, OtlpError> {
    let mut walk = Walk {
        series: caches.series,
        metric_ids: caches.metric_ids,
        builder,
        key_buffer: caches.key_buffer,
        options,
        max_points: limits.max_points,
        point_limit: limits.max_points,
        state_series: caches.state_series,
        state_series_handles: caches.state_series_handles,
        series_of_state: HashMap::new(),
        view_of_metadata: HashMap::new(),
        decoded: Decoded {
            // Room for one sample per 50 encoded bytes, about one gauge
            // point with a few short attributes.
            samples: Vec::with_capacity(request.len() / 50),
            delta_sum_points_rejected: 0,
            state_points_without_view: 0,
            view_states: ViewStateBatch::default(),
        },
    };
    walk.request(request)?;
    Ok(walk.decoded)
}

/// `body` gunzipped into `out`, reading at most one byte past `max_bytes`.
fn gunzip<'a>(body: &[u8], max_bytes: usize, out: &'a mut Vec<u8>) -> Result<&'a [u8], OtlpError> {
    out.clear();
    flate2::read::MultiGzDecoder::new(body)
        .take(max_bytes as u64 + 1)
        .read_to_end(out)
        .map_err(|e| OtlpError::Gzip(e.to_string()))?;
    if out.len() > max_bytes {
        return Err(OtlpError::DecompressedTooLarge(max_bytes));
    }
    Ok(out)
}

/// The labels a resource gives each of its series
/// ([`asap_collector_contract::prometheus_labels::ResourceLabels`]: `job`,
/// `instance` and the promoted attributes), and their bytes.
struct ResourceLabels {
    labels: prometheus_labels::ResourceLabels,
    /// These labels' bytes, the start of each of the resource's cache keys.
    key_prefix: Vec<u8>,
}

impl ResourceLabels {
    /// The labels of the encoded `Resource` `resource`.
    fn new(resource: &[u8], options: &LabelOptions) -> Result<Self, OtlpError> {
        let mut attributes = Vec::new();
        let mut reader = Reader::new(resource);
        while let Some((field, value)) = reader.field()? {
            let (1, Value::Bytes(attribute)) = (field, value) else {
                continue;
            };
            attributes.push(key_value(attribute)?);
        }
        // Borrowed for string values: only another value type's text is
        // allocated.
        let texts: Vec<(&str, std::borrow::Cow<'_, str>)> = attributes
            .iter()
            .map(|(key, value)| (*key, value.label_text()))
            .collect();
        let labels = prometheus_labels::ResourceLabels::new(
            texts.iter().map(|(key, text)| (*key, text.as_ref())),
            &options.promote_resource_attributes,
        );
        let mut key_prefix = Vec::new();
        for text in [labels.job.as_deref(), labels.instance.as_deref()] {
            push_length_prefixed(&mut key_prefix, text.unwrap_or(""));
        }
        for (label, value) in &labels.promoted {
            push_length_prefixed(&mut key_prefix, label);
            push_length_prefixed(&mut key_prefix, value);
        }
        // Ends the resource's part of a key: no label name is empty.
        push_length_prefixed(&mut key_prefix, "");
        Ok(Self { labels, key_prefix })
    }
}

/// Appends `text` to `key`, length first.
fn push_length_prefixed(key: &mut Vec<u8>, text: &str) {
    key.extend_from_slice(&(text.len() as u32).to_le_bytes());
    key.extend_from_slice(text.as_bytes());
}

/// What a data point message gives: a gauge or sum point one sample; a
/// histogram, exponential histogram or summary point `_sum` and `_count`
/// (a summary's `_sum` always set, the histograms' only when present).
#[derive(Clone, Copy, PartialEq)]
enum PointKind {
    Number,
    Histogram,
    ExponentialHistogram,
    Summary,
}

impl PointKind {
    /// The field numbers of the point's attributes and of its flags.
    fn attributes_and_flags_fields(self) -> (u64, u64) {
        match self {
            PointKind::Number => (7, 8),
            PointKind::Histogram => (9, 10),
            PointKind::ExponentialHistogram => (1, 10),
            PointKind::Summary => (7, 8),
        }
    }
}

/// A metric's last point: its encoded attributes and the series of each of
/// its samples found so far.
struct PreviousPoint<'p, S> {
    attributes: &'p [u8],
    series: [Option<S>; 2],
}

/// `DataPointFlags.FLAG_NO_RECORDED_VALUE_MASK`.
const FLAG_NO_RECORDED_VALUE: u64 = 1;
/// Prometheus' stale marker (`value.StaleNaN`), the value of each sample
/// of a point flagged "no recorded value".
const STALE_NAN: f64 = f64::from_bits(0x7ff0_0000_0000_0002);
/// `AggregationTemporality.AGGREGATION_TEMPORALITY_DELTA`.
const TEMPORALITY_DELTA: u64 = 1;

/// One request's walk.
struct Walk<'a, B: SampleBuilder> {
    series: &'a mut SeriesCache<B::Series>,
    metric_ids: &'a mut HashMap<Box<[u8]>, u32>,
    builder: &'a mut B,
    key_buffer: &'a mut Vec<u8>,
    options: &'a LabelOptions,
    max_points: usize,
    /// The request's point limit, for its error; `max_points` is what is
    /// left of it for samples once the collector states decoded so far
    /// took their share (so the samples' check stays one compare).
    point_limit: usize,
    /// The decoder's collector-state series ([`Decoder`]).
    state_series: &'a mut SeriesCache<u32>,
    state_series_handles: &'a mut Vec<B::Series>,
    /// Each series' place in `decoded.view_states`: by view index and
    /// index in `state_series_handles`, its index in the view's series.
    series_of_state: HashMap<(usize, u32), usize>,
    /// Each view metric's place in `decoded.view_states`, by its name and
    /// encoded metadata: a view's metric repeated under other resources
    /// (one a pod) is found without parsing its metadata again.
    view_of_metadata: HashMap<Box<[u8]>, usize>,
    decoded: Decoded<B::Sample, B::Series>,
}

impl<B: SampleBuilder> Walk<'_, B> {
    /// An encoded `ExportMetricsServiceRequest`.
    fn request(&mut self, request: &[u8]) -> Result<(), OtlpError> {
        let mut reader = Reader::new(request);
        while let Some((field, value)) = reader.field()? {
            if let (1, Value::Bytes(resource_metrics)) = (field, value) {
                self.resource_metrics(resource_metrics)?;
            }
        }
        Ok(())
    }

    /// An encoded `ResourceMetrics`: its resource (field 1), then the
    /// metrics of each of its scopes (field 2), in any order.
    fn resource_metrics(&mut self, bytes: &[u8]) -> Result<(), OtlpError> {
        let mut resource: &[u8] = &[];
        let mut reader = Reader::new(bytes);
        while let Some((field, value)) = reader.field()? {
            if let (1, Value::Bytes(found)) = (field, value) {
                resource = found;
            }
        }
        let resource = ResourceLabels::new(resource, self.options)?;
        let mut reader = Reader::new(bytes);
        while let Some((field, value)) = reader.field()? {
            let (2, Value::Bytes(scope_metrics)) = (field, value) else {
                continue;
            };
            let mut metrics = Reader::new(scope_metrics);
            while let Some((field, value)) = metrics.field()? {
                if let (2, Value::Bytes(metric)) = (field, value) {
                    self.metric(&resource, metric)?;
                }
            }
        }
        Ok(())
    }

    /// An encoded `Metric`: its name (field 1), its data, one of gauge
    /// (5), sum (7), histogram (9), exponential histogram (10) or summary
    /// (11), whose points (field 1) each give samples, and its metadata
    /// (12): with a view identity, its points are collector states.
    fn metric(&mut self, resource: &ResourceLabels, bytes: &[u8]) -> Result<(), OtlpError> {
        let mut name = "";
        let mut data = None;
        let mut metadata = Vec::new();
        let mut reader = Reader::new(bytes);
        while let Some((field, value)) = reader.field()? {
            match (field, value) {
                (1, Value::Bytes(text)) => name = utf8(text)?,
                (5 | 7 | 9 | 10 | 11, Value::Bytes(found)) => data = Some((field, found)),
                (12, Value::Bytes(key_value)) => metadata.push(key_value),
                _ => {}
            }
        }
        let Some((field, data)) = data else {
            return Ok(());
        };
        if name.is_empty() {
            return Ok(());
        }
        let kind = match field {
            5 | 7 => PointKind::Number,
            9 => PointKind::Histogram,
            10 => PointKind::ExponentialHistogram,
            _ => PointKind::Summary,
        };
        let view = if metadata.is_empty() {
            None
        } else {
            self.view_of(name, &metadata)?
        };
        if let Some(view) = view {
            let source_metric = name
                .split_once(VIEW_NAME_INFIX)
                .map_or(name, |(source, _)| source);
            // Room for one series a point, as a collector sends them.
            let mut points = 0;
            let mut reader = Reader::new(data);
            while let Some((field, _)) = reader.field()? {
                points += usize::from(field == 1);
            }
            self.decoded.view_states.views[view].series.reserve(points);
            self.series_of_state.reserve(points);
            let mut reader = Reader::new(data);
            while let Some((field, value)) = reader.field()? {
                if let (1, Value::Bytes(point)) = (field, value) {
                    self.state_point(resource, name, source_metric, view, kind, point)?;
                }
            }
            return Ok(());
        }
        let delta_sum = field == 7 && {
            let mut temporality = 0;
            let mut reader = Reader::new(data);
            while let Some((field, value)) = reader.field()? {
                if let (2, Value::Varint(found)) = (field, value) {
                    temporality = found;
                }
            }
            temporality == TEMPORALITY_DELTA
        };
        // The number of each sample's metric (with its suffix), found once
        // per metric, not per point.
        let metric_ids = match kind {
            PointKind::Number => [self.metric_id(resource, name, ""), 0],
            _ => [
                self.metric_id(resource, name, "_sum"),
                self.metric_id(resource, name, "_count"),
            ],
        };
        let mut previous = None;
        let mut reader = Reader::new(data);
        while let Some((field, value)) = reader.field()? {
            let (1, Value::Bytes(point)) = (field, value) else {
                continue;
            };
            if delta_sum {
                self.decoded.delta_sum_points_rejected += 1;
            } else {
                self.point(resource, name, kind, metric_ids, point, &mut previous)?;
            }
        }
        Ok(())
    }

    /// The number of `resource`'s labels with metric `name` and `suffix`,
    /// given on first sight.
    fn metric_id(&mut self, resource: &ResourceLabels, name: &str, suffix: &str) -> u32 {
        let key = &mut *self.key_buffer;
        key.clear();
        key.extend_from_slice(&resource.key_prefix);
        key.extend_from_slice(&((name.len() + suffix.len()) as u32).to_le_bytes());
        key.extend_from_slice(name.as_bytes());
        key.extend_from_slice(suffix.as_bytes());
        if let Some(&id) = self.metric_ids.get(&key[..]) {
            return id;
        }
        let id = u32::try_from(self.metric_ids.len()).expect("fewer than 2^32 metrics");
        self.metric_ids.insert(key[..].into(), id);
        id
    }

    /// An encoded data point of `kind` of metric `name`. `previous` is the
    /// metric's point before it, whose series it takes when it has the same
    /// encoded attributes, as a series' consecutive points do.
    fn point<'p>(
        &mut self,
        resource: &ResourceLabels,
        name: &str,
        kind: PointKind,
        metric_ids: [u32; 2],
        point: &'p [u8],
        previous: &mut Option<PreviousPoint<'p, B::Series>>,
    ) -> Result<(), OtlpError> {
        let (attributes_field, flags_field) = kind.attributes_and_flags_fields();
        let mut time_nanos = 0u64;
        let mut flags = 0u64;
        let mut number = 0f64;
        let mut count = 0u64;
        let mut sum = (kind == PointKind::Summary).then_some(0f64);
        // Where the encoded attributes are.
        let mut attributes_start = None;
        let mut attributes_end = 0;
        let mut contiguous = true;
        let mut reader = Reader::new(point);
        while let Some((field, value)) = reader.field()? {
            match (field, value) {
                (field, Value::Bytes(_)) if field == attributes_field => {
                    match attributes_start {
                        None => attributes_start = Some(reader.field_start),
                        Some(_) if reader.field_start != attributes_end => contiguous = false,
                        Some(_) => {}
                    }
                    attributes_end = reader.position;
                }
                (3, Value::Fixed64(found)) => time_nanos = found,
                (field, Value::Varint(found)) if field == flags_field => flags = found,
                (4, Value::Fixed64(bits)) if kind == PointKind::Number => {
                    number = f64::from_bits(bits)
                }
                (6, Value::Fixed64(bits)) if kind == PointKind::Number => {
                    number = bits as i64 as f64
                }
                (4, Value::Fixed64(found)) => count = found,
                (5, Value::Fixed64(bits)) => sum = Some(f64::from_bits(bits)),
                _ => {}
            }
        }
        // The encoded attributes: one slice of `point` when contiguous, as
        // senders write them; the metric's previous point's series serve
        // the same slice.
        let concatenated;
        let attributes = match (attributes_start, contiguous) {
            (None, _) | (Some(_), true) => {
                let attributes = &point[attributes_start.unwrap_or(0)..attributes_end];
                if previous
                    .as_ref()
                    .is_none_or(|last| last.attributes != attributes)
                {
                    *previous = Some(PreviousPoint {
                        attributes,
                        series: [None; 2],
                    });
                }
                attributes
            }
            (Some(_), false) => {
                // Rare: attributes interleaved with other fields; key by
                // their concatenation.
                *previous = None;
                let mut joined = Vec::new();
                let mut reader = Reader::new(point);
                while let Some((field, value)) = reader.field()? {
                    if let (field, Value::Bytes(_)) = (field, value) {
                        if field == attributes_field {
                            joined.extend_from_slice(&point[reader.field_start..reader.position]);
                        }
                    }
                }
                concatenated = joined;
                &concatenated[..]
            }
        };
        let timestamp_ms = (time_nanos / 1_000_000) as i64;
        let mut samples: [(&str, Option<f64>); 2] = match kind {
            PointKind::Number => [("", Some(number)), ("", None)],
            _ => [("_sum", sum), ("_count", Some(count as f64))],
        };
        if flags & FLAG_NO_RECORDED_VALUE != 0 {
            for (_, value) in &mut samples {
                if value.is_some() {
                    *value = Some(STALE_NAN);
                }
            }
        }
        for (index, (suffix, value)) in samples.into_iter().enumerate() {
            let Some(value) = value else { continue };
            let known = previous.as_ref().and_then(|last| last.series[index]);
            let series = match known {
                Some(series) => series,
                None => {
                    let metric_id = metric_ids[index];
                    let Some(series) =
                        self.series(resource, name, suffix, metric_id, attributes)?
                    else {
                        // A sketch payload point.
                        return Ok(());
                    };
                    if let Some(last) = previous.as_mut() {
                        last.series[index] = Some(series);
                    }
                    series
                }
            };
            if self.decoded.samples.len() >= self.max_points {
                return Err(OtlpError::TooManyPoints(self.point_limit));
            }
            self.decoded
                .samples
                .push(B::sample(series, timestamp_ms, value));
        }
        Ok(())
    }

    /// The series of a point of metric `name` (with `suffix`, numbered
    /// `metric_id` with `resource`: [`Self::metric_id`]) and the encoded
    /// `attributes` (`KeyValue` fields), from the cache or translated and
    /// interned; `None` for a point that carries a sketch payload. The
    /// cache key is the metric number and the attributes' bytes; labels
    /// are built only for a series not cached yet.
    #[inline]
    fn series(
        &mut self,
        resource: &ResourceLabels,
        name: &str,
        suffix: &str,
        metric_id: u32,
        attributes: &[u8],
    ) -> Result<Option<B::Series>, OtlpError> {
        let key = &mut *self.key_buffer;
        key.clear();
        key.extend_from_slice(&metric_id.to_le_bytes());
        key.extend_from_slice(attributes);
        if let Some(series) = self.series.get(key) {
            return Ok(Some(series));
        }
        let mut pairs = Vec::new();
        let mut reader = Reader::new(attributes);
        while let Some((_, value)) = reader.field()? {
            if let Value::Bytes(attribute) = value {
                pairs.push(key_value(attribute)?);
            }
        }
        if let Some((key, _)) = pairs
            .iter()
            .find(|(key, value)| is_sketch_payload(key, value))
        {
            if matches!(*key, STATE_ATTRIBUTE | REJECTED_STATE_ATTRIBUTE) {
                // Not a view's state: rejected alone, counted.
                self.decoded.state_points_without_view += 1;
            }
            return Ok(None);
        }
        let labels = series_labels(resource, &format!("{name}{suffix}"), &pairs);
        let labels: Vec<(&str, &str)> = labels
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_str()))
            .collect();
        let series = self.builder.intern(&labels);
        self.series.insert(key, series);
        Ok(Some(series))
    }
}

impl<B: SampleBuilder> Walk<'_, B> {
    /// The index in `decoded.view_states` of the view metric `name`'s
    /// `metadata` (encoded `KeyValue`s) names, added on first sight; `None`
    /// for a metric whose metadata names no view (none of the identity
    /// keys).
    fn view_of(&mut self, name: &str, metadata: &[&[u8]]) -> Result<Option<usize>, OtlpError> {
        let mut seen = Vec::with_capacity(
            name.len() + metadata.iter().map(|entry| 4 + entry.len()).sum::<usize>(),
        );
        seen.extend_from_slice(name.as_bytes());
        for entry in metadata {
            seen.extend_from_slice(&(entry.len() as u32).to_le_bytes());
            seen.extend_from_slice(entry);
        }
        if let Some(&index) = self.view_of_metadata.get(&seen[..]) {
            return Ok(Some(index));
        }
        let index = self.parse_view_of(name, metadata)?;
        if let Some(index) = index {
            self.view_of_metadata.insert(seen.into(), index);
        }
        Ok(index)
    }

    /// [`Self::view_of`] for metadata not seen before in the request.
    fn parse_view_of(
        &mut self,
        name: &str,
        metadata: &[&[u8]],
    ) -> Result<Option<usize>, OtlpError> {
        let (mut plan_id, mut node_id, mut key, mut selection, mut instance_id) =
            (None, None, None, None, None);
        for entry in metadata {
            let (entry_key, value) = key_value(entry)?;
            match entry_key {
                PLAN_ID => plan_id = Some(value.label_text().into_owned()),
                NODE_ID => node_id = Some(value.label_text().into_owned()),
                VIEW_STATE_KEY => key = Some(value.label_text().into_owned()),
                VIEW_SELECTION => selection = Some(value.label_text().into_owned()),
                COLLECTOR_INSTANCE_ID => instance_id = Some(value.label_text().into_owned()),
                _ => {}
            }
        }
        if plan_id.is_none() && node_id.is_none() && key.is_none() && selection.is_none() {
            return Ok(None);
        }
        let refused = |reason: String| OtlpError::ViewIdentity {
            metric: name.to_string(),
            reason,
        };
        let missing = |key: &str| refused(format!("no {key} in the metric's metadata"));
        let plan_id = plan_id
            .filter(|id| !id.is_empty())
            .ok_or_else(|| missing(PLAN_ID))?;
        let node_id: usize = node_id
            .ok_or_else(|| missing(NODE_ID))?
            .parse()
            .map_err(|e| refused(format!("{NODE_ID}: {e}")))?;
        let match_key = ViewMatchKey::from_metadata_texts(
            &key.ok_or_else(|| missing(VIEW_STATE_KEY))?,
            &selection.ok_or_else(|| missing(VIEW_SELECTION))?,
        )
        .map_err(refused)?;
        let collector_instance_id: u64 = instance_id
            .ok_or_else(|| missing(COLLECTOR_INSTANCE_ID))?
            .parse()
            .map_err(|e| refused(format!("{COLLECTOR_INSTANCE_ID}: {e}")))?;
        if !name
            .strip_suffix(&view_metric_name("", node_id as u64))
            .is_some_and(|source| !source.is_empty())
        {
            return Err(refused(format!(
                "the name is not <source metric>{VIEW_NAME_INFIX}{node_id}"
            )));
        }
        let views = &mut self.decoded.view_states.views;
        if let Some(index) = views.iter().position(|view| {
            view.node_id == node_id
                && view.collector_instance_id == collector_instance_id
                && view.plan_id == plan_id
                && view.match_key == match_key
        }) {
            return Ok(Some(index));
        }
        views.push(CollectorViewStates {
            plan_id,
            node_id,
            match_key,
            collector_instance_id,
            series: Vec::new(),
        });
        Ok(Some(views.len() - 1))
    }

    /// An encoded data point of `kind` of the view metric `name` (over
    /// `source_metric`), view `view` of `decoded.view_states`: one series'
    /// state in one window.
    fn state_point(
        &mut self,
        resource: &ResourceLabels,
        name: &str,
        source_metric: &str,
        view: usize,
        kind: PointKind,
        point: &[u8],
    ) -> Result<(), OtlpError> {
        let (attributes_field, flags_field) = kind.attributes_and_flags_fields();
        let (mut start_nanos, mut time_nanos, mut flags) = (0u64, 0u64, 0u64);
        let mut framed = None;
        // The series' cache key: the resource's labels, the source metric
        // and the encoded attributes but the state's.
        let key = &mut *self.key_buffer;
        key.clear();
        key.extend_from_slice(&resource.key_prefix);
        key.extend_from_slice(&(source_metric.len() as u32).to_le_bytes());
        key.extend_from_slice(source_metric.as_bytes());
        let mut reader = Reader::new(point);
        while let Some((field, value)) = reader.field()? {
            match (field, value) {
                (field, Value::Bytes(attribute)) if field == attributes_field => {
                    match key_value(attribute)? {
                        (STATE_ATTRIBUTE, AttributeValue::Bytes(bytes)) => framed = Some(bytes),
                        (STATE_ATTRIBUTE, _) => {
                            return Err(OtlpError::ViewIdentity {
                                metric: name.to_string(),
                                reason: format!("{STATE_ATTRIBUTE} is not bytes"),
                            })
                        }
                        _ => key.extend_from_slice(&point[reader.field_start..reader.position]),
                    }
                }
                (2, Value::Fixed64(found)) => start_nanos = found,
                (3, Value::Fixed64(found)) => time_nanos = found,
                (field, Value::Varint(found)) if field == flags_field => flags = found,
                _ => {}
            }
        }
        // A point with no recorded value carries no state: nothing to stage.
        if flags & FLAG_NO_RECORDED_VALUE != 0 {
            return Ok(());
        }
        let Some(framed) = framed else {
            return Err(OtlpError::ViewIdentity {
                metric: name.to_string(),
                reason: format!("a point has no {STATE_ATTRIBUTE} bytes"),
            });
        };
        let (sequence, state_bytes) =
            unframe_sequence(framed).map_err(|reason| OtlpError::ViewIdentity {
                metric: name.to_string(),
                reason: format!("{STATE_ATTRIBUTE}: {reason}"),
            })?;
        if self.decoded.samples.len() >= self.max_points {
            return Err(OtlpError::TooManyPoints(self.point_limit));
        }
        self.max_points -= 1;
        let handle = match self.state_series.get(&self.key_buffer[..]) {
            Some(handle) => handle,
            None => {
                let mut pairs = Vec::new();
                let mut reader = Reader::new(point);
                while let Some((field, value)) = reader.field()? {
                    if let (field, Value::Bytes(attribute)) = (field, value) {
                        if field == attributes_field {
                            let pair = key_value(attribute)?;
                            if pair.0 != STATE_ATTRIBUTE {
                                pairs.push(pair);
                            }
                        }
                    }
                }
                let labels = series_labels(resource, source_metric, &pairs);
                let labels: Vec<(&str, &str)> = labels
                    .iter()
                    .map(|(name, value)| (name.as_str(), value.as_str()))
                    .collect();
                let handle = u32::try_from(self.state_series_handles.len())
                    .expect("fewer than 2^32 collector-state series");
                self.state_series_handles.push(self.builder.intern(&labels));
                self.state_series.insert(&self.key_buffer[..], handle);
                handle
            }
        };
        let handles = &*self.state_series_handles;
        let series = &mut self.decoded.view_states.views[view].series;
        let index = *self
            .series_of_state
            .entry((view, handle))
            .or_insert_with(|| {
                series.push(CollectorSeriesStates {
                    series: handles[handle as usize],
                    // Almost always one state a series in a request.
                    states: Vec::with_capacity(1),
                });
                series.len() - 1
            });
        series[index].states.push(WindowState {
            window_start_ms: (start_nanos / 1_000_000) as i64,
            window_end_ms: (time_nanos / 1_000_000) as i64,
            state_bytes: state_bytes.to_vec(),
            sequence,
        });
        Ok(())
    }
}

/// `sketch.envelope`: a state attribute no current collector sends. A point
/// carrying it is rejected and counted as a state without a view, so its
/// bytes never become a label of a raw series.
const REJECTED_STATE_ATTRIBUTE: &str = "sketch.envelope";

/// Whether an attribute is a sketch payload (a collector state's
/// `asap.state` included): bytes under one of the sketch payload keys.
fn is_sketch_payload(key: &str, value: &AttributeValue) -> bool {
    matches!(
        key,
        "kll.sketch_payload"
            | "cms.sketch_payload"
            | "countsketch.sketch_payload"
            | STATE_ATTRIBUTE
            | REJECTED_STATE_ATTRIBUTE
    ) && matches!(value, AttributeValue::Bytes(_))
}

/// The key and value of an encoded `KeyValue`: its key (field 1) and its
/// `AnyValue` (field 2), whose label text is the shared contract's
/// ([`AttributeValue::label_text`]).
fn key_value(bytes: &[u8]) -> Result<(&str, AttributeValue<'_>), OtlpError> {
    let mut key = "";
    let mut value = AttributeValue::Other;
    let mut reader = Reader::new(bytes);
    while let Some((field, found)) = reader.field()? {
        match (field, found) {
            (1, Value::Bytes(text)) => key = utf8(text)?,
            (2, Value::Bytes(any_value)) => value = attribute_value(any_value)?,
            _ => {}
        }
    }
    Ok((key, value))
}

/// An encoded `AnyValue` ([`key_value`]): field 1 a string, 2 a bool, 3
/// an int, 4 a double, 7 bytes; an array, a key-value list or no value is
/// `Other`.
fn attribute_value(bytes: &[u8]) -> Result<AttributeValue<'_>, OtlpError> {
    let mut value = AttributeValue::Other;
    let mut reader = Reader::new(bytes);
    while let Some((field, found)) = reader.field()? {
        value = match (field, found) {
            (1, Value::Bytes(text)) => AttributeValue::String(utf8(text)?),
            (2, Value::Varint(boolean)) => AttributeValue::Bool(boolean != 0),
            (3, Value::Varint(integer)) => AttributeValue::Int(integer as i64),
            (4, Value::Fixed64(bits)) => AttributeValue::Double(f64::from_bits(bits)),
            (7, Value::Bytes(bytes)) => AttributeValue::Bytes(bytes),
            _ => AttributeValue::Other,
        };
    }
    Ok(value)
}

fn utf8(bytes: &[u8]) -> Result<&str, OtlpError> {
    std::str::from_utf8(bytes).map_err(|e| OtlpError::Protobuf(format!("string is not UTF-8: {e}")))
}

/// A series' labels, sorted by name: its resource's and point
/// `attributes`' labels by the shared OTLP -> Prometheus rules
/// ([`prometheus_labels::ResourceLabels::series_labels`]), and `__name__`
/// `name`, over any attribute whose label name escapes to `__name__`.
fn series_labels(
    resource: &ResourceLabels,
    name: &str,
    attributes: &[(&str, AttributeValue)],
) -> Vec<(String, String)> {
    let texts: Vec<(&str, Cow<'_, str>)> = attributes
        .iter()
        .map(|(key, value)| (*key, value.label_text()))
        .collect();
    let mut labels = resource
        .labels
        .series_labels(texts.iter().map(|(key, value)| (*key, value.as_ref())));
    match labels.binary_search_by(|(label, _)| label.as_str().cmp("__name__")) {
        Ok(at) => labels[at].1 = name.to_string(),
        Err(at) => labels.insert(at, ("__name__".to_string(), name.to_string())),
    }
    labels
}

/// How an OTLP/HTTP request's body is encoded, by its `Content-Type`; the
/// reply is encoded the same way.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Encoding {
    /// `application/x-protobuf`, and any other or no content type.
    Protobuf,
    /// `application/json`.
    Json,
}

impl Encoding {
    pub fn of_content_type(content_type: Option<&str>) -> Self {
        let media_type = content_type
            .and_then(|value| value.split(';').next())
            .map(str::trim);
        if media_type.is_some_and(|t| t.eq_ignore_ascii_case("application/json")) {
            Encoding::Json
        } else {
            Encoding::Protobuf
        }
    }

    pub fn content_type(self) -> &'static str {
        match self {
            Encoding::Protobuf => "application/x-protobuf",
            Encoding::Json => "application/json",
        }
    }
}

/// The body of a 200 reply to a protobuf request: an encoded
/// `ExportMetricsServiceResponse`, with `partial_success` set to
/// `rejected_points` and `message` when points were rejected, as OTLP/HTTP
/// asks. The empty message (no `partial_success`) is no bytes.
pub fn export_response_body(rejected_points: u64, message: Option<&str>) -> Vec<u8> {
    use proto::collector::metrics::v1::{
        ExportMetricsPartialSuccess, ExportMetricsServiceResponse,
    };
    let partial_success = (rejected_points > 0).then(|| ExportMetricsPartialSuccess {
        rejected_data_points: rejected_points as i64,
        error_message: message.unwrap_or_default().to_string(),
    });
    ExportMetricsServiceResponse { partial_success }.encode_to_vec()
}

/// `google.rpc.Status`, the body of every 4xx and 5xx OTLP/HTTP reply,
/// with its `message` only: OTLP/HTTP does not use `code` (field 1), and
/// no `details` (field 3) are sent.
#[derive(Clone, PartialEq, Message)]
pub struct Status {
    #[prost(string, tag = "2")]
    pub message: String,
}

/// The body of a 4xx or 5xx reply: a `Status` with `message`, encoded as
/// the request was.
pub fn status_body(encoding: Encoding, message: &str) -> Vec<u8> {
    match encoding {
        Encoding::Protobuf => Status {
            message: message.to_string(),
        }
        .encode_to_vec(),
        Encoding::Json => serde_json::to_vec(&serde_json::json!({ "message": message }))
            .expect("a JSON object serializes"),
    }
}

#[cfg(test)]
mod tests;
