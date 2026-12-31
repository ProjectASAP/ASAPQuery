//! Prometheus Remote Write v1 decoding and validation.
//!
//! [`Decoder`] walks a request body into samples without building a
//! [`WriteRequest`]. It knows no engine type: the caller's [`SampleBuilder`]
//! interns each new series into its own series handle (any `Copy` value,
//! such as an interned `&'static` series) and builds its own sample from
//! the handle, timestamp and value, so samples are decoded straight into
//! the engine's type with no copy.
//!
//! [`router`] serves `POST /api/v1/write` over the installed ingest
//! engine, decoding with its interning builder ([`decode_samples`]).

#![warn(unreachable_pub)]

use asap_ingest_engine::SampleBuilder;
use prost::Message;

mod routes;
mod series_cache;
mod wire;

pub use routes::{decode_samples, refusal, router, write_reply, WRITE_PATH};
// The protobuf wire reader and series cache, shared with the OTLP adapter.
pub use series_cache::SeriesCache;
pub use wire::{WireReader, WireValue};

#[derive(Clone, PartialEq, Message)]
pub struct WriteRequest {
    #[prost(message, repeated, tag = "1")]
    pub timeseries: Vec<TimeSeries>,
}

#[derive(Clone, PartialEq, Message)]
pub struct TimeSeries {
    #[prost(message, repeated, tag = "1")]
    pub labels: Vec<Label>,
    #[prost(message, repeated, tag = "2")]
    pub samples: Vec<Sample>,
}

#[derive(Clone, PartialEq, Message)]
pub struct Label {
    #[prost(string, tag = "1")]
    pub name: String,
    #[prost(string, tag = "2")]
    pub value: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct Sample {
    #[prost(double, tag = "1")]
    pub value: f64,
    #[prost(int64, tag = "2")]
    pub timestamp: i64,
}

/// Request size limits; a request over any limit is rejected whole.
#[derive(Debug, Clone)]
pub struct Limits {
    pub max_compressed_bytes: usize,
    pub max_decompressed_bytes: usize,
    pub max_samples: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_compressed_bytes: 32 * 1024 * 1024,
            max_decompressed_bytes: 128 * 1024 * 1024,
            max_samples: 1_000_000,
        }
    }
}

#[derive(Debug, thiserror::Error, PartialEq)]
pub enum RemoteWriteError {
    #[error("compressed request exceeds {0} bytes")]
    CompressedTooLarge(usize),
    #[error("decompressed request exceeds {0} bytes")]
    DecompressedTooLarge(usize),
    #[error("snappy decompression failed: {0}")]
    Snappy(String),
    #[error("protobuf decoding failed: {0}")]
    Protobuf(String),
    #[error("request has more than {0} samples")]
    TooManySamples(usize),
    #[error("series without a __name__ label")]
    MissingMetricName,
    #[error("series has duplicate label {0:?}")]
    DuplicateLabel(String),
}

/// A decoder's state, kept between requests: its decompression buffer and
/// its series cache, which maps the encoded labels of each series seen to
/// the builder's series handle.
pub struct Decoder<B: SampleBuilder> {
    /// A request's decompressed bytes are written over the last one's,
    /// with no allocation, zeroing or page faults once it has grown.
    decompressed: Vec<u8>,
    interner: Interner<B>,
}

impl<B: SampleBuilder> Decoder<B> {
    pub fn new(builder: B) -> Self {
        Self {
            decompressed: Vec::new(),
            interner: Interner::new(builder),
        }
    }

    /// The samples of a snappy-compressed Remote Write v1 body, in request
    /// order. Stale markers (a special NaN value) are kept, as any other
    /// sample.
    ///
    /// The body is decompressed into this decoder's buffer, and the
    /// protobuf is walked in place, without building a `WriteRequest`. A
    /// series is looked up by the bytes of its encoded labels in this
    /// decoder's cache, so a known series costs a compare (and a hash when
    /// the sender changed its order); only a new one is parsed, validated
    /// and passed to [`SampleBuilder::intern`]. Errors: the body is too large,
    /// not snappy or not protobuf, has too many samples, or a series has no
    /// `__name__` or a label twice.
    pub fn decode(
        &mut self,
        body: &[u8],
        limits: &Limits,
    ) -> Result<Vec<B::Sample>, RemoteWriteError> {
        let Self {
            decompressed: buffer,
            interner,
        } = self;
        let decoded = decompress_into(body, limits, buffer)
            .and_then(|request| decode_request(request, interner, limits));
        // An unusually large request's buffer is not kept, whether or not the
        // request decoded: a short body claiming a large size and then failing
        // to decompress must not leave the decoder holding that buffer.
        if buffer.len() > KEPT_DECOMPRESSED_BYTES {
            *buffer = Vec::new();
        }
        decoded
    }

    /// The samples of an uncompressed Remote Write v1 `WriteRequest`, as
    /// [`Decoder::decode`] reads a decompressed body: for a protocol that
    /// sends the same protobuf compressed another way (VictoriaMetrics
    /// sends it zstd-compressed). Errors: `request` is over
    /// `max_decompressed_bytes`, or as [`Decoder::decode`] after
    /// decompression.
    pub fn decode_uncompressed(
        &mut self,
        request: &[u8],
        limits: &Limits,
    ) -> Result<Vec<B::Sample>, RemoteWriteError> {
        if request.len() > limits.max_decompressed_bytes {
            return Err(RemoteWriteError::DecompressedTooLarge(
                limits.max_decompressed_bytes,
            ));
        }
        decode_request(request, &mut self.interner, limits)
    }
}

/// The samples of the encoded `WriteRequest` `request`, in request order.
/// `#[inline(always)]`: inlined into both callers, the request loop keeps
/// the codegen it had inside `Decoder::decode` (with `#[inline]` alone, one
/// series per sample decodes about 2% slower).
#[inline(always)]
fn decode_request<B: SampleBuilder>(
    request: &[u8],
    cache: &mut Interner<B>,
    limits: &Limits,
) -> Result<Vec<B::Sample>, RemoteWriteError> {
    // Room for one sample per 40 encoded bytes: a sender's one-sample
    // series take 60 to 150, so this grows only for tiny label sets.
    let mut samples = Vec::with_capacity(request.len() / 40);
    let mut reader = WireReader::new(request);
    while let Some((field, value)) = reader.field()? {
        if let (1, WireValue::Bytes(series)) = (field, value) {
            decode_series(series, cache, &mut samples, limits)?;
        }
    }
    Ok(samples)
}

/// The largest decompression buffer a decoder keeps between requests.
pub const KEPT_DECOMPRESSED_BYTES: usize = 32 * 1024 * 1024;

/// The snappy-decompressed bytes of `body`, within the size limits,
/// written into `buffer` (grown as needed).
fn decompress_into<'a>(
    body: &[u8],
    limits: &Limits,
    buffer: &'a mut Vec<u8>,
) -> Result<&'a [u8], RemoteWriteError> {
    if body.len() > limits.max_compressed_bytes {
        return Err(RemoteWriteError::CompressedTooLarge(
            limits.max_compressed_bytes,
        ));
    }
    let len =
        snap::raw::decompress_len(body).map_err(|e| RemoteWriteError::Snappy(e.to_string()))?;
    if len > limits.max_decompressed_bytes {
        return Err(RemoteWriteError::DecompressedTooLarge(
            limits.max_decompressed_bytes,
        ));
    }
    if len > KEPT_DECOMPRESSED_BYTES {
        // Not kept after this request (see `Decoder::decode`): a fresh zeroed
        // allocation, whose pages are only touched as snappy writes them,
        // rather than growing and zeroing the kept buffer.
        *buffer = vec![0; len];
    } else if buffer.len() < len {
        buffer.resize(len, 0);
    }
    let written = snap::raw::Decoder::new()
        .decompress(body, buffer)
        .map_err(|e| RemoteWriteError::Snappy(e.to_string()))?;
    Ok(&buffer[..written])
}

/// Appends the samples of one encoded `TimeSeries` to `samples`.
fn decode_series<B: SampleBuilder>(
    series: &[u8],
    cache: &mut Interner<B>,
    samples: &mut Vec<B::Sample>,
    limits: &Limits,
) -> Result<(), RemoteWriteError> {
    // First pass, over every field: where the labels' encoded bytes are,
    // the key of the series cache; one slice of `series` when the labels
    // are contiguous, as senders write them.
    let mut labels_start = None;
    let mut labels_end = 0;
    let mut contiguous = true;
    let mut reader = WireReader::new(series);
    // Senders write the labels first: skip over them by their one-byte
    // tag and short length, leaving anything else to the general walk.
    while let Some(end) = short_label_end(series, reader.position) {
        labels_start = Some(0);
        reader.position = end;
        labels_end = end;
    }
    while let Some((field, value)) = reader.field()? {
        if let (1, WireValue::Bytes(_)) = (field, value) {
            match labels_start {
                None => labels_start = Some(reader.field_start),
                Some(_) if reader.field_start != labels_end => contiguous = false,
                Some(_) => {}
            }
            labels_end = reader.position;
        }
    }
    let handle = match (labels_start, contiguous) {
        (Some(start), true) => {
            let handle = cache.get_or_intern(&series[start..labels_end])?;
            // Second pass: the samples, in the fields before and after the
            // labels (both whole fields, as the first pass found).
            push_samples::<B>(&series[..start], handle, samples, limits)?;
            return push_samples::<B>(&series[labels_end..], handle, samples, limits);
        }
        (None, _) => return Err(RemoteWriteError::MissingMetricName),
        (Some(_), false) => {
            // Rare: labels interleaved with other fields; key by their
            // concatenation.
            let mut key = Vec::new();
            let mut reader = WireReader::new(series);
            while let Some((field, value)) = reader.field()? {
                if let (1, WireValue::Bytes(_)) = (field, value) {
                    key.extend_from_slice(&series[reader.field_start..reader.position]);
                }
            }
            cache.get_or_intern(&key)?
        }
    };
    push_samples::<B>(series, handle, samples, limits)
}

/// The end of the `Label` field (tag `0x0a`) at `start` of `series`, when
/// its length takes one or two bytes and the field ends within `series`;
/// `None` otherwise, for the general walk.
#[inline(always)]
fn short_label_end(series: &[u8], start: usize) -> Option<usize> {
    let (&tag, rest) = series.get(start..)?.split_first()?;
    if tag != 0x0a {
        return None;
    }
    let (len, len_bytes) = match *rest {
        [low, ..] if low < 0x80 => (usize::from(low), 1),
        [low, high, ..] if high < 0x80 => (usize::from(low & 0x7f) | usize::from(high) << 7, 2),
        _ => return None,
    };
    let end = start + 1 + len_bytes + len;
    (end <= series.len()).then_some(end)
}

/// Appends the `Sample`s (field 2) of the encoded `TimeSeries` fields
/// `fields` to `samples`, each with series `labels`.
#[inline]
fn push_samples<B: SampleBuilder>(
    fields: &[u8],
    series: B::Series,
    samples: &mut Vec<B::Sample>,
    limits: &Limits,
) -> Result<(), RemoteWriteError> {
    let mut reader = WireReader::new(fields);
    while let Some((field, value)) = reader.field()? {
        let (2, WireValue::Bytes(sample)) = (field, value) else {
            continue;
        };
        if samples.len() >= limits.max_samples {
            return Err(RemoteWriteError::TooManySamples(limits.max_samples));
        }
        let (timestamp_ms, value) = match sample_fast(sample) {
            Some(decoded) => decoded,
            None => sample_generic(sample)?,
        };
        samples.push(B::sample(series, timestamp_ms, value));
    }
    Ok(())
}

/// A `Sample` in the layout senders write: `value` (tag 0x09, 8 bytes) then
/// `timestamp` (tag 0x10, varint) and nothing else; `None` for any other
/// layout, which [`sample_generic`] reads. `#[inline]`: called per sample
/// from the caller's crate, where the generic decoder is instantiated.
#[inline]
fn sample_fast(sample: &[u8]) -> Option<(i64, f64)> {
    if sample.len() < 11 || sample[0] != 0x09 || sample[9] != 0x10 {
        return None;
    }
    // The timestamp's varint, ending at the end of the sample.
    let tail = &sample[10..];
    if tail.len() > 10 {
        return None;
    }
    let mut raw = 0u64;
    for (i, &byte) in tail.iter().enumerate() {
        raw |= u64::from(byte & 0x7f) << (7 * i);
        if (byte < 0x80) != (i + 1 == tail.len()) {
            return None;
        }
    }
    let value = f64::from_bits(u64::from_le_bytes(sample[1..9].try_into().ok()?));
    Some((raw as i64, value))
}

/// A `Sample` with its fields in any order, unknown fields skipped.
/// `#[inline]`, as [`sample_fast`]: a sample whose value or timestamp is 0
/// (both omitted by protobuf) takes this path.
#[inline]
fn sample_generic(sample: &[u8]) -> Result<(i64, f64), RemoteWriteError> {
    let (mut timestamp_ms, mut value) = (0i64, 0f64);
    let mut fields = WireReader::new(sample);
    while let Some((field, field_value)) = fields.field()? {
        match (field, field_value) {
            (1, WireValue::Fixed64(bits)) => value = f64::from_bits(bits),
            (2, WireValue::Varint(raw)) => timestamp_ms = raw as i64,
            _ => {}
        }
    }
    Ok((timestamp_ms, value))
}

/// A decoder's series cache with the builder that interns a series seen
/// for the first time.
struct Interner<B: SampleBuilder> {
    cache: SeriesCache<B::Series>,
    builder: B,
}

impl<B: SampleBuilder> Interner<B> {
    fn new(builder: B) -> Self {
        Self {
            cache: SeriesCache::new(),
            builder,
        }
    }

    /// The series of the encoded labels `key` (a run of `TimeSeries`
    /// field-1 entries): from the cache, or parsed, validated and interned
    /// by the builder. `#[inline(always)]`: without it, one series per
    /// sample decodes about 3% slower than with the cache inside `lib.rs`.
    #[inline(always)]
    fn get_or_intern(&mut self, key: &[u8]) -> Result<B::Series, RemoteWriteError> {
        if let Some(series) = self.cache.get(key) {
            return Ok(series);
        }
        let series = parse_labels(key, |labels| self.builder.intern(labels))?;
        self.cache.insert(key, series);
        Ok(series)
    }
}

/// Parses and validates the labels encoded in `key`, and interns them
/// with `intern`. As in Prometheus, validation sees the labels as sent
/// (its Remote Write handler checks the label set before its TSDB
/// appender drops empty values): a name may not repeat, even with one
/// value empty, and `__name__` must be present with a value. Then a label
/// with an empty value is dropped, as Prometheus treats it as no label,
/// so `{job=""}` and `{}` are one series.
fn parse_labels<S>(
    key: &[u8],
    intern: impl FnOnce(&[(&str, &str)]) -> S,
) -> Result<S, RemoteWriteError> {
    let mut pairs: Vec<(&str, &str)> = Vec::new();
    let mut reader = WireReader::new(key);
    while let Some((_, value)) = reader.field()? {
        let WireValue::Bytes(label) = value else {
            continue;
        };
        let (mut name, mut text) = ("", "");
        let mut fields = WireReader::new(label);
        let utf8 = |bytes| {
            std::str::from_utf8(bytes)
                .map_err(|e| RemoteWriteError::Protobuf(format!("label is not UTF-8: {e}")))
        };
        while let Some((field, field_value)) = fields.field()? {
            match (field, field_value) {
                (1, WireValue::Bytes(bytes)) => name = utf8(bytes)?,
                (2, WireValue::Bytes(bytes)) => text = utf8(bytes)?,
                _ => {}
            }
        }
        pairs.push((name, text));
    }
    let mut names: Vec<&str> = pairs.iter().map(|(name, _)| *name).collect();
    names.sort_unstable();
    if let Some(pair) = names.windows(2).find(|pair| pair[0] == pair[1]) {
        return Err(RemoteWriteError::DuplicateLabel(pair[0].to_string()));
    }
    if !pairs
        .iter()
        .any(|(name, text)| *name == "__name__" && !text.is_empty())
    {
        return Err(RemoteWriteError::MissingMetricName);
    }
    pairs.retain(|(_, text)| !text.is_empty());
    Ok(intern(&pairs))
}

/// Snappy-compressed encoding of `request`, as a Remote Write sender sends it.
pub fn encode(request: &WriteRequest) -> Vec<u8> {
    snap::raw::Encoder::new()
        .compress_vec(&request.encode_to_vec())
        .expect("snappy compresses any input")
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_large_body_that_fails_to_decompress_leaves_no_buffer_behind() {
        // A 6-byte body: a snappy header claiming 120 MiB, then a literal cut short.
        let claimed = 120usize << 20;
        let mut body = Vec::new();
        let mut n = claimed;
        while n >= 0x80 {
            body.push((n as u8) | 0x80);
            n >>= 7;
        }
        body.push(n as u8);
        body.extend_from_slice(&[0xf0, 0x00]);
        let limits = super::Limits::default();
        assert!(claimed <= limits.max_decompressed_bytes);
        let mut decoder = Decoder::new(Labeled::default());
        assert!(matches!(
            decoder.decode(&body, &limits),
            Err(super::RemoteWriteError::Snappy(_))
        ));
        assert!(decoder.decompressed.capacity() <= super::KEPT_DECOMPRESSED_BYTES);
    }

    use super::*;
    use std::collections::BTreeMap;

    type Labels = BTreeMap<String, String>;

    /// A builder whose series handle is an index into `series`, the labels of
    /// each series it interned, in order.
    #[derive(Default)]
    struct Labeled {
        series: Vec<Labels>,
    }

    impl SampleBuilder for Labeled {
        type Series = usize;
        type Sample = (usize, i64, f64);

        fn intern(&mut self, labels: &[(&str, &str)]) -> usize {
            self.series.push(
                labels
                    .iter()
                    .map(|(name, value)| (name.to_string(), value.to_string()))
                    .collect(),
            );
            self.series.len() - 1
        }

        fn sample(series: usize, timestamp_ms: i64, value: f64) -> Self::Sample {
            (series, timestamp_ms, value)
        }
    }

    impl Decoder<Labeled> {
        /// `body`'s samples: each one's labels, timestamp and value bits.
        fn labeled(
            &mut self,
            body: &[u8],
            limits: &Limits,
        ) -> Result<Vec<(Labels, i64, u64)>, RemoteWriteError> {
            let samples = self.decode(body, limits)?;
            Ok(samples
                .into_iter()
                .map(|(series, timestamp_ms, value)| {
                    (
                        self.interner.builder.series[series].clone(),
                        timestamp_ms,
                        value.to_bits(),
                    )
                })
                .collect())
        }
    }

    /// Decodes a snappy-compressed Remote Write v1 body into a
    /// `WriteRequest`, as [`Decoder::decode`] validates it: on the labels
    /// as sent, every series must carry each label name once and a
    /// non-empty `__name__`. Labels with empty values are then dropped.
    fn decode(body: &[u8], limits: &Limits) -> Result<WriteRequest, RemoteWriteError> {
        let mut buffer = Vec::new();
        let decoded = decompress_into(body, limits, &mut buffer)?;
        let mut request =
            WriteRequest::decode(decoded).map_err(|e| RemoteWriteError::Protobuf(e.to_string()))?;
        let samples: usize = request.timeseries.iter().map(|s| s.samples.len()).sum();
        if samples > limits.max_samples {
            return Err(RemoteWriteError::TooManySamples(limits.max_samples));
        }
        for series in &mut request.timeseries {
            let mut names: Vec<&str> = series.labels.iter().map(|l| l.name.as_str()).collect();
            names.sort_unstable();
            if let Some(pair) = names.windows(2).find(|pair| pair[0] == pair[1]) {
                return Err(RemoteWriteError::DuplicateLabel(pair[0].to_string()));
            }
            if !series
                .labels
                .iter()
                .any(|l| l.name == "__name__" && !l.value.is_empty())
            {
                return Err(RemoteWriteError::MissingMetricName);
            }
            series.labels.retain(|l| !l.value.is_empty());
        }
        Ok(request)
    }

    fn series(labels: &[(&str, &str)], samples: &[(i64, f64)]) -> TimeSeries {
        TimeSeries {
            labels: labels
                .iter()
                .map(|(name, value)| Label {
                    name: name.to_string(),
                    value: value.to_string(),
                })
                .collect(),
            samples: samples
                .iter()
                .map(|&(timestamp, value)| Sample { value, timestamp })
                .collect(),
        }
    }

    /// A well-formed request decodes to the series and samples it was built from.
    #[test]
    fn decodes_what_a_sender_encodes() {
        let request = WriteRequest {
            timeseries: vec![series(
                &[("__name__", "http_requests_total"), ("job", "api")],
                &[(1_000, 1.0), (16_000, 3.0)],
            )],
        };
        assert_eq!(decode(&encode(&request), &Limits::default()), Ok(request));
    }

    /// An empty label value is no label, as in Prometheus: `{job=""}` and
    /// `{}` are one series.
    #[test]
    fn an_empty_label_value_is_no_label() {
        let limits = Limits::default();
        let request = WriteRequest {
            timeseries: vec![
                series(&[("__name__", "up"), ("instance", "a")], &[(1_000, 1.0)]),
                series(
                    &[("__name__", "up"), ("instance", "a"), ("job", "")],
                    &[(1_000, 1.0)],
                ),
            ],
        };
        let samples = crate::decode_samples(&encode(&request), &limits).unwrap();
        assert!(std::ptr::eq(samples[0].labels, samples[1].labels));
        let mut decoder = Decoder::new(Labeled::default());
        let labeled = decoder.labeled(&encode(&request), &limits).unwrap();
        let up_a: Labels = [("__name__", "up"), ("instance", "a")]
            .map(|(name, value)| (name.to_string(), value.to_string()))
            .into();
        assert_eq!(labeled[0].0, up_a);
        assert_eq!(labeled[1].0, up_a);
    }

    /// Validation sees the labels as sent, before empty values are
    /// dropped, as in Prometheus: its Remote Write handler checks the label
    /// set (a valid metric name, no repeated name) and only its TSDB
    /// appender drops empty values. So `job=""` next to `job="api"` is a
    /// repeated name, and so is an empty `__name__` next to a full one.
    #[test]
    fn validation_runs_before_empty_values_are_dropped() {
        let limits = Limits::default();
        for (labels, error) in [
            (
                &[("__name__", "up"), ("job", ""), ("job", "api")][..],
                RemoteWriteError::DuplicateLabel("job".into()),
            ),
            (
                &[("__name__", ""), ("__name__", "up")][..],
                RemoteWriteError::DuplicateLabel("__name__".into()),
            ),
        ] {
            let body = encode(&WriteRequest {
                timeseries: vec![series(labels, &[(1_000, 1.0)])],
            });
            assert_eq!(decode(&body, &limits).err().as_ref(), Some(&error));
            assert_eq!(
                crate::decode_samples(&body, &limits).err().as_ref(),
                Some(&error)
            );
            assert_eq!(
                Decoder::new(Labeled::default())
                    .labeled(&body, &limits)
                    .err(),
                Some(error)
            );
        }
    }

    /// Bodies that are not snappy or not Remote Write protobuf are rejected.
    #[test]
    fn rejects_malformed_bodies() {
        let limits = Limits::default();
        assert!(matches!(
            decode(b"not snappy", &limits),
            Err(RemoteWriteError::Snappy(_))
        ));
        let garbage = snap::raw::Encoder::new().compress_vec(&[0xff; 8]).unwrap();
        assert!(matches!(
            decode(&garbage, &limits),
            Err(RemoteWriteError::Protobuf(_))
        ));
    }

    /// Series must name their metric and may not repeat a label.
    #[test]
    fn rejects_invalid_series() {
        let limits = Limits::default();
        let unnamed = WriteRequest {
            timeseries: vec![series(&[("job", "api")], &[(1, 1.0)])],
        };
        assert_eq!(
            decode(&encode(&unnamed), &limits),
            Err(RemoteWriteError::MissingMetricName)
        );
        let duplicate = WriteRequest {
            timeseries: vec![series(
                &[("__name__", "x"), ("job", "a"), ("job", "b")],
                &[(1, 1.0)],
            )],
        };
        assert_eq!(
            decode(&encode(&duplicate), &limits),
            Err(RemoteWriteError::DuplicateLabel("job".into()))
        );
        // An empty metric name is no metric name.
        let empty_name = WriteRequest {
            timeseries: vec![series(&[("__name__", ""), ("job", "api")], &[(1, 1.0)])],
        };
        assert_eq!(
            decode(&encode(&empty_name), &limits),
            Err(RemoteWriteError::MissingMetricName)
        );
        assert_eq!(
            Decoder::new(Labeled::default())
                .labeled(&encode(&empty_name), &limits)
                .err(),
            Some(RemoteWriteError::MissingMetricName)
        );
    }

    /// Walking the protobuf in place gives the samples and series of the
    /// full decode, for both request shapes and labels in any order; and
    /// the same errors for invalid series and malformed bodies.
    #[test]
    fn decoded_samples_match_the_full_decode() {
        let limits = Limits::default();
        let request = WriteRequest {
            timeseries: vec![
                series(
                    &[("__name__", "m_rw_test"), ("job", "a")],
                    &[(1, 1.0), (2, 2.5)],
                ),
                series(&[("job", "b"), ("__name__", "m_rw_test")], &[(3, -1.0)]),
                series(&[("__name__", "m_rw_test"), ("job", "a")], &[(4, f64::NAN)]),
                series(&[("__name__", "m_rw_test"), ("job", "c")], &[]),
                series(
                    &[("__name__", "m_rw_test"), ("job", "c"), ("zone", "")],
                    &[(5, 4.0)],
                ),
            ],
        };
        let body = encode(&request);
        let full = decode(&body, &limits).unwrap();
        let mut decoder = Decoder::new(Labeled::default());
        for _ in 0..2 {
            let got = decoder.labeled(&body, &limits).unwrap();
            let expected: Vec<(BTreeMap<String, String>, i64, u64)> = full
                .timeseries
                .iter()
                .flat_map(|s| {
                    let labels: BTreeMap<String, String> = s
                        .labels
                        .iter()
                        .map(|l| (l.name.clone(), l.value.clone()))
                        .collect();
                    s.samples
                        .iter()
                        .map(move |x| (labels.clone(), x.timestamp, x.value.to_bits()))
                })
                .collect();
            assert_eq!(got, expected);
        }
        // Each encoded label set interned once: the second request, and the
        // repeated series in the first, are cache hits. (`job="c"` with and
        // without `zone=""` are two encodings of one label set: the cache
        // keys each, and the builder gets the same labels for both.)
        assert_eq!(decoder.interner.builder.series.len(), 4);
        let unnamed = WriteRequest {
            timeseries: vec![series(&[("job", "api")], &[(1, 1.0)])],
        };
        assert_eq!(
            decoder.labeled(&encode(&unnamed), &limits).err(),
            Some(RemoteWriteError::MissingMetricName)
        );
        let duplicate = WriteRequest {
            timeseries: vec![series(
                &[("__name__", "y"), ("job", "a"), ("job", "b")],
                &[(1, 1.0)],
            )],
        };
        assert_eq!(
            decoder.labeled(&encode(&duplicate), &limits).err(),
            Some(RemoteWriteError::DuplicateLabel("job".into()))
        );
        let garbage = snap::raw::Encoder::new().compress_vec(&[0xff; 8]).unwrap();
        assert!(matches!(
            decoder.labeled(&garbage, &limits),
            Err(RemoteWriteError::Protobuf(_))
        ));
        let one = Limits {
            max_samples: 1,
            ..Limits::default()
        };
        assert_eq!(
            decoder.labeled(&body, &one).err(),
            Some(RemoteWriteError::TooManySamples(1))
        );
    }

    /// An uncompressed request decodes to the samples of the same request
    /// snappy-compressed, and is held to the decompressed size limit.
    #[test]
    fn uncompressed_requests_decode_as_compressed_ones() {
        let request = WriteRequest {
            timeseries: vec![
                series(&[("__name__", "m"), ("job", "a")], &[(1, 1.0), (2, 2.0)]),
                series(&[("job", "b"), ("__name__", "m")], &[(3, f64::NAN)]),
            ],
        };
        let limits = Limits::default();
        let compressed = Decoder::new(Labeled::default())
            .labeled(&encode(&request), &limits)
            .unwrap();
        let mut decoder = Decoder::new(Labeled::default());
        let samples = decoder
            .decode_uncompressed(&request.encode_to_vec(), &limits)
            .unwrap();
        let uncompressed: Vec<(Labels, i64, u64)> = samples
            .into_iter()
            .map(|(series, timestamp_ms, value)| {
                (
                    decoder.interner.builder.series[series].clone(),
                    timestamp_ms,
                    value.to_bits(),
                )
            })
            .collect();
        assert_eq!(uncompressed, compressed);
        let small = Limits {
            max_decompressed_bytes: 4,
            ..Limits::default()
        };
        assert_eq!(
            decoder
                .decode_uncompressed(&request.encode_to_vec(), &small)
                .err(),
            Some(RemoteWriteError::DecompressedTooLarge(4))
        );
    }

    /// The fast sample path reads what the generic one reads, and leaves
    /// any other layout (fields swapped, an unknown field, a value-less or
    /// negative-timestamp sample) to it.
    #[test]
    fn fast_and_generic_sample_paths_agree() {
        let encoded = |sample: &Sample| sample.encode_to_vec();
        for sample in [
            Sample {
                value: 1.5,
                timestamp: 1_700_000_000_000,
            },
            Sample {
                value: f64::NAN,
                timestamp: 1,
            },
            Sample {
                value: -2.0,
                timestamp: -5,
            },
        ] {
            let bytes = encoded(&sample);
            let generic = sample_generic(&bytes).unwrap();
            let fast = sample_fast(&bytes).expect("the sender's layout");
            assert_eq!(fast.0, generic.0);
            assert_eq!(fast.1.to_bits(), generic.1.to_bits());
        }
        // Timestamp before value, an unknown field after, a zero value
        // (omitted by protobuf): read by the generic path only.
        let swapped = [0x10, 0x07, 0x09, 0, 0, 0, 0, 0, 0, 0xf8, 0x3f];
        assert_eq!(sample_fast(&swapped), None);
        assert_eq!(sample_generic(&swapped).unwrap(), (7, 1.5));
        let mut extra = encoded(&Sample {
            value: 1.5,
            timestamp: 7,
        });
        extra.extend_from_slice(&[0x18, 0x01]);
        assert_eq!(sample_fast(&extra), None);
        assert_eq!(sample_generic(&extra).unwrap(), (7, 1.5));
        let zero = encoded(&Sample {
            value: 0.0,
            timestamp: 7,
        });
        assert_eq!(sample_fast(&zero), None);
        assert_eq!(sample_generic(&zero).unwrap(), (7, 0.0));
    }

    /// Requests over a size limit are rejected before they are processed.
    #[test]
    fn enforces_limits() {
        let request = WriteRequest {
            timeseries: vec![series(&[("__name__", "x")], &[(1, 1.0), (2, 2.0)])],
        };
        let limits = Limits {
            max_samples: 1,
            ..Limits::default()
        };
        assert_eq!(
            decode(&encode(&request), &limits),
            Err(RemoteWriteError::TooManySamples(1))
        );
        let limits = Limits {
            max_compressed_bytes: 1,
            ..Limits::default()
        };
        assert_eq!(
            decode(&encode(&request), &limits),
            Err(RemoteWriteError::CompressedTooLarge(1))
        );
    }
}
