use super::*;
use asap_collector_contract::state_sequence::frame_sequence;
use asap_ingest_engine::{CollectorPointSeries, CollectorStatePoint};
use proto::collector::metrics::v1::{ExportMetricsServiceRequest, ExportMetricsServiceResponse};
use proto::common::v1::{any_value, AnyValue, InstrumentationScope, KeyValue};
use proto::metrics::v1::{
    metric::Data, number_data_point, ExponentialHistogram, ExponentialHistogramDataPoint, Gauge,
    Histogram, HistogramDataPoint, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, Sum,
    Summary, SummaryDataPoint,
};
use proto::resource::v1::Resource;
/// A series' labels, name to value, as the tests compare them.
type LabelSet = std::collections::BTreeMap<String, String>;

const LIMITS: Limits = Limits {
    max_compressed_bytes: 32 * 1024 * 1024,
    max_decompressed_bytes: 128 * 1024 * 1024,
    max_points: 1_000_000,
};

type Labels = Vec<(String, String)>;

/// A builder whose series handle is an index into `series`, the labels of
/// each series it interned, in order.
#[derive(Default)]
struct Labeled {
    series: Vec<Labels>,
}

impl SampleBuilder for Labeled {
    type Series = usize;
    type Fields = std::convert::Infallible;
    type Sample = (usize, i64, f64);

    fn intern(&mut self, labels: &[(&str, &str)]) -> (usize, Option<Self::Fields>) {
        self.series.push(
            labels
                .iter()
                .map(|(name, value)| (name.to_string(), value.to_string()))
                .collect(),
        );
        (self.series.len() - 1, None)
    }

    fn sample(
        series: usize,
        _: Option<Self::Fields>,
        timestamp_ms: i64,
        value: f64,
    ) -> Self::Sample {
        (series, timestamp_ms, value)
    }
}

/// One sample, with its series' labels.
#[derive(Debug, PartialEq)]
struct Point {
    labels: Labels,
    timestamp_ms: i64,
    value: f64,
}

/// The points of `body`, decoded by a new decoder with `options`.
fn decode_with(
    body: &[u8],
    content_encoding: Option<&str>,
    options: &LabelOptions,
    limits: &Limits,
) -> Result<Decoded<Point, LabelSet>, OtlpError> {
    let mut decoder = Decoder::new(Labeled::default());
    let decoded = decoder.decode(body, content_encoding, options, limits)?;
    let series = &decoder.builder.series;
    Ok(Decoded {
        samples: decoded
            .samples
            .into_iter()
            .map(|(index, timestamp_ms, value)| Point {
                labels: series[index].clone(),
                timestamp_ms,
                value,
            })
            .collect(),
        delta_sum_points_rejected: decoded.delta_sum_points_rejected,
        state_points_without_view: decoded.state_points_without_view,
        view_metrics: decoded
            .view_metrics
            .into_iter()
            .map(|metric| CollectorViewMetric {
                series: metric
                    .series
                    .into_iter()
                    .map(|points| CollectorPointSeries {
                        series: series[points.series].iter().cloned().collect(),
                        points: points.points,
                    })
                    .collect(),
                name: metric.name,
                metadata: metric.metadata,
            })
            .collect(),
    })
}

fn decode(body: &[u8]) -> Vec<Point> {
    decode_with(body, None, &LabelOptions::default(), &LIMITS)
        .unwrap()
        .samples
}

fn encode(request: &ExportMetricsServiceRequest) -> Vec<u8> {
    request.encode_to_vec()
}

fn attribute(key: &str, value: any_value::Value) -> KeyValue {
    KeyValue {
        key: key.to_string(),
        value: Some(AnyValue { value: Some(value) }),
    }
}

fn text(key: &str, value: &str) -> KeyValue {
    attribute(key, any_value::Value::StringValue(value.to_string()))
}

fn number_point(
    attributes: Vec<KeyValue>,
    nanos: u64,
    value: number_data_point::Value,
) -> NumberDataPoint {
    NumberDataPoint {
        attributes,
        time_unix_nano: nanos,
        value: Some(value),
        ..Default::default()
    }
}

fn gauge(name: &str, data_points: Vec<NumberDataPoint>) -> Metric {
    metric(name, Data::Gauge(Gauge { data_points }))
}

fn metric(name: &str, data: Data) -> Metric {
    Metric {
        name: name.to_string(),
        data: Some(data),
        ..Default::default()
    }
}

/// A request with one resource of `resource` attributes and one scope
/// holding `metrics`.
fn request_with(resource: Vec<KeyValue>, metrics: Vec<Metric>) -> ExportMetricsServiceRequest {
    ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            resource: Some(Resource {
                attributes: resource,
                ..Default::default()
            }),
            scope_metrics: vec![ScopeMetrics {
                scope: Some(InstrumentationScope {
                    name: "exporter".to_string(),
                    version: "1.0".to_string(),
                    attributes: vec![text("scope", "s")],
                    ..Default::default()
                }),
                metrics,
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
}

/// A request from the `api-gateway` service.
fn request(metrics: Vec<Metric>) -> ExportMetricsServiceRequest {
    request_with(vec![text("service.name", "api-gateway")], metrics)
}

fn labels(pairs: &[(&str, &str)]) -> Labels {
    let mut labels: Labels = pairs
        .iter()
        .map(|(name, value)| (name.to_string(), value.to_string()))
        .collect();
    labels.sort();
    labels
}

const NANOS: u64 = 1_700_000_000_123_456_789;
const MS: i64 = 1_700_000_000_123;

/// A builder of rows keyed by `host`: a series handle is the `host` value's
/// first byte, a row's fields its other labels (`None` without any), and
/// `interned` counts the label sets it was asked for.
#[derive(Default)]
struct KeyedByHost {
    interned: usize,
}

impl SampleBuilder for KeyedByHost {
    type Series = u8;
    type Fields = String;
    type Sample = (char, Option<String>, i64);

    fn intern(&mut self, labels: &[(&str, &str)]) -> (u8, Option<String>) {
        self.interned += 1;
        let host = labels.iter().find(|(name, _)| *name == "host").unwrap();
        let fields: Vec<String> = labels
            .iter()
            .filter(|(name, _)| !matches!(*name, "__name__" | "host"))
            .map(|(name, value)| format!("{name}={value}"))
            .collect();
        (
            host.1.as_bytes()[0],
            (!fields.is_empty()).then(|| fields.join(",")),
        )
    }

    fn sample(host: u8, fields: Option<String>, timestamp_ms: i64, _: f64) -> Self::Sample {
        (host as char, fields, timestamp_ms)
    }
}

/// A row's fields go to its sample, consecutive points with one label set
/// included; that label set is not cached (nor its fields given to a later
/// row), while one without fields is.
#[test]
fn rows_carry_their_fields_and_are_not_cached() {
    let point = |attributes: &[(&str, &str)], ms: u64| {
        let attributes = attributes.iter().map(|(k, v)| text(k, v)).collect();
        let value = number_data_point::Value::AsDouble(0.0);
        number_point(attributes, ms * 1_000_000, value)
    };
    let points = vec![
        point(&[("host", "a"), ("user", "u1")], 1),
        point(&[("host", "a"), ("user", "u1")], 2),
        point(&[("host", "a"), ("user", "u2")], 1),
        point(&[("host", "b")], 1),
        point(&[("host", "b")], 2),
    ];
    let body = encode(&request_with(vec![], vec![gauge("t", points)]));
    let mut decoder = Decoder::new(KeyedByHost::default());
    for request_count in 1..=2 {
        let decoded = decoder
            .decode(&body, None, &LabelOptions::default(), &LIMITS)
            .unwrap();
        assert_eq!(
            decoded.samples,
            [
                ('a', Some("user=u1".to_string()), 1),
                ('a', Some("user=u1".to_string()), 2),
                ('a', Some("user=u2".to_string()), 1),
                ('b', None, 1),
                ('b', None, 2),
            ]
        );
        assert_eq!(decoder.builder.interned, 1 + 3 * request_count);
    }
}

/// Gauges and sums give one point each, labeled by the metric name, the
/// point's attributes and `job` from the resource's `service.name`, at
/// the point's time in ms. The scope's name, version and attributes are
/// not labels. A counter, a gauge and an up-down counter as the OTLP test
/// exporter sends them.
#[test]
fn gauges_and_sums_give_one_point_each() {
    let body = encode(&request(vec![
        metric(
            "http_requests_total",
            Data::Sum(Sum {
                data_points: vec![number_point(
                    vec![text("method", "GET"), text("status", "200")],
                    NANOS,
                    number_data_point::Value::AsInt(42),
                )],
                is_monotonic: true,
                aggregation_temporality: 2,
            }),
        ),
        gauge(
            "http_active_connections",
            vec![number_point(
                vec![
                    text("scope", "point's"),
                    attribute("shard", any_value::Value::IntValue(3)),
                ],
                NANOS,
                number_data_point::Value::AsDouble(-1.5),
            )],
        ),
    ]));
    assert_eq!(
        decode(&body),
        vec![
            Point {
                labels: labels(&[
                    ("__name__", "http_requests_total"),
                    ("job", "api-gateway"),
                    ("method", "GET"),
                    ("status", "200"),
                ]),
                timestamp_ms: MS,
                value: 42.0,
            },
            Point {
                labels: labels(&[
                    ("__name__", "http_active_connections"),
                    ("job", "api-gateway"),
                    ("scope", "point's"),
                    ("shard", "3"),
                ]),
                timestamp_ms: MS,
                value: -1.5,
            },
        ]
    );
}

/// Histograms, exponential histograms and summaries give `_sum` (when
/// set) and `_count` points; buckets and quantiles are not read.
#[test]
fn distributions_give_sum_and_count_points() {
    let body = encode(&request(vec![
        metric(
            "http_request_duration_seconds",
            Data::Histogram(Histogram {
                data_points: vec![
                    HistogramDataPoint {
                        time_unix_nano: NANOS,
                        count: 3,
                        sum: Some(0.45),
                        bucket_counts: vec![1, 2],
                        explicit_bounds: vec![0.1],
                        ..Default::default()
                    },
                    HistogramDataPoint {
                        attributes: vec![text("method", "PUT")],
                        time_unix_nano: NANOS,
                        count: 1,
                        sum: None,
                        ..Default::default()
                    },
                ],
                ..Default::default()
            }),
        ),
        metric(
            "size",
            Data::ExponentialHistogram(ExponentialHistogram {
                data_points: vec![ExponentialHistogramDataPoint {
                    attributes: vec![text("method", "GET")],
                    time_unix_nano: NANOS,
                    count: 7,
                    sum: Some(70.0),
                    ..Default::default()
                }],
                ..Default::default()
            }),
        ),
        metric(
            "latency",
            Data::Summary(Summary {
                data_points: vec![
                    SummaryDataPoint {
                        time_unix_nano: NANOS,
                        count: 2,
                        sum: 5.0,
                        ..Default::default()
                    },
                    // A zero sum is not encoded, and still reads 0.
                    SummaryDataPoint {
                        time_unix_nano: NANOS,
                        count: 4,
                        sum: 0.0,
                        attributes: vec![text("method", "GET")],
                        ..Default::default()
                    },
                ],
            }),
        ),
    ]));
    let points: Vec<(String, Option<String>, f64)> = decode(&body)
        .into_iter()
        .map(|point| {
            let label = |name: &str| {
                point
                    .labels
                    .iter()
                    .find(|(n, _)| n == name)
                    .map(|(_, value)| value.clone())
            };
            (label("__name__").unwrap(), label("method"), point.value)
        })
        .collect();
    let get = Some("GET".to_string());
    let expected = vec![
        ("http_request_duration_seconds_sum", None, 0.45),
        ("http_request_duration_seconds_count", None, 3.0),
        (
            "http_request_duration_seconds_count",
            Some("PUT".into()),
            1.0,
        ),
        ("size_sum", get.clone(), 70.0),
        ("size_count", get.clone(), 7.0),
        ("latency_sum", None, 5.0),
        ("latency_count", None, 2.0),
        ("latency_sum", get.clone(), 0.0),
        ("latency_count", get, 4.0),
    ];
    let expected: Vec<(String, Option<String>, f64)> = expected
        .into_iter()
        .map(|(name, method, value)| (name.to_string(), method, value))
        .collect();
    assert_eq!(points, expected);
}

/// Sketch payload points and unnamed metrics are skipped; a point with no
/// value reads 0, as in ASAPQuery and Prometheus.
#[test]
fn skips_sketch_payloads_and_unnamed_metrics() {
    let sketch = attribute(
        "kll.sketch_payload",
        any_value::Value::BytesValue(vec![1, 2]),
    );
    let body = encode(&request(vec![
        gauge(
            "m",
            vec![
                number_point(vec![sketch], NANOS, number_data_point::Value::AsDouble(9.0)),
                NumberDataPoint {
                    time_unix_nano: NANOS,
                    ..Default::default()
                },
            ],
        ),
        gauge(
            "",
            vec![number_point(
                vec![],
                NANOS,
                number_data_point::Value::AsDouble(1.0),
            )],
        ),
    ]));
    let points = decode(&body);
    assert_eq!(points.len(), 1);
    assert_eq!(points[0].value, 0.0);
}

/// Resource attributes are not labels: `service.name` gives `job`, as
/// `<service.namespace>/<service.name>` when the namespace is set, over a
/// point attribute `job`; `service.instance.id` gives `instance`. As
/// Prometheus' OTLP receiver does by default.
#[test]
fn resource_attributes_give_job_and_instance() {
    let point = || {
        gauge(
            "g",
            vec![number_point(
                vec![text("job", "point's"), text("region", "eu")],
                NANOS,
                number_data_point::Value::AsDouble(1.0),
            )],
        )
    };
    let sdk_resource = vec![
        text("service.name", "cart"),
        text("service.namespace", "shop"),
        text("service.instance.id", "cart-7"),
        text("host.name", "node-1"),
        text("telemetry.sdk.language", "rust"),
    ];
    let points = decode(&encode(&request_with(sdk_resource, vec![point()])));
    assert_eq!(
        points[0].labels,
        labels(&[
            ("__name__", "g"),
            ("instance", "cart-7"),
            ("job", "shop/cart"),
            ("region", "eu"),
        ])
    );
    // No `service.name`: the point's `job` stays.
    let points = decode(&encode(&request_with(
        vec![text("host.name", "node-1")],
        vec![point()],
    )));
    assert_eq!(
        points[0].labels,
        labels(&[("__name__", "g"), ("job", "point's"), ("region", "eu")])
    );
}

/// Promoted resource attributes are labels, their names escaped, unless a
/// point attribute gives the same label; resource attributes not named, or
/// absent, give nothing.
#[test]
fn promoted_resource_attributes_are_labels() {
    let body = encode(&request_with(
        vec![
            text("service.name", "cart"),
            text("deployment.environment", "prod"),
            text("region", "from-resource"),
            text("host.name", "node-1"),
        ],
        vec![gauge(
            "g",
            vec![number_point(
                vec![text("region", "eu")],
                NANOS,
                number_data_point::Value::AsDouble(1.0),
            )],
        )],
    ));
    let options = LabelOptions {
        promote_resource_attributes: vec![
            "deployment.environment".into(),
            "region".into(),
            "k8s.pod.name".into(),
        ],
    };
    let points = decode_with(&body, None, &options, &LIMITS).unwrap().samples;
    assert_eq!(
        points[0].labels,
        labels(&[
            ("__name__", "g"),
            ("deployment_environment", "prod"),
            ("job", "cart"),
            ("region", "eu"),
        ])
    );
}

/// Attribute names are escaped as Prometheus' default translation strategy
/// escapes them; names that escape to the same label join their values with
/// `;` in the order of the names; an empty value is no label.
#[test]
fn attribute_names_are_escaped_as_prometheus_does() {
    for (name, label) in [
        ("http.method", Some("http_method")),
        ("already_valid", Some("already_valid")),
        ("a..b", Some("a__b")),
        ("héllo", Some("h_llo")),
        ("1st", Some("key_1st")),
        ("_private", Some("key_private")),
        ("__reserved__", Some("__reserved__")),
        ("...", None),
        ("", None),
    ] {
        assert_eq!(
            asap_collector_contract::prometheus_labels::label_name(name).as_deref(),
            label,
            "{name:?}"
        );
    }
    let body = encode(&request_with(
        vec![],
        vec![gauge(
            "g",
            vec![number_point(
                vec![
                    text("a_b", "2"),
                    text("a.b", "1"),
                    text("empty", ""),
                    text("...", "dropped"),
                    attribute("on", any_value::Value::BoolValue(true)),
                    attribute("ratio", any_value::Value::DoubleValue(0.5)),
                ],
                NANOS,
                number_data_point::Value::AsDouble(1.0),
            )],
        )],
    ));
    assert_eq!(
        decode(&body)[0].labels,
        labels(&[
            ("__name__", "g"),
            ("a_b", "1;2"),
            ("on", "true"),
            ("ratio", "0.5"),
        ])
    );
}

/// The points of a sum with DELTA temporality are rejected and counted,
/// those of cumulative sums (and of unspecified temporality) ingested.
/// Histograms are read whatever their temporality.
#[test]
fn delta_sums_are_rejected() {
    let sum = |name: &str, temporality: i32, points: usize| {
        metric(
            name,
            Data::Sum(Sum {
                data_points: (0..points)
                    .map(|i| {
                        number_point(
                            vec![text("i", &i.to_string())],
                            NANOS,
                            number_data_point::Value::AsInt(i as i64),
                        )
                    })
                    .collect(),
                aggregation_temporality: temporality,
                is_monotonic: true,
            }),
        )
    };
    let delta_histogram = metric(
        "h",
        Data::Histogram(Histogram {
            data_points: vec![HistogramDataPoint {
                time_unix_nano: NANOS,
                count: 1,
                ..Default::default()
            }],
            aggregation_temporality: 1,
        }),
    );
    let body = encode(&request(vec![
        sum("cumulative", 2, 2),
        sum("delta", 1, 3),
        sum("unspecified", 0, 1),
        delta_histogram,
    ]));
    let decoded = decode_with(&body, None, &LabelOptions::default(), &LIMITS).unwrap();
    let names: Vec<&str> = decoded
        .samples
        .iter()
        .map(|point| {
            point
                .labels
                .iter()
                .find(|(n, _)| n == "__name__")
                .unwrap()
                .1
                .as_str()
        })
        .collect();
    assert_eq!(
        names,
        ["cumulative", "cumulative", "unspecified", "h_count"]
    );
    assert_eq!(decoded.rejected_points(), 3);
    assert!(decoded
        .rejection_message()
        .unwrap()
        .starts_with("3 data points"));
}

/// Prometheus' stale marker (`value.StaleNaN` in Prometheus'
/// `model/value`), as its bits.
const STALE_NAN_BITS: u64 = 0x7ff0_0000_0000_0002;

/// Points flagged "no recorded value" give Prometheus' stale marker for
/// each sample the point gives, as Prometheus' OTLP receiver writes them
/// (`otlptranslator/prometheusremotewrite`: the value, a histogram's
/// `_sum` when set and `_count`, a summary's `_sum` and `_count`), not 0
/// and not nothing.
#[test]
fn no_recorded_value_points_give_stale_markers() {
    let flagged = |nanos| NumberDataPoint {
        time_unix_nano: nanos,
        flags: 1,
        ..Default::default()
    };
    let body = encode(&request(vec![
        gauge(
            "g",
            vec![
                number_point(vec![], NANOS, number_data_point::Value::AsDouble(1.0)),
                flagged(NANOS + 1_000_000),
                // A value set on a flagged point is not read.
                NumberDataPoint {
                    value: Some(number_data_point::Value::AsDouble(5.0)),
                    ..flagged(NANOS + 2_000_000)
                },
            ],
        ),
        metric(
            "h",
            Data::Histogram(Histogram {
                data_points: vec![
                    HistogramDataPoint {
                        time_unix_nano: NANOS,
                        flags: 1,
                        ..Default::default()
                    },
                    HistogramDataPoint {
                        attributes: vec![text("method", "GET")],
                        time_unix_nano: NANOS,
                        flags: 1,
                        count: 4,
                        sum: Some(2.0),
                        ..Default::default()
                    },
                ],
                aggregation_temporality: 2,
            }),
        ),
        metric(
            "s",
            Data::Summary(Summary {
                data_points: vec![SummaryDataPoint {
                    time_unix_nano: NANOS,
                    flags: 1,
                    ..Default::default()
                }],
            }),
        ),
    ]));
    let decoded = decode_with(&body, None, &LabelOptions::default(), &LIMITS).unwrap();
    let samples: Vec<(&str, i64, u64)> = decoded
        .samples
        .iter()
        .map(|point| {
            let name = point.labels.iter().find(|(n, _)| n == "__name__").unwrap();
            (name.1.as_str(), point.timestamp_ms, point.value.to_bits())
        })
        .collect();
    let ms = (NANOS / 1_000_000) as i64;
    assert_eq!(
        samples,
        [
            ("g", ms, 1.0f64.to_bits()),
            ("g", ms + 1, STALE_NAN_BITS),
            ("g", ms + 2, STALE_NAN_BITS),
            // No `_sum`: the point has none.
            ("h_count", ms, STALE_NAN_BITS),
            ("h_sum", ms, STALE_NAN_BITS),
            ("h_count", ms, STALE_NAN_BITS),
            ("s_sum", ms, STALE_NAN_BITS),
            ("s_count", ms, STALE_NAN_BITS),
        ]
    );
    assert_eq!(decoded.rejected_points(), 0);
    assert_eq!(decoded.rejection_message(), None);
}

/// A decoder interns each series once: a second request with the same
/// series hits its cache. A series differs by its resource's labels, its
/// metric name and its attributes; resource attributes that are not labels
/// do not make another series.
#[test]
fn a_decoder_interns_each_series_once() {
    let body = |resource: Vec<KeyValue>, name: &str, value: &str| {
        encode(&request_with(
            resource,
            vec![gauge(
                name,
                vec![number_point(
                    vec![text("a", value)],
                    NANOS,
                    number_data_point::Value::AsDouble(1.0),
                )],
            )],
        ))
    };
    let mut decoder = Decoder::new(Labeled::default());
    let mut series = |body: &[u8], options: &LabelOptions| {
        let decoded = decoder.decode(body, None, options, &LIMITS).unwrap();
        decoded.samples[0].0
    };
    let none = LabelOptions::default();
    let job = || vec![text("service.name", "x"), text("host.name", "h")];
    let first = series(&body(job(), "g", "1"), &none);
    assert_eq!(series(&body(job(), "g", "1"), &none), first);
    assert_eq!(
        series(&body(vec![text("service.name", "x")], "g", "1"), &none),
        first
    );
    let others = [
        series(&body(job(), "g", "2"), &none),
        series(&body(job(), "g2", "1"), &none),
        series(&body(vec![text("service.name", "y")], "g", "1"), &none),
        series(
            &body(job(), "g", "1"),
            &LabelOptions {
                promote_resource_attributes: vec!["host.name".into()],
            },
        ),
    ];
    assert_eq!(others, [1, 2, 3, 4]);
    assert_eq!(decoder.builder.series.len(), 5);
}

/// Points with the same encoded attributes are one series per resource
/// and metric: across requests, with the metrics in another order and
/// interleaved with other resources, the same attributes under the same
/// resource and metric take the same series, built once; under another
/// metric (a prefix of the name included) or resource, another series.
#[test]
fn equal_attributes_are_one_series_per_resource_and_metric() {
    let points = |values: &[&str]| -> Vec<NumberDataPoint> {
        values
            .iter()
            .map(|value| {
                number_point(
                    vec![text("a", value)],
                    NANOS,
                    number_data_point::Value::AsDouble(1.0),
                )
            })
            .collect()
    };
    let request = |metrics: &[&str], jobs: &[&str]| {
        let mut request = ExportMetricsServiceRequest::default();
        for job in jobs {
            let one = request_with(
                vec![text("service.name", job)],
                metrics
                    .iter()
                    .map(|name| gauge(name, points(&["1", "2"])))
                    .collect(),
            );
            request.resource_metrics.extend(one.resource_metrics);
        }
        encode(&request)
    };
    let mut decoder = Decoder::new(Labeled::default());
    let mut decode = |body: Vec<u8>| -> Vec<Labels> {
        let decoded = decoder
            .decode(&body, None, &LabelOptions::default(), &LIMITS)
            .unwrap();
        decoded
            .samples
            .iter()
            .map(|(series, _, _)| decoder.builder.series[*series].clone())
            .collect()
    };
    let first = decode(request(&["g", "gg"], &["x", "y"]));
    // Every point is its own series: 2 resources x 2 metrics x 2 attributes.
    let distinct: std::collections::BTreeSet<&Labels> = first.iter().collect();
    assert_eq!(distinct.len(), 8);
    // Again, metrics and resources in another order: the same series, and
    // no series built again.
    let again = decode(request(&["gg", "g"], &["y", "x"]));
    let mut expected = first.clone();
    expected.sort();
    let mut got = again.clone();
    got.sort();
    assert_eq!(got, expected);
    assert_eq!(decoder.builder.series.len(), 8);
}

/// Attributes interleaved with a point's other fields decode as the same
/// attributes written together.
#[test]
fn interleaved_attributes_decode_as_contiguous_ones() {
    let field = |number: u32, bytes: &[u8]| {
        let mut out = Vec::new();
        prost::encoding::encode_key(number, prost::encoding::WireType::LengthDelimited, &mut out);
        prost::encoding::encode_varint(bytes.len() as u64, &mut out);
        out.extend_from_slice(bytes);
        out
    };
    let a = text("a", "1").encode_to_vec();
    let b = text("b", "2").encode_to_vec();
    let mut time = Vec::new();
    prost::encoding::fixed64::encode(3, &NANOS, &mut time);
    let mut value = Vec::new();
    prost::encoding::double::encode(4, &5.0, &mut value);
    let point = [field(7, &a), time, field(7, &b), value].concat();
    let gauge = field(1, &point);
    let metric = [field(1, b"g"), field(5, &gauge)].concat();
    let scope_metrics = field(2, &metric);
    let resource_metrics = field(2, &scope_metrics);
    let body = field(1, &resource_metrics);
    let expected = Point {
        labels: labels(&[("__name__", "g"), ("a", "1"), ("b", "2")]),
        timestamp_ms: MS,
        value: 5.0,
    };
    assert_eq!(decode(&body), vec![expected]);
}

fn gzip(bytes: &[u8]) -> Vec<u8> {
    use std::io::Write;
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    encoder.write_all(bytes).unwrap();
    encoder.finish().unwrap()
}

fn one_gauge() -> Vec<u8> {
    encode(&request(vec![gauge(
        "g",
        vec![
            number_point(vec![], NANOS, number_data_point::Value::AsDouble(1.0)),
            number_point(vec![], NANOS + 1, number_data_point::Value::AsDouble(2.0)),
        ],
    )]))
}

/// A gzip body decodes to the points of the same body uncompressed.
#[test]
fn gzip_bodies_decode_as_uncompressed_ones() {
    let body = one_gauge();
    let none = LabelOptions::default();
    assert_eq!(
        decode_with(&gzip(&body), Some(" GZIP "), &none, &LIMITS),
        decode_with(&body, None, &none, &LIMITS)
    );
    assert!(matches!(
        decode_with(&body, Some("gzip"), &none, &LIMITS),
        Err(OtlpError::Gzip(_))
    ));
}

/// Bodies that are not OTLP protobuf, and bodies over a limit, are
/// rejected.
#[test]
fn rejects_malformed_and_oversized_bodies() {
    let none = LabelOptions::default();
    assert!(matches!(
        decode_with(&[0xff; 8], None, &none, &LIMITS),
        Err(OtlpError::Protobuf(_))
    ));
    // A metric name that is not UTF-8.
    let mut body = one_gauge();
    let at = body
        .windows(3)
        .position(|w| w == [0x0a, 0x01, b'g'])
        .unwrap();
    body[at + 2] = 0xff;
    assert!(matches!(
        decode_with(&body, None, &none, &LIMITS),
        Err(OtlpError::Protobuf(_))
    ));
    let body = one_gauge();
    let small = Limits {
        max_decompressed_bytes: 4,
        ..LIMITS
    };
    assert_eq!(
        decode_with(&body, None, &none, &small),
        Err(OtlpError::DecompressedTooLarge(4))
    );
    assert_eq!(
        decode_with(&gzip(&body), Some("gzip"), &none, &small),
        Err(OtlpError::DecompressedTooLarge(4))
    );
    let one = Limits {
        max_points: 1,
        ..LIMITS
    };
    assert_eq!(
        decode_with(&body, None, &none, &one),
        Err(OtlpError::TooManyPoints(1))
    );
}

/// The replies decode as the OTLP messages: an empty
/// `ExportMetricsServiceResponse` on full success, its `partial_success`
/// with the rejected points otherwise, and a `Status` with the message for
/// errors, as protobuf or JSON.
#[test]
fn replies_are_otlp_messages() {
    assert!(export_response_body(0, None).is_empty());
    assert_eq!(
        ExportMetricsServiceResponse::decode(&export_response_body(0, None)[..]).unwrap(),
        ExportMetricsServiceResponse::default()
    );
    let partial = ExportMetricsServiceResponse::decode(&export_response_body(3, Some("why"))[..])
        .unwrap()
        .partial_success
        .unwrap();
    assert_eq!(
        (partial.rejected_data_points, partial.error_message.as_str()),
        (3, "why")
    );
    let error = Status::decode(&status_body(Encoding::Protobuf, "bad body")[..]).unwrap();
    assert_eq!(error.message, "bad body");
    let error: serde_json::Value =
        serde_json::from_slice(&status_body(Encoding::Json, "bad")).unwrap();
    assert_eq!(error, serde_json::json!({ "message": "bad" }));
    for (content_type, encoding) in [
        (None, Encoding::Protobuf),
        (Some("application/x-protobuf"), Encoding::Protobuf),
        (Some("Application/JSON; charset=utf-8"), Encoding::Json),
        (Some("text/plain"), Encoding::Protobuf),
    ] {
        assert_eq!(Encoding::of_content_type(content_type), encoding);
    }
}

/// Consecutive points with the same attributes take the previous point's
/// series; a point with other attributes, or of another metric, does not.
#[test]
fn consecutive_points_share_their_series() {
    let point = |value: &str| {
        number_point(
            vec![text("a", value)],
            NANOS,
            number_data_point::Value::AsDouble(1.0),
        )
    };
    let body = encode(&request_with(
        vec![],
        vec![
            gauge("g", vec![point("1"), point("1"), point("2"), point("1")]),
            gauge("h", vec![point("1")]),
            metric(
                "d",
                Data::Histogram(Histogram {
                    data_points: vec![
                        HistogramDataPoint {
                            attributes: vec![text("a", "1")],
                            count: 1,
                            ..Default::default()
                        },
                        HistogramDataPoint {
                            attributes: vec![text("a", "1")],
                            count: 2,
                            sum: Some(3.0),
                            ..Default::default()
                        },
                    ],
                    aggregation_temporality: 2,
                }),
            ),
        ],
    ));
    let names: Vec<String> = decode(&body)
        .into_iter()
        .map(|point| {
            point
                .labels
                .iter()
                .map(|(name, value)| format!("{name}={value}"))
                .collect::<Vec<_>>()
                .join(",")
        })
        .collect();
    assert_eq!(
        names,
        [
            "__name__=g,a=1",
            "__name__=g,a=1",
            "__name__=g,a=2",
            "__name__=g,a=1",
            "__name__=h,a=1",
            "__name__=d_count,a=1",
            "__name__=d_sum,a=1",
            "__name__=d_count,a=1",
        ]
    );
}

// Collector view states (docs/design/collector-sketch-ingest.md, §4).

const VIEW_KEY: &str = r#"{"definition_id":"5597d603bdf9f1a148d7c7e5344c1a97","state_format_version":3,"window":{"tumbling":{"width_ms":5000}},"logical_properties":{"parameters":{"DDSketch":{"alpha":0.05}}}}"#;
/// A view selection's text: one box `{region in ["r0"]}` over `data`.
const VIEW_SELECTION: &str = r#"[{"columns":[{"column":{"source":{"TimeSeries":{"metric":"data"}},"scan_ordinal":0,"column":"region"},"constraint":{"in":[{"Utf8":"r0"}]}}]}]"#;
const WINDOW_END_MS: u64 = 1_700_000_005_000;

/// The metadata naming view `node` of plan `p1` with key `key`, sent by
/// collector instance 7.
fn view_metadata(node: i64, key: &str) -> Vec<KeyValue> {
    vec![
        text("asap.plan_id", "p1"),
        attribute("asap.node_id", any_value::Value::IntValue(node)),
        text("asap.view_state_key", key),
        text("asap.view_selection", VIEW_SELECTION),
        text("asap.collector_instance_id", "7"),
    ]
}

/// A state point of the window ending at `WINDOW_END_MS`, as the collector
/// exports one: the series' attributes and `asap.state`, the state
/// `state_bytes` behind a full's sequence frame (sequence 0).
fn state_point(attributes: Vec<KeyValue>, state_bytes: &[u8], count: u64) -> SummaryDataPoint {
    framed_point(attributes, &frame_sequence(0, state_bytes), count)
}

/// [`state_point`] with `state` as the `asap.state` bytes as is.
fn framed_point(attributes: Vec<KeyValue>, state: &[u8], count: u64) -> SummaryDataPoint {
    let mut attributes = attributes;
    attributes.push(attribute(
        "asap.state",
        any_value::Value::BytesValue(state.to_vec()),
    ));
    SummaryDataPoint {
        attributes,
        start_time_unix_nano: (WINDOW_END_MS - 5_000) * 1_000_000,
        time_unix_nano: WINDOW_END_MS * 1_000_000,
        count,
        sum: 0.0,
        ..Default::default()
    }
}

/// A collector view's metric: `<source>.asap_view.<node>` with `metadata`.
fn view_metric(
    source: &str,
    node: i64,
    metadata: Vec<KeyValue>,
    data_points: Vec<SummaryDataPoint>,
) -> Metric {
    Metric {
        metadata,
        ..metric(
            &format!("{source}.asap_view.{node}"),
            Data::Summary(Summary { data_points }),
        )
    }
}

fn decoded(body: &[u8]) -> Result<Decoded<Point, LabelSet>, OtlpError> {
    decode_with(body, None, &LabelOptions::default(), &LIMITS)
}

/// A view metric's points are its points by series, with the window from
/// the point's times and the `asap.state` bytes as sent, and its metadata
/// as label texts; the series' labels are those a raw sample of the same
/// attributes gets (`job` from the resource, `__name__` the source
/// metric), and a raw gauge in the same request is still a sample.
#[test]
fn a_view_metrics_points_are_states_labeled_as_raw_samples() {
    let series = vec![text("region", "r0"), text("label.0", "l0")];
    let body = encode(&request(vec![
        view_metric(
            "data",
            1,
            view_metadata(1, VIEW_KEY),
            vec![state_point(series.clone(), &[1, 2, 3], 50)],
        ),
        gauge(
            "data",
            vec![number_point(
                series,
                WINDOW_END_MS * 1_000_000,
                number_data_point::Value::AsDouble(2.5),
            )],
        ),
    ]));
    let decoded = decoded(&body).unwrap();
    let raw_labels = labels(&[
        ("__name__", "data"),
        ("job", "api-gateway"),
        ("label_0", "l0"),
        ("region", "r0"),
    ]);
    assert_eq!(
        decoded.samples,
        vec![Point {
            labels: raw_labels.clone(),
            timestamp_ms: WINDOW_END_MS as i64,
            value: 2.5,
        }]
    );
    let metadata = [
        ("asap.plan_id", "p1"),
        ("asap.node_id", "1"),
        ("asap.view_state_key", VIEW_KEY),
        ("asap.view_selection", VIEW_SELECTION),
        ("asap.collector_instance_id", "7"),
    ]
    .map(|(key, value)| (key.to_string(), value.to_string()))
    .to_vec();
    assert_eq!(
        decoded.view_metrics,
        vec![CollectorViewMetric {
            name: "data.asap_view.1".into(),
            metadata,
            series: vec![CollectorPointSeries {
                series: raw_labels.into_iter().collect(),
                points: vec![CollectorStatePoint {
                    window_start_ms: WINDOW_END_MS as i64 - 5_000,
                    window_end_ms: WINDOW_END_MS as i64,
                    framed_state: frame_sequence(0, &[1, 2, 3]),
                }],
            }],
        }]
    );
}

/// Two view metrics are two entries; one series' points of one metric are
/// one series, in request order.
#[test]
fn points_group_by_view_metric_then_series() {
    let other_key = VIEW_KEY.replace("0.05", "0.01");
    let a = vec![text("region", "a")];
    let b = vec![text("region", "b")];
    let body = encode(&request(vec![
        view_metric(
            "data",
            1,
            view_metadata(1, VIEW_KEY),
            vec![
                state_point(a.clone(), &[1], 1),
                state_point(b, &[2], 1),
                state_point(a.clone(), &[3], 1),
            ],
        ),
        view_metric(
            "data",
            2,
            view_metadata(2, &other_key),
            vec![state_point(a, &[4], 1)],
        ),
    ]));
    let metrics = decoded(&body).unwrap().view_metrics;
    let shape: Vec<(&str, Vec<Vec<Vec<u8>>>)> = metrics
        .iter()
        .map(|metric| {
            (
                metric.name.as_str(),
                metric
                    .series
                    .iter()
                    .map(|s| s.points.iter().map(|p| p.framed_state.clone()).collect())
                    .collect(),
            )
        })
        .collect();
    let framed = |state: u8| frame_sequence(0, &[state]);
    assert_eq!(
        shape,
        vec![
            (
                "data.asap_view.1",
                vec![vec![framed(1), framed(3)], vec![framed(2)]]
            ),
            ("data.asap_view.2", vec![vec![framed(4)]]),
        ]
    );
}

/// A view metric's point without `asap.state` bytes refuses the whole
/// request; the view identity and the sequence frame are not read here
/// (the ingest engine's collector module reads them).
#[test]
fn a_view_point_without_state_bytes_refuses_the_request() {
    let refused = |metric: Metric| match decoded(&encode(&request(vec![metric]))) {
        Err(OtlpError::ViewIdentity { reason, .. }) => reason,
        other => panic!("not refused: {other:?}"),
    };
    let mut no_state = vec![state_point(vec![text("region", "a")], &[1], 1)];
    no_state[0]
        .attributes
        .retain(|attribute| attribute.key != "asap.state");
    assert!(
        refused(view_metric("data", 1, view_metadata(1, VIEW_KEY), no_state))
            .contains("asap.state")
    );
    let not_bytes = SummaryDataPoint {
        attributes: vec![text("region", "a"), text("asap.state", "text")],
        ..state_point(vec![], &[1], 1)
    };
    assert!(refused(view_metric(
        "data",
        1,
        view_metadata(1, VIEW_KEY),
        vec![not_bytes]
    ))
    .contains("not bytes"));
}

/// A state point's `asap.state` bytes pass through as sent, its sequence
/// frame included and unchecked (a bare ASAPv1 state too), and are no
/// label of the series; metadata naming no view key leaves the metric a
/// raw one.
#[test]
fn state_bytes_pass_through_and_are_no_label() {
    let bare = b"ASAPv1\x01state".to_vec();
    let point = framed_point(vec![text("region", "a")], &bare, 1);
    let metric = view_metric("data", 1, view_metadata(1, VIEW_KEY), vec![point]);
    let metrics = decoded(&encode(&request(vec![metric])))
        .unwrap()
        .view_metrics;
    let series = &metrics[0].series[0];
    assert_eq!(series.points[0].framed_state, bare);
    assert!(series.series.keys().all(|name| !name.starts_with("asap")));
    let not_a_view = Metric {
        metadata: vec![text("asap.collector_instance_id", "7")],
        ..gauge(
            "data",
            vec![number_point(
                vec![text("region", "a")],
                NANOS,
                number_data_point::Value::AsDouble(1.0),
            )],
        )
    };
    let decoded = decoded(&encode(&request(vec![not_a_view]))).unwrap();
    assert!(decoded.view_metrics.is_empty());
    assert_eq!(decoded.samples.len(), 1);
}

/// The label sets of the collector's series-key vectors
/// (`asap-precompute-rs/tests/golden/series-keys.json` in
/// ASAPCollector-public, copied as is): their values hold the old key's
/// separators (`;`, `=`), quotes, backslashes, controls, the empty text
/// and non-ASCII runes. Only those whose names are already Prometheus label
/// names and whose values are not empty, so each set is its own label set
/// here too (`a.b` becomes `a_b`, and an empty value is no label).
fn collector_key_label_sets() -> Vec<Vec<(String, String)>> {
    let vectors: Vec<serde_json::Value> =
        serde_json::from_str(include_str!("../testdata/collector-series-keys.json")).unwrap();
    vectors
        .iter()
        .map(|vector| {
            vector["labels"]
                .as_array()
                .unwrap()
                .iter()
                .map(|pair| {
                    let text = |i: usize| pair[i].as_str().unwrap().to_string();
                    (text(0), text(1))
                })
                .collect::<Vec<_>>()
        })
        .filter(|set| {
            !set.is_empty()
                && set.iter().all(|(name, value)| {
                    prometheus_labels::label_name(name).as_deref() == Some(name)
                        && !value.is_empty()
                })
        })
        .collect()
}

/// State points whose labels differ only in where a value ends (`a=b, c=d`
/// and `a="b;c=d"`), or in quotes and escapes, are different series of their
/// view, each with exactly its labels: the decoder groups states by the
/// label map, not by a joined text, as the collector keys its series.
#[test]
fn states_whose_values_hold_separators_are_different_series() {
    let sets = collector_key_label_sets();
    assert!(sets.len() >= 10, "{sets:?}");
    let points = sets
        .iter()
        .enumerate()
        .map(|(i, set)| {
            let attributes = set.iter().map(|(name, value)| text(name, value)).collect();
            state_point(attributes, &[i as u8], 1)
        })
        .collect();
    let body = encode(&request(vec![view_metric(
        "data",
        1,
        view_metadata(1, VIEW_KEY),
        points,
    )]));
    let metrics = decoded(&body).unwrap().view_metrics;
    let series = &metrics[0].series;
    assert_eq!(series.len(), sets.len());
    for (i, (series, set)) in series.iter().zip(&sets).enumerate() {
        let mut want: LabelSet = set.iter().cloned().collect();
        want.insert("__name__".into(), "data".into());
        want.insert("job".into(), "api-gateway".into());
        assert_eq!(series.series, want);
        assert_eq!(series.points[0].framed_state, frame_sequence(0, &[i as u8]));
    }
}

/// Raw samples of those label sets are as many series, each with its labels.
#[test]
fn samples_whose_values_hold_separators_are_different_series() {
    let sets = collector_key_label_sets();
    let points = sets
        .iter()
        .map(|set| {
            let attributes = set.iter().map(|(name, value)| text(name, value)).collect();
            number_point(attributes, NANOS, number_data_point::Value::AsDouble(1.0))
        })
        .collect();
    let samples = decode(&encode(&request(vec![gauge("data", points)])));
    let got: Vec<Labels> = samples.into_iter().map(|point| point.labels).collect();
    let want: Vec<Labels> = sets
        .iter()
        .map(|set| {
            let mut pairs = set.clone();
            pairs.extend(
                [("__name__", "data"), ("job", "api-gateway")].map(|(n, v)| (n.into(), v.into())),
            );
            labels(
                &pairs
                    .iter()
                    .map(|(n, v)| (n.as_str(), v.as_str()))
                    .collect::<Vec<_>>(),
            )
        })
        .collect();
    assert_eq!(got, want);
}

/// An `asap.state` point under a metric naming no view (a sketch
/// exporter sent here by mistake) is rejected alone and counted; the raw
/// samples of the same request are ingested.
#[test]
fn a_state_point_without_a_view_is_rejected_alone() {
    let point = || vec![state_point(vec![text("region", "a")], &[1], 1)];
    let unnamed = metric(
        "data",
        Data::Summary(Summary {
            data_points: [point(), point()].concat(),
        }),
    );
    let raw = gauge(
        "data",
        vec![number_point(
            vec![text("region", "a")],
            NANOS,
            number_data_point::Value::AsDouble(1.5),
        )],
    );
    let decoded = decoded(&encode(&request(vec![unnamed, raw]))).unwrap();
    assert_eq!(decoded.samples.len(), 1);
    assert_eq!(decoded.samples[0].value, 1.5);
    assert_eq!(decoded.rejected_points(), 2);
    assert_eq!(decoded.state_points_without_view, 2);
    assert!(decoded.view_metrics.is_empty());
    assert!(decoded.rejection_message().unwrap().contains("asap.state"));
}

/// A point with a `sketch.envelope` bytes attribute is rejected and counted
/// as a stray state, not ingested as a raw series labeled by the bytes.
#[test]
fn a_sketch_envelope_point_is_rejected_as_a_stray_state() {
    let point = SummaryDataPoint {
        attributes: vec![
            text("region", "a"),
            attribute(
                "sketch.envelope",
                any_value::Value::BytesValue(vec![0xA1, 0, 0, 1]),
            ),
        ],
        time_unix_nano: WINDOW_END_MS * 1_000_000,
        count: 1,
        ..Default::default()
    };
    let enveloped = metric(
        "data",
        Data::Summary(Summary {
            data_points: vec![point],
        }),
    );
    let decoded = decoded(&encode(&request(vec![enveloped]))).unwrap();
    assert!(decoded.samples.is_empty());
    assert_eq!(decoded.rejected_points(), 1);
    assert_eq!(decoded.state_points_without_view, 1);
}

/// A point attribute whose label name escapes to `__name__` does not give
/// the series a second `__name__`: the metric's name wins.
#[test]
fn the_metric_name_wins_over_an_attribute_named_name() {
    let body = encode(&request_with(
        vec![],
        vec![gauge(
            "data",
            vec![number_point(
                vec![text("__name__", "evil"), text("region", "a")],
                NANOS,
                number_data_point::Value::AsDouble(1.0),
            )],
        )],
    ));
    assert_eq!(
        decode(&body)[0].labels,
        labels(&[("__name__", "data"), ("region", "a")])
    );
}

/// On the state path too, a point attribute named `__name__` does not
/// rename the state's series: `__name__` is the source metric, so the
/// state finds its view.
#[test]
fn the_source_metric_wins_over_an_attribute_named_name_on_a_state() {
    let body = encode(&request_with(
        vec![],
        vec![view_metric(
            "data",
            1,
            view_metadata(1, VIEW_KEY),
            vec![state_point(
                vec![text("__name__", "evil"), text("region", "a")],
                &[1],
                1,
            )],
        )],
    ));
    let decoded = decoded(&body).unwrap();
    let series = &decoded.view_metrics[0].series[0].series;
    assert_eq!(series["__name__"], "data");
    assert_eq!(series["region"], "a");
}

/// The label set each OTLP point gets, over the shared contract crate's
/// golden table, which the collector's test reads too: the raw path's
/// decoding around the shared rules keeps them.
#[test]
fn labels_follow_the_shared_otlp_to_prometheus_table() {
    let table: serde_json::Value = serde_json::from_str(
        asap_collector_contract::prometheus_labels::GOLDEN_OTLP_PROMETHEUS_LABELS,
    )
    .unwrap();
    let pairs = |value: &serde_json::Value| -> Vec<(String, String)> {
        value
            .as_array()
            .unwrap()
            .iter()
            .map(|pair| {
                (
                    pair[0].as_str().unwrap().to_string(),
                    pair[1].as_str().unwrap().to_string(),
                )
            })
            .collect()
    };
    // An attribute value: a JSON string is a string value, an object of one
    // key a typed one (`{"int": 200}`, `{"double": "NaN"}`, `{"bytes":
    // [1, 2]}`, `{"array": [..]}`, `{"kvlist": {..}}`, `{"empty": null}`).
    let any_value = |value: &serde_json::Value| -> Option<any_value::Value> {
        use any_value::Value as V;
        if let Some(text) = value.as_str() {
            return Some(V::StringValue(text.to_string()));
        }
        let (kind, inner) = value.as_object().unwrap().iter().next().unwrap();
        match kind.as_str() {
            "bool" => Some(V::BoolValue(inner.as_bool().unwrap())),
            "int" => Some(V::IntValue(inner.as_i64().unwrap())),
            "double" => Some(V::DoubleValue(match inner.as_str() {
                Some(text) => text.parse().unwrap(),
                None => inner.as_f64().unwrap(),
            })),
            "bytes" => Some(V::BytesValue(
                inner
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|byte| byte.as_u64().unwrap() as u8)
                    .collect(),
            )),
            "array" => Some(V::ArrayValue(Default::default())),
            "kvlist" => Some(V::KvlistValue(Default::default())),
            "empty" => None,
            other => panic!("attribute value kind {other}"),
        }
    };
    let key_values = |value: &serde_json::Value| -> Vec<KeyValue> {
        value
            .as_array()
            .unwrap()
            .iter()
            .map(|pair| KeyValue {
                key: pair[0].as_str().unwrap().to_string(),
                value: Some(AnyValue {
                    value: any_value(&pair[1]),
                }),
            })
            .collect()
    };
    let cases = table["cases"].as_array().unwrap();
    assert!(!cases.is_empty());
    for case in cases {
        let options = LabelOptions {
            promote_resource_attributes: case
                .get("promote_resource_attributes")
                .map(|names| {
                    names
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|name| name.as_str().unwrap().to_string())
                        .collect()
                })
                .unwrap_or_default(),
        };
        let body = encode(&request_with(
            key_values(&case["resource"]),
            vec![gauge(
                "m",
                vec![number_point(
                    key_values(&case["attributes"]),
                    NANOS,
                    number_data_point::Value::AsDouble(1.0),
                )],
            )],
        ));
        let decoded = decode_with(&body, None, &options, &LIMITS).unwrap();
        let [point] = &decoded.samples[..] else {
            panic!("{}: {:?}", case["name"], decoded.samples)
        };
        let mut labels: Labels = point
            .labels
            .iter()
            .filter(|(name, _)| name != "__name__")
            .cloned()
            .collect();
        labels.sort();
        assert_eq!(labels, pairs(&case["labels"]), "{}", case["name"]);
    }
}

/// One view's metric under two resources (two pods) is one view metric of
/// the request with a series from each: the second resource's metric is
/// found by its name and metadata.
#[test]
fn one_views_metric_under_two_resources_is_one_view_metric() {
    let metric = || {
        view_metric(
            "data",
            1,
            view_metadata(1, VIEW_KEY),
            vec![state_point(vec![text("region", "a")], &[1], 1)],
        )
    };
    let mut body = request_with(vec![text("service.name", "pod-a")], vec![metric()]);
    body.resource_metrics
        .extend(request_with(vec![text("service.name", "pod-b")], vec![metric()]).resource_metrics);
    let decoded = decode_with(&encode(&body), None, &LabelOptions::default(), &LIMITS).unwrap();
    let metrics = &decoded.view_metrics;
    assert_eq!(metrics.len(), 1);
    let jobs: Vec<&str> = metrics[0]
        .series
        .iter()
        .map(|series| series.series["job"].as_str())
        .collect();
    assert_eq!(jobs, ["pod-a", "pod-b"]);
}

/// A series' states in several view metrics are interned once: the metrics' series
/// share one handle, labeled as a raw sample of the same attributes is
/// (the state's bytes are not part of its key), and the decoder keeps it
/// for the collector's next request.
#[test]
fn a_series_in_several_views_is_interned_once() {
    let other_key = VIEW_KEY.replace("0.05", "0.01");
    let a = vec![text("region", "a")];
    let body = encode(&request(vec![
        view_metric(
            "data",
            1,
            view_metadata(1, VIEW_KEY),
            vec![state_point(a.clone(), &[1], 1)],
        ),
        view_metric(
            "data",
            2,
            view_metadata(2, &other_key),
            vec![state_point(a, &[2], 1)],
        ),
    ]));
    let mut decoder = Decoder::new(Labeled::default());
    let decoded = decoder
        .decode(&body, None, &LabelOptions::default(), &LIMITS)
        .unwrap();
    let handles: Vec<usize> = decoded
        .view_metrics
        .iter()
        .flat_map(|metric| metric.series.iter().map(|series| series.series))
        .collect();
    assert_eq!(handles, [0, 0]);
    assert_eq!(decoder.builder.series.len(), 1);
    // The collector's next request: the decoder still has the series, so
    // it is not translated or interned again.
    let again = decoder
        .decode(&body, None, &LabelOptions::default(), &LIMITS)
        .unwrap();
    assert_eq!(again.view_metrics[0].series[0].series, 0);
    assert_eq!(decoder.builder.series.len(), 1);
    assert_eq!(
        decoder.builder.series[0],
        [
            ("__name__".to_string(), "data".to_string()),
            ("job".to_string(), "api-gateway".to_string()),
            ("region".to_string(), "a".to_string()),
        ]
    );
}
