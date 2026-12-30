//! Collector-state OTLP decode memory, in process: decodes one request of
//! the demo's shape (6 views, each with the same 10,000 series, one state
//! per series, 200 state bytes) as the OTLP handler does, until each state
//! has its interned series, and prints the peak heap above the start and
//! the time per request. The request is decoded twice first, so the series
//! are interned and the thread's decoder warm, as in a running data plane.
//!
//! `cargo run --release -p asap-data-plane-server --example collector_state_decode_bench`

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use asap_ingest_otlp::proto::collector::metrics::v1::ExportMetricsServiceRequest;
use asap_ingest_otlp::proto::common::v1::{any_value, AnyValue, KeyValue};
use asap_ingest_otlp::proto::metrics::v1::{
    metric::Data, Metric, ResourceMetrics, ScopeMetrics, Summary, SummaryDataPoint,
};

/// Counts the heap allocated and its peak.
struct Counting;

static ALLOCATED: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let now = ALLOCATED.fetch_add(layout.size(), Ordering::Relaxed) + layout.size();
        PEAK.fetch_max(now, Ordering::Relaxed);
        System.alloc(layout)
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        ALLOCATED.fetch_sub(layout.size(), Ordering::Relaxed);
        System.dealloc(ptr, layout)
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

const VIEWS: usize = 6;
const SERIES: usize = 10_000;
const WIDTH_MS: u64 = 5_000;
const END_MS: u64 = 1_700_000_000_000;

fn text(key: &str, value: &str) -> KeyValue {
    KeyValue {
        key: key.into(),
        value: Some(AnyValue {
            value: Some(any_value::Value::StringValue(value.into())),
        }),
    }
}

/// One OTLP request holding one window's state of every series of every
/// view, as a collector sends it.
fn request() -> Vec<u8> {
    let state = asap_collector_contract::state_sequence::frame_sequence(0, &[0x41; 200]);
    let metrics = (0..VIEWS)
        .map(|node| Metric {
            name: format!("data.asap_view.{node}"),
            metadata: vec![
                text("asap.plan_id", "p1"),
                text("asap.node_id", &node.to_string()),
                text(
                    "asap.view_state_key",
                    &format!(
                        r#"{{"definition_id":"{node:032x}","window":{{"tumbling":{{"width_ms":5000}}}},"logical_properties":{{"parameters":{{"DDSketch":{{"alpha":0.05}}}}}}}}"#
                    ),
                ),
                text("asap.view_selection", r#"[{"columns":[]}]"#),
                text("asap.collector_instance_id", "7"),
            ],
            data: Some(Data::Summary(Summary {
                data_points: (0..SERIES)
                    .map(|i| SummaryDataPoint {
                        attributes: vec![
                            text("instance", &format!("i{i}")),
                            text("job", &format!("job{}", i % 16)),
                            text("region", &format!("r{}", i % 4)),
                            text("service", &format!("s{}", i % 8)),
                            KeyValue {
                                key: "asap.state".into(),
                                value: Some(AnyValue {
                                    value: Some(any_value::Value::BytesValue(state.clone())),
                                }),
                            },
                        ],
                        start_time_unix_nano: (END_MS - WIDTH_MS) * 1_000_000,
                        time_unix_nano: END_MS * 1_000_000,
                        count: 1,
                        ..Default::default()
                    })
                    .collect(),
            })),
            ..Default::default()
        })
        .collect();
    prost::Message::encode_to_vec(&ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            scope_metrics: vec![ScopeMetrics {
                metrics,
                ..Default::default()
            }],
            ..Default::default()
        }],
    })
}

/// Decodes `body` until each state has its interned series; the number
/// of states.
fn decode(body: &[u8]) -> usize {
    let limits = asap_ingest_otlp::Limits {
        max_compressed_bytes: usize::MAX,
        max_decompressed_bytes: 1 << 30,
        max_points: 1 << 24,
    };
    let decoded = asap_ingest_otlp::decode_samples(
        body,
        None,
        &asap_ingest_engine::InterningSampleBuilder::default(),
        &asap_ingest_otlp::LabelOptions::default(),
        &limits,
    )
    .unwrap();
    asap_ingest_engine::test_support::view_states_of(decoded.view_metrics)
        .unwrap()
        .views
        .iter()
        .flat_map(|view| &view.series)
        .map(|series| {
            std::hint::black_box(series.series);
            series.states.len()
        })
        .sum()
}

fn main() {
    let body = request();
    for _ in 0..2 {
        assert_eq!(decode(&body), VIEWS * SERIES);
    }
    let start = ALLOCATED.load(Ordering::Relaxed);
    PEAK.store(start, Ordering::Relaxed);
    let timer = Instant::now();
    decode(&body);
    let elapsed = timer.elapsed();
    let peak = PEAK.load(Ordering::Relaxed) - start;
    println!(
        "collector-state decode, {VIEWS} views x {SERIES} series ({} body bytes): \
         peak heap {:.1} MB above the start, {:.1} ms",
        body.len(),
        peak as f64 / 1e6,
        elapsed.as_secs_f64() * 1e3
    );
}
