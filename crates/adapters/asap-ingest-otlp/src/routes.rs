//! `POST /v1/metrics` and OTLP over gRPC: a request decoded with the
//! ingest engine's [`InterningSampleBuilder`], its collector view metrics
//! and its samples handed to the installed ingest engine.

use std::cell::RefCell;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use asap_ingest_engine::{IngestError, InstalledPrecompute};
use asap_ingest_engine::{InterningSampleBuilder, RawSample, Series};
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::Router;

use crate::{Decoded, Decoder, Encoding, LabelOptions, Limits};

/// What the OTLP routes need: the installed ingest engine, the request
/// limits, and how resource attributes become labels.
struct OtlpState {
    ingest: InstalledPrecompute,
    limits: Limits,
    label_options: LabelOptions,
}

/// Where an OTLP/HTTP exporter posts its metrics.
pub const METRICS_PATH: &str = "/v1/metrics";

/// `POST /v1/metrics` over `ingest`, within `limits`, OTLP resource
/// attributes labelled by `label_options`.
pub fn router(ingest: InstalledPrecompute, limits: Limits, label_options: LabelOptions) -> Router {
    let body_limit = DefaultBodyLimit::max(limits.max_compressed_bytes);
    Router::new()
        .route(METRICS_PATH, post(write_otlp).layer(body_limit))
        .with_state(Arc::new(OtlpState {
            ingest,
            limits,
            label_options,
        }))
}

/// `POST /v1/metrics`: an OTLP/HTTP metrics body (protobuf, gzip when its
/// `Content-Encoding` says so), each data point ingested as a sample, or,
/// under a collector view's metric, staged as that view's state
/// ([`asap_ingest_engine::CollectorViewMetric`]). Replies as OTLP/HTTP asks: 200 with
/// an `ExportMetricsServiceResponse` once the engine has the samples and
/// states, its `partial_success` counting the points rejected (sums with
/// DELTA temporality, states failing a check, samples breaking their
/// metric's declared sign); 400 for a malformed body or view identity, 413
/// past the compressed size limit, 415 for OTLP/JSON, which is
/// not decoded, and 503 or 500 as Remote Write, each with a
/// `google.rpc.Status` body, encoded as the request was.
async fn write_otlp(
    State(state): State<Arc<OtlpState>>,
    headers: HeaderMap,
    body: axum::body::Body,
) -> Response {
    let header_text = |name| headers.get(name).and_then(|value| value.to_str().ok());
    let encoding = Encoding::of_content_type(header_text(header::CONTENT_TYPE));
    let failed = |status: StatusCode, message: &str| {
        (
            status,
            [(header::CONTENT_TYPE, encoding.content_type())],
            crate::status_body(encoding, message),
        )
            .into_response()
    };
    if encoding == Encoding::Json {
        return failed(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "OTLP/JSON is not supported: send application/x-protobuf",
        );
    }
    let mut buffer = BodyBuffer::take();
    let length = header_text(header::CONTENT_LENGTH).and_then(|length| length.parse().ok());
    if let Err((status, message)) = buffer
        .read(body, length, state.limits.max_compressed_bytes)
        .await
    {
        return (status, message).into_response();
    }
    let decoded = match decode(&state, &buffer.bytes, header_text(header::CONTENT_ENCODING)) {
        Ok(decoded) => decoded,
        Err((status, message)) => return failed(status, &message),
    };
    drop(buffer);
    match ingest(&state, decoded).await {
        Ok(reply) => ([(header::CONTENT_TYPE, encoding.content_type())], reply).into_response(),
        Err((status, message)) => failed(status, &message),
    }
}

/// OTLP over gRPC (`MetricsService/Export`, [`serve_grpc`]): the
/// request's message, decoded (gunzipped within the decompressed size
/// limit) and ingested as a `/v1/metrics` body, with the
/// same reply; a refusal's HTTP status becomes the gRPC code OTLP/gRPC
/// asks for (400: `InvalidArgument`; 503: `Unavailable`, which senders
/// retry; 500: `Internal`).
#[tonic::async_trait]
impl crate::grpc::ExportMetrics for OtlpState {
    async fn export(&self, message: Bytes, gzip: bool) -> Result<Vec<u8>, tonic::Status> {
        let refused = |(status, message): (StatusCode, String)| match status {
            StatusCode::BAD_REQUEST => tonic::Status::invalid_argument(message),
            StatusCode::SERVICE_UNAVAILABLE => tonic::Status::unavailable(message),
            _ => tonic::Status::internal(message),
        };
        let content_encoding = gzip.then_some("gzip");
        let decoded = decode(self, &message, content_encoding).map_err(refused)?;
        drop(message);
        ingest(self, decoded).await.map_err(refused)
    }
}

/// Serves OTLP over gRPC on `listener` (port 4317 by convention) over
/// `ingest`, as [`router`] serves `/v1/metrics`, until the server fails,
/// or until `shutdown` completes and the requests in flight are answered.
/// A message over the compressed size limit, as sent, is refused with `ResourceExhausted`; one that gunzips past its
/// decompressed size limit with `InvalidArgument` (`/v1/metrics`: 413 and
/// 400).
pub async fn serve_grpc(
    ingest: InstalledPrecompute,
    limits: Limits,
    label_options: LabelOptions,
    listener: tokio::net::TcpListener,
    shutdown: impl std::future::Future<Output = ()>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let max_message_bytes = limits.max_compressed_bytes;
    let state = Arc::new(OtlpState {
        ingest,
        limits,
        label_options,
    });
    let incoming = tonic::transport::server::TcpIncoming::from_listener(listener, true, None)?;
    tonic::transport::Server::builder()
        .add_service(crate::grpc::MetricsServiceServer::new(
            state,
            max_message_bytes,
        ))
        .serve_with_incoming_shutdown(incoming, shutdown)
        .await?;
    Ok(())
}

/// Answers every gRPC request on `listener` with `Unavailable` and what
/// `message` returns then, which OTLP senders retry, until the server fails, or until
/// `shutdown` completes and the requests in flight are answered: for a
/// server that cannot ingest yet, before [`serve_grpc`] on the same port.
pub async fn refuse_grpc(
    message: impl Fn() -> &'static str + Clone + Send + Sync + 'static,
    listener: tokio::net::TcpListener,
    shutdown: impl std::future::Future<Output = ()>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let refused = move || {
        let status = tonic::Status::unavailable(message());
        async move { status.into_http() }
    };
    let incoming = tonic::transport::server::TcpIncoming::from_listener(listener, true, None)?;
    tonic::transport::Server::builder()
        .add_routes(Router::new().fallback(refused).into())
        .serve_with_incoming_shutdown(incoming, shutdown)
        .await?;
    Ok(())
}

/// The samples and collector view metrics of an OTLP metrics body
/// (`Decoder::decode`), each point's series interned, within `limits`'
/// decompressed size and point limits, with the points it rejected and
/// dropped. `content_encoding` is the request's `Content-Encoding`.
/// `Err` with why the body is refused. Each thread keeps its own decoder.
pub fn decode_samples(
    body: &[u8],
    content_encoding: Option<&str>,
    options: &LabelOptions,
    limits: &Limits,
) -> Result<Decoded<RawSample, &'static Series>, crate::OtlpError> {
    thread_local! {
        static DECODER: RefCell<Decoder<InterningSampleBuilder>> = RefCell::new(Decoder::new(InterningSampleBuilder));
    }
    DECODER.with(|decoder| {
        decoder
            .borrow_mut()
            .decode(body, content_encoding, options, limits)
    })
}

/// An OTLP body decoded ([`decode_samples`]), or 400 with why it does not
/// decode.
fn decode(
    state: &OtlpState,
    body: &[u8],
    content_encoding: Option<&str>,
) -> Result<Decoded<RawSample, &'static Series>, (StatusCode, String)> {
    let timer = asap_self_instrumentation::Timer::start();
    let decoded = decode_samples(body, content_encoding, &state.label_options, &state.limits)
        .map_err(|error| (StatusCode::BAD_REQUEST, error.to_string()))?;
    state.ingest.metrics().otlp_decode.record(timer);
    Ok(decoded)
}

/// Hands a decoded OTLP request to the engine: its collector view metrics,
/// then its samples. `Ok` with the `ExportMetricsServiceResponse` once the
/// engine has them, its `partial_success` counting the points rejected
/// (sums with DELTA temporality, states failing a check, samples breaking
/// their metric's declared sign); `Err` with 400 for a malformed view
/// identity, or 503 or 500 as Remote Write is refused.
async fn ingest(
    state: &OtlpState,
    mut request: Decoded<RawSample, &'static Series>,
) -> Result<Vec<u8>, (StatusCode, String)> {
    let decode_rejected_points = request.rejected_points();
    let mut rejected_points = decode_rejected_points;
    let mut message = request.rejection_message();
    let mut add_rejected = |points: u64, reason: String| {
        rejected_points += points;
        message = Some(match message.take() {
            Some(earlier) => format!("{earlier}; {reason}"),
            None => reason,
        });
    };
    // Before the samples: a request refused for them (503) is retried
    // whole, and its states are then duplicates, which are ignored; the
    // other way round, a request refused for its states would ingest its
    // samples twice.
    let view_metrics = std::mem::take(&mut request.view_metrics);
    if !view_metrics.is_empty() {
        let report = state
            .ingest
            .ingest_collector_states(view_metrics)
            .await
            .map_err(|error| refusal(error, "OTLP collector states"))?;
        if report.rejected_total() > 0 {
            add_rejected(
                report.rejected_total(),
                format!(
                    "{} collector view states were rejected: {:?}",
                    report.rejected_total(),
                    report.rejected
                ),
            );
        }
    }
    if !request.samples.is_empty() {
        // Counted per sample, not per data point: a histogram point gives
        // several samples (`_sum`, `_count`, buckets).
        let violations = state
            .ingest
            .try_ingest(request.samples)
            .map_err(|error| refusal(error, "OTLP"))?;
        if let Some(violations) = violations {
            add_rejected(violations.sample_count, violations.to_string());
        }
    }
    let reply = crate::export_response_body(rejected_points, message.as_deref());
    // Counted once the request is accepted, so a retried 503 counts once.
    state
        .ingest
        .metrics()
        .otlp_rejected_points
        .fetch_add(decode_rejected_points, Ordering::Relaxed);
    Ok(reply)
}

/// The HTTP status and reason of a request the ingest engine refused, as
/// OTLP/HTTP asks: 503 while it is busy or shutting down (senders retry),
/// 400 for a malformed collector view identity, 500 once it has stopped.
/// OTLP over gRPC maps each to its code (`export`).
fn refusal(error: IngestError, what: &str) -> (StatusCode, String) {
    match error {
        IngestError::Busy | IngestError::ShuttingDown => {
            (StatusCode::SERVICE_UNAVAILABLE, error.to_string())
        }
        IngestError::ViewIdentity(_) => (StatusCode::BAD_REQUEST, error.to_string()),
        IngestError::Stopped => {
            tracing::error!("{what} refused: the engine has stopped");
            (StatusCode::INTERNAL_SERVER_ERROR, error.to_string())
        }
    }
}

/// A request body read into a buffer kept between requests: each body is
/// copied once into memory already resident, rather than collected into a
/// new allocation whose pages fault in on every request (about a tenth of
/// the OTLP threads' CPU at 100k samples/s). Dropping it returns the
/// buffer, unless it grew past what a decoder keeps.
struct BodyBuffer {
    bytes: Vec<u8>,
}

impl BodyBuffer {
    /// The most buffers kept, about as many as requests in flight.
    const KEPT: usize = 16;

    fn pool() -> &'static std::sync::Mutex<Vec<Vec<u8>>> {
        static POOL: std::sync::Mutex<Vec<Vec<u8>>> = std::sync::Mutex::new(Vec::new());
        &POOL
    }

    fn take() -> Self {
        let bytes = Self::pool()
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .pop()
            .unwrap_or_default();
        Self { bytes }
    }

    /// Reads `body` (of `length` bytes, when the request says) into the
    /// buffer: 413 past `max_bytes`, as the body limit of the other write
    /// routes answers, and 400 when the body cannot be read.
    async fn read(
        &mut self,
        mut body: axum::body::Body,
        length: Option<usize>,
        max_bytes: usize,
    ) -> Result<(), (StatusCode, &'static str)> {
        use http_body_util::BodyExt;
        // The texts axum's body extractor answers with.
        const TOO_LARGE: (StatusCode, &str) = (
            StatusCode::PAYLOAD_TOO_LARGE,
            "Failed to buffer the request body: length limit exceeded",
        );
        self.bytes.clear();
        if let Some(length) = length {
            if length > max_bytes {
                return Err(TOO_LARGE);
            }
            self.bytes.reserve(length);
        }
        while let Some(frame) = body.frame().await {
            let frame = frame
                .map_err(|_| (StatusCode::BAD_REQUEST, "Failed to buffer the request body"))?;
            if let Ok(data) = frame.into_data() {
                if self.bytes.len() + data.len() > max_bytes {
                    return Err(TOO_LARGE);
                }
                self.bytes.extend_from_slice(&data);
            }
        }
        Ok(())
    }
}

impl Drop for BodyBuffer {
    fn drop(&mut self) {
        if self.bytes.capacity() > asap_ingest_prometheus_remote_write::KEPT_DECOMPRESSED_BYTES {
            return;
        }
        let mut pool = Self::pool().lock().unwrap_or_else(|e| e.into_inner());
        if pool.len() < Self::KEPT {
            pool.push(std::mem::take(&mut self.bytes));
        }
    }
}
