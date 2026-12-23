//! Backend data plane: receives Prometheus Remote Write samples (and
//! VictoriaMetrics Remote Write and OTLP) and serves the Prometheus and
//! ClickHouse query APIs for an installed plan (and, when its server is
//! given, the Elasticsearch query APIs).
//!
//! The protocols are adapters: `prometheus_remote_write`,
//! `victoriametrics_remote_write` and `otlp` decode ingest requests
//! ([`remote_write`] interns their series into the store), and
//! `prometheus_http`, `clickhouse_http` and `elastic_http` read query
//! requests, write responses and send what the plan does not answer to
//! their protocol's server.
//!
//! The installed plan is ASAPPlanner's `InstallablePlan`: one selected
//! physical ASAP DAG. The ingest engine's ingest shards store the raw
//! samples its `Scan`s read and its precompute pool refreshes the
//! materialized views in ingestion runs ([`ingest_engine`]); the query
//! engine's worker threads answer the plan's instant and range queries
//! with query runs ([`query_engine`]), all through the Planner's executor. The
//! HTTP routes run queries through the [`dispatcher`]: every other query,
//! and any planned query the plan cannot answer, is forwarded to
//! Prometheus (or refused with `--no-forward`).
//!
//! Forward mode (`--raw-store-url`, [`raw_forward`]): every accepted Remote
//! Write request is also delivered to a raw store (VictoriaMetrics), which
//! then answers every query the plan does not and every other API path
//! (labels, series, metadata), proxied with `x-asap-execution: forwarded`.

pub mod collector_views_file;
pub mod declared_signs;
mod dispatcher;
pub mod engine;
mod installer;
mod metrics_endpoint;
pub mod raw_forward;
pub mod remote_write;
mod sql_window;
#[cfg(test)]
mod test_support;

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, OriginalUri, RawQuery, State};
use axum::http::{header, HeaderMap, HeaderValue, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router;
use clickhouse_http::fallback::ClickHouseHttpFallback;
use common::{FallbackClient, QueryRequest, QueryResult};
use declared_signs::{SignCheck, SignViolations};
use dispatcher::{Fallback, NotAnswerableReason};
use engine::{EngineHandle, EngineOptions};
use ingest_engine::engine::IngestError;
use prometheus_http::fallback::PrometheusHttpFallback;
use prometheus_http::{InstantQuery, RangeQuery};
use query_engine::Unanswered;

/// Response header naming what answered a query: `plan` or `forwarded`, or
/// `refused` when `--no-forward` refused to forward it.
pub const EXECUTION_HEADER: &str = "x-asap-execution";
/// Response header of a forwarded planned query: why the plan did not answer.
pub(crate) const FORWARD_REASON_HEADER: &str = "x-asap-forward-reason";

/// How long a forwarded query may take by default, matching Prometheus's
/// default `--query.timeout` of two minutes.
pub const DEFAULT_FORWARD_TIMEOUT: Duration = Duration::from_secs(120);

pub struct DataPlane {
    /// The installed plan's queries, in root order.
    pub queries: Vec<String>,
    pub engine: EngineHandle,
    pub limits: prometheus_remote_write::Limits,
    /// How OTLP resource attributes become labels (`/v1/metrics`).
    otlp_label_options: otlp::LabelOptions,
    /// Never forward a query to Prometheus: a query the plan cannot answer
    /// gets an error with the reason ([`EngineOptions::no_forward`]).
    pub no_forward: bool,
    /// The Prometheus that answers forwarded queries (the raw store in
    /// forward mode).
    fallback: PrometheusHttpFallback,
    /// Forward mode: delivers accepted Remote Write bodies to the raw store,
    /// which also answers what the plan does not. `None`: off.
    pub raw_forward: Option<raw_forward::RawForwarder>,
    /// The ClickHouse server that answers the `/clickhouse/query` queries
    /// the plan does not; `None`: they are refused.
    clickhouse_fallback: Option<ClickHouseFallback>,
    /// The Elasticsearch server that answers `/_sql` and `/_search`;
    /// `None`: the routes are not served.
    elastic_fallback: Option<Arc<dyn FallbackClient>>,
}

impl DataPlane {
    /// Installs the plan file `plan_json` (an `asap_planner::InstallablePlan`)
    /// with [`EngineOptions::default`], except that windows close
    /// `allowed_lateness_ms` after the newest sample passes them.
    pub fn new(
        plan_json: String,
        prometheus_url: String,
        allowed_lateness_ms: u64,
    ) -> anyhow::Result<Self> {
        let mut options = EngineOptions::default();
        options.ingestion.allowed_lateness_ms = allowed_lateness_ms;
        Self::with_options(plan_json, prometheus_url, options)
    }

    /// Installs the plan serialized in `plan_json` with `options`.
    pub fn with_options(
        plan_json: String,
        prometheus_url: String,
        options: EngineOptions,
    ) -> anyhow::Result<Self> {
        let no_forward = options.no_forward;
        let (engine, queries) = EngineHandle::spawn(plan_json, options)?;
        Ok(Self {
            no_forward,
            queries,
            engine,
            limits: prometheus_remote_write::Limits::default(),
            otlp_label_options: otlp::LabelOptions::default(),
            fallback: PrometheusHttpFallback::new(&prometheus_url, DEFAULT_FORWARD_TIMEOUT),
            raw_forward: None,
            clickhouse_fallback: None,
            elastic_fallback: None,
        })
    }

    /// Forwards every `/clickhouse/query` query the plan does not answer
    /// to `fallback`, a query received by `GET` sent by `GET`. Refused with
    /// `--no-forward`, which forbids forwarding.
    pub fn with_clickhouse_fallback(
        mut self,
        fallback: ClickHouseHttpFallback,
    ) -> anyhow::Result<Self> {
        if self.no_forward {
            anyhow::bail!(
                "--clickhouse-url forwards unplanned queries, which --no-forward refuses"
            );
        }
        self.clickhouse_fallback = Some(ClickHouseFallback {
            get: Arc::new(fallback.by_get()),
            post: Arc::new(fallback),
        });
        Ok(self)
    }

    /// Serves Elasticsearch's query routes, `/_sql` and `/_search`,
    /// forwarding every query the plan does not answer to `fallback`.
    /// Refused with `--no-forward`, which forbids forwarding.
    pub fn with_elastic_fallback(
        mut self,
        fallback: impl FallbackClient + 'static,
    ) -> anyhow::Result<Self> {
        if self.no_forward {
            anyhow::bail!("--elastic-url forwards unplanned queries, which --no-forward refuses");
        }
        self.elastic_fallback = Some(Arc::new(fallback));
        Ok(self)
    }

    /// Turns forward mode on: accepted Remote Write bodies are delivered to
    /// the raw store at `options.url`, and queries the plan does not answer,
    /// as well as any other path, are proxied to it (in place of the
    /// Prometheus URL). Refused with `--no-forward`, which forbids proxying.
    pub fn with_raw_forward(
        mut self,
        options: raw_forward::RawForwardOptions,
    ) -> anyhow::Result<Self> {
        if self.no_forward {
            anyhow::bail!("--raw-store-url proxies unplanned queries, which --no-forward refuses");
        }
        self.fallback = self.fallback.with_base_url(&options.url);
        self.raw_forward = Some(raw_forward::RawForwarder::start(options)?);
        Ok(self)
    }

    /// Labels OTLP series with the resource attributes `options` promotes
    /// ([`otlp::LabelOptions::from_flag`], with the collector-views file's
    /// list when there is one: [`collector_views_file::otlp_label_options`]).
    pub fn with_otlp_label_options(mut self, options: otlp::LabelOptions) -> Self {
        self.otlp_label_options = options;
        self
    }

    /// Bounds each forwarded query by `timeout`, from sending the request to
    /// reading the whole response (default [`DEFAULT_FORWARD_TIMEOUT`]).
    pub fn with_forward_timeout(mut self, timeout: Duration) -> Self {
        self.fallback = self.fallback.with_timeout(timeout);
        self
    }
}

pub fn router(state: Arc<DataPlane>) -> Router {
    // axum refuses bodies over 2 MB by default; Remote Write allows up to
    // `max_compressed_bytes` and answers larger bodies with 413.
    let write_body_limit = DefaultBodyLimit::max(state.limits.max_compressed_bytes);
    let forward_mode = state.raw_forward.is_some();
    let router = Router::new()
        .route("/api/v1/write", post(write).layer(write_body_limit))
        .route("/api/v1/query", get(query).post(query))
        .route("/api/v1/query_range", get(query_range).post(query_range))
        .route("/api/v1/rqe_query", post(rqe_query))
        .route("/api/v1/status/asap", get(status))
        .route("/metrics", get(metrics))
        .route("/api/v1/precompute/watermark", post(watermark))
        .route("/-/ready", get(ready));
    // Forward mode: any other path (labels, series, metadata, the raw
    // store's UI) is proxied to the raw store. Off: those paths are 404,
    // except the VictoriaMetrics Remote Write and OTLP ingest routes, served
    // only then: forward mode delivers Remote Write bodies alone to the raw
    // store, which would miss their samples.
    let router = if forward_mode {
        router.fallback(proxy)
    } else {
        router
            .route(
                "/api/v1/import",
                post(write_victoriametrics).layer(write_body_limit),
            )
            .route("/v1/metrics", post(write_otlp).layer(write_body_limit))
    };
    // ClickHouse's routes, as ASAPQuery serves them: a planned SQL query
    // is answered from the plan, with or without a ClickHouse server.
    let router = router
        .route(
            "/clickhouse/query",
            get(clickhouse_get).post(clickhouse_post),
        )
        .route("/clickhouse/ping", get(clickhouse_ping));
    // Elasticsearch's query routes, served only with its fallback, so
    // without one the paths are as before (404, or proxied in forward
    // mode).
    let mut router = router.with_state(state.clone());
    if let Some(fallback) = state.elastic_fallback.clone() {
        let route = FallbackRoute {
            plane: state.clone(),
            fallback,
        };
        router = router.merge(
            Router::new()
                .route("/_sql", post(elastic_sql).get(refuse_elastic_get))
                .route("/_search", post(elastic_search).get(refuse_elastic_get))
                .with_state(route),
        );
    }
    router
}

/// The state of one protocol's query routes: the data plane, and the
/// server that answers what the plan does not.
#[derive(Clone)]
struct FallbackRoute {
    plane: Arc<DataPlane>,
    fallback: Arc<dyn FallbackClient>,
}

/// The ClickHouse server's clients: a query received by `GET` is
/// forwarded by `GET`, so ClickHouse applies its own rule for a `GET`
/// (read-only); the others by `POST`.
struct ClickHouseFallback {
    get: Arc<dyn FallbackClient>,
    post: Arc<dyn FallbackClient>,
}

/// `GET /clickhouse/query`: as [`clickhouse_post`], forwarded by `GET`.
async fn clickhouse_get(
    State(plane): State<Arc<DataPlane>>,
    RawQuery(query): RawQuery,
    headers: HeaderMap,
) -> Response {
    let fallback = plane
        .clickhouse_fallback
        .as_ref()
        .map(|fallback| fallback.get.clone());
    clickhouse_query(&plane, fallback, query, headers, Bytes::new()).await
}

/// `POST /clickhouse/query` (ASAPQuery's ClickHouse route): the query
/// ([`clickhouse_http::parse_query`]), received now. Answered from the
/// plan as TabSeparated ([`dispatcher`] matches a planned SQL query
/// whatever absolute time its window is written with), forwarded to
/// ClickHouse with the client's credentials
/// ([`clickhouse_http::credential_headers`], [`answer_or_forward`]), or,
/// without a ClickHouse server, refused (501, the reason as text, as
/// ASAPQuery answers a query it does not support); 400 without a query. A
/// query asking for another format than TabSeparated (`default_format`,
/// `X-ClickHouse-Format`) is not answered from the plan; the format is
/// forwarded.
async fn clickhouse_post(
    State(plane): State<Arc<DataPlane>>,
    RawQuery(query): RawQuery,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let fallback = plane
        .clickhouse_fallback
        .as_ref()
        .map(|fallback| fallback.post.clone());
    clickhouse_query(&plane, fallback, query, headers, body).await
}

/// `GET /clickhouse/ping`: up, as ASAPQuery's ClickHouse adapter answers.
async fn clickhouse_ping() -> Response {
    let body = serde_json::json!({"status": "ok", "adapter": "ClickHouseHTTP", "version": "1.0.0"});
    axum::Json(body).into_response()
}

async fn clickhouse_query(
    plane: &Arc<DataPlane>,
    fallback: Option<Arc<dyn FallbackClient>>,
    query: Option<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let now_ms = ingest_engine::ingestion::wall_clock_ms();
    let header = |name: &str| {
        headers
            .get(name)
            .and_then(|value| value.to_str().ok())
            .map(str::to_string)
    };
    let content_type = header("content-type");
    let request = match clickhouse_http::parse_query(
        query.as_deref(),
        content_type.as_deref(),
        &body,
        now_ms,
    ) {
        Ok(request) => request,
        Err(missing) => return (StatusCode::BAD_REQUEST, missing.to_string()).into_response(),
    };
    let format = clickhouse_http::requested_format(query.as_deref(), header);
    let mut forwarded_headers = clickhouse_http::credential_headers(query.as_deref(), header);
    if let Some(format) = &format {
        forwarded_headers.push(("X-ClickHouse-Format".into(), format.clone()));
    }
    let encode = |result: &QueryResult| {
        let body = clickhouse_http::tab_separated(result).map_err(|e| e.to_string())?;
        let content_type = clickhouse_http::TAB_SEPARATED_CONTENT_TYPE;
        Ok(([(header::CONTENT_TYPE, content_type)], body).into_response())
    };
    let answer = match format {
        Some(format) if !clickhouse_http::is_tab_separated(&format) => Err(format),
        _ => Ok(encode),
    };
    let refuse = |reason: &str| (StatusCode::NOT_IMPLEMENTED, reason.to_string()).into_response();
    answer_or_forward(
        plane,
        fallback,
        &request,
        &forwarded_headers,
        answer,
        refuse,
    )
    .await
}

/// `POST /_sql` (ASAPQuery's Elasticsearch SQL route): the body's `query`,
/// evaluated now ([`elastic_query`]).
async fn elastic_sql(
    State(route): State<FallbackRoute>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    elastic_query(
        &route,
        elastic_http::parse_sql(&body, ingest_engine::ingestion::wall_clock_ms()),
        &headers,
    )
    .await
}

/// `POST /_search` (ASAPQuery's Query DSL route): the body, evaluated now
/// ([`elastic_query`]).
async fn elastic_search(
    State(route): State<FallbackRoute>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    elastic_query(
        &route,
        elastic_http::parse_search(&body, ingest_engine::ingestion::wall_clock_ms()),
        &headers,
    )
    .await
}

/// Answers a parsed Elasticsearch request from the plan as `_search` hits,
/// or forwards it to Elasticsearch with the client's `Authorization`
/// ([`answer_or_forward`]); a body that
/// does not parse is 400 `parsing_exception`.
async fn elastic_query(
    route: &FallbackRoute,
    parsed: Result<QueryRequest, elastic_http::BadRequestBody>,
    headers: &HeaderMap,
) -> Response {
    let request = match parsed {
        Ok(request) => request,
        Err(bad) => {
            return (StatusCode::BAD_REQUEST, axum::Json(bad.error_body())).into_response();
        }
    };
    let authorization: Vec<(String, String)> = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .map(|value| (header::AUTHORIZATION.to_string(), value.to_string()))
        .into_iter()
        .collect();
    let fallback = Some(route.fallback.clone());
    let encode = |result: &QueryResult| {
        let body = elastic_http::search_response(result).map_err(|e| e.to_string())?;
        Ok(axum::Json(body).into_response())
    };
    answer_or_forward(
        &route.plane,
        fallback,
        &request,
        &authorization,
        Ok::<_, String>(encode),
        not_answered,
    )
    .await
}

/// `GET /_sql` or `/_search`: 400 `illegal_argument_exception`;
/// Elasticsearch queries are posted as JSON.
async fn refuse_elastic_get() -> Response {
    let body = elastic_http::get_refused_body();
    (StatusCode::BAD_REQUEST, axum::Json(body)).into_response()
}

/// Answers `request` from the plan through the dispatcher, written by
/// `encode` (`x-asap-execution: plan`; 501 with the reason when the
/// protocol cannot express the result), unless `encode` is the format the
/// client asked for that the plan's answers are not written in. Otherwise
/// sends it to `fallback` with `forwarded_headers` (the client's
/// credentials) and answers with the server's status, `Content-Type` and
/// body (`x-asap-execution: forwarded`, and `x-asap-forward-reason` for a
/// planned query the plan did not answer); 502 with the reason when the
/// server cannot be reached or its response cannot be read. Without a
/// fallback, or under `--no-forward`, the query is refused with the
/// reason, written by `refuse` (`x-asap-execution: refused`).
async fn answer_or_forward(
    plane: &DataPlane,
    fallback: Option<Arc<dyn FallbackClient>>,
    request: &QueryRequest,
    forwarded_headers: &[(String, String)],
    encode: Result<impl FnOnce(&QueryResult) -> Result<Response, String>, String>,
    refuse: impl FnOnce(&str) -> Response,
) -> Response {
    let dispatched = match encode {
        Ok(encode) => plane
            .engine
            .dispatcher()
            .dispatch(request)
            .await
            .map(|result| (result, encode)),
        Err(format) => Err(NotAnswerableReason::Format(format)),
    };
    let reason = match dispatched {
        Ok((result, encode)) => {
            return match encode(&result) {
                Ok(mut response) => {
                    response
                        .headers_mut()
                        .insert(EXECUTION_HEADER, HeaderValue::from_static("plan"));
                    response
                }
                Err(reason) => (StatusCode::NOT_IMPLEMENTED, reason).into_response(),
            };
        }
        Err(reason) => reason,
    };
    let no_forward = plane.no_forward || fallback.is_none();
    let decision = Fallback::new(reason, &request.query, no_forward);
    let (Fallback::Forward { reason }, Some(fallback)) = (&decision, fallback) else {
        let reason = match decision {
            Fallback::Refuse { reason } => reason,
            Fallback::Forward { reason } => reason.unwrap_or_default(),
        };
        let mut response = refuse(&reason);
        response
            .headers_mut()
            .insert(EXECUTION_HEADER, HeaderValue::from_static("refused"));
        return response;
    };
    let reason = reason.clone();
    let upstream = match fallback.execute(request, forwarded_headers).await {
        Ok(upstream) => upstream,
        Err(error) => return (StatusCode::BAD_GATEWAY, error.message).into_response(),
    };
    let status = StatusCode::from_u16(upstream.status_code).unwrap_or(StatusCode::BAD_GATEWAY);
    let mut response = (status, upstream.body).into_response();
    if let Ok(content_type) = HeaderValue::from_str(&upstream.content_type) {
        response
            .headers_mut()
            .insert(header::CONTENT_TYPE, content_type);
    }
    response
        .headers_mut()
        .insert(EXECUTION_HEADER, HeaderValue::from_static("forwarded"));
    with_forward_reason(response, reason)
}

/// Forward mode: proxies a request the data plane does not serve to the raw
/// store, with `x-asap-execution: forwarded`.
async fn proxy(
    state: State<Arc<DataPlane>>,
    method: Method,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    forward_path(
        state,
        uri.path(),
        method,
        RawQuery(uri.query().map(str::to_string)),
        headers,
        body,
    )
    .await
}

async fn write(State(state): State<Arc<DataPlane>>, body: Bytes) -> Response {
    let timer = self_instrumentation::Timer::start();
    match remote_write::decode_samples(&body, &state.limits) {
        Ok(samples) => {
            state.engine.metrics().remote_write_decode.record(timer);
            if samples.is_empty() {
                return StatusCode::NO_CONTENT.into_response();
            }
            // Forward mode: room in the raw store's queue first, so a refused
            // request reaches neither store and a retry duplicates nothing.
            let reservation = match &state.raw_forward {
                Some(forwarder) => match forwarder.reserve(body.len() as u64) {
                    Some(reservation) => Some(reservation),
                    None => {
                        return (
                            StatusCode::SERVICE_UNAVAILABLE,
                            "the raw store's forward queue is full",
                        )
                            .into_response()
                    }
                },
                None => None,
            };
            let violations = match ingest(&state, samples, "Remote Write") {
                Ok(violations) => violations,
                Err(refused) => return refused.into_response(),
            };
            // The raw store gets the whole body, refused samples too, so
            // forwarded answers read them: it assumes no sign, and the
            // sender does not retry a 400, so dropping the body would lose
            // its other samples.
            if let Some(reservation) = reservation {
                reservation.commit(body);
            }
            write_reply(violations)
        }
        Err(error) => (StatusCode::BAD_REQUEST, error.to_string()).into_response(),
    }
}

/// `POST /api/v1/import`: a VictoriaMetrics Remote Write body (the Remote
/// Write protobuf, zstd-compressed), ingested as `/api/v1/write` ingests a
/// Prometheus one; 204 once the engine has it. Not served in forward mode
/// (see [`router`]).
async fn write_victoriametrics(State(state): State<Arc<DataPlane>>, body: Bytes) -> Response {
    let samples = match remote_write::decode_victoriametrics_samples(&body, &state.limits) {
        Ok(samples) => samples,
        Err(error) => return (StatusCode::BAD_REQUEST, error.to_string()).into_response(),
    };
    if samples.is_empty() {
        return StatusCode::NO_CONTENT.into_response();
    }
    match ingest(&state, samples, "VictoriaMetrics Remote Write") {
        Ok(violations) => write_reply(violations),
        Err(refused) => refused.into_response(),
    }
}

/// A Remote Write reply once the engine has the request's samples: 204, or
/// 400 naming the samples refused for breaking their metric's declared
/// sign, the request's other samples stored: a partial write, as Remote
/// Write 2.0 lets a receiver answer, which the sender does not retry
/// (Remote Write 1.0 receivers, Prometheus's among them, roll the whole
/// request back on a 400 instead).
fn write_reply(violations: Option<SignViolations>) -> Response {
    match violations {
        None => StatusCode::NO_CONTENT.into_response(),
        Some(violations) => (StatusCode::BAD_REQUEST, violations.to_string()).into_response(),
    }
}

/// `POST /v1/metrics`: an OTLP/HTTP metrics body (protobuf, gzip when its
/// `Content-Encoding` says so), each data point ingested as a sample, or,
/// under a collector view's metric, staged as that view's state
/// ([`otlp`], [`ingest_engine::collector`]). Replies as OTLP/HTTP asks: 200 with
/// an `ExportMetricsServiceResponse` once the engine has the samples and
/// states, its `partial_success` counting the points rejected (sums with
/// DELTA temporality, states failing a check, samples breaking their
/// metric's declared sign); 400 for a malformed body or
/// view identity, 415 for OTLP/JSON, which is not
/// decoded, and 503 or 500 as Remote Write, each with a `google.rpc.Status`
/// body, encoded as the request was. Not served in forward mode (see
/// [`router`]).
async fn write_otlp(
    State(state): State<Arc<DataPlane>>,
    headers: HeaderMap,
    body: axum::body::Body,
) -> Response {
    let header_text = |name| headers.get(name).and_then(|value| value.to_str().ok());
    let encoding = otlp::Encoding::of_content_type(header_text(header::CONTENT_TYPE));
    let failed = |status: StatusCode, message: &str| {
        (
            status,
            [(header::CONTENT_TYPE, encoding.content_type())],
            otlp::status_body(encoding, message),
        )
            .into_response()
    };
    if encoding == otlp::Encoding::Json {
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
    let decoded = match decode_otlp(&state, &buffer.bytes, header_text(header::CONTENT_ENCODING)) {
        Ok(decoded) => decoded,
        Err((status, message)) => return failed(status, &message),
    };
    drop(buffer);
    match ingest_otlp(&state, decoded).await {
        Ok(reply) => ([(header::CONTENT_TYPE, encoding.content_type())], reply).into_response(),
        Err((status, message)) => failed(status, &message),
    }
}

/// OTLP over gRPC (`MetricsService/Export`, [`serve_otlp_grpc`]): the
/// request's message, decoded (gunzipped within Remote Write's
/// decompressed size limit) and ingested as a `/v1/metrics` body, with the
/// same reply; a refusal's HTTP status becomes the gRPC code OTLP/gRPC
/// asks for (400: `InvalidArgument`; 503: `Unavailable`, which senders
/// retry; 500: `Internal`).
#[tonic::async_trait]
impl otlp::grpc::ExportMetrics for DataPlane {
    async fn export(&self, message: Bytes, gzip: bool) -> Result<Vec<u8>, tonic::Status> {
        let refused = |(status, message): (StatusCode, String)| match status {
            StatusCode::BAD_REQUEST => tonic::Status::invalid_argument(message),
            StatusCode::SERVICE_UNAVAILABLE => tonic::Status::unavailable(message),
            _ => tonic::Status::internal(message),
        };
        let content_encoding = gzip.then_some("gzip");
        let decoded = decode_otlp(self, &message, content_encoding).map_err(refused)?;
        drop(message);
        ingest_otlp(self, decoded).await.map_err(refused)
    }
}

/// Serves OTLP over gRPC on `listener` (port 4317 by convention) until the
/// server fails, or until `shutdown` completes and the requests in flight
/// are answered: each export ingested as `/v1/metrics` ingests its body. A
/// message over Remote Write's compressed size limit, as sent, is refused
/// with `ResourceExhausted`; one that gunzips past its decompressed size
/// limit with `InvalidArgument` (`/v1/metrics`: 413 and 400). Not for
/// forward mode, which does not serve `/v1/metrics` either.
pub async fn serve_otlp_grpc(
    state: Arc<DataPlane>,
    listener: tokio::net::TcpListener,
    shutdown: impl std::future::Future<Output = ()>,
) -> anyhow::Result<()> {
    let max_message_bytes = state.limits.max_compressed_bytes;
    let incoming = tonic::transport::server::TcpIncoming::from_listener(listener, true, None)
        .map_err(|error| anyhow::anyhow!(error))?;
    tonic::transport::Server::builder()
        .add_service(otlp::grpc::MetricsServiceServer::new(
            state,
            max_message_bytes,
        ))
        .serve_with_incoming_shutdown(incoming, shutdown)
        .await?;
    Ok(())
}

/// An OTLP body's samples and collector view states
/// ([`remote_write::decode_otlp_samples`]), or 400 with why it does not
/// decode.
fn decode_otlp(
    state: &DataPlane,
    body: &[u8],
    content_encoding: Option<&str>,
) -> Result<remote_write::OtlpDecoded, (StatusCode, String)> {
    let timer = self_instrumentation::Timer::start();
    let decoded = remote_write::decode_otlp_samples(
        body,
        content_encoding,
        &state.otlp_label_options,
        &state.limits,
    )
    .map_err(|error| (StatusCode::BAD_REQUEST, error))?;
    state.engine.metrics().otlp_decode.record(timer);
    Ok(decoded)
}

/// Hands a decoded OTLP request to the engine: its collector view states,
/// then its samples. `Ok` with the `ExportMetricsServiceResponse` once the
/// engine has them, its `partial_success` counting the points rejected
/// (sums with DELTA temporality, states failing a check, samples breaking
/// their metric's declared sign); `Err` with 503 or 500 as Remote Write is
/// refused.
async fn ingest_otlp(
    state: &DataPlane,
    decoded: remote_write::OtlpDecoded,
) -> Result<Vec<u8>, (StatusCode, String)> {
    let metrics = state.engine.metrics();
    let remote_write::OtlpDecoded {
        request,
        view_states,
    } = decoded;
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
    if !view_states.views.is_empty() {
        match state.engine.ingest_collector_states(view_states).await {
            Ok(report) if report.rejected_total() > 0 => add_rejected(
                report.rejected_total(),
                format!(
                    "{} collector view states were rejected: {:?}",
                    report.rejected_total(),
                    report.rejected
                ),
            ),
            Ok(_) => {}
            Err(error @ (IngestError::Busy | IngestError::ShuttingDown)) => {
                return Err((StatusCode::SERVICE_UNAVAILABLE, error.to_string()))
            }
            Err(IngestError::Stopped) => {
                tracing::error!("OTLP collector states refused: the engine has stopped");
                return Err((
                    StatusCode::INTERNAL_SERVER_ERROR,
                    IngestError::Stopped.to_string(),
                ));
            }
        }
    }
    if !request.samples.is_empty() {
        // Counted per sample, not per data point: a histogram point gives
        // several samples (`_sum`, `_count`, buckets).
        if let Some(violations) = ingest(state, request.samples, "OTLP")? {
            add_rejected(violations.sample_count, violations.to_string());
        }
    }
    let reply = otlp::export_response_body(rejected_points, message.as_deref());
    // Counted once the request is accepted, so a retried 503 counts once.
    metrics
        .otlp_rejected_points
        .fetch_add(decode_rejected_points, Ordering::Relaxed);
    Ok(reply)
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
        if self.bytes.capacity() > prometheus_remote_write::KEPT_DECOMPRESSED_BYTES {
            return;
        }
        let mut pool = Self::pool().lock().unwrap_or_else(|e| e.into_inner());
        if pool.len() < Self::KEPT {
            pool.push(std::mem::take(&mut self.bytes));
        }
    }
}

/// Hands decoded samples to the engine, but for those breaking their
/// metric's declared sign ([`declared_signs`]): `Ok` once it has the others,
/// with the refused ones, if any; `Err` with the status and reason refusing
/// them all when it is busy (503, which senders retry) or has stopped
/// (500).
fn ingest(
    state: &DataPlane,
    mut samples: Vec<storage_engine::store::RawSample>,
    protocol: &str,
) -> Result<Option<SignViolations>, (StatusCode, String)> {
    let check = state.engine.declared_signs().check(&mut samples);
    if !samples.is_empty() {
        match state.engine.try_ingest(samples) {
            Ok(()) => {}
            Err(error @ (IngestError::Busy | IngestError::ShuttingDown)) => {
                return Err((StatusCode::SERVICE_UNAVAILABLE, error.to_string()))
            }
            Err(IngestError::Stopped) => {
                tracing::error!("{protocol} refused: the engine has stopped");
                return Err((
                    StatusCode::INTERNAL_SERVER_ERROR,
                    IngestError::Stopped.to_string(),
                ));
            }
        }
    }
    count_sign_check(&state.engine, &check);
    Ok(check.refused)
}

/// Counts a batch's sign check once the engine has its kept samples (so a
/// request retried after 503 counts once), and logs the first sample ever
/// kept though it breaks its metric's default sign.
fn count_sign_check(engine: &EngineHandle, check: &SignCheck) {
    let metrics = engine.metrics();
    if let Some(refused) = &check.refused {
        metrics
            .samples_rejected_sign
            .fetch_add(refused.sample_count, Ordering::Relaxed);
    }
    if let Some(counted) = &check.counted {
        metrics
            .samples_sign_unverified
            .fetch_add(counted.sample_count, Ordering::Relaxed);
        if engine.declared_signs().first_counted(check) {
            tracing::warn!(
                "ingested a sample of the other sign than the Planner's default for its \
                 metric, so accuracy guarantees over it may not hold: {}; such samples are \
                 counted in asap_samples_total{{outcome=\"sign_unverified\"}}",
                counted.first
            );
        }
    }
}

/// Ingests a CSV or JSON-lines file ([`file_ingest`]) through the path
/// Remote Write requests take, one batch of rows at a time, a batch waiting
/// while the engine is busy where a request would get 503. A row breaking
/// its metric's declared sign is skipped, counted and logged, as Remote
/// Write refuses such a sample. With `advance_watermark`, then raises the
/// event-time barrier to the file's
/// newest sample (as `/api/v1/precompute/watermark` does), so every window
/// ending by then is refreshed without waiting for the wall clock; only for
/// a data plane the file is the only producer of, since the barrier makes
/// any other producer's samples at or before it late. Without, windows
/// close as they do for Remote Write. ASAPQuery's file sources instead stop
/// its precompute engine at the end of the file, closing every window.
/// `Err` when the file is not read to its end (the batches before it stay
/// ingested) or the engine has stopped.
pub async fn ingest_file(
    state: Arc<DataPlane>,
    source: file_ingest::FileSource,
    advance_watermark: bool,
) -> anyhow::Result<file_ingest::FileRead> {
    let reader_state = state.clone();
    let read = tokio::task::spawn_blocking(move || {
        // `try_ingest` takes the batch and drops it when busy, so each
        // try hands it a copy (`RawSample`: an interned series pointer, a
        // time and a value).
        remote_write::read_file_samples(&source, |mut batch| {
            let engine = &reader_state.engine;
            let check = engine.declared_signs().check(&mut batch);
            if let Some(refused) = &check.refused {
                tracing::warn!(path = %source.path.display(), "{refused}");
            }
            while !batch.is_empty() {
                match engine.try_ingest(batch.clone()) {
                    Ok(()) => break,
                    Err(IngestError::Busy) => std::thread::sleep(Duration::from_millis(10)),
                    Err(error @ (IngestError::Stopped | IngestError::ShuttingDown)) => {
                        return Err(error.to_string())
                    }
                }
            }
            count_sign_check(engine, &check);
            Ok(())
        })
    })
    .await??;
    if let (true, Some(newest_timestamp_ms)) = (advance_watermark, read.newest_timestamp_ms) {
        state.engine.advance_watermark(newest_timestamp_ms).await?;
    }
    Ok(read)
}

/// `POST /api/v1/precompute/watermark?time_ms=T`: the producer states that
/// every sample at or before `T` has been written. Once the engine has run
/// every write acknowledged before this request, every window with
/// `end <= T` is closed, so the last window of a series that stopped sending
/// is refreshed without a later sample. `T` is capped at the wall clock; a
/// repeated or lower `T` does nothing. A sample that arrives later for a
/// window the barrier closed counts as late. Input stays open. With several
/// producers, call it only after all of them have written through `T`.
/// Answers `{"barrier_ms": B}`, the barrier in force (`T` capped at the wall
/// clock, or a higher earlier barrier); 400 `bad_data` with the reason when
/// `time_ms` is missing or not an integer.
async fn watermark(State(state): State<Arc<DataPlane>>, RawQuery(query): RawQuery) -> Response {
    let time_ms = form_urlencoded::parse(query.unwrap_or_default().as_bytes())
        .find(|(name, _)| name == "time_ms")
        .map(|(_, value)| value.into_owned());
    let time_ms = match time_ms.as_deref().map(str::parse::<i64>) {
        Some(Ok(time_ms)) => time_ms,
        Some(Err(_)) => {
            let reason = format!(
                "invalid parameter \"time_ms\": {:?} is not an integer number of milliseconds",
                time_ms.unwrap_or_default()
            );
            return (
                StatusCode::BAD_REQUEST,
                axum::Json(prometheus_http::bad_data(&reason)),
            )
                .into_response();
        }
        None => {
            let reason = "missing parameter \"time_ms\" (integer milliseconds)";
            return (
                StatusCode::BAD_REQUEST,
                axum::Json(prometheus_http::bad_data(reason)),
            )
                .into_response();
        }
    };
    match state.engine.advance_watermark(time_ms).await {
        Ok(barrier_ms) => {
            axum::Json(serde_json::json!({ "barrier_ms": barrier_ms })).into_response()
        }
        Err(IngestError::ShuttingDown) => (
            StatusCode::SERVICE_UNAVAILABLE,
            IngestError::ShuttingDown.to_string(),
        )
            .into_response(),
        Err(error) => {
            tracing::error!(%error, "event-time barrier refused");
            (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()).into_response()
        }
    }
}

/// Ready while the engine's ingest and precompute threads run; a stopped
/// engine never ingests again, so the data plane must be restarted.
async fn ready(State(state): State<Arc<DataPlane>>) -> StatusCode {
    if state.engine.is_running() {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

/// The data plane's counters, as JSON: ingestion's sample and window
/// counters, the samples queued for it, the windows closed and not yet
/// refreshed, and whether it runs.
async fn status(State(state): State<Arc<DataPlane>>) -> Response {
    let body = serde_json::json!({
        "engine_running": state.engine.is_running(),
        "samples_queued": state.engine.queued_samples(),
        "precompute_backlog": state.engine.precompute_backlog(),
        "ingestion": state.engine.stats(),
        "raw_forward": state.raw_forward.as_ref().map(|f| f.status()),
    });
    (
        [(header::CONTENT_TYPE, "application/json")],
        body.to_string(),
    )
        .into_response()
}

/// The data plane's measurements in the Prometheus text format: per-phase
/// thread CPU and wall time, query latency, counters, backlogs, watermark
/// lag, bytes held and each thread's CPU time ([`metrics_endpoint`]).
async fn metrics(State(state): State<Arc<DataPlane>>) -> Response {
    let mut text = state.engine.render_metrics();
    if let Some(forwarder) = &state.raw_forward {
        forwarder.render(&mut text);
    }
    ([(header::CONTENT_TYPE, "text/plain; version=0.0.4")], text).into_response()
}

/// `text` as a header value: characters a header cannot carry (controls and
/// non-ASCII) become `?`.
fn header_value(text: &str) -> HeaderValue {
    let visible: String = text
        .chars()
        .map(|c| {
            if c == ' ' || c.is_ascii_graphic() {
                c
            } else {
                '?'
            }
        })
        .collect();
    HeaderValue::from_str(&visible).expect("visible ASCII is a valid header value")
}

/// Answers a planned instant query from the plan; forwards anything else.
async fn query(
    state: State<Arc<DataPlane>>,
    method: Method,
    query: RawQuery,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let instant = match InstantQuery::parse(query.0.as_deref(), &body) {
        Ok(Some(instant)) => instant,
        Ok(None) if state.no_forward => {
            return not_answered(
                "the request has no query parameter, or names Prometheus' min or max time",
            );
        }
        Ok(None) => return forward(state, "query", method, query, headers, body).await,
        Err(bad) => {
            let body = axum::Json(prometheus_http::bad_data(&bad.to_string()));
            return (StatusCode::BAD_REQUEST, body).into_response();
        }
    };
    // At its time, or now.
    let time_ms = instant
        .time_ms
        .unwrap_or_else(ingest_engine::ingestion::wall_clock_ms);
    let dispatcher = state.engine.dispatcher();
    let reason = match dispatcher.instant(&instant.query, time_ms).await {
        Ok(samples) => {
            let response = prometheus_http::VectorResponse { time_ms, samples };
            let mut response = axum::Json(response).into_response();
            response
                .headers_mut()
                .insert(EXECUTION_HEADER, HeaderValue::from_static("plan"));
            return response;
        }
        Err(reason) => reason,
    };
    match Fallback::new(reason, &instant.query, state.no_forward) {
        Fallback::Refuse { reason } => not_answered(&reason),
        Fallback::Forward { reason } => {
            if let Some(reason) = &reason {
                tracing::debug!(%reason, "forwarding a planned query");
            }
            let response = forward(state, "query", method, query, headers, body).await;
            with_forward_reason(response, reason)
        }
    }
}

/// `POST /api/v1/rqe_query` (ASAPQuery's RQE route): an RQE expression
/// tree at a time in unix seconds ([`prometheus_http::rqe::RqeQueryRequest`]),
/// answered from the plan as the planned query of the same meaning as the
/// PromQL query the tree asks
/// ([`RqeExpr::to_promql`](prometheus_http::rqe::RqeExpr::to_promql),
/// [`prometheus_http::promql_normal_form`]), with Prometheus instant-vector
/// JSON at the request's time, as ASAPQuery answers it. Leaf ids are not
/// read. Never forwarded: an invalid tree, a tree with no PromQL query, or
/// one the plan does not hold is 400 `bad_data` (ASAPQuery: an unknown RQE
/// id); a failed run is 500 `internal`; a window not stored yet is an
/// empty result, as ASAPQuery answers (where `/api/v1/query` refuses it).
async fn rqe_query(State(state): State<Arc<DataPlane>>, body: Bytes) -> Response {
    let bad_data = |reason: &str| {
        let body = axum::Json(prometheus_http::bad_data(reason));
        (StatusCode::BAD_REQUEST, body).into_response()
    };
    let request: prometheus_http::rqe::RqeQueryRequest = match serde_json::from_slice(&body) {
        Ok(request) => request,
        Err(error) => return bad_data(&format!("invalid RQE query body: {error}")),
    };
    if let Err(error) = request.expr.validate() {
        return bad_data(&error.to_string());
    }
    let time_ms = match prometheus_http::checked_seconds_to_ms(request.time) {
        Some(time_ms) if time_ms >= 0 => time_ms,
        _ => {
            return bad_data(&format!(
                "time must be a non-negative number of unix seconds, got {}",
                request.time
            ))
        }
    };
    let query = match request.expr.to_promql() {
        Ok(query) => query,
        Err(reason) => return bad_data(&reason),
    };
    let dispatcher = state.engine.dispatcher();
    // The planned query of the same meaning; for a top-k leaf, also
    // ASAPQuery's per-series spelling, which ranks series: it answers the
    // leaf only when the grouping names every series of the metric, each
    // series' labels (but its name) within the grouping.
    let per_series_topk = request.expr.per_series_topk_promql();
    let (planned, per_series) = match dispatcher.planned_promql(&query) {
        Some(planned) => (planned, false),
        None => match per_series_topk
            .as_deref()
            .and_then(|query| dispatcher.planned_promql(query))
        {
            Some(planned) => (planned, true),
            None => return bad_data(&NotAnswerableReason::Unmatched.into_message(&query)),
        },
    };
    if per_series {
        let grouping = request.expr.output_labels();
        let metric = &request.expr.leaves()[0].metric;
        let outside = storage_engine::series_ids::series_of_metric(metric)
            .into_iter()
            .find_map(|series| {
                series
                    .keys()
                    .find(|name| *name != "__name__" && !grouping.contains(name))
                    .cloned()
            });
        if let Some(label) = outside {
            return bad_data(&format!(
                "{}; the planned {planned:?} ranks each series, but the grouping {grouping:?} \
                 does not name every series of {metric:?} (some also differ by {label:?})",
                NotAnswerableReason::Unmatched.into_message(&query)
            ));
        }
    }
    let samples = match dispatcher.instant(planned, time_ms).await {
        Ok(samples) => samples,
        Err(NotAnswerableReason::NotReady(_)) => Default::default(),
        Err(reason) => {
            let error = reason.into_message(planned);
            let body =
                serde_json::json!({"status": "error", "errorType": "internal", "error": error});
            return (StatusCode::INTERNAL_SERVER_ERROR, axum::Json(body)).into_response();
        }
    };
    // The per-series answer's series are labelled by the grouping (checked
    // above) and the metric name, which the tree's answer does not carry.
    let samples = if per_series {
        Arc::new(
            samples
                .iter()
                .map(|sample| {
                    let mut labels = (*sample.labels).clone();
                    labels.remove("__name__");
                    common::ResultSample {
                        labels: Arc::new(labels),
                        value: sample.value,
                    }
                })
                .collect(),
        )
    } else {
        samples
    };
    let mut response =
        axum::Json(prometheus_http::VectorResponse { time_ms, samples }).into_response();
    response
        .headers_mut()
        .insert(EXECUTION_HEADER, HeaderValue::from_static("plan"));
    response
}

/// Answers a planned range query from the plan, one evaluation per step;
/// forwards anything else.
async fn query_range(
    state: State<Arc<DataPlane>>,
    method: Method,
    query: RawQuery,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let range = match RangeQuery::parse(query.0.as_deref(), &body) {
        Ok(Some(range)) => range,
        Ok(None) if state.no_forward => {
            return not_answered(
                "the request lacks query, start, end or step, or names Prometheus' min or max time",
            );
        }
        Ok(None) => return forward(state, "query_range", method, query, headers, body).await,
        Err(bad) => {
            let body = axum::Json(prometheus_http::bad_data(&bad.to_string()));
            return (StatusCode::BAD_REQUEST, body).into_response();
        }
    };
    let reason = match answer_range(&state, &range).await {
        Ok(body) => {
            let mut response = (
                [(
                    header::CONTENT_TYPE,
                    HeaderValue::from_static("application/json"),
                )],
                body,
            )
                .into_response();
            response
                .headers_mut()
                .insert(EXECUTION_HEADER, HeaderValue::from_static("plan"));
            return response;
        }
        Err(reason) => reason,
    };
    match Fallback::new(reason, &range.query, state.no_forward) {
        Fallback::Refuse { reason } => not_answered(&reason),
        Fallback::Forward { reason } => {
            if let Some(reason) = &reason {
                tracing::debug!(%reason, "forwarding a planned range query");
            }
            let response = forward(state, "query_range", method, query, headers, body).await;
            with_forward_reason(response, reason)
        }
    }
}

/// A forwarded response, with why the plan did not answer its planned
/// query (`x-asap-forward-reason`).
fn with_forward_reason(mut response: Response, reason: Option<String>) -> Response {
    if let Some(reason) = reason {
        response
            .headers_mut()
            .insert(FORWARD_REASON_HEADER, header_value(&reason));
    }
    response
}

/// Runs a planned query at every step of `range` through the dispatcher
/// and writes the response body; why not, if any step is unanswered.
async fn answer_range(
    state: &DataPlane,
    range: &RangeQuery,
) -> Result<Vec<u8>, NotAnswerableReason> {
    let steps = state
        .engine
        .dispatcher()
        .range(&range.query, range.times_ms())
        .await?;
    // Grouping every step's answer by series and writing the JSON takes
    // long for a long range of many series (241 steps of 2,800 series:
    // about 0.85 s), all of it without an await, even when every step is
    // cached. On a runtime worker it would hold up the connections queued
    // on that worker, instant queries and Remote Write included, and with
    // every worker so busy no timer or socket is polled: built on the
    // blocking pool instead.
    let failed = |error: String| NotAnswerableReason::new(Unanswered::Execution(error));
    tokio::task::spawn_blocking(move || {
        prometheus_http::range_response_body(&steps)
            .map_err(|error| failed(format!("the range response: {error}")))
    })
    .await
    .map_err(|error| failed(format!("building the range response: {error}")))?
}

/// With `--no-forward`, the answer to a query the plan does not answer: a
/// Prometheus `execution` error (422) with `reason`, the reason a
/// forwarded query's `x-asap-forward-reason` would carry, and
/// `x-asap-execution: refused`. Prometheus receives no query.
fn not_answered(reason: &str) -> Response {
    let body = serde_json::json!({"status": "error", "errorType": "execution", "error": reason});
    let mut response = (StatusCode::UNPROCESSABLE_ENTITY, axum::Json(body)).into_response();
    response
        .headers_mut()
        .insert(EXECUTION_HEADER, HeaderValue::from_static("refused"));
    response
}

/// Forwards the request to Prometheus' `/api/v1/{endpoint}` ([`forward_path`]).
async fn forward(
    state: State<Arc<DataPlane>>,
    endpoint: &str,
    method: Method,
    query: RawQuery,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let path = format!("/api/v1/{endpoint}");
    forward_path(state, &path, method, query, headers, body).await
}

/// Forwards the request, as received, to `path` of the Prometheus (or raw
/// store) server ([`PrometheusHttpFallback::forward`]) and answers with its
/// status, body and `Content-Type`; 502 with the reason when the server
/// cannot be reached or its response cannot be read.
async fn forward_path(
    State(state): State<Arc<DataPlane>>,
    path: &str,
    method: Method,
    RawQuery(query): RawQuery,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let upstream = match state
        .fallback
        .forward(method, path, query.as_deref(), &headers, body)
        .await
    {
        Ok(upstream) => upstream,
        Err(error) => return (StatusCode::BAD_GATEWAY, error.message).into_response(),
    };
    let mut response = (upstream.status, upstream.body).into_response();
    if let Some(content_type) = upstream.content_type {
        response
            .headers_mut()
            .insert(header::CONTENT_TYPE, content_type);
    }
    response
        .headers_mut()
        .insert(EXECUTION_HEADER, HeaderValue::from_static("forwarded"));
    response
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A forward reason with characters a header cannot carry is still sent,
    /// with those characters replaced.
    #[test]
    fn sanitizes_header_values() {
        assert_eq!(
            header_value("pane ending at 10 is missing"),
            "pane ending at 10 is missing"
        );
        assert_eq!(header_value("bad\nlabel é"), "bad?label ?");
    }
}
