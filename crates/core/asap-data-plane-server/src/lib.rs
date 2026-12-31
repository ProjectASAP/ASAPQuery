//! The data plane as a server, short of binding its ports: the deployment
//! settings ([`settings::Settings`]) and the startup they drive
//! ([`startup`]), which builds the storage, the two engines and the
//! protocol adapters for an installed plan; and the routes ([`router`]):
//! the adapters' routers and the server's own (status, readiness, the
//! event-time barrier, `/metrics`). `asapdb serve` binds
//! and serves them; `asapdb check` only reads and checks what a server
//! starts from ([`startup::check`]). [`planning`] plans a workload with the
//! planner for this data plane and reads and writes the plan file;
//! `asapdb plan` runs it.
//!
//! The protocols are adapters, each with its own router over the engine
//! handle it needs: `asap_ingest_prometheus_remote_write`, `asap_ingest_victoriametrics_remote_write`
//! and `asap_ingest_otlp` decode ingest requests into the installed ingest engine
//! ([`asap_ingest_engine`]); `asap_query_prometheus_http` and `asap_query_clickhouse_http` answer
//! query requests through the [`asap_query_engine::QueryEngine`] and send what
//! the plan does not answer to their protocol's server, or refuse it
//! without one. The plan is installed in one step, the ingest engine
//! first, then the query engine ([`engine::EngineHandle::spawn`]).
//!
//! Forward mode (`--raw-store-url`, [`asap_ingest_engine::RawForwarder`]): every accepted Remote
//! Write request is also delivered to a raw store (VictoriaMetrics), which
//! then answers every query the plan does not and every other API path
//! (labels, series, metadata), proxied with `x-asap-execution: forwarded`.

#![warn(unreachable_pub)]

pub mod collector_views_file;
pub mod engine;
mod installer;
pub mod planning;
mod saved_plan;
pub mod settings;
pub mod startup;
#[cfg(test)]
mod test_support;

use std::sync::Arc;
use std::time::Duration;

use asap_ingest_engine::IngestError;
use asap_query_clickhouse_http::ClickHouseHttpFallback;
use asap_query_prometheus_http::PrometheusHttpFallback;
use axum::extract::{RawQuery, State};
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use engine::{EngineHandle, EngineOptions};
use tokio::sync::watch;

/// How long a forwarded query may take by default, matching Prometheus's
/// default `--query.timeout` of two minutes.
pub const DEFAULT_FORWARD_TIMEOUT: Duration = Duration::from_secs(120);

/// Which HTTP ingest routes [`router`] serves; any other answers 404.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct IngestRoutes {
    /// `POST /api/v1/write`.
    pub prometheus_remote_write: bool,
    /// `POST /api/v1/import`.
    pub victoriametrics_remote_write: bool,
    /// `POST /v1/metrics`.
    pub otlp: bool,
}

pub struct DataPlane {
    /// The installed plan's queries, in root order.
    pub queries: Vec<String>,
    pub engine: EngineHandle,
    /// The Remote Write request limits; the OTLP routes take the same
    /// sizes ([`Self::otlp_limits`]).
    pub limits: asap_ingest_prometheus_remote_write::Limits,
    /// How OTLP resource attributes become labels (`/v1/metrics`, OTLP
    /// over gRPC).
    pub otlp_label_options: asap_ingest_otlp::LabelOptions,
    /// The ingest routes served.
    ingest_routes: IngestRoutes,
    /// The Prometheus that answers the PromQL queries the plan does not (the
    /// raw store in forward mode); `None`: they are refused.
    prometheus_fallback: Option<PrometheusHttpFallback>,
    /// Forward mode: delivers accepted Remote Write bodies to the raw store,
    /// which also answers what the plan does not. `None`: off.
    pub raw_forward: Option<Arc<asap_ingest_engine::RawForwarder>>,
    /// The ClickHouse server that answers the `/clickhouse/query` queries
    /// the plan does not; `None`: they are refused.
    clickhouse_fallback: Option<ClickHouseHttpFallback>,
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

    /// Installs the plan serialized in `plan_json` with `options`,
    /// forwarding what it does not answer to the Prometheus at
    /// `prometheus_url`.
    pub fn with_options(
        plan_json: String,
        prometheus_url: String,
        options: EngineOptions,
    ) -> anyhow::Result<Self> {
        let fallback = PrometheusHttpFallback::new(&prometheus_url, DEFAULT_FORWARD_TIMEOUT);
        Ok(Self::install(plan_json, options)?.with_prometheus_fallback(fallback))
    }

    /// Installs the plan serialized in `plan_json` with `options`: every
    /// ingest route served, and no database to forward a query to.
    pub(crate) fn install(plan_json: String, options: EngineOptions) -> anyhow::Result<Self> {
        let (engine, queries) = EngineHandle::spawn(plan_json, options)?;
        Ok(Self {
            queries,
            engine,
            limits: asap_ingest_prometheus_remote_write::Limits::default(),
            otlp_label_options: asap_ingest_otlp::LabelOptions::default(),
            ingest_routes: IngestRoutes {
                prometheus_remote_write: true,
                victoriametrics_remote_write: true,
                otlp: true,
            },
            prometheus_fallback: None,
            raw_forward: None,
            clickhouse_fallback: None,
        })
    }

    /// Serves only `routes` of the ingest routes.
    pub(crate) fn with_ingest_routes(mut self, routes: IngestRoutes) -> Self {
        self.ingest_routes = routes;
        self
    }

    /// Forwards every PromQL query the plan does not answer to `fallback`.
    pub fn with_prometheus_fallback(mut self, fallback: PrometheusHttpFallback) -> Self {
        self.prometheus_fallback = Some(fallback);
        self
    }

    /// Forwards every `/clickhouse/query` query the plan does not answer
    /// to `fallback`, a query received by `GET` sent by `GET`. Refused with
    /// [`EngineOptions::no_forward`], which forbids forwarding.
    pub fn with_clickhouse_fallback(
        mut self,
        fallback: ClickHouseHttpFallback,
    ) -> anyhow::Result<Self> {
        if self.engine.query_engine().no_forward() {
            anyhow::bail!(
                "a ClickHouse server answers unplanned queries, which no_forward refuses"
            );
        }
        self.clickhouse_fallback = Some(fallback);
        Ok(self)
    }

    /// Turns forward mode on: accepted Remote Write bodies are delivered to
    /// the raw store at `options.url`, and queries the plan does not answer,
    /// as well as any other path, are proxied to it (in place of the
    /// Prometheus server), each within `query_timeout`. Only the Remote
    /// Write route ingests then: the raw store would miss the samples of any
    /// other. Refused with [`EngineOptions::no_forward`], which forbids
    /// proxying.
    pub fn with_raw_forward(
        mut self,
        options: asap_ingest_engine::RawForwardOptions,
        query_timeout: Duration,
    ) -> anyhow::Result<Self> {
        if self.engine.query_engine().no_forward() {
            anyhow::bail!("the raw store answers unplanned queries, which no_forward refuses");
        }
        self.prometheus_fallback = Some(PrometheusHttpFallback::new(&options.url, query_timeout));
        self.ingest_routes = IngestRoutes {
            prometheus_remote_write: true,
            victoriametrics_remote_write: false,
            otlp: false,
        };
        self.raw_forward = Some(Arc::new(asap_ingest_engine::RawForwarder::start(options)?));
        Ok(self)
    }

    /// Labels OTLP series with the resource attributes `options` promotes
    /// ([`asap_ingest_otlp::LabelOptions::from_setting`], with the collector-views file's
    /// list when there is one: [`collector_views_file::otlp_label_options`]).
    pub fn with_otlp_label_options(mut self, options: asap_ingest_otlp::LabelOptions) -> Self {
        self.otlp_label_options = options;
        self
    }

    /// The OTLP request limits: Remote Write's sizes, a data point
    /// counted as a sample.
    pub fn otlp_limits(&self) -> asap_ingest_otlp::Limits {
        asap_ingest_otlp::Limits {
            max_compressed_bytes: self.limits.max_compressed_bytes,
            max_decompressed_bytes: self.limits.max_decompressed_bytes,
            max_points: self.limits.max_samples,
        }
    }
}

impl Drop for DataPlane {
    /// Stops the engine ([`EngineHandle::stop`]); its threads never exit
    /// on their own, as each holds a sender of another's channel. Nothing
    /// waits: the threads exit after the drop returns, once precompute has
    /// committed the windows queued, the persist threads have written and
    /// synced them, and the view-cache monitor has seen the engine stop
    /// (within about a second), so the view files stay open until then. A
    /// caller that needs them closed (to remove the view directory, say)
    /// calls [`EngineHandle::stop`] and [`EngineHandle::wait_stopped`]
    /// before dropping the data plane.
    fn drop(&mut self) {
        self.engine.stop();
    }
}

/// The data plane's routes: each adapter's router over the engine handle it
/// needs, and the server's own (status, `/metrics`, the event-time barrier,
/// readiness).
pub fn router(state: Arc<DataPlane>) -> Router {
    let ingest = state.engine.ingest();
    let query_engine = state.engine.query_engine();
    let routes = state.ingest_routes;
    let mut router = Router::new()
        .route("/api/v1/status/asap", get(status))
        .route("/metrics", get(metrics))
        .route("/api/v1/precompute/watermark", post(watermark))
        .route("/-/ready", get(ready))
        .with_state(state.clone())
        // Forward mode: any other path (labels, series, metadata, the raw
        // store's UI) is proxied to the raw store.
        .merge(asap_query_prometheus_http::router(
            query_engine.clone(),
            state.prometheus_fallback.clone(),
            state.raw_forward.is_some(),
        ))
        // ClickHouse's routes, as ASAPQuery serves them: a planned SQL query
        // is answered from the plan, with or without a ClickHouse server.
        .merge(asap_query_clickhouse_http::router(
            query_engine.clone(),
            state.clickhouse_fallback.clone(),
        ));
    if routes.prometheus_remote_write {
        router = router.merge(asap_ingest_prometheus_remote_write::router(
            ingest.clone(),
            state.limits.clone(),
            state.raw_forward.clone(),
        ));
    }
    if routes.victoriametrics_remote_write {
        router = router.merge(asap_ingest_victoriametrics_remote_write::router(
            ingest.clone(),
            state.limits.clone(),
        ));
    }
    if routes.otlp {
        router = router.merge(asap_ingest_otlp::router(
            ingest.clone(),
            state.otlp_limits(),
            state.otlp_label_options.clone(),
        ));
    }
    router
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
                axum::Json(asap_query_prometheus_http::bad_data(&reason)),
            )
                .into_response();
        }
        None => {
            let reason = "missing parameter \"time_ms\" (integer milliseconds)";
            return (
                StatusCode::BAD_REQUEST,
                axum::Json(asap_query_prometheus_http::bad_data(reason)),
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

/// What a server does between opening its ports and serving.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartPhase {
    /// Planning its workload.
    Planning,
    /// Installing the plan and reading the stored views.
    Loading,
}

impl StartPhase {
    /// What the server tells the requests it refuses, over HTTP and gRPC.
    pub fn refusal(self) -> &'static str {
        match self {
            Self::Planning => "the server is planning its workload; try again once it is ready",
            Self::Loading => {
                "the server is loading the plan and the stored views; try again once it is ready"
            }
        }
    }
}

/// The routes of a server that is still starting: `/api/v1/status/asap`
/// answers `phase` as the `state` `planning` or `not_ready`, and every other
/// path 503, which a Remote Write sender retries.
pub fn starting_router(phase: watch::Receiver<StartPhase>) -> Router {
    let status = |State(phase): State<watch::Receiver<StartPhase>>| async move {
        let state = match *phase.borrow() {
            StartPhase::Planning => "planning",
            StartPhase::Loading => "not_ready",
        };
        Json(serde_json::json!({ "state": state }))
    };
    let refused = |State(phase): State<watch::Receiver<StartPhase>>| async move {
        let message = phase.borrow().refusal();
        (StatusCode::SERVICE_UNAVAILABLE, format!("{message}\n"))
    };
    Router::new()
        .route("/api/v1/status/asap", get(status))
        .fallback(refused)
        .with_state(phase)
}

/// The data plane's state (`running`, or `not_ready` once its engine has
/// stopped) and counters, as JSON: the installed plan (its id and queries),
/// the watermark (`null` before the first sample), ingestion's sample and
/// window counters, the samples queued for it, the windows closed and not yet
/// refreshed.
async fn status(State(state): State<Arc<DataPlane>>) -> Response {
    let running = state.engine.is_running();
    let body = serde_json::json!({
        "state": if running { "running" } else { "not_ready" },
        "plan_id": state.engine.plan_id(),
        "queries": state.queries,
        "watermark_ms": state.engine.watermark_ms(),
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
/// lag, bytes held and each thread's CPU time
/// ([`asap_self_instrumentation::render_metrics`]).
async fn metrics(State(state): State<Arc<DataPlane>>) -> Response {
    let mut text = state.engine.render_metrics();
    if let Some(forwarder) = &state.raw_forward {
        forwarder.render(&mut text);
    }
    ([(header::CONTENT_TYPE, "text/plain; version=0.0.4")], text).into_response()
}
