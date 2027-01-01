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
//! With an existing database ([`settings::ExistingDatabase`]), that server
//! is this database. Unless it is ClickHouse, it also gets every other
//! request this server does not serve (labels, series, metadata). With `ingest_through: asapdb`,
//! every accepted Remote Write request is written to it too
//! ([`asap_ingest_engine::RawForwarder`]).

#![warn(unreachable_pub)]

pub mod collector_views_file;
mod data_directory;
pub mod engine;
mod installer;
pub mod planning;
mod request_path;
mod saved_plan;
pub mod settings;
pub mod startup;
#[cfg(feature = "test-support")]
mod test_delays;
#[cfg(test)]
mod test_support;

use std::sync::Arc;

use asap_ingest_engine::IngestError;
use asap_query_clickhouse_http::ClickHouseHttpFallback;
use asap_query_prometheus_http::PrometheusHttpFallback;
use axum::extract::{RawQuery, Request, State};
use axum::http::{header, StatusCode};
use axum::middleware::{from_fn, map_response, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get, post};
use axum::{Json, Router};
use engine::{EngineHandle, EngineOptions};
use settings::{DatabaseType, ExistingDatabase};
use tokio::sync::watch;

// What a client reads who answered its query from.
pub use asap_query_engine::{ANSWERED_BY_PLAN, EXECUTION_HEADER, FORWARDED, REFUSED};

/// The route that answers a server's [`ServerState`] and, once a plan is
/// installed, its plan and counters.
pub const STATUS_PATH: &str = "/api/v1/status/asap";

/// What a server says it does, the `state` of [`STATUS_PATH`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ServerState {
    /// Planning its workload.
    Planning,
    /// Installing the plan and reading the stored views, or its engine has
    /// stopped.
    #[serde(rename = "not ready")]
    NotReady,
    Running,
}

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
    /// The existing database, if it answers PromQL queries.
    prometheus_fallback: Option<PrometheusHttpFallback>,
    /// Writes accepted Remote Write bodies to the existing database; `None`
    /// when AsapDB writes nothing to it.
    pub raw_forward: Option<Arc<asap_ingest_engine::RawForwarder>>,
    /// The existing database, if it answers ClickHouse queries.
    clickhouse_fallback: Option<ClickHouseHttpFallback>,
}

impl DataPlane {
    /// Installs the plan file `plan_json` (an
    /// `asap_planner::InstallablePlan`) with `options`, every ingest route
    /// served. `existing_database` answers the queries the plan does not;
    /// without one they are refused, and so is a plan with a query the
    /// engine cannot run. Its settings are taken as checked
    /// ([`startup::check`]).
    pub fn install(
        plan_json: String,
        options: EngineOptions,
        existing_database: Option<&ExistingDatabase>,
    ) -> anyhow::Result<Self> {
        let (engine, queries) =
            EngineHandle::spawn(plan_json, options, existing_database.is_some())?;
        let mut state = Self {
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
        };
        let Some(database) = existing_database else {
            return Ok(state);
        };
        match database.database_type {
            DatabaseType::Prometheus | DatabaseType::VictoriaMetrics => {
                let fallback = PrometheusHttpFallback::new(&database.url, database.timeout());
                state.prometheus_fallback = Some(fallback);
            }
            DatabaseType::ClickHouse => {
                let name = database.database.as_deref().unwrap_or("default");
                let fallback = ClickHouseHttpFallback::new(&database.url, name, database.timeout());
                state.clickhouse_fallback = Some(fallback);
            }
        }
        if let Some(options) = database.writes() {
            state.raw_forward = Some(Arc::new(asap_ingest_engine::RawForwarder::start(options)?));
        }
        Ok(state)
    }

    /// Serves only `routes` of the ingest routes.
    pub(crate) fn with_ingest_routes(mut self, routes: IngestRoutes) -> Self {
        self.ingest_routes = routes;
        self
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
        .route(STATUS_PATH, get(status))
        .route("/metrics", get(metrics))
        .route("/api/v1/precompute/watermark", post(watermark))
        .route("/-/ready", get(ready))
        .with_state(state.clone())
        .merge(asap_query_prometheus_http::router(
            query_engine.clone(),
            state.prometheus_fallback.clone(),
        ))
        // ClickHouse's routes, as ASAPQuery serves them: a planned SQL query
        // is answered from the plan, with or without a ClickHouse server.
        .merge(asap_query_clickhouse_http::router(
            query_engine.clone(),
            state.clickhouse_fallback.clone(),
        ));
    // Every ingest path, with its route if the source is listed.
    let ingest_routes = [
        (
            asap_ingest_prometheus_remote_write::WRITE_PATH,
            routes.prometheus_remote_write.then(|| {
                asap_ingest_prometheus_remote_write::router(
                    ingest.clone(),
                    state.limits.clone(),
                    state.raw_forward.clone(),
                )
            }),
        ),
        (
            asap_ingest_victoriametrics_remote_write::IMPORT_PATH,
            routes.victoriametrics_remote_write.then(|| {
                asap_ingest_victoriametrics_remote_write::router(
                    ingest.clone(),
                    state.limits.clone(),
                )
            }),
        ),
        (
            asap_ingest_otlp::METRICS_PATH,
            routes.otlp.then(|| {
                asap_ingest_otlp::router(
                    ingest.clone(),
                    state.otlp_limits(),
                    state.otlp_label_options.clone(),
                )
            }),
        ),
    ];
    // The path of a source that is not listed answers 404 here: passed on to
    // the existing database, its samples would bypass the plan.
    for (path, route) in ingest_routes {
        router = match route {
            Some(route) => router.merge(route),
            None => router.route(path, any(not_a_data_source)),
        };
    }
    let samples_go_through_asapdb = state.raw_forward.is_some();
    let outage = Arc::new(asap_self_instrumentation::OutageLog::default());
    router
        .layer(map_response(move |response: Response| {
            log_outage(&outage, &response);
            std::future::ready(response)
        }))
        .layer(from_fn(move |request, next| {
            refuse_samples_that_bypass_the_plan(samples_go_through_asapdb, request, next)
        }))
}

/// Answers 404 to a request on which the existing database could take samples
/// that this server does not: another spelling or name of an ingest route
/// ([`request_path::ingest_route`]) and, if the samples go through AsapDB
/// (`samples_go_through_asapdb`), a format it does not read. Passed on, the
/// samples would bypass the plan, whose answers would then lack them.
async fn refuse_samples_that_bypass_the_plan(
    samples_go_through_asapdb: bool,
    request: Request,
    next: Next,
) -> Response {
    let path = request.uri().path();
    let normalized = request_path::normalized(path);
    let refused = match request_path::ingest_route(&normalized) {
        Some(route) if route != path => format!("unknown path; use exactly {route}\n"),
        None if samples_go_through_asapdb
            && request_path::takes_an_unsupported_format(&normalized) =>
        {
            "AsapDB does not read samples in this format, and does not pass them on: its \
             answers would lack them\n"
                .to_owned()
        }
        _ => return next.run(request).await,
    };
    (StatusCode::NOT_FOUND, refused).into_response()
}

/// Logs that the requests passed on fail, by the adapters' 502, and that
/// they work again. A 502 of the existing database itself is one it
/// answered (`x-asap-execution: forwarded`).
fn log_outage(outage: &asap_self_instrumentation::OutageLog, response: &Response) {
    let forwarded = response
        .headers()
        .get(EXECUTION_HEADER)
        .is_some_and(|execution| execution == FORWARDED);
    if forwarded {
        outage.worked(|| tracing::info!("the existing database answers again"));
    } else if response.status() == StatusCode::BAD_GATEWAY {
        outage.failed(|| {
            tracing::warn!(
                "requests passed on to the existing database fail (502): it does not answer"
            );
        });
    }
}

async fn not_a_data_source() -> (StatusCode, &'static str) {
    (
        StatusCode::NOT_FOUND,
        "this server's `data_sources` does not list this source\n",
    )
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
/// answers `phase` as its [`ServerState`], and every other path 503, which a Remote Write sender retries.
pub fn starting_router(phase: watch::Receiver<StartPhase>) -> Router {
    let status = |State(phase): State<watch::Receiver<StartPhase>>| async move {
        let state = match *phase.borrow() {
            StartPhase::Planning => ServerState::Planning,
            StartPhase::Loading => ServerState::NotReady,
        };
        Json(serde_json::json!({ "state": state }))
    };
    let refused = |State(phase): State<watch::Receiver<StartPhase>>| async move {
        let message = phase.borrow().refusal();
        (StatusCode::SERVICE_UNAVAILABLE, format!("{message}\n"))
    };
    Router::new()
        .route(STATUS_PATH, get(status))
        .fallback(refused)
        .with_state(phase)
}

/// The data plane's state ([`ServerState`]) and counters, as JSON: the installed plan (its id, its queries
/// and where the answer of each comes from),
/// the watermark (`null` before the first sample), ingestion's sample and
/// window counters, the samples queued for it, the windows closed and not yet
/// refreshed.
async fn status(State(state): State<Arc<DataPlane>>) -> Response {
    let server_state = match state.engine.is_running() {
        true => ServerState::Running,
        false => ServerState::NotReady,
    };
    let body = serde_json::json!({
        "state": server_state,
        "plan_id": state.engine.plan_id(),
        "queries": state.queries,
        "query_sources": state.engine.query_sources(),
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
/// lag, bytes held, and the CPU time of the process and of each thread
/// ([`asap_self_instrumentation::render_metrics`]).
async fn metrics(State(state): State<Arc<DataPlane>>) -> Response {
    let mut text = state.engine.render_metrics();
    if let Some(forwarder) = &state.raw_forward {
        forwarder.render(&mut text);
    }
    ([(header::CONTENT_TYPE, "text/plain; version=0.0.4")], text).into_response()
}
