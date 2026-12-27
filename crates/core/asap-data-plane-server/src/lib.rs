//! The data plane as a server, short of binding its ports: the server's
//! flags ([`server_args::ServerArgs`]) and the startup they drive
//! ([`startup::serve`]), which builds the storage, the two engines and the
//! protocol adapters for an installed plan; and the routes ([`router`]):
//! the adapters' routers and the server's own (status, readiness, the
//! event-time barrier, `/metrics`). The `asapdb-server` executable binds
//! and serves them; `asapdb-cli check` runs the same startup without
//! serving ([`startup::check`]). [`planning`] plans a workload with the
//! planner for this data plane and reads and writes the plan file;
//! `asapdb-cli plan` runs it.
//!
//! The protocols are adapters, each with its own router over the engine
//! handle it needs: `asap_ingest_prometheus_remote_write`, `asap_ingest_victoriametrics_remote_write`
//! and `asap_ingest_otlp` decode ingest requests into the installed ingest engine
//! ([`asap_ingest_engine`]); `asap_query_prometheus_http` and `asap_query_clickhouse_http` answer
//! query requests through the [`asap_query_engine::QueryEngine`] and send what
//! the plan does not answer to their protocol's server (or refuse it with
//! `--no-forward`). The plan is installed in one step, the ingest engine
//! first, then the query engine ([`DataPlane::with_options`]).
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
pub mod server_args;
pub mod startup;
#[cfg(test)]
mod test_support;

use std::sync::Arc;
use std::time::{Duration, Instant};

use asap_ingest_engine::{EngineThreads, IngestError, RawForwardThread, RawForwarder};
use asap_query_clickhouse_http::ClickHouseHttpFallback;
use asap_query_engine::QueryThreads;
use asap_query_prometheus_http::PrometheusHttpFallback;
use axum::extract::{RawQuery, State};
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router;
use engine::{EngineHandle, EngineOptions};

/// How long a forwarded query may take by default, matching Prometheus's
/// default `--query.timeout` of two minutes.
pub const DEFAULT_FORWARD_TIMEOUT: Duration = Duration::from_secs(120);

/// A data plane: the installed engines and what the routes serve them
/// with. It owns every long-lived thread group: the engine's threads,
/// which cannot exit on their own (the ingest coordinator and its shards
/// hold each other's channel senders), the `query-N` workers, and in
/// forward mode the `raw-forward` thread. There is one `DataPlane` per
/// engine, it is not `Clone`, and dropping it stops all three groups
/// without waiting; a caller that needs them gone, or the view files
/// closed, calls [`Self::stop_and_wait`]. The routes ([`router`]) and
/// tasks get handles ([`EngineHandle`], [`asap_ingest_engine::RawForwarder`]),
/// which cannot stop a group or keep it running.
///
/// A handle cannot stop the engine:
///
/// ```compile_fail,E0599
/// fn stop(engine: &asap_data_plane_server::engine::EngineHandle) {
///     engine.stop();
/// }
/// ```
///
/// and there is one owner:
///
/// ```compile_fail,E0599
/// use asap_data_plane_server::DataPlane;
/// fn second_owner(state: DataPlane) -> (DataPlane, DataPlane) {
///     (state.clone(), state)
/// }
/// ```
#[must_use = "dropping the data plane stops its engine at once"]
pub struct DataPlane {
    /// The installed plan's queries, in root order.
    pub queries: Vec<String>,
    /// A handle to the engine, cloned into the routes and tasks.
    pub engine: EngineHandle,
    /// The owner of the engine's threads; dropped with the data plane, it
    /// stops them.
    engine_threads: EngineThreads,
    /// The owner of the `query-N` workers; dropped with the data plane, it
    /// stops them.
    query_threads: QueryThreads,
    /// The Remote Write request limits; the OTLP routes take the same
    /// sizes ([`Self::otlp_limits`]).
    pub limits: asap_ingest_prometheus_remote_write::Limits,
    /// How OTLP resource attributes become labels (`/v1/metrics`, OTLP
    /// over gRPC).
    pub otlp_label_options: asap_ingest_otlp::LabelOptions,
    /// The Prometheus that answers forwarded queries (the raw store in
    /// forward mode).
    prometheus_fallback: PrometheusHttpFallback,
    /// Forward mode: a handle that queues accepted Remote Write bodies for
    /// the raw store, which also answers what the plan does not. `None`:
    /// off.
    pub raw_forward: Option<RawForwarder>,
    /// Forward mode: the owner of the `raw-forward` thread delivering them;
    /// dropped with the data plane, it stops it.
    raw_forward_thread: Option<RawForwardThread>,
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

    /// Installs the plan serialized in `plan_json` with `options`.
    pub fn with_options(
        plan_json: String,
        prometheus_url: String,
        options: EngineOptions,
    ) -> anyhow::Result<Self> {
        let (engine, engine_threads, query_threads, queries) =
            EngineHandle::spawn(plan_json, options)?;
        Ok(Self {
            queries,
            engine,
            engine_threads,
            query_threads,
            limits: asap_ingest_prometheus_remote_write::Limits::default(),
            otlp_label_options: asap_ingest_otlp::LabelOptions::default(),
            prometheus_fallback: PrometheusHttpFallback::new(
                &prometheus_url,
                DEFAULT_FORWARD_TIMEOUT,
            ),
            raw_forward: None,
            raw_forward_thread: None,
            clickhouse_fallback: None,
        })
    }

    /// Forwards every `/clickhouse/query` query the plan does not answer
    /// to `fallback`, a query received by `GET` sent by `GET`. Refused with
    /// `--no-forward`, which forbids forwarding.
    pub fn with_clickhouse_fallback(
        mut self,
        fallback: ClickHouseHttpFallback,
    ) -> anyhow::Result<Self> {
        if self.engine.query_engine().no_forward() {
            anyhow::bail!(
                "--clickhouse-url forwards unplanned queries, which --no-forward refuses"
            );
        }
        self.clickhouse_fallback = Some(fallback);
        Ok(self)
    }

    /// Turns forward mode on: accepted Remote Write bodies are delivered to
    /// the raw store at `options.url`, and queries the plan does not answer,
    /// as well as any other path, are proxied to it (in place of the
    /// Prometheus URL). Refused with `--no-forward`, which forbids proxying.
    pub fn with_raw_forward(
        mut self,
        options: asap_ingest_engine::RawForwardOptions,
    ) -> anyhow::Result<Self> {
        if self.engine.query_engine().no_forward() {
            anyhow::bail!("--raw-store-url proxies unplanned queries, which --no-forward refuses");
        }
        self.prometheus_fallback = self.prometheus_fallback.with_base_url(&options.url);
        let thread = RawForwardThread::start(options)?;
        self.raw_forward = Some(thread.handle().clone());
        self.raw_forward_thread = Some(thread);
        Ok(self)
    }

    /// Labels OTLP series with the resource attributes `options` promotes
    /// ([`asap_ingest_otlp::LabelOptions::from_flag`], with the collector-views file's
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

    /// Bounds each forwarded query by `timeout`, from sending the request to
    /// reading the whole response (default [`DEFAULT_FORWARD_TIMEOUT`]).
    pub fn with_forward_timeout(mut self, timeout: Duration) -> Self {
        self.prometheus_fallback = self.prometheus_fallback.with_timeout(timeout);
        self
    }

    /// Stops the engine without waiting: samples, collector states and
    /// barriers are refused (503) from now on, and the threads exit once
    /// precompute has committed the windows queued, the persist threads
    /// have written and synced them, and the view-cache monitor has seen
    /// the stop (within about a second); the view files stay open until
    /// then ([`EngineThreads::stop`]). Queries are still answered and
    /// accepted bodies still forwarded: the query workers and the
    /// `raw-forward` thread stop with [`Self::stop_and_wait`] or when the
    /// data plane is dropped, which also stops the engine.
    pub fn stop(&self) {
        self.engine_threads.stop();
    }

    /// Stops all three thread groups and waits, within `timeout` in all:
    /// first for the engine's precompute committer to exit, after it has
    /// committed every window queued and the persist threads have written,
    /// synced and exited ([`EngineThreads::stop_and_wait`]), while queries
    /// are still answered; then for every `query-N` worker
    /// ([`QueryThreads::stop_and_wait`]) and the `raw-forward` thread
    /// ([`RawForwardThread::stop_and_wait`]) to exit. True then: nothing
    /// writes the view directory any more, so it may be removed or
    /// reopened, and no query worker or forwarder thread runs, whatever
    /// handles are still held. False on timeout or a failed thread. It
    /// does not wait for the other engine threads (ingest, shards,
    /// precompute workers, the view-cache monitor), which exit on their own
    /// shortly after and write no view files. It takes the data plane, so
    /// nothing writes to the engine after it.
    pub fn stop_and_wait(self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let left = || deadline.saturating_duration_since(Instant::now());
        let engine_stopped = self.engine_threads.stop_and_wait(timeout);
        let queries_stopped = self.query_threads.stop_and_wait(left());
        let forwarder_stopped = self
            .raw_forward_thread
            .is_none_or(|thread| thread.stop_and_wait(left()));
        engine_stopped && queries_stopped && forwarder_stopped
    }
}

/// What the server's own routes read: handles, not the data plane, so
/// the routes cannot keep the engine running.
struct ServerRoutes {
    queries: Vec<String>,
    engine: EngineHandle,
    raw_forward: Option<RawForwarder>,
}

/// The data plane's routes: each adapter's router over the engine handle it
/// needs, and the server's own (status, `/metrics`, the event-time barrier,
/// readiness). They hold handles only, so `state` must outlive the router:
/// once it is dropped the engine, the query workers and the forwarder stop,
/// and the routes still answer but refuse writes (503) and fail planned
/// queries.
pub fn router(state: &DataPlane) -> Router {
    let ingest = state.engine.ingest();
    let query_engine = state.engine.query_engine();
    let forward_mode = state.raw_forward.is_some();
    let server_routes = Arc::new(ServerRoutes {
        queries: state.queries.clone(),
        engine: state.engine.clone(),
        raw_forward: state.raw_forward.clone(),
    });
    let router = Router::new()
        .route("/api/v1/status/asap", get(status))
        .route("/metrics", get(metrics))
        .route("/api/v1/precompute/watermark", post(watermark))
        .route("/-/ready", get(ready))
        .with_state(server_routes)
        .merge(asap_ingest_prometheus_remote_write::router(
            ingest.clone(),
            state.limits.clone(),
            state.raw_forward.clone(),
        ))
        // Forward mode: any other path (labels, series, metadata, the raw
        // store's UI) is proxied to the raw store.
        .merge(asap_query_prometheus_http::router(
            query_engine.clone(),
            state.prometheus_fallback.clone(),
            forward_mode,
        ))
        // ClickHouse's routes, as ASAPQuery serves them: a planned SQL query
        // is answered from the plan, with or without a ClickHouse server.
        .merge(asap_query_clickhouse_http::router(
            query_engine.clone(),
            state.clickhouse_fallback.clone(),
        ));
    // The VictoriaMetrics Remote Write and OTLP ingest routes are served
    // only outside forward mode: forward mode delivers Remote Write bodies
    // alone to the raw store, which would miss their samples (their paths
    // are then proxied, as any other).
    if forward_mode {
        router
    } else {
        router
            .merge(asap_ingest_victoriametrics_remote_write::router(
                ingest.clone(),
                state.limits.clone(),
            ))
            .merge(asap_ingest_otlp::router(
                ingest.clone(),
                state.otlp_limits(),
                state.otlp_label_options.clone(),
            ))
    }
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
async fn watermark(State(state): State<Arc<ServerRoutes>>, RawQuery(query): RawQuery) -> Response {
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
async fn ready(State(state): State<Arc<ServerRoutes>>) -> StatusCode {
    if state.engine.is_running() {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

/// The data plane's counters, as JSON: the installed plan (its id and
/// queries), the watermark (`null` before the first sample), ingestion's
/// sample and window counters, the samples queued for it, the windows
/// closed and not yet refreshed, and whether it runs.
async fn status(State(state): State<Arc<ServerRoutes>>) -> Response {
    let body = serde_json::json!({
        "plan_id": state.engine.plan_id(),
        "queries": state.queries,
        "watermark_ms": state.engine.watermark_ms(),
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
/// lag, bytes held and each thread's CPU time
/// ([`asap_self_instrumentation::render_metrics`]).
async fn metrics(State(state): State<Arc<ServerRoutes>>) -> Response {
    let mut text = state.engine.render_metrics();
    if let Some(forwarder) = &state.raw_forward {
        forwarder.render(&mut text);
    }
    ([(header::CONTENT_TYPE, "text/plain; version=0.0.4")], text).into_response()
}
