//! `GET`/`POST /api/v1/query` and `/api/v1/query_range`: a planned query
//! answered by the query engine, anything else forwarded to the existing
//! database ([`PrometheusHttpFallback`]), or refused without one.

use std::sync::Arc;

use asap_query_engine::{
    forward_reason_header_text, Fallback, NotAnswered, QueryEngine, QueryRunError,
    EXECUTION_HEADER, FORWARD_REASON_HEADER,
};
use axum::body::Bytes;
use axum::extract::{OriginalUri, RawQuery, State};
use axum::http::{header, HeaderMap, HeaderValue, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::Router;

use crate::fallback::PrometheusHttpFallback;
use crate::{InstantQuery, RangeQuery};

/// What the Prometheus query routes need: the query engine, and the
/// existing database that answers what it does not.
struct QueryState {
    query_engine: Arc<QueryEngine>,
    /// `None`: a query the plan does not answer is refused.
    fallback: Option<PrometheusHttpFallback>,
}

/// What `GET` reads from the existing database, beside queries: what
/// Grafana and other clients of the Prometheus API ask for.
const PROXIED_BY_GET: [&str; 9] = [
    "/api/v1/label/:name/values",
    "/api/v1/metadata",
    "/api/v1/rules",
    "/api/v1/alerts",
    "/api/v1/targets",
    "/api/v1/targets/metadata",
    "/api/v1/status/buildinfo",
    "/api/v1/status/runtimeinfo",
    "/api/v1/status/tsdb",
];

/// What the Prometheus API also lets a client read by `POST`, with the
/// parameters in the body.
const PROXIED_BY_GET_OR_POST: [&str; 5] = [
    "/api/v1/series",
    "/api/v1/labels",
    "/api/v1/query_exemplars",
    "/api/v1/format_query",
    "/api/v1/parse_query",
];

/// The Prometheus query routes over `query_engine`, forwarding what the plan
/// does not answer to `fallback`, or refusing it without one. With one, the
/// other read requests of the Prometheus API ([`PROXIED_BY_GET`],
/// [`PROXIED_BY_GET_OR_POST`]) are proxied to it too. The lists name what is
/// proxied, so a request that writes or deletes data never is.
pub fn router(query_engine: Arc<QueryEngine>, fallback: Option<PrometheusHttpFallback>) -> Router {
    let mut router = Router::new()
        .route("/api/v1/query", get(query).post(query))
        .route("/api/v1/query_range", get(query_range).post(query_range));
    if fallback.is_some() {
        for path in PROXIED_BY_GET {
            router = router.route(path, get(proxy));
        }
        for path in PROXIED_BY_GET_OR_POST {
            router = router.route(path, get(proxy).post(proxy));
        }
    }
    router.with_state(Arc::new(QueryState {
        query_engine,
        fallback,
    }))
}

/// Proxies a read request to the existing database, with
/// `x-asap-execution: forwarded`.
async fn proxy(
    State(state): State<Arc<QueryState>>,
    method: Method,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    forward_path(&state, uri.path(), method, uri.query(), &headers, body).await
}

/// Answers a planned instant query from the plan; forwards anything else.
async fn query(
    State(state): State<Arc<QueryState>>,
    method: Method,
    RawQuery(query): RawQuery,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let instant = match InstantQuery::parse(query.as_deref(), &body) {
        Ok(Some(instant)) => instant,
        Ok(None) if state.fallback.is_none() => {
            return not_answered(
                "the request has no query parameter, or names Prometheus' min or max time",
            );
        }
        Ok(None) => return forward(&state, "query", method, query, &headers, body).await,
        Err(bad) => {
            let body = axum::Json(crate::bad_data(&bad.to_string()));
            return (StatusCode::BAD_REQUEST, body).into_response();
        }
    };
    // At its time, or now.
    let time_ms = instant
        .time_ms
        .unwrap_or_else(asap_query_engine::wall_clock_ms);
    let reason = match state.query_engine.instant(&instant.query, time_ms).await {
        Ok(samples) => {
            let response = crate::VectorResponse { time_ms, samples };
            let mut response = axum::Json(response).into_response();
            response
                .headers_mut()
                .insert(EXECUTION_HEADER, HeaderValue::from_static("plan"));
            return response;
        }
        Err(reason) => reason,
    };
    let can_forward = state.fallback.is_some();
    match Fallback::new(reason, &instant.query, can_forward) {
        Fallback::Refuse { reason } => not_answered(&reason),
        Fallback::Forward { reason } => {
            if let Some(reason) = &reason {
                tracing::debug!(%reason, "forwarding a planned query");
            }
            let response = forward(&state, "query", method, query, &headers, body).await;
            with_forward_reason(response, reason)
        }
    }
}

/// Answers a planned range query from the plan, one evaluation per step;
/// forwards anything else.
async fn query_range(
    State(state): State<Arc<QueryState>>,
    method: Method,
    RawQuery(query): RawQuery,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let range = match RangeQuery::parse(query.as_deref(), &body) {
        Ok(Some(range)) => range,
        Ok(None) if state.fallback.is_none() => {
            return not_answered(
                "the request lacks query, start, end or step, or names Prometheus' min or max time",
            );
        }
        Ok(None) => return forward(&state, "query_range", method, query, &headers, body).await,
        Err(bad) => {
            let body = axum::Json(crate::bad_data(&bad.to_string()));
            return (StatusCode::BAD_REQUEST, body).into_response();
        }
    };
    let reason = match answer_range(&state.query_engine, &range).await {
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
    let can_forward = state.fallback.is_some();
    match Fallback::new(reason, &range.query, can_forward) {
        Fallback::Refuse { reason } => not_answered(&reason),
        Fallback::Forward { reason } => {
            if let Some(reason) = &reason {
                tracing::debug!(%reason, "forwarding a planned range query");
            }
            let response = forward(&state, "query_range", method, query, &headers, body).await;
            with_forward_reason(response, reason)
        }
    }
}

/// A forwarded response, with why the plan did not answer its planned
/// query (`x-asap-forward-reason`).
fn with_forward_reason(mut response: Response, reason: Option<String>) -> Response {
    if let Some(reason) = reason {
        let value = HeaderValue::from_str(&forward_reason_header_text(&reason))
            .expect("visible ASCII is a valid header value");
        response.headers_mut().insert(FORWARD_REASON_HEADER, value);
    }
    response
}

/// Runs a planned query at every step of `range` through the query engine
/// and writes the response body; why not, if any step is unanswered.
async fn answer_range(
    query_engine: &QueryEngine,
    range: &RangeQuery,
) -> Result<Vec<u8>, NotAnswered> {
    let steps = query_engine.range(&range.query, range.times_ms()).await?;
    // Grouping every step's answer by series and writing the JSON takes
    // long for a long range of many series (241 steps of 2,800 series:
    // about 0.85 s), all of it without an await, even when every step is
    // cached. On a runtime worker it would hold up the connections queued
    // on that worker, instant queries and Remote Write included, and with
    // every worker so busy no timer or socket is polled: built on the
    // blocking pool instead.
    let failed = |error: String| NotAnswered::new(QueryRunError::Execution(error));
    tokio::task::spawn_blocking(move || {
        crate::range_response_body(&steps)
            .map_err(|error| failed(format!("the range response: {error}")))
    })
    .await
    .map_err(|error| failed(format!("building the range response: {error}")))?
}

/// Without an existing database, the answer to a query the plan does not answer: a
/// Prometheus `execution` error (422) with `reason`, the reason a
/// forwarded query's `x-asap-forward-reason` would carry, and
/// `x-asap-execution: refused`.
fn not_answered(reason: &str) -> Response {
    let body = serde_json::json!({"status": "error", "errorType": "execution", "error": reason});
    let mut response = (StatusCode::UNPROCESSABLE_ENTITY, axum::Json(body)).into_response();
    response
        .headers_mut()
        .insert(EXECUTION_HEADER, HeaderValue::from_static("refused"));
    response
}

/// Forwards the request to `/api/v1/{endpoint}` ([`forward_path`]).
async fn forward(
    state: &QueryState,
    endpoint: &str,
    method: Method,
    query: Option<String>,
    headers: &HeaderMap,
    body: Bytes,
) -> Response {
    let path = format!("/api/v1/{endpoint}");
    forward_path(state, &path, method, query.as_deref(), headers, body).await
}

/// Forwards the request, as received, to `path` of the existing database
/// ([`PrometheusHttpFallback::forward`]) and answers with its
/// status, body and `Content-Type`; 502 with the reason when the server
/// cannot be reached or its response cannot be read.
async fn forward_path(
    state: &QueryState,
    path: &str,
    method: Method,
    query: Option<&str>,
    headers: &HeaderMap,
    body: Bytes,
) -> Response {
    let Some(fallback) = &state.fallback else {
        return not_answered("there is no existing database to forward the request to");
    };
    let upstream = match fallback.forward(method, path, query, headers, body).await {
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
