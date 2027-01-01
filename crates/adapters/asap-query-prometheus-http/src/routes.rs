//! `GET`/`POST /api/v1/query` and `/api/v1/query_range`: a planned query
//! answered by the query engine, anything else forwarded to the existing
//! database ([`PrometheusHttpFallback`]), or refused without one.

use std::sync::Arc;

use asap_query_engine::{
    forward_reason_header_text, Fallback, NotAnswered, QueryEngine, QueryRunError,
    ANSWERED_BY_PLAN, EVALUATION_TIME_HEADER, EXECUTION_HEADER, FORWARDED, FORWARD_REASON_HEADER,
    REFUSED,
};
use axum::body::{Body, Bytes, HttpBody};
use axum::extract::{DefaultBodyLimit, OriginalUri, RawQuery, State};
use axum::http::{header, HeaderMap, HeaderValue, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::Router;

use crate::fallback::{ForwardError, PrometheusHttpFallback};
use crate::passed_on_body::RequestBody;
use crate::{InstantQuery, RangeQuery};

/// What the Prometheus query routes need: the query engine, and the
/// existing database that answers what it does not.
struct QueryState {
    query_engine: Arc<QueryEngine>,
    /// `None`: a query the plan does not answer is refused.
    fallback: Option<PrometheusHttpFallback>,
}

/// The longest body of a query, which is read whole to look the query up in
/// the plan: Prometheus' own limit for the parameters of a request.
const MAX_QUERY_BYTES: usize = 10 << 20;

/// The Prometheus query routes over `query_engine`, forwarding what the plan
/// does not answer to `fallback`, or refusing it without one. With one,
/// every request no route of the merged router serves (labels, series,
/// metadata) is passed on to it too, whatever its size. A query of more than
/// [`MAX_QUERY_BYTES`] gets 413.
pub fn router(query_engine: Arc<QueryEngine>, fallback: Option<PrometheusHttpFallback>) -> Router {
    let mut router = Router::new()
        .route("/api/v1/query", get(query).post(query))
        .route("/api/v1/query_range", get(query_range).post(query_range))
        .layer(DefaultBodyLimit::max(MAX_QUERY_BYTES));
    if fallback.is_some() {
        router = router.fallback(proxy);
    }
    router.with_state(Arc::new(QueryState {
        query_engine,
        fallback,
    }))
}

/// Passes a request on to the existing database, its body as it arrives,
/// with `x-asap-execution: forwarded`.
async fn proxy(
    State(state): State<Arc<QueryState>>,
    method: Method,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    body: Body,
) -> Response {
    let body = match body.size_hint().exact() {
        Some(0) => RequestBody::InMemory(Bytes::new()),
        _ => RequestBody::Arriving(body),
    };
    forward_path(&state, uri.path(), method, uri.query(), &headers, body).await
}

/// Answers a planned instant query from the plan, at its last ready
/// evaluation time; forwards anything else.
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
    let asked_ms = instant
        .time_ms
        .unwrap_or_else(asap_query_engine::wall_clock_ms);
    let reason = match state.query_engine.instant(&instant.query, asked_ms).await {
        Ok((time_ms, samples)) => {
            let response = crate::VectorResponse { time_ms, samples };
            let mut response = axum::Json(response).into_response();
            response
                .headers_mut()
                .insert(EXECUTION_HEADER, HeaderValue::from_static(ANSWERED_BY_PLAN));
            if time_ms != asked_ms {
                with_evaluation_time(&mut response, seconds(time_ms).to_string());
            }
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

/// Answers a planned range query from the plan, one evaluation per step that
/// is ready; forwards anything else.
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
        Ok((moved_to, body)) => {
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
                .insert(EXECUTION_HEADER, HeaderValue::from_static(ANSWERED_BY_PLAN));
            if let Some((first_ms, last_ms)) = moved_to {
                let times = format!("{}/{}", seconds(first_ms), seconds(last_ms));
                with_evaluation_time(&mut response, times);
            }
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

/// Says in `response` that it was computed for `time`, not for the time asked
/// for (`x-asap-evaluation-time`).
fn with_evaluation_time(response: &mut Response, time: String) {
    let value = HeaderValue::from_str(&time).expect("digits are a valid header value");
    response.headers_mut().insert(EVALUATION_TIME_HEADER, value);
}

/// `ms` since the epoch as the seconds the Prometheus HTTP API uses.
fn seconds(ms: i64) -> f64 {
    ms as f64 / 1000.0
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

/// Runs a planned query at every ready step of `range` through the query
/// engine and writes the response body, with the first and the last step when
/// they are not the ones asked for; why not, if any step is unanswered.
async fn answer_range(
    query_engine: &QueryEngine,
    range: &RangeQuery,
) -> Result<(Option<(i64, i64)>, Vec<u8>), NotAnswered> {
    let steps = query_engine
        .range(&range.query, range.start_ms, range.end_ms, range.step_ms)
        .await?;
    let ends = |steps: &[(i64, _)]| Some((steps.first()?.0, steps.last()?.0));
    let moved_to = ends(&steps).filter(|&used| used != (range.start_ms, range.last_step_ms()));
    // Grouping every step's answer by series and writing the JSON takes
    // long for a long range of many series (241 steps of 2,800 series:
    // about 0.85 s), all of it without an await, even when every step is
    // cached. On a runtime worker it would hold up the connections queued
    // on that worker, instant queries and Remote Write included, and with
    // every worker so busy no timer or socket is polled: built on the
    // blocking pool instead.
    let failed = |error: String| NotAnswered::new(QueryRunError::Execution(error));
    let body = tokio::task::spawn_blocking(move || {
        crate::range_response_body(&steps)
            .map_err(|error| failed(format!("the range response: {error}")))
    })
    .await
    .map_err(|error| failed(format!("building the range response: {error}")))??;
    Ok((moved_to, body))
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
        .insert(EXECUTION_HEADER, HeaderValue::from_static(REFUSED));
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
    let body = RequestBody::InMemory(body);
    forward_path(state, &path, method, query.as_deref(), headers, body).await
}

/// Forwards the request, as received, to `path` of the existing database
/// ([`PrometheusHttpFallback::forward`]) and answers with its
/// status, `Content-Type`, `Location` and body, sent on as it arrives; 502
/// with the reason when the server cannot be reached or does not answer in
/// time, 400 when the client did not send its body correctly.
async fn forward_path(
    state: &QueryState,
    path: &str,
    method: Method,
    query: Option<&str>,
    headers: &HeaderMap,
    body: RequestBody,
) -> Response {
    let Some(fallback) = &state.fallback else {
        return not_answered("there is no existing database to forward the request to");
    };
    let upstream = match fallback.forward(method, path, query, headers, body).await {
        Ok(upstream) => upstream,
        Err(ForwardError::Server(error)) => {
            return (StatusCode::BAD_GATEWAY, error.message).into_response();
        }
        Err(ForwardError::Client(error)) => {
            let message = format!("reading the body of the request: {error}\n");
            return (StatusCode::BAD_REQUEST, message).into_response();
        }
    };
    let status = upstream.status();
    let copied = [
        header::CONTENT_TYPE,
        header::CONTENT_LENGTH,
        // Of a redirect that was not followed.
        header::LOCATION,
        // How to log in, and when to try again.
        header::WWW_AUTHENTICATE,
        header::RETRY_AFTER,
    ]
    .map(|name| (upstream.headers().get(&name).cloned(), name));
    let mut response = (status, Body::from_stream(fallback.body(upstream))).into_response();
    for (value, name) in copied {
        if let Some(value) = value {
            response.headers_mut().insert(name, value);
        }
    }
    response
        .headers_mut()
        .insert(EXECUTION_HEADER, HeaderValue::from_static(FORWARDED));
    response
}
