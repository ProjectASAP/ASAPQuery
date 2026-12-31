//! ClickHouse's routes, as ASAPQuery serves them: `/clickhouse/query`
//! (a planned SQL query answered by the query engine, with or without a
//! ClickHouse server; anything else forwarded to it) and
//! `/clickhouse/ping`.

use std::sync::Arc;

use asap_query_engine::{
    forward_reason_header_text, Fallback, FallbackClient, QueryEngine, QueryRequest, QueryResult,
    ANSWERED_BY_PLAN, EXECUTION_HEADER, FORWARDED, FORWARD_REASON_HEADER, REFUSED,
};
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, RawQuery, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::Router;

use crate::fallback::ClickHouseHttpFallback;

/// What the ClickHouse routes need: the query engine, and the ClickHouse
/// server's clients, if any. A query received by `GET` is forwarded by
/// `GET`, so ClickHouse applies its own rule for a `GET` (read-only); the
/// others by `POST`.
struct ClickHouseState {
    query_engine: Arc<QueryEngine>,
    forward_by_get: Option<Arc<dyn FallbackClient>>,
    forward_by_post: Option<Arc<dyn FallbackClient>>,
}

/// The longest body of a query, which is read whole to look the query up in
/// the plan; a longer one gets 413.
const MAX_QUERY_BYTES: usize = 10 << 20;

/// The ClickHouse routes over `query_engine`, forwarding the queries the
/// plan does not answer to `fallback`; without one they are refused.
pub fn router(query_engine: Arc<QueryEngine>, fallback: Option<ClickHouseHttpFallback>) -> Router {
    let forward_by_get = fallback
        .as_ref()
        .map(|fallback| Arc::new(fallback.by_get()) as Arc<dyn FallbackClient>);
    let forward_by_post = fallback.map(|fallback| Arc::new(fallback) as Arc<dyn FallbackClient>);
    Router::new()
        .route(
            "/clickhouse/query",
            get(clickhouse_get).post(clickhouse_post),
        )
        .route("/clickhouse/ping", get(clickhouse_ping))
        .layer(DefaultBodyLimit::max(MAX_QUERY_BYTES))
        .with_state(Arc::new(ClickHouseState {
            query_engine,
            forward_by_get,
            forward_by_post,
        }))
}

/// `GET /clickhouse/query`: as [`clickhouse_post`], forwarded by `GET`.
async fn clickhouse_get(
    State(state): State<Arc<ClickHouseState>>,
    RawQuery(query): RawQuery,
    headers: HeaderMap,
) -> Response {
    let fallback = state.forward_by_get.clone();
    clickhouse_query(&state.query_engine, fallback, query, headers, Bytes::new()).await
}

/// `POST /clickhouse/query` (ASAPQuery's ClickHouse route): the query
/// ([`crate::parse_query`]), received now. Answered from the plan as
/// TabSeparated ([`QueryEngine`] matches a planned SQL query whatever
/// absolute time its window is written with), forwarded to ClickHouse with
/// the client's credentials ([`crate::credential_headers`],
/// [`answer_or_forward`]), or, without a ClickHouse server, refused (501,
/// the reason as text, as ASAPQuery answers a query it does not support);
/// 400 without a query. A query asking for another format than
/// TabSeparated (`default_format`, `X-ClickHouse-Format`) is not answered
/// from the plan; the format is forwarded.
async fn clickhouse_post(
    State(state): State<Arc<ClickHouseState>>,
    RawQuery(query): RawQuery,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let fallback = state.forward_by_post.clone();
    clickhouse_query(&state.query_engine, fallback, query, headers, body).await
}

/// `GET /clickhouse/ping`: up, as ASAPQuery's ClickHouse adapter answers.
async fn clickhouse_ping() -> Response {
    let body = serde_json::json!({"status": "ok", "adapter": "ClickHouseHTTP", "version": "1.0.0"});
    axum::Json(body).into_response()
}

async fn clickhouse_query(
    query_engine: &QueryEngine,
    fallback: Option<Arc<dyn FallbackClient>>,
    query: Option<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let now_ms = asap_query_engine::wall_clock_ms();
    let header = |name: &str| {
        headers
            .get(name)
            .and_then(|value| value.to_str().ok())
            .map(str::to_string)
    };
    let content_type = header("content-type");
    let request = match crate::parse_query(query.as_deref(), content_type.as_deref(), &body, now_ms)
    {
        Ok(request) => request,
        Err(missing) => return (StatusCode::BAD_REQUEST, missing.to_string()).into_response(),
    };
    let format = crate::requested_format(query.as_deref(), header);
    let mut forwarded_headers = crate::credential_headers(query.as_deref(), header);
    if let Some(format) = &format {
        forwarded_headers.push(("X-ClickHouse-Format".into(), format.clone()));
    }
    let encode = |result: &QueryResult| {
        let body = crate::tab_separated(result).map_err(|e| e.to_string())?;
        let content_type = crate::TAB_SEPARATED_CONTENT_TYPE;
        Ok(([(header::CONTENT_TYPE, content_type)], body).into_response())
    };
    let answer = match format {
        Some(format) if !crate::is_tab_separated(&format) => Err(format),
        _ => Ok(encode),
    };
    let refuse = |reason: &str| (StatusCode::NOT_IMPLEMENTED, reason.to_string()).into_response();
    answer_or_forward(
        query_engine,
        fallback,
        &request,
        &forwarded_headers,
        answer,
        refuse,
    )
    .await
}

/// Answers `request` from the plan through the query engine, written by
/// `encode` (`x-asap-execution: plan`; 501 with the reason when the
/// protocol cannot express the result), unless `encode` is the format the
/// client asked for that the plan's answers are not written in. Otherwise
/// sends it to `fallback` with `forwarded_headers` (the client's
/// credentials) and answers with the server's status, `Content-Type` and
/// body (`x-asap-execution: forwarded`, and `x-asap-forward-reason` for a
/// planned query the plan did not answer); 502 with the reason when the
/// server cannot be reached or its response cannot be read. Without a
/// fallback, the query is refused with the reason, written by `refuse` (`x-asap-execution: refused`).
async fn answer_or_forward(
    query_engine: &QueryEngine,
    fallback: Option<Arc<dyn FallbackClient>>,
    request: &QueryRequest,
    forwarded_headers: &[(String, String)],
    encode: Result<impl FnOnce(&QueryResult) -> Result<Response, String>, String>,
    refuse: impl FnOnce(&str) -> Response,
) -> Response {
    let can_forward = fallback.is_some();
    let encode = match encode {
        Ok(encode) => encode,
        Err(format) => {
            let reason = format!("the plan's answers are written as TabSeparated, not {format}");
            return forward_or_refuse(
                Fallback::because(reason, can_forward),
                fallback,
                request,
                forwarded_headers,
                refuse,
            )
            .await;
        }
    };
    let dispatched = query_engine
        .answer(request)
        .await
        .map(|result| (result, encode));
    let reason = match dispatched {
        Ok((result, encode)) => {
            return match encode(&result) {
                Ok(mut response) => {
                    response
                        .headers_mut()
                        .insert(EXECUTION_HEADER, HeaderValue::from_static(ANSWERED_BY_PLAN));
                    response
                }
                Err(reason) => (StatusCode::NOT_IMPLEMENTED, reason).into_response(),
            };
        }
        Err(reason) => reason,
    };
    let decision = Fallback::new(reason, &request.query, can_forward);
    forward_or_refuse(decision, fallback, request, forwarded_headers, refuse).await
}

/// Carries out `decision` for `request`: sends it to `fallback` with
/// `forwarded_headers` and answers with the server's reply, or refuses it
/// with `refuse`.
async fn forward_or_refuse(
    decision: Fallback,
    fallback: Option<Arc<dyn FallbackClient>>,
    request: &QueryRequest,
    forwarded_headers: &[(String, String)],
    refuse: impl FnOnce(&str) -> Response,
) -> Response {
    let (Fallback::Forward { reason }, Some(fallback)) = (&decision, fallback) else {
        let reason = match decision {
            Fallback::Refuse { reason } => reason,
            Fallback::Forward { reason } => reason.unwrap_or_default(),
        };
        let mut response = refuse(&reason);
        response
            .headers_mut()
            .insert(EXECUTION_HEADER, HeaderValue::from_static(REFUSED));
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
        .insert(EXECUTION_HEADER, HeaderValue::from_static(FORWARDED));
    if let Some(reason) = reason {
        let value = HeaderValue::from_str(&forward_reason_header_text(&reason))
            .expect("visible ASCII is a valid header value");
        response.headers_mut().insert(FORWARD_REASON_HEADER, value);
    }
    response
}
