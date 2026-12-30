//! `POST /api/v1/import`: a VictoriaMetrics Remote Write body, decoded with
//! the ingest engine's [`InterningSampleBuilder`] and handed to the
//! installed ingest engine, as `/api/v1/write` hands a Prometheus one.

use std::cell::RefCell;
use std::sync::Arc;

use asap_ingest_engine::InstalledPrecompute;
use asap_ingest_engine::{InterningSampleBuilder, RawSample};
use asap_ingest_prometheus_remote_write::{refusal, write_reply, Limits};
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::Router;

use crate::{Decoder, VictoriaMetricsRemoteWriteError};

/// What `/api/v1/import` needs: the installed ingest engine and the
/// request limits.
struct ImportState {
    ingest: InstalledPrecompute,
    limits: Limits,
}

/// `POST /api/v1/import` over `ingest`, bodies over
/// `limits.max_compressed_bytes` refused with 413.
pub fn router(ingest: InstalledPrecompute, limits: Limits) -> Router {
    let body_limit = DefaultBodyLimit::max(limits.max_compressed_bytes);
    Router::new()
        .route("/api/v1/import", post(import).layer(body_limit))
        .with_state(Arc::new(ImportState { ingest, limits }))
}

/// The samples of a zstd-compressed VictoriaMetrics Remote Write body, as
/// [`asap_ingest_prometheus_remote_write::decode_samples`] decodes a Prometheus one
/// (`Decoder::decode`).
pub fn decode_samples(
    body: &[u8],
    builder: &InterningSampleBuilder,
    limits: &Limits,
) -> Result<Vec<RawSample>, VictoriaMetricsRemoteWriteError> {
    thread_local! {
        static DECODER: RefCell<Decoder<InterningSampleBuilder>> = RefCell::new(Decoder::new(InterningSampleBuilder::default()));
    }
    DECODER.with_borrow_mut(|decoder| {
        if decoder.builder() != builder {
            *decoder = Decoder::new(builder.clone());
        }
        decoder.decode(body, limits)
    })
}

/// A VictoriaMetrics Remote Write body (the Remote Write protobuf,
/// zstd-compressed), ingested as `/api/v1/write` ingests a Prometheus one;
/// 204 once the engine has it.
async fn import(State(state): State<Arc<ImportState>>, body: Bytes) -> Response {
    let samples = match decode_samples(&body, state.ingest.sample_builder(), &state.limits) {
        Ok(samples) => samples,
        Err(error) => return (StatusCode::BAD_REQUEST, error.to_string()).into_response(),
    };
    if samples.is_empty() {
        return StatusCode::NO_CONTENT.into_response();
    }
    match state.ingest.try_ingest(samples) {
        Ok(violations) => write_reply(violations),
        Err(error) => refusal(error, "VictoriaMetrics Remote Write").into_response(),
    }
}
