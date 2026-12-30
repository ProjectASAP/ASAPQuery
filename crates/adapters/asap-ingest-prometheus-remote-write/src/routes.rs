//! `POST /api/v1/write`, and the replies the VictoriaMetrics route shares: a request is decoded with the ingest engine's
//! [`InterningSampleBuilder`] and handed to the installed ingest engine.

use std::cell::RefCell;
use std::sync::Arc;

use asap_ingest_engine::RawForwarder;
use asap_ingest_engine::SignViolations;
use asap_ingest_engine::{IngestError, InstalledPrecompute};
use asap_ingest_engine::{InterningSampleBuilder, RawSample};
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::Router;

use crate::{Decoder, Limits, RemoteWriteError};

/// What `/api/v1/write` needs: the installed ingest engine, the request
/// limits, and in forward mode the raw store's forwarder.
struct WriteState {
    ingest: InstalledPrecompute,
    limits: Limits,
    raw_forward: Option<Arc<RawForwarder>>,
}

/// `POST /api/v1/write` over `ingest`, bodies over
/// `limits.max_compressed_bytes` refused with 413. With `raw_forward`
/// (forward mode), each accepted body is also delivered to the raw store.
pub fn router(
    ingest: InstalledPrecompute,
    limits: Limits,
    raw_forward: Option<Arc<RawForwarder>>,
) -> Router {
    // axum refuses bodies over 2 MB by default; Remote Write allows up to
    // `max_compressed_bytes` and answers larger bodies with 413.
    let body_limit = DefaultBodyLimit::max(limits.max_compressed_bytes);
    let state = Arc::new(WriteState {
        ingest,
        limits,
        raw_forward,
    });
    Router::new()
        .route("/api/v1/write", post(write).layer(body_limit))
        .with_state(state)
}

/// The samples of a snappy-compressed Remote Write v1 body, each with its
/// interned series, in request order ([`Decoder::decode`]). Each thread
/// keeps its own decoder, so a request reuses the last one's buffer and,
/// with an equal `builder`, its series cache.
pub fn decode_samples(
    body: &[u8],
    builder: &InterningSampleBuilder,
    limits: &Limits,
) -> Result<Vec<RawSample>, RemoteWriteError> {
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

async fn write(State(state): State<Arc<WriteState>>, body: Bytes) -> Response {
    let timer = asap_self_instrumentation::Timer::start();
    match decode_samples(&body, state.ingest.sample_builder(), &state.limits) {
        Ok(samples) => {
            state.ingest.metrics().remote_write_decode.record(timer);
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
            let violations = match state.ingest.try_ingest(samples) {
                Ok(violations) => violations,
                Err(error) => return refusal(error, "Remote Write").into_response(),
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

/// A Remote Write reply once the engine has the request's samples: 204, or
/// 400 naming the samples refused for breaking their metric's declared
/// sign, the request's other samples stored: a partial write, as Remote
/// Write 2.0 lets a receiver answer, which the sender does not retry
/// (Remote Write 1.0 receivers, Prometheus's among them, roll the whole
/// request back on a 400 instead).
pub fn write_reply(violations: Option<SignViolations>) -> Response {
    match violations {
        None => StatusCode::NO_CONTENT.into_response(),
        Some(violations) => (StatusCode::BAD_REQUEST, violations.to_string()).into_response(),
    }
}

/// The status and reason of a Remote Write request the ingest engine
/// refused: 503 while it is busy or shutting down (senders retry), 500
/// once it has stopped (logged, with `protocol` naming the request).
pub fn refusal(error: IngestError, protocol: &str) -> (StatusCode, String) {
    match error {
        IngestError::Busy | IngestError::ShuttingDown => {
            (StatusCode::SERVICE_UNAVAILABLE, error.to_string())
        }
        // Only collector view states give it; Remote Write sends none.
        IngestError::ViewIdentity(_) => (StatusCode::BAD_REQUEST, error.to_string()),
        IngestError::Stopped => {
            tracing::error!("{protocol} refused: the engine has stopped");
            (StatusCode::INTERNAL_SERVER_ERROR, error.to_string())
        }
    }
}
