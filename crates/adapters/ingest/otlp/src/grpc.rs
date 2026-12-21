//! OTLP metrics over gRPC: the `MetricsService/Export` method, served as
//! the OTLP/gRPC specification asks (port 4317 by convention), handing each
//! request's message to an [`ExportMetrics`] as it arrived, gzip-compressed
//! or not: the bytes are the same `ExportMetricsServiceRequest` an
//! OTLP/HTTP body holds, so the caller decodes (and gunzips) them with the
//! same [`Decoder`](crate::Decoder) and its decompressed size limit.
//!
//! The one gRPC frame of a unary request is read here rather than by
//! tonic's codec: tonic gunzips a message with no bound on its
//! decompressed size, and checks its size limit on the compressed frame
//! only.

use std::sync::Arc;

use bytes::{Buf, Bytes};
use http_body_util::{BodyExt, Full, LengthLimitError, Limited};
use tonic::codegen::{http, Body, BoxFuture, Context, Poll, Service, StdError};
use tonic::server::NamedService;
use tonic::Status;

const SERVICE_NAME: &str = "opentelemetry.proto.collector.metrics.v1.MetricsService";
const EXPORT_PATH: &str = "/opentelemetry.proto.collector.metrics.v1.MetricsService/Export";
/// A gRPC frame's header: its compressed flag and its length.
const FRAME_HEADER_BYTES: usize = 5;

/// What answers an export: the request's `ExportMetricsServiceRequest`
/// bytes, gzip-compressed when `gzip`, in; an encoded
/// `ExportMetricsServiceResponse` ([`export_response_body`](crate::export_response_body))
/// or a gRPC status out (`InvalidArgument` for a malformed request,
/// `Unavailable` for one the sender should retry).
#[tonic::async_trait]
pub trait ExportMetrics: Send + Sync + 'static {
    async fn export(&self, message: Bytes, gzip: bool) -> Result<Vec<u8>, Status>;
}

/// The gRPC `MetricsService`, for `tonic::transport::Server::add_service`.
pub struct MetricsServiceServer<E> {
    exporter: Arc<E>,
    max_message_bytes: usize,
}

impl<E> MetricsServiceServer<E> {
    /// Serves `exporter`, refusing (`ResourceExhausted`) a message over
    /// `max_message_bytes` as sent (compressed, when it is).
    pub fn new(exporter: Arc<E>, max_message_bytes: usize) -> Self {
        Self {
            exporter,
            max_message_bytes,
        }
    }
}

impl<E> Clone for MetricsServiceServer<E> {
    fn clone(&self) -> Self {
        Self {
            exporter: self.exporter.clone(),
            max_message_bytes: self.max_message_bytes,
        }
    }
}

impl<E> NamedService for MetricsServiceServer<E> {
    const NAME: &'static str = SERVICE_NAME;
}

impl<E, B> Service<http::Request<B>> for MetricsServiceServer<E>
where
    E: ExportMetrics,
    B: Body<Data = Bytes> + Send + 'static,
    B::Error: Into<StdError> + Send + 'static,
{
    type Response = http::Response<tonic::body::BoxBody>;
    type Error = std::convert::Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<B>) -> Self::Future {
        let exporter = self.exporter.clone();
        let max_message_bytes = self.max_message_bytes;
        Box::pin(async move {
            let reply = match export(&*exporter, request, max_message_bytes).await {
                Ok(reply) => reply,
                Err(status) => return Ok((*status).into_http()),
            };
            let mut frame = Vec::with_capacity(FRAME_HEADER_BYTES + reply.len());
            frame.push(0);
            frame.extend_from_slice(&(reply.len() as u32).to_be_bytes());
            frame.extend_from_slice(&reply);
            let mut trailers = http::HeaderMap::new();
            trailers.insert(Status::GRPC_STATUS, http::HeaderValue::from_static("0"));
            let body = Full::new(Bytes::from(frame)).with_trailers(async { Some(Ok(trailers)) });
            let mut response = http::Response::new(tonic::body::boxed(body));
            response.headers_mut().insert(
                http::header::CONTENT_TYPE,
                tonic::metadata::GRPC_CONTENT_TYPE,
            );
            Ok(response)
        })
    }
}

/// Reads the request's one frame, at most `max_message_bytes` of message,
/// and hands it to `exporter`. The status is boxed: tonic's is large.
async fn export<E: ExportMetrics, B>(
    exporter: &E,
    request: http::Request<B>,
    max_message_bytes: usize,
) -> Result<Vec<u8>, Box<Status>>
where
    B: Body<Data = Bytes> + Send + 'static,
    B::Error: Into<StdError> + Send + 'static,
{
    if request.uri().path() != EXPORT_PATH {
        return Err(Box::new(Status::unimplemented(format!(
            "no method {}",
            request.uri().path()
        ))));
    }
    let encoding = request
        .headers()
        .get("grpc-encoding")
        .map(|value| value.to_str().unwrap_or("?").to_string());
    let gzip_encoded = match encoding.as_deref() {
        None | Some("identity") => false,
        Some("gzip") => true,
        Some(other) => {
            return Err(Box::new(Status::unimplemented(format!(
                "grpc-encoding {other:?} is not supported: send gzip or identity"
            ))))
        }
    };
    let too_large = || {
        Status::resource_exhausted(format!(
            "the message is larger than {max_message_bytes} bytes"
        ))
    };
    let mut body = Limited::new(request.into_body(), FRAME_HEADER_BYTES + max_message_bytes)
        .collect()
        .await
        .map_err(|error| match error.downcast_ref::<LengthLimitError>() {
            Some(_) => Box::new(too_large()),
            None => Box::new(Status::invalid_argument(format!(
                "the request body: {error}"
            ))),
        })?
        .to_bytes();
    if body.len() < FRAME_HEADER_BYTES {
        return Err(Box::new(Status::invalid_argument(
            "the request holds no gRPC frame",
        )));
    }
    let compressed = body.get_u8();
    let length = body.get_u32() as usize;
    if length != body.len() {
        return Err(Box::new(Status::invalid_argument(format!(
            "the gRPC frame says {length} bytes, the request holds {}",
            body.len()
        ))));
    }
    let gzip = match (compressed, gzip_encoded) {
        (0, _) => false,
        (1, true) => true,
        (1, false) => {
            return Err(Box::new(Status::internal(
                "a compressed message without a grpc-encoding",
            )))
        }
        (flag, _) => {
            return Err(Box::new(Status::invalid_argument(format!(
                "gRPC frame flag {flag} is not 0 or 1"
            ))))
        }
    };
    exporter.export(body, gzip).await.map_err(Box::new)
}
