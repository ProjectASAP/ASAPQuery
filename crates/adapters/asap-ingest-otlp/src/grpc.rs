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
/// The message encodings accepted, sent on every reply as gRPC asks of a
/// server refusing an encoding.
const ACCEPT_ENCODING: &str = "gzip,identity";

/// What answers an export: the request's `ExportMetricsServiceRequest`
/// bytes, gzip-compressed when `gzip`, in; an encoded
/// `ExportMetricsServiceResponse` ([`export_response_body`](crate::export_response_body))
/// or a gRPC status out (`InvalidArgument` for a malformed request,
/// `Unavailable` for one the sender should retry).
#[tonic::async_trait]
pub(crate) trait ExportMetrics: Send + Sync + 'static {
    async fn export(&self, message: Bytes, gzip: bool) -> Result<Vec<u8>, Status>;
}

/// The gRPC `MetricsService`, for `tonic::transport::Server::add_service`.
pub(crate) struct MetricsServiceServer<E> {
    exporter: Arc<E>,
    max_message_bytes: usize,
}

impl<E> MetricsServiceServer<E> {
    /// Serves `exporter`, refusing (`ResourceExhausted`) a message over
    /// `max_message_bytes` as sent (compressed, when it is).
    pub(crate) fn new(exporter: Arc<E>, max_message_bytes: usize) -> Self {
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
                Err(status) => {
                    let mut response = (*status).into_http();
                    response.headers_mut().insert(
                        "grpc-accept-encoding",
                        http::HeaderValue::from_static(ACCEPT_ENCODING),
                    );
                    return Ok(response);
                }
            };
            let mut frame = Vec::with_capacity(FRAME_HEADER_BYTES + reply.len());
            frame.push(0);
            frame.extend_from_slice(&(reply.len() as u32).to_be_bytes());
            frame.extend_from_slice(&reply);
            let mut trailers = http::HeaderMap::new();
            trailers.insert(Status::GRPC_STATUS, http::HeaderValue::from_static("0"));
            let body = Full::new(Bytes::from(frame)).with_trailers(async { Some(Ok(trailers)) });
            let mut response = http::Response::new(tonic::body::boxed(body));
            let headers = response.headers_mut();
            headers.insert(
                http::header::CONTENT_TYPE,
                tonic::metadata::GRPC_CONTENT_TYPE,
            );
            headers.insert(
                "grpc-accept-encoding",
                http::HeaderValue::from_static(ACCEPT_ENCODING),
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
    // Read only for a compressed frame: an uncompressed one is taken
    // whatever encoding the request names.
    let encoding = request
        .headers()
        .get("grpc-encoding")
        .map(|value| value.to_str().unwrap_or("?").to_string());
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
    let gzip = match (compressed, encoding.as_deref()) {
        (0, _) => false,
        (1, Some("gzip")) => true,
        (1, None | Some("identity")) => {
            return Err(Box::new(Status::internal(
                "a compressed message without a grpc-encoding",
            )))
        }
        (1, Some(other)) => {
            return Err(Box::new(Status::unimplemented(format!(
                "grpc-encoding {other:?} is not supported: send gzip or identity"
            ))))
        }
        (flag, _) => {
            return Err(Box::new(Status::invalid_argument(format!(
                "gRPC frame flag {flag} is not 0 or 1"
            ))))
        }
    };
    exporter.export(body, gzip).await.map_err(Box::new)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Records whether it was called, and with gzip.
    struct Recorder(std::sync::Mutex<Option<bool>>);

    #[tonic::async_trait]
    impl ExportMetrics for Recorder {
        async fn export(&self, _: Bytes, gzip: bool) -> Result<Vec<u8>, Status> {
            *self.0.lock().unwrap() = Some(gzip);
            Ok(Vec::new())
        }
    }

    /// An export of one frame with `flag`, its request naming `encoding`:
    /// the reply's `grpc-status` header (none on success, which sends it
    /// as a trailer), its `grpc-accept-encoding`, and what the exporter got.
    async fn export_with(
        flag: u8,
        encoding: &str,
    ) -> (Option<String>, Option<String>, Option<bool>) {
        let recorder = Arc::new(Recorder(std::sync::Mutex::new(None)));
        let mut server = MetricsServiceServer::new(recorder.clone(), 1024);
        let mut frame = vec![flag];
        frame.extend_from_slice(&3u32.to_be_bytes());
        frame.extend_from_slice(b"abc");
        let request = http::Request::post(EXPORT_PATH)
            .header("grpc-encoding", encoding)
            .body(Full::new(Bytes::from(frame)))
            .unwrap();
        let response = server.call(request).await.unwrap();
        let header = |name: &str| {
            response
                .headers()
                .get(name)
                .map(|value| value.to_str().unwrap().to_string())
        };
        let exported = *recorder.0.lock().unwrap();
        (
            header("grpc-status"),
            header("grpc-accept-encoding"),
            exported,
        )
    }

    /// An uncompressed frame is exported whatever encoding the request
    /// names; a compressed one in an encoding other than gzip is
    /// `Unimplemented`, the reply naming the encodings accepted.
    #[tokio::test]
    async fn the_encoding_is_read_only_for_a_compressed_frame() {
        let accepted = Some(ACCEPT_ENCODING.to_string());
        assert_eq!(
            export_with(0, "zstd").await,
            (None, accepted.clone(), Some(false))
        );
        assert_eq!(
            export_with(1, "gzip").await,
            (None, accepted.clone(), Some(true))
        );
        let unimplemented = Some((tonic::Code::Unimplemented as i32).to_string());
        assert_eq!(
            export_with(1, "zstd").await,
            (unimplemented, accepted, None)
        );
    }
}
