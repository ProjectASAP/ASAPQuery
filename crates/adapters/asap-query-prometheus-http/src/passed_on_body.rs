//! The bodies of a request that is passed on, and how long the existing
//! database may take for them. The time that the client takes to send its
//! request, or to read the response, is not the database's.

use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use axum::body::{Body, BodyDataStream, Bytes};
use futures::{stream, Stream, StreamExt};
use tokio::sync::watch;
use tokio::time::Instant;

/// The body of a request to pass on.
pub(crate) enum RequestBody {
    /// Sent again when the database redirects the request (307, 308).
    InMemory(Bytes),
    /// Sent as it arrives from the client, and not kept: a redirect cannot
    /// be followed.
    Arriving(Body),
}

/// What a request passed on waits for.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Upload {
    WaitsForClient,
    WaitsForDatabase {
        since: Instant,
    },
    /// The client did not send its body to the end, or not correctly.
    ClientFailed(String),
}

impl Upload {
    pub(crate) fn waits_for_database_now() -> Self {
        Self::WaitsForDatabase {
            since: Instant::now(),
        }
    }
}

/// A client's body that says in `upload` what it waits for.
pub(crate) struct ArrivingBody {
    body: BodyDataStream,
    upload: watch::Sender<Upload>,
}

impl ArrivingBody {
    pub(crate) fn new(body: Body, upload: watch::Sender<Upload>) -> Self {
        Self {
            body: body.into_data_stream(),
            upload,
        }
    }
}

impl Stream for ArrivingBody {
    type Item = Result<Bytes, axum::Error>;

    fn poll_next(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let next = self.body.poll_next_unpin(context);
        self.upload.send_replace(match &next {
            Poll::Pending => Upload::WaitsForClient,
            Poll::Ready(Some(Err(error))) => Upload::ClientFailed(error.to_string()),
            Poll::Ready(_) => Upload::waits_for_database_now(),
        });
        next
    }
}

impl Drop for ArrivingBody {
    /// Nothing more is sent: a body whose length is known is not read past
    /// its last byte.
    fn drop(&mut self) {
        self.upload.send_if_modified(|upload| {
            let waited = *upload == Upload::WaitsForClient;
            if waited {
                *upload = Upload::waits_for_database_now();
            }
            waited
        });
    }
}

/// Returns once `upload` has waited for the database for `timeout` without a
/// break.
pub(crate) async fn database_exceeds(timeout: Duration, mut upload: watch::Receiver<Upload>) {
    loop {
        let since = match &*upload.borrow_and_update() {
            Upload::WaitsForDatabase { since } => Some(*since),
            Upload::WaitsForClient | Upload::ClientFailed(_) => None,
        };
        let changed = async {
            // Without its sender, the state is final.
            if upload.changed().await.is_err() {
                std::future::pending::<()>().await;
            }
        };
        match since {
            Some(since) => {
                if tokio::time::timeout_at(since + timeout, changed)
                    .await
                    .is_err()
                {
                    return;
                }
            }
            None => changed.await,
        }
    }
}

/// The body of `response` as it arrives; an error, and the end, when the next
/// part takes longer than `timeout`.
pub(crate) fn response_body(
    response: reqwest::Response,
    timeout: Duration,
) -> impl Stream<Item = Result<Bytes, std::io::Error>> {
    stream::unfold(Some(response), move |response| async move {
        let mut response = response?;
        let failed = |error| Some((Err(error), None));
        match tokio::time::timeout(timeout, response.chunk()).await {
            Ok(Ok(Some(chunk))) => Some((Ok(chunk), Some(response))),
            Ok(Ok(None)) => None,
            Ok(Err(error)) => failed(std::io::Error::other(error)),
            Err(_) => failed(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                format!("nothing more arrived within {} s", timeout.as_secs_f64()),
            )),
        }
    })
}
