use async_trait::async_trait;

use crate::QueryRequest;

/// Response header of every query route naming what answered a query:
/// [`ANSWERED_BY_PLAN`], [`FORWARDED`] or [`REFUSED`]. Both query adapters'
/// routes set it.
pub const EXECUTION_HEADER: &str = "x-asap-execution";
/// [`EXECUTION_HEADER`]: the plan answered.
pub const ANSWERED_BY_PLAN: &str = "plan";
/// [`EXECUTION_HEADER`]: the existing database answered.
pub const FORWARDED: &str = "forwarded";
/// [`EXECUTION_HEADER`]: neither can answer.
pub const REFUSED: &str = "refused";
/// Response header of an answer computed for an earlier time than the request
/// asked for, in Unix seconds: the time of an instant query, or the first and
/// the last step of a range query, as `first/last`.
pub const EVALUATION_TIME_HEADER: &str = "x-asap-evaluation-time";
/// Response header of a forwarded planned query: why the plan did not
/// answer ([`forward_reason_header_text`]).
pub const FORWARD_REASON_HEADER: &str = "x-asap-forward-reason";

/// `reason` as the text of [`FORWARD_REASON_HEADER`]: characters a header
/// cannot carry (controls and non-ASCII) become `?`.
pub fn forward_reason_header_text(reason: &str) -> String {
    reason
        .chars()
        .map(|c| {
            if c == ' ' || c.is_ascii_graphic() {
                c
            } else {
                '?'
            }
        })
        .collect()
}

/// The client of the backend that answers a query the data plane does not:
/// a query that is not planned, not ready, or failed in the engine.
#[async_trait]
pub trait FallbackClient: Send + Sync {
    /// Sends the query to the backend, with the client's `headers` (name,
    /// value), and returns the backend's response as is.
    async fn execute(
        &self,
        request: &QueryRequest,
        headers: &[(String, String)],
    ) -> Result<FallbackResponse, FallbackError>;
}

/// The backend's HTTP response, passed to the client unchanged.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FallbackResponse {
    pub status_code: u16,
    /// The `Content-Type` header value, e.g. `application/json`.
    pub content_type: String,
    pub body: Vec<u8>,
}

/// The backend could not be reached or sent no response.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct FallbackError {
    pub message: String,
}

impl FallbackError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

#[cfg(test)]
mod tests {
    /// A forward reason with characters a header cannot carry is still sent,
    /// with those characters replaced.
    #[test]
    fn sanitizes_header_values() {
        assert_eq!(
            super::forward_reason_header_text("pane ending at 10 is missing"),
            "pane ending at 10 is missing"
        );
        assert_eq!(
            super::forward_reason_header_text("bad\nlabel é"),
            "bad?label ?"
        );
    }
}
