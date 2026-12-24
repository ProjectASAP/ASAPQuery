//! `asapdb-cli status`: a running server's installed plan and counters, read
//! from `/api/v1/status/asap` and `/metrics`.

use std::collections::BTreeMap;
use std::fmt;

use serde_json::Value;

use crate::connection::ServerConnection;

/// Print a running server's installed plan, watermark, precompute backlog,
/// samples by outcome and raw data held.
#[derive(clap::Args, Debug)]
pub struct StatusArgs {
    #[command(flatten)]
    pub connection: ServerConnection,
}

/// Ingestion's watermark, as the server reports it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Watermark {
    /// The server's status has no `watermark_ms` (an older server).
    NotReported,
    /// Ingestion has no watermark yet (`null`).
    NoneYet,
    /// The watermark (ms).
    AtMs(i64),
}

/// What a running server reports of itself; `None` where it reports
/// nothing.
#[derive(Debug, Clone, PartialEq)]
pub struct ServerStatus {
    /// The installed plan's id.
    pub plan_id: Option<String>,
    /// The installed plan's queries, in root order.
    pub queries: Option<Vec<String>>,
    pub watermark: Watermark,
    /// Refresh windows closed and not yet refreshed.
    pub precompute_backlog: Option<u64>,
    /// Whether the engine's ingest and precompute threads run.
    pub engine_running: Option<bool>,
    /// Samples by what ingestion did with them
    /// (`asap_samples_total{outcome}`); empty when `/metrics` has none.
    pub samples_by_outcome: BTreeMap<String, u64>,
    /// Bytes of raw samples held (`asap_raw_data_bytes`).
    pub raw_data_bytes: Option<u64>,
    /// Raw samples held (`asap_raw_data_samples`).
    pub raw_data_samples: Option<u64>,
}

/// Reads the server's status and metrics.
pub async fn status(connection: &ServerConnection) -> anyhow::Result<ServerStatus> {
    let client = connection.client()?;
    let status: Value =
        serde_json::from_str(&connection.get_text(&client, "/api/v1/status/asap").await?)?;
    let metrics = connection.get_text(&client, "/metrics").await?;
    let gauge = |name: &str| {
        metrics
            .lines()
            .filter_map(|line| line.strip_prefix(name)?.strip_prefix(' '))
            .find_map(|value| value.parse::<f64>().ok())
            .map(|value| value as u64)
    };
    let watermark = match status.get("watermark_ms") {
        None => Watermark::NotReported,
        Some(value) => value.as_i64().map_or(Watermark::NoneYet, Watermark::AtMs),
    };
    Ok(ServerStatus {
        plan_id: status["plan_id"].as_str().map(str::to_string),
        queries: status["queries"].as_array().map(|queries| {
            queries
                .iter()
                .filter_map(|query| query.as_str().map(str::to_string))
                .collect()
        }),
        watermark,
        precompute_backlog: status["precompute_backlog"].as_u64(),
        engine_running: status["engine_running"].as_bool(),
        samples_by_outcome: samples_by_outcome(&metrics),
        raw_data_bytes: gauge("asap_raw_data_bytes"),
        raw_data_samples: gauge("asap_raw_data_samples"),
    })
}

/// `asap_samples_total{outcome}` in a `/metrics` text, by outcome.
pub fn samples_by_outcome(metrics: &str) -> BTreeMap<String, u64> {
    metrics
        .lines()
        .filter_map(|line| {
            let rest = line.strip_prefix("asap_samples_total{outcome=\"")?;
            let (outcome, value) = rest.split_once("\"} ")?;
            Some((outcome.to_string(), value.parse::<f64>().ok()? as u64))
        })
        .collect()
}

/// What the line shows for a value the server did not report.
const NOT_REPORTED: &str = "(not reported)";

impl fmt::Display for ServerStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let or_not_reported =
            |value: Option<String>| value.unwrap_or_else(|| NOT_REPORTED.to_string());
        writeln!(
            f,
            "plan                {}",
            or_not_reported(self.plan_id.clone())
        )?;
        match &self.queries {
            Some(queries) => {
                writeln!(f, "queries             {}", queries.len())?;
                for query in queries {
                    writeln!(f, "  {query}")?;
                }
            }
            None => writeln!(f, "queries             {NOT_REPORTED}")?,
        }
        let watermark = match self.watermark {
            Watermark::NotReported => NOT_REPORTED.to_string(),
            Watermark::NoneYet => "none yet".to_string(),
            Watermark::AtMs(ms) => format!("{ms} ms"),
        };
        writeln!(f, "watermark           {watermark}")?;
        writeln!(
            f,
            "precompute backlog  {}",
            or_not_reported(self.precompute_backlog.map(|n| format!("{n} windows")))
        )?;
        writeln!(
            f,
            "engine              {}",
            or_not_reported(
                self.engine_running
                    .map(|running| if running { "running" } else { "stopped" }.to_string())
            )
        )?;
        if self.samples_by_outcome.is_empty() {
            writeln!(f, "samples by outcome  {NOT_REPORTED}")?;
        } else {
            writeln!(f, "samples by outcome")?;
            for (outcome, count) in &self.samples_by_outcome {
                writeln!(f, "  {outcome:<18}{count}")?;
            }
        }
        let raw = match (self.raw_data_bytes, self.raw_data_samples) {
            (None, None) => NOT_REPORTED.to_string(),
            (bytes, samples) => format!(
                "{} bytes, {} samples",
                or_not_reported(bytes.map(|n| n.to_string())),
                or_not_reported(samples.map(|n| n.to_string()))
            ),
        };
        writeln!(f, "raw data            {raw}")
    }
}

/// `asapdb-cli status`: prints the server's status.
pub async fn run(args: &StatusArgs) -> anyhow::Result<()> {
    print!("{}", status(&args.connection).await?);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A field the server does not report prints as such, not blank.
    #[test]
    fn a_missing_field_says_it_is_not_reported() {
        let status = ServerStatus {
            plan_id: None,
            queries: None,
            watermark: Watermark::NotReported,
            precompute_backlog: Some(0),
            engine_running: Some(true),
            samples_by_outcome: BTreeMap::new(),
            raw_data_bytes: None,
            raw_data_samples: None,
        };
        let text = status.to_string();
        assert!(
            text.contains("plan                (not reported)"),
            "{text}"
        );
        assert!(
            text.contains("watermark           (not reported)"),
            "{text}"
        );
        assert!(
            text.contains("samples by outcome  (not reported)"),
            "{text}"
        );
        assert!(text.contains("precompute backlog  0 windows"), "{text}");
    }
}
