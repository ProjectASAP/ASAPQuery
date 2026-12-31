//! `asapdb status`: a server's state, and for a server that has a plan its
//! plan and counters, read from `/api/v1/status/asap` and `/metrics`.

use std::fmt::Write;
use std::process::ExitCode;

use anyhow::Context;
use asap_data_plane_server::{ServerState, STATUS_PATH};
use serde::Deserialize;
use serde_json::Value;

use crate::connection::ServerConnection;

/// Report a server's state on the first line, with an exit code per state:
/// `running` (0), `planning` (5), `not ready` (3) or `unreachable` (4). For
/// a server that has installed its plan, also print the plan's id and queries, the
/// watermark, and the samples accepted and dropped.
#[derive(clap::Args, Debug)]
pub struct StatusArgs {
    #[command(flatten)]
    pub connection: ServerConnection,
}

/// `asapdb status`: prints the server's state and returns its exit code.
/// `Err` for any other failure, such as an answer that is not AsapDB's.
pub async fn run(args: &StatusArgs) -> anyhow::Result<ExitCode> {
    let connection = &args.connection;
    let client = connection.client()?;
    let response = match client.get(connection.url(STATUS_PATH)).send().await {
        Ok(response) => response,
        // An invalid URL.
        Err(error) if error.is_builder() => {
            return Err(connection.request_error(STATUS_PATH, error));
        }
        Err(error) => {
            println!("unreachable");
            eprintln!("{}", connection.request_error(STATUS_PATH, error));
            return Ok(ExitCode::from(4));
        }
    };
    let http_status = response.status();
    let body = response
        .text()
        .await
        .map_err(|error| connection.request_error(STATUS_PATH, error))?;
    let status = serde_json::from_str::<Value>(&body).unwrap_or_default();
    let Ok(state) = ServerState::deserialize(&status["state"]) else {
        anyhow::bail!(
            "{} is not an AsapDB server: {STATUS_PATH} answered {http_status}",
            connection.server
        );
    };
    let code = match state {
        ServerState::Running => 0,
        ServerState::NotReady => 3,
        ServerState::Planning => 5,
    };
    println!("{}", status["state"].as_str().unwrap_or_default());
    if status.get("plan_id").is_some() {
        let metrics = connection.get_text(&client, "/metrics").await?;
        print!(
            "{}",
            details(&status, &metrics).context("reading the server's status")?
        );
    }
    Ok(ExitCode::from(code))
}

/// The lines after the state, from the server's status and `/metrics` text;
/// `None` when the status lacks a field.
fn details(status: &Value, metrics: &str) -> Option<String> {
    let mut out = String::new();
    let queries = status["queries"].as_array()?;
    writeln!(out, "plan                {}", status["plan_id"].as_str()?).ok()?;
    writeln!(out, "queries             {}", queries.len()).ok()?;
    for query in queries {
        writeln!(out, "  {}", query.as_str()?).ok()?;
    }
    let watermark = match status.get("watermark_ms")?.as_i64() {
        Some(ms) => format!("{ms} ms"),
        None => "none yet".into(),
    };
    writeln!(out, "watermark           {watermark}").ok()?;
    let backlog = status["precompute_backlog"].as_u64()?;
    writeln!(out, "precompute backlog  {backlog} windows").ok()?;
    writeln!(out, "samples by outcome").ok()?;
    for (outcome, count) in samples_by_outcome(metrics) {
        writeln!(out, "  {outcome:<18}{count}").ok()?;
    }
    let raw = |name: &str| {
        let line = metrics
            .lines()
            .find_map(|line| line.strip_prefix(name)?.strip_prefix(' '));
        line.unwrap_or("0")
    };
    writeln!(
        out,
        "raw data            {} bytes, {} samples",
        raw("asap_raw_data_bytes"),
        raw("asap_raw_data_samples")
    )
    .ok()?;
    Some(out)
}

/// `asap_samples_total{outcome}` in a `/metrics` text, by outcome.
fn samples_by_outcome(metrics: &str) -> impl Iterator<Item = (&str, &str)> {
    metrics.lines().filter_map(|line| {
        line.strip_prefix("asap_samples_total{outcome=\"")?
            .split_once("\"} ")
    })
}
