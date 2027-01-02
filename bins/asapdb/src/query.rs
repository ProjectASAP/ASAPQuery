//! `asapdb query`: a query sent to a running server's query API, its
//! answer printed as a table or as the server's raw response.

use std::collections::BTreeSet;

use asap_data_plane_server::{
    ANSWERED_BY_PLAN, EVALUATION_TIME_HEADER, EXECUTION_HEADER, FORWARDED, REFUSED,
};
use clap::error::ErrorKind;
use clap::{CommandFactory, ValueEnum};
use serde_json::Value;

use crate::connection::ServerConnection;

/// Send one query to a server and print the answer. `query` also prints, on
/// standard error, who answered (the plan, the existing database, or nobody)
/// and, when it is not the time you asked for, the time of the answer.
/// For PromQL, give `--time` for one point in time, or `--start`, `--end` and
/// `--step` for a range.
#[derive(clap::Args, Debug)]
pub struct QueryArgs {
    /// The text of the query.
    #[arg(long, help_heading = "Query")]
    pub query_string: String,
    /// The language of the query.
    #[arg(long, value_enum, default_value_t = QueryLanguage::Promql, help_heading = "Query")]
    pub language: QueryLanguage,
    /// PromQL: the time to answer the query for (Unix time in seconds, or RFC
    /// 3339). AsapDB answers for the last time at or before it that is ready.
    /// Default: now, by the server's clock.
    #[arg(long, conflicts_with_all = ["start", "end", "step"], help_heading = "Query")]
    pub time: Option<String>,
    /// PromQL: the first time of a range (Unix time in seconds, or RFC 3339).
    #[arg(long, requires_all = ["end", "step"], help_heading = "Query")]
    pub start: Option<String>,
    /// PromQL: the last time of a range (Unix time in seconds, or RFC 3339).
    #[arg(long, requires_all = ["start", "step"], help_heading = "Query")]
    pub end: Option<String>,
    /// PromQL: the time between two points of a range, in seconds or as a
    /// duration such as `15s`.
    #[arg(long, requires_all = ["start", "end"], help_heading = "Query")]
    pub step: Option<String>,
    /// How to print the answer.
    #[arg(long, value_enum, default_value_t = AnswerFormat::Table, help_heading = "Output")]
    pub format: AnswerFormat,
    #[command(flatten)]
    pub connection: ServerConnection,
}

/// The query languages the server answers.
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum QueryLanguage {
    /// PromQL.
    Promql,
    /// ClickHouse SQL.
    Sql,
}

/// How a query's answer is printed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum AnswerFormat {
    /// A table. For PromQL, it has one column per label, then `time` and
    /// `value`. For SQL, it has the columns of the query, without their names.
    Table,
    /// The body of the server's response, unchanged. For SQL, this is not JSON
    /// but text with tabs between the columns.
    Json,
}

/// What happened to the query, by the response's `x-asap-execution`.
fn what_happened(execution: &str) -> &str {
    match execution {
        ANSWERED_BY_PLAN => "answered by AsapDB",
        FORWARDED => "answered by the existing database",
        REFUSED => "query not answered",
        other => other,
    }
}

/// What `time`, the response's `x-asap-evaluation-time`, says about the answer.
fn time_used(time: &str) -> String {
    match time.split_once('/') {
        Some((first, last)) => format!(
            "for the times {first} to {last}, which AsapDB has ready, not the ones you asked for"
        ),
        None => {
            format!("for the time {time}, the last one ready at or before the time you asked for")
        }
    }
}

/// Sends `args`' query and returns the response body, reporting who
/// answered; `Err` with the server's status and body unless it answered 200.
async fn query(args: &QueryArgs) -> anyhow::Result<String> {
    let connection = &args.connection;
    let client = connection.client()?;
    let (path, params): (&str, Vec<(&str, &String)>) = match args.language {
        QueryLanguage::Sql => {
            if args.time.is_some() || args.start.is_some() {
                let message = "--time, --start, --end and --step are for PromQL: a SQL query \
                               names its own times";
                crate::Cli::command()
                    .error(ErrorKind::ArgumentConflict, message)
                    .exit();
            }
            ("/clickhouse/query", vec![("query", &args.query_string)])
        }
        QueryLanguage::Promql => match (&args.start, &args.end, &args.step) {
            (Some(start), Some(end), Some(step)) => (
                "/api/v1/query_range",
                vec![
                    ("query", &args.query_string),
                    ("start", start),
                    ("end", end),
                    ("step", step),
                ],
            ),
            _ => {
                let mut params = vec![("query", &args.query_string)];
                if let Some(time) = &args.time {
                    params.push(("time", time));
                }
                ("/api/v1/query", params)
            }
        },
    };
    let response = client
        .get(connection.url(path))
        .query(&params)
        .send()
        .await
        .map_err(|error| connection.request_error(path, error))?;
    let status = response.status();
    let header = |name| response.headers().get(name)?.to_str().ok();
    if let Some(execution) = header(EXECUTION_HEADER) {
        eprintln!("{}", what_happened(execution));
    }
    if let Some(time) = header(EVALUATION_TIME_HEADER) {
        eprintln!("{}", time_used(time));
    }
    let body = response
        .text()
        .await
        .map_err(|error| connection.request_error(path, error))?;
    if !status.is_success() {
        anyhow::bail!("the server answered {status}: {}", body.trim_end());
    }
    Ok(body)
}

/// `asapdb query`: prints the answer as `args.format` says.
pub async fn run(args: &QueryArgs) -> anyhow::Result<()> {
    let body = query(args).await?;
    match (args.format, args.language) {
        (AnswerFormat::Json, _) => print!("{}", body),
        (AnswerFormat::Table, QueryLanguage::Promql) => {
            print!("{}", promql_table(&serde_json::from_str(&body)?)?)
        }
        (AnswerFormat::Table, QueryLanguage::Sql) => {
            let rows: Vec<Vec<String>> = body
                .lines()
                .map(|line| line.split('\t').map(str::to_string).collect())
                .collect();
            if rows.is_empty() {
                println!("(no rows)");
            } else {
                print!("{}", table(&[], &rows));
            }
        }
    }
    Ok(())
}

/// A Prometheus query API response as a table: a column per label (the
/// metric name first), then `time` and `value`; a row per sample, a range
/// query's series one after another.
pub fn promql_table(response: &Value) -> anyhow::Result<String> {
    if response["status"] != "success" {
        anyhow::bail!(
            "the server answered {}: {}",
            response["errorType"].as_str().unwrap_or("an error"),
            response["error"].as_str().unwrap_or("")
        );
    }
    let data = &response["data"];
    let result = &data["result"];
    // (labels, [time, value]) per sample.
    let mut samples: Vec<(&serde_json::Map<String, Value>, &Value)> = Vec::new();
    let no_labels = serde_json::Map::new();
    match data["resultType"].as_str() {
        Some("vector") => {
            for series in result.as_array().into_iter().flatten() {
                let labels = series["metric"].as_object().unwrap_or(&no_labels);
                samples.push((labels, &series["value"]));
            }
        }
        Some("matrix") => {
            for series in result.as_array().into_iter().flatten() {
                let labels = series["metric"].as_object().unwrap_or(&no_labels);
                for point in series["values"].as_array().into_iter().flatten() {
                    samples.push((labels, point));
                }
            }
        }
        Some("scalar" | "string") => samples.push((&no_labels, result)),
        other => anyhow::bail!("unknown resultType {other:?}"),
    }
    let mut names: Vec<&str> = samples
        .iter()
        .flat_map(|(labels, _)| labels.keys().map(String::as_str))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    if let Some(at) = names.iter().position(|name| *name == "__name__") {
        names.remove(at);
        names.insert(0, "__name__");
    }
    let text = |value: &Value| match value {
        Value::String(text) => text.clone(),
        other => other.to_string(),
    };
    let rows: Vec<Vec<String>> = samples
        .iter()
        .map(|(labels, sample)| {
            let mut row: Vec<String> = names
                .iter()
                .map(|name| labels.get(*name).map(text).unwrap_or_default())
                .collect();
            row.push(text(&sample[0]));
            row.push(text(&sample[1]));
            row
        })
        .collect();
    if rows.is_empty() {
        return Ok("(no series)\n".to_string());
    }
    let mut header: Vec<&str> = names;
    header.extend(["time", "value"]);
    Ok(table(&header, &rows))
}

/// `rows` under `header` (none when empty), each column as wide as its
/// widest cell, two spaces apart.
fn table(header: &[&str], rows: &[Vec<String>]) -> String {
    let columns = rows
        .iter()
        .map(Vec::len)
        .chain([header.len()])
        .max()
        .unwrap_or(0);
    let mut widths = vec![0; columns];
    let header: Vec<String> = header.iter().map(|name| name.to_string()).collect();
    let all = (!header.is_empty())
        .then_some(&header)
        .into_iter()
        .chain(rows);
    for row in all.clone() {
        for (width, cell) in widths.iter_mut().zip(row) {
            *width = (*width).max(cell.chars().count());
        }
    }
    let mut out = String::new();
    for row in all {
        let cells: Vec<String> = row
            .iter()
            .zip(&widths)
            .map(|(cell, width)| format!("{cell:<width$}"))
            .collect();
        out.push_str(cells.join("  ").trim_end());
        out.push('\n');
    }
    out
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn a_vector_and_a_matrix_print_a_row_per_sample() {
        let vector = json!({"status": "success", "data": {"resultType": "vector", "result": [
            {"metric": {"job": "a"}, "value": [10, "1.5"]},
            {"metric": {"__name__": "up", "job": "bb"}, "value": [10, "2"]},
        ]}});
        assert_eq!(
            promql_table(&vector).unwrap(),
            "__name__  job  time  value\n          a    10    1.5\nup        bb   10    2\n"
        );
        let matrix = json!({"status": "success", "data": {"resultType": "matrix", "result": [
            {"metric": {"job": "a"}, "values": [[10, "1"], [20, "2"]]},
        ]}});
        assert_eq!(
            promql_table(&matrix).unwrap(),
            "job  time  value\na    10    1\na    20    2\n"
        );
        let empty = json!({"status": "success", "data": {"resultType": "vector", "result": []}});
        assert_eq!(promql_table(&empty).unwrap(), "(no series)\n");
        let error = json!({"status": "error", "errorType": "bad_data", "error": "parse error"});
        assert_eq!(
            promql_table(&error).unwrap_err().to_string(),
            "the server answered bad_data: parse error"
        );
    }
}
