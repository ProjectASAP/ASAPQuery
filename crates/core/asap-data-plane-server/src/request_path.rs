//! The path a server may read in a request, however it is spelled, and the
//! paths on which a database takes samples.

/// `path` percent-decoded once, without empty, `.` and `..` segments and
/// without a trailing slash: `//api/v1/%69mport/` is `/api/v1/import`. A `\`
/// is a `/`, as in the URL parser that a request passed on goes through.
pub(crate) fn normalized(path: &str) -> String {
    let decoded = percent_encoding::percent_decode_str(path).decode_utf8_lossy();
    let mut segments = Vec::new();
    for segment in decoded.split(['/', '\\']) {
        match segment {
            "" | "." => {}
            ".." => {
                segments.pop();
            }
            segment => segments.push(segment),
        }
    }
    format!("/{}", segments.join("/"))
}

/// The route of this server that takes the samples a database takes on the
/// [`normalized`] `path`: the route itself, or another name that Prometheus or
/// VictoriaMetrics (`app/vminsert/main.go`) has for it.
pub(crate) fn ingest_route(path: &str) -> Option<&'static str> {
    match without_prometheus_prefix(path) {
        "/api/v1/write" | "/api/v1/push" => Some(asap_ingest_prometheus_remote_write::WRITE_PATH),
        "/api/v1/import" => Some(asap_ingest_victoriametrics_remote_write::IMPORT_PATH),
        "/v1/metrics"
        | "/api/v1/otlp/v1/metrics"
        | "/opentelemetry/v1/metrics"
        | "/opentelemetry/api/v1/push" => Some(asap_ingest_otlp::METRICS_PATH),
        _ => None,
    }
}

/// Whether VictoriaMetrics takes samples on the [`normalized`] `path` in a
/// format that AsapDB does not read, such as InfluxDB's or CSV.
pub(crate) fn takes_an_unsupported_format(path: &str) -> bool {
    let path = without_prometheus_prefix(path);
    path.starts_with("/api/v1/import/")
        || matches!(
            path,
            "/write"
                | "/api/v2/write"
                | "/influx/write"
                | "/influx/api/v2/write"
                | "/datadog/api/v1/series"
                | "/datadog/api/v2/series"
                | "/datadog/api/beta/sketches"
                | "/newrelic/infra/v2/metrics/events/bulk"
                | "/zabbixconnector/api/v1/history"
        )
}

/// VictoriaMetrics serves the paths of Prometheus under `/prometheus` too.
fn without_prometheus_prefix(path: &str) -> &str {
    match path.strip_prefix("/prometheus") {
        Some(rest) if rest.starts_with('/') => rest,
        _ => path,
    }
}

#[cfg(test)]
mod tests {
    use super::{ingest_route, normalized, takes_an_unsupported_format};

    #[test]
    fn a_path_that_only_reads_takes_no_samples() {
        for path in [
            "/api/v1/labels",
            "/prometheus/api/v1/query",
            "/api/v1/imports",
            "/prometheusapi/v1/write",
            "/",
        ] {
            assert_eq!(ingest_route(path), None, "{path}");
            assert!(!takes_an_unsupported_format(path), "{path}");
        }
    }

    #[test]
    fn every_spelling_of_a_path_is_one_path() {
        for path in [
            "/api/v1/import",
            "/api/v1/import/",
            "//api///v1/import//",
            "/api/v1/%69mport",
            "/api%2Fv1/import",
            "/api/v1/./x/../import",
            "/../api/v1/x/%2e%2E/import",
            r"/api/v1\import",
            r"/api\v1/import",
            r"/api/v1/x\..\import",
        ] {
            assert_eq!(normalized(path), "/api/v1/import", "{path}");
        }
        for path in ["/api/v1/import/prometheus", "/api/v1/imports", "/"] {
            assert_eq!(normalized(path), path);
        }
    }
}
