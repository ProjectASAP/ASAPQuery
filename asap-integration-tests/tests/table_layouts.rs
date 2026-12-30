//! Tables stored by a series key (`EngineOptions::table_layouts`,
//! `--table-layouts`): the key columns name a row's series and its other
//! text columns are fields of the row. The answers are the label layout's
//! and exact, whatever the key, whether views are built at ingestion or raw
//! rows are read at query time, and whichever protocol the rows arrive by.
//! A plan that reads such a table by whole label sets is refused.

mod common;

use std::collections::BTreeMap;
use std::sync::Arc;

use asap_data_plane_server::engine::{EngineOptions, PrecomputeMode};
use asap_data_plane_server::planning::plan_workload;
use asap_data_plane_server::{router, DataPlane};
use asap_ingest_engine::{CollectorViewOptions, TableLayouts};
use asap_ingest_file::{CsvTimestamps, FileFormat, FileSource};
use asap_ingest_prometheus_remote_write::{Label, Sample, TimeSeries, WriteRequest};
use asap_storage_engine::by_identity;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::Router;
use http_body_util::BodyExt;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::common::v1::{any_value, AnyValue, KeyValue};
use opentelemetry_proto::tonic::metrics::v1::{
    metric::Data, number_data_point, Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics,
};
use prost::Message as _;
use serde_json::json;
use tower::ServiceExt;

/// The evaluation time; the queries read `(60 s, 120 s]`.
const END_S: i64 = 120;
/// The label columns of a row, in [`Row`]'s order.
const COLUMNS: [&str; 3] = ["host", "region", "user"];
/// The series keys tried: a column the queries group by, one they filter
/// by, both, one they read as a field only, and none.
const KEYS: [&[&str]; 5] = [&["host"], &["user"], &["host", "user"], &["region"], &[]];

/// One table row: its columns' values, its time (ms) and its value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct Row {
    columns: [&'static str; 3],
    time_ms: i64,
    value: i64,
}

/// Every host (4) and user (3) at every second, each with one region, all
/// at the same millisecond: a series of a table keyed by any one column has
/// several rows at a time. Host `h3`'s rows have no region.
fn rows() -> Vec<Row> {
    let mut rows = Vec::new();
    for second in 1..=END_S {
        for (h, host) in ["h0", "h1", "h2", "h3"].into_iter().enumerate() {
            for (u, user) in ["u0", "u1", "u2"].into_iter().enumerate() {
                let region = if h == 3 {
                    ""
                } else {
                    ["eu", "us"][(h + u) % 2]
                };
                rows.push(Row {
                    columns: [host, region, user],
                    time_ms: second * 1000,
                    value: (second * 7 + (h * 3 + u) as i64 * 11) % 101,
                });
            }
        }
    }
    rows
}

/// The queries over `table`, each with the columns it groups by and the
/// `(column, value)` it keeps.
type Query = (String, &'static [usize], Option<(usize, &'static str)>);

fn queries(table: &str) -> Vec<Query> {
    let window = "time BETWEEN DATEADD(s, -60, NOW()) AND NOW()";
    vec![
        (
            format!("SELECT host, SUM(value) FROM {table} WHERE {window} GROUP BY host"),
            &[0],
            None,
        ),
        (
            format!(
                "SELECT user, SUM(value) FROM {table} WHERE host = 'h1' AND {window} GROUP BY user"
            ),
            &[2],
            Some((0, "h1")),
        ),
        (
            format!(
                "SELECT host, region, SUM(value) FROM {table} WHERE user = 'u2' AND {window} \
                 GROUP BY host, region"
            ),
            &[0, 1],
            Some((2, "u2")),
        ),
    ]
}

/// `query`'s answer computed from `rows`, as sorted TSV lines.
fn exact(rows: &[Row], (_, group_by, keeps): &Query) -> Vec<String> {
    let mut sums: BTreeMap<String, i64> = BTreeMap::new();
    for row in rows {
        let in_window = (END_S - 60) * 1000 < row.time_ms && row.time_ms <= END_S * 1000;
        if in_window && keeps.is_none_or(|(column, value)| row.columns[column] == value) {
            let group: Vec<&str> = group_by.iter().map(|&column| row.columns[column]).collect();
            *sums.entry(group.join("\t")).or_default() += row.value;
        }
    }
    sums.into_iter()
        .map(|(group, sum)| format!("{group}\t{sum}"))
        .collect()
}

/// The plan of [`queries`] over `table` every 10 s, exact, for a deployment
/// that keeps raw rows (read at query time) or not (views built at
/// ingestion).
fn plan_json(table: &str, raw_data_retained: bool) -> String {
    plan_of(table, queries(table), raw_data_retained)
}

/// [`plan_json`] of `queries` only.
fn plan_of(table: &str, queries: Vec<Query>, raw_data_retained: bool) -> String {
    let repeating: Vec<_> = queries
        .into_iter()
        .map(|(query, ..)| {
            json!({
                "query": query,
                "demand": {"fixed_interval_at": {"interval": 10000, "evaluation_phase": 0}},
                "requirements": {"accuracy": {"max_error": 0.0, "failure_probability": 0.0}},
                "predictability": {"predictable": {"known_at": null}},
            })
        })
        .collect();
    let workload = serde_json::from_value(json!({
        "query_workload": {
            "language": {"sql": "clickhouse_sql"}, "repeating_queries": repeating,
        },
        "data_workload": {
            "arrival": {"ingesting": {"rows_per_second": 12.0}},
            "sources": {table: {"series_count": 12, "sample_interval": 1000, "metric_type": "gauge"}},
        },
    }))
    .unwrap();
    let mut inputs = common::inputs(raw_data_retained);
    inputs.sql_tables = serde_json::from_value(json!([
        {"name": table, "time_column": "time", "label_columns": COLUMNS}
    ]))
    .unwrap();
    serde_json::to_string(&plan_workload(&workload, &inputs).unwrap().0).unwrap()
}

fn layouts(table: &str, key: &[&str]) -> Arc<TableLayouts> {
    let text = json!({table: {"series_key": key}}).to_string();
    Arc::new(TableLayouts::from_json(&text).unwrap())
}

/// Several ingest shards, so rows of one table are spread by series.
fn options(table_layouts: Arc<TableLayouts>) -> EngineOptions {
    EngineOptions {
        ingest_threads: 4,
        table_layouts,
        ..common::no_forward_options()
    }
}

fn data_plane(plan: &str, options: EngineOptions) -> (Router, Arc<DataPlane>) {
    let state = DataPlane::with_options(plan.into(), "http://127.0.0.1:1".into(), options);
    let state = Arc::new(state.unwrap());
    (router(state.clone()), state)
}

/// `rows` of `table`, one `TimeSeries` a row, without empty labels.
fn timeseries(table: &str, rows: &[Row]) -> Vec<TimeSeries> {
    rows.iter()
        .map(|row| TimeSeries {
            labels: labels(table, row)
                .map(|(name, value)| Label {
                    name: name.into(),
                    value: value.into(),
                })
                .collect(),
            samples: vec![Sample {
                timestamp: row.time_ms,
                value: row.value as f64,
            }],
        })
        .collect()
}

fn labels<'a>(table: &'a str, row: &Row) -> impl Iterator<Item = (&'static str, &'a str)> {
    [("__name__", table)]
        .into_iter()
        .chain(COLUMNS.into_iter().zip(row.columns))
        .filter(|(_, value)| !value.is_empty())
}

/// Every query's answer at [`END_S`], as sorted TSV lines.
async fn answers(app: &Router, table: &str) -> Vec<Vec<String>> {
    answers_of(app, queries(table)).await
}

async fn answers_of(app: &Router, queries: Vec<Query>) -> Vec<Vec<String>> {
    let mut answers = Vec::new();
    for (query, ..) in queries {
        let at_end = query.replace("NOW()", "'1970-01-01 00:02:00'");
        let request = Request::post("/clickhouse/query?default_format=TSV")
            .body(Body::from(at_end))
            .unwrap();
        let response = app.clone().oneshot(request).await.unwrap();
        let status = response.status();
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let body = String::from_utf8_lossy(&body).into_owned();
        assert_eq!(status, StatusCode::OK, "{query}: {body}");
        let mut lines: Vec<String> = body.lines().map(str::to_string).collect();
        lines.sort();
        answers.push(lines);
    }
    answers
}

fn exact_answers(rows: &[Row]) -> Vec<Vec<String>> {
    let queries = queries("");
    queries.iter().map(|query| exact(rows, query)).collect()
}

/// The identity text of the series of `row`'s `columns` in `table`.
fn identity(table: &str, row: &Row, columns: &[&str]) -> String {
    let labels: BTreeMap<&str, &str> = labels(table, row)
        .filter(|(name, _)| *name == "__name__" || columns.contains(name))
        .collect();
    serde_json::to_string(&labels).unwrap()
}

/// For the label layout and each key, with views and with raw reads: the
/// answers are exact; rows sent twice change nothing, though rows of one
/// series and time differ only in a field; late rows are merged into the
/// views. The table interns one series per key, never one per label set.
#[tokio::test(flavor = "multi_thread")]
async fn a_keyed_table_answers_as_the_label_layout_and_exactly() {
    let on_time = rows();
    // Rows of a closed window, of one series and time under most keys.
    let late = |user| Row {
        columns: ["h1", "eu", user],
        time_ms: 65_500,
        value: 1000,
    };
    let late = [late("u0"), late("u2")];
    let with_late: Vec<Row> = [&on_time[..], &late[..]].concat();
    for raw_data_retained in [false, true] {
        for key in std::iter::once(None).chain(KEYS.map(Some)) {
            let what = format!("key {key:?}, raw data retained {raw_data_retained}");
            let table = match key {
                None => format!("flows_labels_{raw_data_retained}"),
                Some(key) => format!("flows_by_{}_{raw_data_retained}", key.join("_")),
            };
            let layouts = key.map_or_else(Arc::default, |key| layouts(&table, key));
            let (app, state) = data_plane(&plan_json(&table, raw_data_retained), options(layouts));
            for request in on_time.chunks(100) {
                let twice = [request, request].concat();
                common::remote_write(&app, timeseries(&table, &twice)).await;
            }
            common::barrier(&app, END_S * 1000).await;
            assert_eq!(
                answers(&app, &table).await,
                exact_answers(&on_time),
                "{what}"
            );
            let stats = state.engine.stats();
            assert_eq!(stats.samples_accepted, on_time.len() as u64, "{what}");
            assert_eq!(stats.samples_duplicate, on_time.len() as u64, "{what}");

            // Late rows are merged into the views they are late for.
            if !raw_data_retained {
                common::remote_write(&app, timeseries(&table, &late)).await;
                common::barrier(&app, END_S * 1000).await;
                let answers = answers(&app, &table).await;
                assert_eq!(answers, exact_answers(&with_late), "{what}: late rows");
            }
            state.engine.stop();

            let is_interned = |columns: &[&str]| {
                let text = |row| identity(&table, row, columns);
                on_time.iter().all(|row| by_identity(&text(row)).is_some())
            };
            assert!(is_interned(key.unwrap_or(&COLUMNS)), "{what}");
            // No key has the first row's every column (no `region` in h3's
            // rows makes `host, user` theirs).
            let whole = by_identity(&identity(&table, &on_time[0], &COLUMNS));
            assert_eq!(whole.is_some(), key.is_none(), "{what}");
        }
    }
}

/// A raw read returns the rows of the one host of four its `WHERE` keeps,
/// whether `host` names the series (key `host`) or is a field of the rows
/// (key `user`).
#[tokio::test(flavor = "multi_thread")]
async fn a_where_reads_only_the_rows_it_keeps() {
    let rows = rows();
    for key in ["host", "user"] {
        let table = &format!("flows_where_{key}");
        let query = || vec![queries(table).swap_remove(1)];
        let plan = plan_of(table, query(), true);
        let (app, state) = data_plane(&plan, options(layouts(table, &[key])));
        common::remote_write(&app, timeseries(table, &rows)).await;
        common::barrier(&app, END_S * 1000).await;
        let answers = answers_of(&app, query()).await;
        assert_eq!(answers, [exact(&rows, &query()[0])], "key {key}");
        let read = |rows: &str| common::metric(&state, &format!("asap_query_raw_read_rows_{rows}"));
        let in_range = read("in_time_range_total ");
        assert!(in_range > 0.0, "key {key}: no raw read");
        assert_eq!(read("returned_total ") * 4.0, in_range, "key {key}");
        state.engine.stop();
    }
}

/// `rows` of `table` as an OTLP request, a gauge point a row.
fn otlp_body(table: &str, rows: &[Row]) -> Vec<u8> {
    let data_points = rows.iter().map(|row| NumberDataPoint {
        attributes: labels(table, row)
            .skip(1)
            .map(|(name, value)| KeyValue {
                key: name.into(),
                value: Some(AnyValue {
                    value: Some(any_value::Value::StringValue(value.into())),
                }),
            })
            .collect(),
        time_unix_nano: row.time_ms as u64 * 1_000_000,
        value: Some(number_data_point::Value::AsDouble(row.value as f64)),
        ..Default::default()
    });
    let metric = Metric {
        name: table.into(),
        data: Some(Data::Gauge(Gauge {
            data_points: data_points.collect(),
        })),
        ..Default::default()
    };
    ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            scope_metrics: vec![ScopeMetrics {
                metrics: vec![metric],
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
    .encode_to_vec()
}

/// The other adapters store a keyed table's rows as Remote Write does: the
/// same exact answers from VictoriaMetrics Remote Write, OTLP and a file,
/// with no series of a whole label set.
#[tokio::test(flavor = "multi_thread")]
async fn every_adapter_stores_a_keyed_table() {
    let rows = rows();
    let write = |uri: &'static str, body: Vec<u8>| Request::post(uri).body(Body::from(body));
    for adapter in ["victoriametrics", "otlp", "file"] {
        let table = &format!("flows_from_{adapter}");
        let plan = plan_json(table, true);
        let (app, state) = data_plane(&plan, options(layouts(table, &["host"])));
        for request in rows.chunks(200) {
            let request = match adapter {
                "victoriametrics" => write(
                    "/api/v1/import",
                    asap_ingest_victoriametrics_remote_write::encode(&WriteRequest {
                        timeseries: timeseries(table, request),
                    }),
                ),
                "otlp" => write("/v1/metrics", otlp_body(table, request)),
                _ => break,
            };
            let response = app.clone().oneshot(request.unwrap()).await.unwrap();
            assert!(response.status().is_success(), "{adapter}");
        }
        if adapter == "file" {
            let mut csv = "time,host,region,user,v\n".to_string();
            for Row {
                columns,
                time_ms,
                value,
            } in &rows
            {
                csv.push_str(&format!("{time_ms},{},{value}\n", columns.join(",")));
            }
            let dir = tempfile::tempdir().unwrap();
            let source = FileSource {
                path: dir.path().join("rows.csv"),
                format: FileFormat::Csv {
                    timestamps: CsvTimestamps::Column("time".into()),
                },
                metric_name: table.clone(),
                value_col: "v".into(),
                label_cols: COLUMNS.map(String::from).to_vec(),
                batch_size: 100,
            };
            std::fs::write(&source.path, csv).unwrap();
            let ingest = state.engine.ingest().clone();
            asap_ingest_file::ingest_file(ingest, source, false)
                .await
                .unwrap();
        }
        common::barrier(&app, END_S * 1000).await;
        assert_eq!(
            answers(&app, table).await,
            exact_answers(&rows),
            "{adapter}"
        );
        let whole = |row: &Row| by_identity(&identity(table, row, &COLUMNS));
        assert!(rows.iter().all(|row| whole(row).is_none()), "{adapter}");
        state.engine.stop();
    }
}

/// A decoder kept between requests follows the builder it is given: the
/// same bytes decode to keyed rows for a data plane with the layout, to
/// whole label sets for one without, and to keyed rows again.
#[test]
fn a_kept_decoder_follows_the_table_layouts() {
    let (table, rows) = ("flows_decoded", rows());
    let plan = plan_json(table, true);
    let (_, keyed) = data_plane(&plan, options(layouts(table, &["host"])));
    let (_, labels) = data_plane(&plan, options(Arc::default()));
    let request = WriteRequest {
        timeseries: timeseries(table, &rows[..12]),
    };
    let limits = asap_ingest_prometheus_remote_write::Limits::default();
    let otlp_limits = asap_ingest_otlp::Limits {
        max_compressed_bytes: limits.max_compressed_bytes,
        max_decompressed_bytes: limits.max_decompressed_bytes,
        max_points: limits.max_samples,
    };
    for (state, label_count, has_fields) in
        [(&keyed, 2, true), (&labels, 4, false), (&keyed, 2, true)]
    {
        let builder = state.engine.ingest().sample_builder();
        let decoded = [
            asap_ingest_prometheus_remote_write::decode_samples(
                &asap_ingest_prometheus_remote_write::encode(&request),
                builder,
                &limits,
            )
            .unwrap(),
            asap_ingest_victoriametrics_remote_write::decode_samples(
                &asap_ingest_victoriametrics_remote_write::encode(&request),
                builder,
                &limits,
            )
            .unwrap(),
            asap_ingest_otlp::decode_samples(
                &otlp_body(table, &rows[..12]),
                None,
                builder,
                &asap_ingest_otlp::LabelOptions::default(),
                &otlp_limits,
            )
            .unwrap()
            .samples,
        ];
        assert_eq!(decoded[0], decoded[1]);
        assert_eq!(decoded[0], decoded[2]);
        // Host h0's first row; every host but h3 has a region.
        assert_eq!(decoded[0][0].labels.len(), label_count);
        assert!(decoded[0].iter().all(|s| s.fields.is_some() == has_fields));
    }
    keyed.engine.stop();
    labels.engine.stop();
}

/// A layout changes no view: the view files a data plane without one wrote
/// are loaded and answered from after a restart with one, without a row
/// written again.
#[tokio::test(flavor = "multi_thread")]
async fn view_files_are_kept_when_a_layout_is_added() {
    let (table, rows) = ("flows_restarted", rows());
    let plan = plan_json(table, false);
    let dir = tempfile::tempdir().unwrap();
    let persisted = |table_layouts| EngineOptions {
        view_dir: Some(dir.path().to_path_buf()),
        ..options(table_layouts)
    };
    let (app, state) = data_plane(&plan, persisted(Arc::default()));
    common::remote_write(&app, timeseries(table, &rows)).await;
    common::barrier(&app, END_S * 1000).await;
    drop((app, state));
    let (app, state) = data_plane(&plan, persisted(layouts(table, &["host"])));
    assert!(common::metric(&state, "asap_view_windows_loaded_total") > 0.0);
    assert_eq!(answers(&app, table).await, exact_answers(&rows));
}

/// A plan reading the table with PromQL needs each row's whole label set as
/// its series, which a keyed row does not have: it is refused at install,
/// also when its tasks would be built as samples arrive or its views by a
/// collector, and accepted without the layout.
#[test]
fn a_promql_plan_over_a_keyed_table_is_refused() {
    let plan = common::one_query_plan_json("sum by (job) (sum_over_time(data[1m]))", 2, json!({}));
    let parsed: asap_planner::InstallablePlan = serde_json::from_str(&plan).unwrap();
    let views = parsed.materialized_views().unwrap();
    let keyed = || options(layouts("data", &["job"]));
    let cases = [
        ("window", keyed()),
        (
            "as samples arrive",
            EngineOptions {
                precompute_mode: PrecomputeMode::Push,
                ..keyed()
            },
        ),
        (
            "by a collector",
            EngineOptions {
                collector: CollectorViewOptions {
                    views: views.iter().map(|view| view.node_id).collect(),
                    ..CollectorViewOptions::default()
                },
                ..keyed()
            },
        ),
    ];
    let start =
        |options| DataPlane::with_options(plan.clone(), "http://127.0.0.1:1".into(), options);
    for (what, options) in cases {
        let error = start(options)
            .err()
            .unwrap_or_else(|| panic!("{what}: installed"));
        let error = format!("{error:#}");
        assert!(
            error.contains("table data is stored by a series key"),
            "{what}: {error}"
        );
    }
    let other = start(options(layouts("packets", &["src_p16"]))).unwrap();
    other.engine.stop();
}
