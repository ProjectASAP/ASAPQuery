use asap_collector_contract::state_sequence::frame_sequence;
use common::{CollectorPointSeries, CollectorStatePoint};

use super::*;

const VIEW_KEY: &str = r#"{"definition_id":"5597d603bdf9f1a148d7c7e5344c1a97","state_format_version":2,"window":{"tumbling":{"width_ms":5000}},"logical_properties":{"parameters":{"DDSketch":{"alpha":0.05}}}}"#;
/// A view selection's text: one box `{region in ["r0"]}` over `data`.
const VIEW_SELECTION_TEXT: &str = r#"[{"columns":[{"column":{"source":{"TimeSeries":{"metric":"data"}},"scan_ordinal":0,"column":"region"},"constraint":{"in":[{"Utf8":"r0"}]}}]}]"#;
const WINDOW_END_MS: i64 = 1_700_000_005_000;

/// The metadata naming view `node` of plan `p1` with key `key`, sent by
/// collector instance 7, as label texts.
fn view_metadata(node: usize, key: &str) -> Vec<(String, String)> {
    [
        ("asap.plan_id", "p1".to_string()),
        ("asap.node_id", node.to_string()),
        ("asap.view_state_key", key.to_string()),
        ("asap.view_selection", VIEW_SELECTION_TEXT.to_string()),
        ("asap.collector_instance_id", "7".to_string()),
    ]
    .into_iter()
    .map(|(key, value)| (key.to_string(), value))
    .collect()
}

/// A point of the window ending at `WINDOW_END_MS` with `framed_state`.
fn point(framed_state: Vec<u8>) -> CollectorStatePoint {
    CollectorStatePoint {
        window_start_ms: WINDOW_END_MS - 5_000,
        window_end_ms: WINDOW_END_MS,
        framed_state,
    }
}

/// View metric `<source>.asap_view.<node>` with `metadata`, and each
/// series (a number) with its points' framed states.
fn view_metric(
    node: usize,
    metadata: Vec<(String, String)>,
    series: Vec<(u32, Vec<Vec<u8>>)>,
) -> CollectorViewMetric<u32> {
    CollectorViewMetric {
        name: format!("data.asap_view.{node}"),
        metadata,
        series: series
            .into_iter()
            .map(|(series, states)| CollectorPointSeries {
                series,
                points: states.into_iter().map(point).collect(),
            })
            .collect(),
    }
}

/// A view metric's points become states of their view, with the window
/// from the point and the state bytes behind the sequence frame.
#[test]
fn a_view_metrics_points_are_states_of_its_view() {
    let metric = view_metric(
        1,
        view_metadata(1, VIEW_KEY),
        vec![(4, vec![frame_sequence(0, &[1, 2, 3])])],
    );
    let key = ViewMatchKey::from_metadata_texts(VIEW_KEY, VIEW_SELECTION_TEXT).unwrap();
    assert_eq!(
        view_states_of(vec![metric]).unwrap(),
        ViewStateBatch {
            views: vec![CollectorViewStates {
                plan_id: "p1".into(),
                node_id: 1,
                match_key: key,
                collector_instance_id: 7,
                series: vec![CollectorSeriesStates {
                    series: 4,
                    states: vec![WindowState {
                        window_start_ms: WINDOW_END_MS - 5_000,
                        window_end_ms: WINDOW_END_MS,
                        state_bytes: vec![1, 2, 3],
                        sequence: 0,
                    }],
                }],
            }],
        }
    );
}

/// Metrics of one view identity (one view's metric under two resources,
/// or its metadata written in another order) are one view, and a series'
/// states in it one series in request order; another identity is another
/// view.
#[test]
fn states_group_by_view_identity_then_series() {
    let other_key = VIEW_KEY.replace("0.05", "0.01");
    let mut reordered = view_metadata(1, VIEW_KEY);
    reordered.reverse();
    let metrics = vec![
        view_metric(
            1,
            view_metadata(1, VIEW_KEY),
            vec![
                (0, vec![frame_sequence(0, &[1])]),
                (1, vec![frame_sequence(0, &[2])]),
            ],
        ),
        view_metric(
            2,
            view_metadata(2, &other_key),
            vec![(0, vec![frame_sequence(0, &[4])])],
        ),
        view_metric(1, reordered, vec![(0, vec![frame_sequence(0, &[3])])]),
    ];
    let views = view_states_of(metrics).unwrap().views;
    // Each view's node, with each series and its states' bytes.
    type Shape = Vec<(usize, Vec<(u32, Vec<Vec<u8>>)>)>;
    let shape: Shape = views
        .iter()
        .map(|view| {
            (
                view.node_id,
                view.series
                    .iter()
                    .map(|s| {
                        (
                            s.series,
                            s.states.iter().map(|r| r.state_bytes.clone()).collect(),
                        )
                    })
                    .collect(),
            )
        })
        .collect();
    assert_eq!(
        shape,
        vec![
            (1, vec![(0, vec![vec![1], vec![3]]), (1, vec![vec![2]])]),
            (2, vec![(0, vec![vec![4]])]),
        ]
    );
}

/// A view identity missing in part or not parsing, and a metric not named
/// `<source>.asap_view.<node_id>`, refuse the whole request.
#[test]
fn a_bad_view_identity_refuses_the_request() {
    let states = || vec![(0, vec![frame_sequence(0, &[1])])];
    let refused = |metric: CollectorViewMetric<u32>| match view_states_of(vec![metric]) {
        Err(ViewIdentityError { reason, .. }) => reason,
        other => panic!("not refused: {other:?}"),
    };
    let mut partial = view_metadata(1, VIEW_KEY);
    partial.remove(0);
    assert!(refused(view_metric(1, partial, states())).contains("asap.plan_id"));
    assert!(
        refused(view_metric(1, view_metadata(1, "{"), states())).contains("asap.view_state_key")
    );
    let misnamed = view_metric(2, view_metadata(1, VIEW_KEY), states());
    assert!(refused(misnamed).contains("asap_view.1"));
    let mut no_selection = view_metadata(1, VIEW_KEY);
    no_selection.retain(|(key, _)| key != "asap.view_selection");
    assert!(refused(view_metric(1, no_selection, states())).contains("asap.view_selection"));
    let mut no_instance_id = view_metadata(1, VIEW_KEY);
    no_instance_id.pop();
    assert!(
        refused(view_metric(1, no_instance_id, states())).contains("asap.collector_instance_id")
    );
    let error =
        view_states_of(vec![view_metric(2, view_metadata(1, VIEW_KEY), states())]).unwrap_err();
    assert_eq!(
        error.to_string(),
        "metric data.asap_view.2: view identity: the name is not <source metric>.asap_view.1"
    );
}

/// A state's sequence frame: a delta carries its sequence, and the state's
/// bytes are those behind the frame. A bare ASAPv1 state, which has no
/// sequence frame, another frame version and a frame that disagrees with
/// itself refuse the request.
#[test]
fn sequence_frames_are_decoded_and_checked() {
    let with_state =
        |state: Vec<u8>| view_metric(1, view_metadata(1, VIEW_KEY), vec![(0, vec![state])]);
    let state_bytes = b"ASAPv1\x01state".to_vec();
    let views = view_states_of(vec![with_state(frame_sequence(3, &state_bytes))])
        .unwrap()
        .views;
    let record = &views[0].series[0].states[0];
    assert_eq!(record.sequence, 3);
    assert_eq!(record.state_bytes, state_bytes);
    let refused = |metric| match view_states_of(vec![metric]) {
        Err(ViewIdentityError { reason, .. }) => reason,
        other => panic!("not refused: {other:?}"),
    };
    assert!(refused(with_state(state_bytes.clone())).contains("without a sequence frame"));
    assert!(refused(with_state(vec![0xA2, 0, 0])).contains("version 2"));
    assert!(refused(with_state(vec![0xA1, 0x01, 0x03, 0x01])).contains("base 1"));
    assert!(refused(with_state(vec![0xA1, 0x00, 0x02])).contains("a full has sequence 2"));
}

/// A metadata key given twice counts by its last value, as the OTLP adapter
/// read it before the identity moved here.
#[test]
fn a_repeated_metadata_key_counts_by_its_last_value() {
    let mut metadata = view_metadata(1, VIEW_KEY);
    metadata.insert(0, ("asap.plan_id".into(), "stale".into()));
    let metric = view_metric(1, metadata, vec![(0, vec![frame_sequence(0, &[1])])]);
    assert_eq!(view_states_of(vec![metric]).unwrap().views[0].plan_id, "p1");
}
