//! Records held for their base (docs/design/collector-sketch-ingest.md,
//! §8): a closed window with a held record is refused, also after a
//! restart, and once its base comes it answers as when every record came
//! in order, also through a wider level reading it.

use asap_planner::InstallablePlan;
use axum::http::StatusCode;
use ingest_engine::ingestion::WallClock;
use serde_json::Value;

use super::common;
use super::common::collector_states::{body, metric, post, State};
use super::{
    answer, close_wait_ms, collector_data_plane_on, fresh_view_dir, plan, plan_for, query_time_ms,
    record, samples, states, thirds,
};

/// The width of the plan's wider level of the chain (`SummaryMergeWindows`).
fn level_width_ms(plan: &InstallablePlan) -> i64 {
    plan.dag
        .nodes
        .iter()
        .map(|node| serde_json::to_value(node).unwrap())
        .find_map(|node| {
            node["payload"]["ASAP"]["SummaryMergeWindows"]["tumbling_window_width_ms"].as_i64()
        })
        .expect("the plan has a wider level")
}

/// Forty samples of 5000 at `end_ms − 1`: enough of one window's samples
/// that a p99 over the range shows whether they are counted.
fn high_samples(end_ms: i64) -> Vec<(i64, f64)> {
    vec![(end_ms - 1, 5_000.0); 40]
}

/// The answer of [`QUERY`] at `time_ms` from a collector data plane of
/// `plan` that gets `requests` in order, each committed before the next.
async fn on_time_answer(
    plan: &InstallablePlan,
    node: usize,
    width_ms: i64,
    time_ms: i64,
    requests: &[Vec<State>],
) -> Value {
    let clock = WallClock::manual(time_ms + 1_000);
    let (app, _state) = collector_data_plane_on(plan, node, &clock, None);
    for states in requests {
        assert_eq!(post(&app, body(plan, node, width_ms, states)).await, 0);
    }
    common::barrier(&app, 0).await;
    let (status, answer) = answer(&app, time_ms).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    answer
}

/// A narrow window whose base came late is repaired, and the wider level
/// reading it closed while it was marked (so the level's window was not
/// stored): the level window is computed whole from the narrow windows,
/// and the query answers as when every record came in order, not from the
/// late records alone.
#[tokio::test(flavor = "multi_thread")]
async fn a_repaired_window_answers_as_on_time_through_the_level_reading_it() {
    let (plan, node, width_ms, alpha) = plan_for(&common::inputs(false));
    let level_ms = level_width_ms(&plan);
    let time_ms = query_time_ms();
    // W: the first narrow window of a level window inside the query range.
    let level_end = time_ms - time_ms.rem_euclid(level_ms) - level_ms;
    let w_end = level_end - level_ms + width_ms;
    let whole = samples("a", w_end - width_ms, w_end);
    let parts = thirds(&whole);
    let full_samples: Vec<(i64, f64)> = parts[0]
        .iter()
        .copied()
        .chain(high_samples(w_end))
        .collect();
    let full = record(alpha, "a", w_end, &full_samples, 1, 0);
    let base = record(alpha, "a", w_end, parts[1], 1, 1);
    let delta = record(alpha, "a", w_end, parts[2], 1, 2);
    let mut emitted = states(alpha, width_ms, time_ms);
    let at = emitted
        .iter()
        .position(|s| s.job == "a" && s.end_ms == w_end)
        .unwrap();
    emitted[at] = full;
    let (through_w, after_w): (Vec<State>, Vec<State>) =
        emitted.into_iter().partition(|s| s.end_ms <= w_end);
    let expected = on_time_answer(
        &plan,
        node,
        width_ms,
        time_ms,
        &[
            through_w.clone(),
            vec![base.clone(), delta.clone()],
            after_w.clone(),
        ],
    )
    .await;

    let clock = WallClock::manual(time_ms + 1_000);
    let (app, _state) = collector_data_plane_on(&plan, node, &clock, None);
    assert_eq!(post(&app, body(&plan, node, width_ms, &through_w)).await, 0);
    assert_eq!(post(&app, body(&plan, node, width_ms, &[delta])).await, 0);
    clock.set(time_ms + 1_000 + close_wait_ms());
    common::barrier(&app, 0).await;
    // The level window closes while W is marked.
    assert_eq!(post(&app, body(&plan, node, width_ms, &after_w)).await, 0);
    let (status, _) = answer(&app, time_ms).await;
    assert_ne!(status, StatusCode::OK, "W's base is missing");
    assert_eq!(post(&app, body(&plan, node, width_ms, &[base])).await, 0);
    common::barrier(&app, 0).await;
    let (status, answer) = answer(&app, time_ms).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(answer, expected);
}

/// Job a's records of the newest window when its base (sequence 1, which
/// holds high values) comes after the window commits: the request that
/// closes the window holds its full and the delta after the base.
/// Returns that request, the base, and the answer when all came in order.
async fn window_committed_with_a_held_record(
    plan: &InstallablePlan,
    node: usize,
    width_ms: i64,
    alpha: f64,
    time_ms: i64,
) -> (Vec<State>, State, Value) {
    let whole = samples("a", time_ms - width_ms, time_ms);
    let parts = thirds(&whole);
    let base_samples: Vec<(i64, f64)> = parts[1]
        .iter()
        .copied()
        .chain(high_samples(time_ms))
        .collect();
    let base = record(alpha, "a", time_ms, &base_samples, 1, 1);
    let delta = record(alpha, "a", time_ms, parts[2], 1, 2);
    let mut emitted = states(alpha, width_ms, time_ms);
    let newest = emitted
        .iter()
        .position(|s| s.job == "a" && s.end_ms == time_ms)
        .unwrap();
    emitted[newest] = record(alpha, "a", time_ms, parts[0], 1, 0);
    let in_order = [emitted.clone(), vec![base.clone(), delta.clone()]];
    let expected = on_time_answer(plan, node, width_ms, time_ms, &in_order).await;
    emitted.push(delta);
    (emitted, base, expected)
}

/// A window that commits while one of its records waits for its base
/// (here the request that closes it holds the record) is refused at once,
/// not answered from the records applied so far; once the base comes, it
/// answers as when the records came in order.
#[tokio::test(flavor = "multi_thread")]
async fn a_window_committed_with_a_held_record_is_refused_until_its_base_comes() {
    let (plan, node, width_ms, alpha) = plan();
    let time_ms = query_time_ms();
    let (request, base, expected) =
        window_committed_with_a_held_record(&plan, node, width_ms, alpha, time_ms).await;
    let clock = WallClock::manual(time_ms + 1_000);
    let (app, _state) = collector_data_plane_on(&plan, node, &clock, None);
    assert_eq!(post(&app, body(&plan, node, width_ms, &request)).await, 0);
    common::barrier(&app, 0).await;
    let (status, refused) = answer(&app, time_ms).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{refused}");
    assert_eq!(post(&app, body(&plan, node, width_ms, &[base])).await, 0);
    let (status, answer) = answer(&app, time_ms).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(answer, expected);
}

/// A restart loses the records held in memory; a window committed while
/// one of them was held is read back refused, not answered without it.
#[tokio::test(flavor = "multi_thread")]
async fn a_window_committed_with_a_held_record_is_refused_after_a_restart() {
    let (plan, node, width_ms, alpha) = plan();
    let time_ms = query_time_ms();
    let (request, _base, _) =
        window_committed_with_a_held_record(&plan, node, width_ms, alpha, time_ms).await;
    let dir = fresh_view_dir("held-record-restart");
    let clock = WallClock::manual(time_ms + 1_000);
    let (app, state) = collector_data_plane_on(&plan, node, &clock, Some(&dir));
    assert_eq!(post(&app, body(&plan, node, width_ms, &request)).await, 0);
    common::barrier(&app, 0).await;
    drop((app, state));

    let (app, state) = collector_data_plane_on(&plan, node, &clock, Some(&dir));
    assert!(metric(&state, "asap_view_windows_loaded_total") > 0.0);
    let (status, answer) = answer(&app, time_ms).await;
    assert_ne!(status, StatusCode::OK, "{answer}");
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A delta held after its window and the wider level reading it are
/// stored marks both until its base comes; then the query answers as when
/// every record came in order.
#[tokio::test(flavor = "multi_thread")]
async fn a_record_held_after_its_levels_commit_is_refused_until_its_base_comes() {
    let (plan, node, width_ms, alpha) = plan_for(&common::inputs(false));
    let level_ms = level_width_ms(&plan);
    let time_ms = query_time_ms();
    let level_end = time_ms - time_ms.rem_euclid(level_ms) - level_ms;
    let w_end = level_end - level_ms + width_ms;
    let whole = samples("a", w_end - width_ms, w_end);
    let parts = thirds(&whole);
    let full_samples: Vec<(i64, f64)> = parts[0]
        .iter()
        .copied()
        .chain(high_samples(w_end))
        .collect();
    let base = record(alpha, "a", w_end, parts[1], 1, 1);
    let delta = record(alpha, "a", w_end, parts[2], 1, 2);
    let mut emitted = states(alpha, width_ms, time_ms);
    let at = emitted
        .iter()
        .position(|s| s.job == "a" && s.end_ms == w_end)
        .unwrap();
    emitted[at] = record(alpha, "a", w_end, &full_samples, 1, 0);
    let in_order = [emitted.clone(), vec![base.clone(), delta.clone()]];
    let expected = on_time_answer(&plan, node, width_ms, time_ms, &in_order).await;

    let clock = WallClock::manual(time_ms + 1_000);
    let (app, _state) = collector_data_plane_on(&plan, node, &clock, None);
    assert_eq!(post(&app, body(&plan, node, width_ms, &emitted)).await, 0);
    clock.set(time_ms + 1_000 + close_wait_ms());
    common::barrier(&app, 0).await;
    let (status, stored) = answer(&app, time_ms).await;
    assert_eq!(status, StatusCode::OK, "{stored}");
    assert_eq!(post(&app, body(&plan, node, width_ms, &[delta])).await, 0);
    common::barrier(&app, 0).await;
    let (status, refused) = answer(&app, time_ms).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{refused}");
    assert_eq!(post(&app, body(&plan, node, width_ms, &[base])).await, 0);
    common::barrier(&app, 0).await;
    let (status, answer) = answer(&app, time_ms).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(answer, expected);
}
