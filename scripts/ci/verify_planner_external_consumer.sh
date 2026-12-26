#!/usr/bin/env bash
# The planner stays a standalone library that another repository uses by git
# tag: a crate outside this workspace depends on `asap-planner`, `asap-types`
# and `asap-frontend-metricsql` through `git = ..., tag = ...`, and at run
# time plans one PromQL workload through the `asap_planner` facade. It
# also depends on `asap-collector-contract`, which the collector repository
# pins by git with `asap-types`, and round-trips a state-sequence frame, so
# the contract builds over `asap-types` alone.
#
# HEAD (committed files only) is copied into a temporary repository and
# tagged there, so the check needs no push and works in a shallow clone.
# The consumer is not a workspace member: none of the workspace's `[patch]`
# sections apply, so the planner crates resolve their own dependencies. Its
# lock starts from the workspace's Cargo.lock, so it builds the versions the
# workspace pins.
set -euo pipefail

repo_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
work=$(mktemp -d "${TMPDIR:-/tmp}/asap-planner-consumer.XXXXXX")
trap 'rm -rf "$work"' EXIT
tag=consumer-check

mkdir -p "$work/planner-repo" "$work/consumer/src"
git -C "$repo_root" archive HEAD | tar -x -C "$work/planner-repo"
git -C "$work/planner-repo" init -q
git -C "$work/planner-repo" add -A
git -C "$work/planner-repo" -c user.name=ci -c user.email=ci@localhost \
    commit -q -m "planner at $(git -C "$repo_root" rev-parse --short HEAD)"
git -C "$work/planner-repo" tag "$tag"

url="file://$work/planner-repo"
cat >"$work/consumer/Cargo.toml" <<TOML
[package]
name = "asap-planner-external-consumer"
version = "0.1.0"
edition = "2021"

[dependencies]
asap-planner = { git = "$url", tag = "$tag" }
asap-types = { git = "$url", tag = "$tag" }
asap-frontend-metricsql = { git = "$url", tag = "$tag" }
asap-collector-contract = { git = "$url", tag = "$tag" }
futures = { version = "0.3", default-features = false, features = ["executor"] }
serde_json = "1"

[workspace]
TOML
cp "$repo_root/Cargo.lock" "$work/consumer/Cargo.lock"

workload="$work/planner-repo/crates/core/planner/asap-planner-cli/tests/sketch_plan_snapshots/workloads/quantile-exact.json"
cat >"$work/consumer/src/main.rs" <<RS
/// A PromQL workload of the planner's sketch-plan snapshots: one
/// quantile_over_time query.
const WORKLOAD: &str = include_str!("$workload");

fn main() {
    asap_frontend_metricsql::lower_metricsql(
        "sum(rate(requests_total[5m]))",
        std::time::Duration::from_secs(15),
    )
    .expect("a downstream crate can parse and lower MetricsQL");
    let workload: asap_types::workload::PlanningWorkload =
        serde_json::from_str(WORKLOAD).expect("reads the workload");
    let input = asap_planner::UserInput::new(
        &workload,
        asap_planner::FrontendInput::Promql,
        asap_planner::PlanningModels::builtin(),
    );
    let (plan, _report) = futures::executor::block_on(asap_planner::plan_installable(input))
        .expect("the facade plans the workload");
    assert_eq!(plan.wire_version, asap_planner::INSTALLABLE_PLAN_WIRE_VERSION);
    assert_eq!(plan.query_texts.len(), 1);
    let framed = asap_collector_contract::state_sequence::frame_sequence(7, b"state");
    let (sequence, state) = asap_collector_contract::state_sequence::unframe_sequence(&framed)
        .expect("the contract unframes its own frame");
    assert_eq!((sequence, state), (7, &b"state"[..]));
    println!("planner used by git tag: planned {:?}", plan.query_texts[0]);
}
RS

CARGO_TARGET_DIR="${CONSUMER_TARGET_DIR:-$work/target}" \
    cargo +stable run --quiet --manifest-path "$work/consumer/Cargo.toml"
