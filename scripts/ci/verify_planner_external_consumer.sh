#!/usr/bin/env bash
# The planner stays a standalone library that another repository uses by git
# tag: a crate outside this workspace depends on `asap-planner`, `asap-types`
# and `asap-frontend-metricsql` through `git = ..., tag = ...` and runs.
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

[workspace]
TOML
cp "$repo_root/Cargo.lock" "$work/consumer/Cargo.lock"

cat >"$work/consumer/src/main.rs" <<'RS'
fn main() {
    asap_frontend_metricsql::lower_metricsql(
        "sum(rate(requests_total[5m]))",
        std::time::Duration::from_secs(15),
    )
    .expect("a downstream crate can parse and lower MetricsQL");
    let workload: Option<asap_types::workload::PlanningWorkload> = None;
    let plan: Option<asap_planner::InstallablePlan> = None;
    assert!(workload.is_none() && plan.is_none());
    assert!(asap_planner::INSTALLABLE_PLAN_WIRE_VERSION > 0);
    println!("planner used by git tag: ok");
}
RS

CARGO_TARGET_DIR="${CONSUMER_TARGET_DIR:-$work/target}" \
    cargo +stable run --quiet --manifest-path "$work/consumer/Cargo.toml"
