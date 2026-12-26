#!/usr/bin/env bash
# The planner stays a standalone library: a crate outside this workspace
# builds `asap-planner`, `asap-types` and `asap-frontend-metricsql` by path,
# as another repository would by git, and uses each. It also builds
# `asap-collector-contract`, which the collector repository pins by git
# with `asap-types`, so the contract builds over `asap-types` alone. The consumer is not a
# workspace member, so it gets none of the workspace's `[patch]` sections or
# its lock file; the planner crates resolve their own dependencies.
set -euo pipefail

repo_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
planner="$repo_root/crates/core/planner"
data_plane="$repo_root/crates/core/data-plane"
consumer_dir=$(mktemp -d "${TMPDIR:-/tmp}/asap-planner-consumer.XXXXXX")
trap 'rm -rf "$consumer_dir"' EXIT
mkdir -p "$consumer_dir/src"

cat >"$consumer_dir/Cargo.toml" <<EOF
[package]
name = "asap-planner-external-consumer"
version = "0.1.0"
edition = "2021"

[dependencies]
asap-planner = { path = "$planner/asap-planner" }
asap-types = { path = "$planner/asap-types" }
asap-frontend-metricsql = { path = "$planner/asap-frontend-metricsql" }
asap-collector-contract = { path = "$data_plane/asap-collector-contract" }

[workspace]
EOF

cat >"$consumer_dir/src/main.rs" <<'EOF'
fn main() {
    asap_frontend_metricsql::lower_metricsql(
        "sum(rate(requests_total[5m]))",
        std::time::Duration::from_secs(15),
    )
    .expect("a downstream stable crate can parse and lower MetricsQL");
    let workload: Option<asap_types::workload::PlanningWorkload> = None;
    let plan: Option<asap_planner::InstallablePlan> = None;
    assert!(workload.is_none() && plan.is_none());
    assert!(asap_planner::INSTALLABLE_PLAN_WIRE_VERSION > 0);
    let views: Option<asap_collector_contract::views_file::CollectorViewsFile> = None;
    assert!(views.is_none());
}
EOF

CARGO_TARGET_DIR="${CONSUMER_TARGET_DIR:-$consumer_dir/target}" \
    cargo +stable check --manifest-path "$consumer_dir/Cargo.toml"
