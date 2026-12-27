#!/usr/bin/env bash
# Each library crate's public API, as `cargo public-api` prints it, kept in
# `public-api.txt` next to the crate's Cargo.toml, so every change to a
# crate's API shows in review.
#
#   scripts/public-api.sh            check: fail when a snapshot differs
#   scripts/public-api.sh --update   rewrite the snapshots
#   scripts/public-api.sh --install  install the pinned nightly and tool
#
# cargo-public-api reads rustdoc JSON, which only a nightly toolchain
# writes; both are pinned because the JSON format changes between nightlies.
set -euo pipefail
cd "$(dirname "$0")/.."

TOOLCHAIN=nightly-2026-12-01
CARGO_PUBLIC_API_VERSION=0.53.0
# Package name = folder name, so each folder names its package.
CRATES=(
    crates/common
    crates/core/data-plane-server
    crates/self-instrumentation
    crates/core/data-plane/ingest-engine
    crates/core/data-plane/query-engine
    crates/core/data-plane/storage-engine
    crates/adapters/ingest-file
    crates/adapters/ingest-otlp
    crates/adapters/ingest-prometheus-remote-write
    crates/adapters/ingest-victoriametrics-remote-write
    crates/adapters/query-clickhouse-http
    crates/adapters/query-prometheus-http
    crates/core/planner/asap-planner
    crates/core/planner/asap-types
    crates/core/planner/asap-executor
)

case "${1:-}" in
--install)
    rustup toolchain install "$TOOLCHAIN" --profile minimal
    cargo install --locked cargo-public-api --version "$CARGO_PUBLIC_API_VERSION"
    exit 0
    ;;
--update | "") ;;
*)
    echo "usage: $0 [--update | --install]" >&2
    exit 2
    ;;
esac

out=$(mktemp -d)
trap 'rm -rf "$out"' EXIT
failed=0
for dir in "${CRATES[@]}"; do
    package=$(basename "$dir")
    cargo "+$TOOLCHAIN" public-api -p "$package" -sss >"$out/$package.txt"
    if [ "${1:-}" = --update ]; then
        cp "$out/$package.txt" "$dir/public-api.txt"
    elif ! diff -u "$dir/public-api.txt" "$out/$package.txt"; then
        echo "$package: public API differs from $dir/public-api.txt;" \
            "run scripts/public-api.sh --update and commit the change" >&2
        failed=1
    fi
done
exit "$failed"
