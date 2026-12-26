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
    crates/core/data-plane/asap-installed-plan
    crates/core/data-plane/asap-collector-contract
    crates/core/asap-data-plane-server
    crates/asap-self-instrumentation
    crates/core/data-plane/asap-ingest-engine
    crates/core/data-plane/asap-query-engine
    crates/core/data-plane/asap-storage-engine
    crates/adapters/asap-ingest-file
    crates/adapters/asap-ingest-otlp
    crates/adapters/asap-ingest-prometheus-remote-write
    crates/adapters/asap-ingest-victoriametrics-remote-write
    crates/adapters/asap-query-clickhouse-http
    crates/adapters/asap-query-prometheus-http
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
