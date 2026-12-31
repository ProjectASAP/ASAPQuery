#!/bin/bash
# Build the paced feeder (with campaign/paced-feeder-realistic.diff applied, for
# FEEDER_VALUES=realistic), this repository's asapdb, and
# optionally ASAPQuery's query engine, and install the binaries into $BIN_DIR.
#   ASAPQ_BENCH, BIN_DIR   required (see eval/README.md)
#   ASAP_PLANNER_DIR       optional: also build the Planner's random-workload example
#   ASAPQUERY_ENGINE=1     also build ASAPQuery's query_engine_rust (the harness's asapquery arm)
set -euo pipefail
: "${ASAPQ_BENCH:?set ASAPQ_BENCH}" "${BIN_DIR:?set BIN_DIR}"
[ -n "${BENCH_ENV:-}" ] && [ -f "$BENCH_ENV" ] && source "$BENCH_ENV"
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$ASAPQ_BENCH/target}
mkdir -p "$BIN_DIR"
set -x
FEEDER=$ASAPQ_BENCH/ASAPQuery/asap-tools/data-sources
DIFF=$ASAPQ_BENCH/campaign/paced-feeder-realistic.diff   # made against tag legacy-asapquery-dec-24-2026
if patch -p0 -R -f --dry-run -s -d "$FEEDER" < "$DIFF" > /dev/null 2>&1; then
  echo "paced-feeder-realistic.diff already applied"
else
  patch -p0 -N -s -d "$FEEDER" < "$DIFF"   # a hunk that does not apply stops the build
fi
(cd "$FEEDER/paced-feeder" && cargo build --release)
install -m 0755 "$CARGO_TARGET_DIR/release/paced_feeder" "$BIN_DIR/"
# The name the campaign jobs and build_backend.sh use.
install -m 0755 "$CARGO_TARGET_DIR/release/paced_feeder" "$BIN_DIR/paced_feeder_realistic"
(cd "$ASAPQ_BENCH/backend" && cargo build --release -p asapdb)
install -m 0755 "$CARGO_TARGET_DIR/release/asapdb" "$BIN_DIR/"
if [ "${ASAPQUERY_ENGINE:-0}" = 1 ]; then
  (cd "$ASAPQ_BENCH/ASAPQuery" && cargo build --release -p query_engine_rust --bin query_engine_rust)
  install -m 0755 "$CARGO_TARGET_DIR/release/query_engine_rust" "$BIN_DIR/"
fi
if [ -n "${ASAP_PLANNER_DIR:-}" ]; then
  (cd "$ASAP_PLANNER_DIR" && cargo build --release -p asap-planner --example asapquery_random_workload)
fi
echo BUILD_OK
